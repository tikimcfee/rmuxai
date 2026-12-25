//! Outbound NDJSON queue, SIGPIPE-safe socket flushing, terminal frame
//! draining, and `poll(2)` multiplexing for live transcript streams.

use std::collections::VecDeque;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use agent_base::gostd::os::errno_text;
use agent_bus::{TranscriptStreamError, TranscriptStreamFrame};

use super::super::bus_sock::{HeaderRead, is_peer_write_closed, read_header_line, send_nosigpipe};
use super::super::transcript::sanitize_remote_internal;

/// Outbound byte high-water mark: when the queued NDJSON buffer reaches this
/// size, the tailer pauses reading new bytes from disk (and masks FS/bus fds)
/// until `svc_end` drains via `POLLOUT`, bounding memory without dropping lines.
pub(super) const OUT_HIGH_WATER: usize = 128 << 10;

#[derive(Default)]
pub(super) struct OutQueue {
    chunks: VecDeque<(Vec<u8>, usize)>,
    pub(super) total_bytes: usize,
}

impl OutQueue {
    pub(super) fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    pub(super) fn push_frame(&mut self, frame: &TranscriptStreamFrame) -> bool {
        let Ok(mut line) = serde_json::to_vec(frame) else {
            return false;
        };
        line.push(b'\n');
        self.total_bytes = self.total_bytes.saturating_add(line.len());
        self.chunks.push_back((line, 0));
        true
    }
}

pub(super) enum FlushStatus {
    Ok,
    Closed,
}

pub(super) enum PollWake {
    Stop,
    ProtocolError,
    Continue,
    Events { fs_ready: bool, bus_ready: bool },
}

/// Owns the serving-side Unix stream socket, bounded outbound NDJSON queue, and
/// shutdown pipe for one live transcript tailer connection.
pub(super) struct StreamConn {
    svc_end: UnixStream,
    stop_rd: OwnedFd,
    stop: Arc<AtomicBool>,
    out: OutQueue,
    peer_read_eof: bool,
}

impl StreamConn {
    pub(super) fn new(svc_end: UnixStream, stop_rd: OwnedFd, stop: Arc<AtomicBool>) -> Self {
        Self {
            svc_end,
            stop_rd,
            stop,
            out: OutQueue::default(),
            peer_read_eof: false,
        }
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    pub(super) fn out_bytes(&self) -> usize {
        self.out.total_bytes
    }

    pub(super) fn is_backpressured(&self) -> bool {
        self.out.total_bytes >= OUT_HIGH_WATER
    }

    pub(super) fn push_frame(&mut self, frame: &TranscriptStreamFrame) -> bool {
        self.out.push_frame(frame)
    }

    pub(super) fn read_start_line(&self, max_len: usize) -> HeaderRead {
        read_header_line(&self.svc_end, max_len, self.stop_rd.as_raw_fd(), &self.stop)
    }

    pub(super) fn flush(&mut self) -> FlushStatus {
        while let Some((chunk, off)) = self.out.chunks.front_mut() {
            match send_nosigpipe(&self.svc_end, &chunk[*off..]) {
                Ok(0) => return FlushStatus::Closed,
                Ok(n) => {
                    *off += n;
                    self.out.total_bytes = self.out.total_bytes.saturating_sub(n);
                    if *off >= chunk.len() {
                        self.out.chunks.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return FlushStatus::Ok,
                Err(_) => return FlushStatus::Closed,
            }
        }
        FlushStatus::Ok
    }

    /// Drains all queued bytes (including a terminal `end`, `session_changed`, or
    /// `error` frame) cleanly using event-driven `poll(POLLOUT)` before closing,
    /// aborting immediately on `stop` or peer error.
    fn drain_and_close(&mut self) {
        let stop_rd = self.stop_rd.as_raw_fd();
        while !self.out.is_empty() {
            if self.stop.load(Ordering::SeqCst) {
                return;
            }
            if matches!(self.flush(), FlushStatus::Closed) {
                return;
            }
            if self.out.is_empty() {
                break;
            }
            let mut fds = [
                libc::pollfd {
                    fd: self.svc_end.as_raw_fd(),
                    events: libc::POLLOUT,
                    revents: 0,
                },
                libc::pollfd {
                    fd: stop_rd,
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: valid 2-element pollfd array on owned open fds.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
            if rc < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return;
            }
            if fds[1].revents != 0 || (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
                return;
            }
            if (fds[0].revents & libc::POLLHUP) != 0 && is_peer_write_closed(&self.svc_end) {
                return;
            }
        }
        // Cleanly half-close our write side and discard a bounded amount of any
        // unread client bytes already buffered on `sock` so `close(2)` never
        // delivers ECONNRESET and discards the terminal frame on the peer.
        let _ = self.svc_end.shutdown(std::net::Shutdown::Write);
        let mut scratch = [0u8; 4096];
        for _ in 0..16 {
            // SAFETY: non-blocking drain of owned socket fd into stack buffer.
            let n = unsafe {
                libc::recv(
                    self.svc_end.as_raw_fd(),
                    scratch.as_mut_ptr().cast(),
                    scratch.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n <= 0 {
                break;
            }
        }
    }

    pub(super) fn send_terminal_and_close(&mut self, frame: TranscriptStreamFrame) {
        self.out.push_frame(&frame);
        self.drain_and_close();
    }

    pub(super) fn send_error_and_close(&mut self, code: &str, message: impl Into<String>) {
        self.send_terminal_and_close(TranscriptStreamFrame::Error(TranscriptStreamError {
            code: code.into(),
            message: message.into(),
        }));
    }

    pub(super) fn send_protocol_error_and_close(&mut self) {
        self.send_error_and_close(
            "bad_request",
            "unexpected bytes after transcript stream start frame",
        );
    }

    pub(super) fn send_watcher_error_and_close(
        &mut self,
        label: &str,
        err: &io::Error,
        is_remote: bool,
    ) {
        eprintln!(
            "agent bus: transcript stream watcher failed for {label}: {}",
            errno_text(err)
        );
        let (code, message) = if err.raw_os_error() == Some(libc::ELOOP) {
            (
                "refused",
                format!("transcript for {label} is not a regular file"),
            )
        } else if err.kind() == io::ErrorKind::NotFound {
            (
                "not_found",
                format!("{label}'s transcript file is not available"),
            )
        } else {
            (
                "io",
                sanitize_remote_internal(
                    is_remote,
                    label,
                    format!("can't watch transcript for {label}: {}", errno_text(err)),
                ),
            )
        };
        self.send_error_and_close(code, message);
    }

    pub(super) fn poll_or_wake(
        &mut self,
        out_empty: bool,
        backpressured: bool,
        fs_fd: RawFd,
        bus_wake_rd: RawFd,
    ) -> PollWake {
        if self.stop.load(Ordering::SeqCst) {
            return PollWake::Stop;
        }
        let mut sock_events: libc::c_short = 0;
        if !self.peer_read_eof {
            sock_events |= libc::POLLIN;
        }
        if !out_empty {
            sock_events |= libc::POLLOUT;
        }
        #[cfg(target_os = "macos")]
        let sock_fd = if self.peer_read_eof && out_empty {
            -1
        } else {
            self.svc_end.as_raw_fd()
        };
        #[cfg(not(target_os = "macos"))]
        let sock_fd = self.svc_end.as_raw_fd();

        let watch_fd = if backpressured { -1 } else { fs_fd };
        let bus_fd = if backpressured { -1 } else { bus_wake_rd };
        let mut fds = [
            libc::pollfd {
                fd: sock_fd,
                events: sock_events,
                revents: 0,
            },
            libc::pollfd {
                fd: watch_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: bus_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: self.stop_rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 4-element pollfd array on owned open fds (or -1 when masked).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                return PollWake::Continue;
            }
            return PollWake::Stop;
        }
        if fds[3].revents != 0 {
            return PollWake::Stop;
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
            return PollWake::Stop;
        }
        if (fds[0].revents & libc::POLLHUP) != 0 {
            if is_peer_write_closed(&self.svc_end) {
                return PollWake::Stop;
            }
            self.peer_read_eof = true;
        }
        if !self.peer_read_eof && (fds[0].revents & libc::POLLIN) != 0 {
            let mut byte = [0u8; 1];
            // SAFETY: non-blocking 1-byte probe on owned socket fd. After the 1-line
            // start frame, any further client bytes are a protocol error (L3).
            let n = unsafe {
                libc::recv(
                    self.svc_end.as_raw_fd(),
                    byte.as_mut_ptr().cast(),
                    byte.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                return PollWake::ProtocolError;
            } else if n == 0 {
                if is_peer_write_closed(&self.svc_end) {
                    return PollWake::Stop;
                }
                self.peer_read_eof = true;
            } else {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::Interrupted {
                    return PollWake::Stop;
                }
            }
        }
        PollWake::Events {
            fs_ready: fds[1].revents != 0,
            bus_ready: fds[2].revents != 0,
        }
    }

    pub(super) fn poll_live(
        &mut self,
        backpressured: bool,
        fs_fd: RawFd,
        bus_wake_rd: RawFd,
    ) -> PollWake {
        let out_empty = self.out.is_empty();
        self.poll_or_wake(out_empty, backpressured, fs_fd, bus_wake_rd)
    }
}
