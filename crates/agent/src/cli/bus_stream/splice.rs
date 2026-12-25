//! Non-blocking `poll(2)` I/O loops for `watch_links` NDJSON streaming and
//! local in-process stream splicing.

use std::collections::VecDeque;
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use agent_bus::{LinkTracker, LinkTryRecv};

use super::super::bus_sock::{configure_nosigpipe, is_peer_write_closed, send_nosigpipe};
use super::MAX_WATCH_OUT_BYTES;
#[cfg(test)]
use super::server::LocalStreamTestHooks;

/// Bounded-tracking chunk queue drained onto a non-blocking [`UnixStream`] via
/// `send_nosigpipe`.
#[derive(Default)]
struct OutByteQueue {
    chunks: VecDeque<(Vec<u8>, usize)>,
    bytes: usize,
}

impl OutByteQueue {
    fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    fn bytes(&self) -> usize {
        self.bytes
    }

    fn push(&mut self, chunk: Vec<u8>) {
        if !chunk.is_empty() {
            self.bytes += chunk.len();
            self.chunks.push_back((chunk, 0));
        }
    }

    fn try_push_bounded(&mut self, chunk: Vec<u8>, max_bytes: usize) -> bool {
        if self.bytes.saturating_add(chunk.len()) > max_bytes {
            return false;
        }
        self.push(chunk);
        true
    }

    fn clear(&mut self) {
        self.chunks.clear();
        self.bytes = 0;
    }

    fn drain_to(&mut self, dst: &UnixStream) -> Result<(), ()> {
        while let Some((chunk, off)) = self.chunks.front_mut() {
            match send_nosigpipe(dst, &chunk[*off..]) {
                Ok(0) => return Err(()),
                Ok(n) => {
                    *off += n;
                    self.bytes = self.bytes.saturating_sub(n);
                    if *off >= chunk.len() {
                        self.chunks.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(_) => return Err(()),
            }
        }
        Ok(())
    }
}

/// Streams NDJSON `watch_links` events over `sock`, waking event-driven on the
/// subscription wake pipe, socket readability/writability, or `stop_rd`.
pub(super) fn serve_watch_links(
    sock: UnixStream,
    tracker: &Arc<LinkTracker>,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    let sub = tracker.subscribe_links();
    let Some(sub_wake_fd) = sub.wake_fd() else {
        return;
    };
    let mut out = OutByteQueue::default();
    let mut read_eof = false;

    loop {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        sub.drain_wake();
        let mut sub_closed = false;
        loop {
            match sub.try_recv_checked() {
                LinkTryRecv::Event(ev) => {
                    if let Ok(mut line) = serde_json::to_vec(&ev) {
                        line.push(b'\n');
                        if !out.try_push_bounded(line, MAX_WATCH_OUT_BYTES) {
                            // Stalled watcher: disconnect cleanly.
                            return;
                        }
                    }
                }
                LinkTryRecv::Empty => break,
                LinkTryRecv::Closed => {
                    sub_closed = true;
                    break;
                }
            }
        }

        if out.drain_to(&sock).is_err() {
            return;
        }

        if sub_closed && out.is_empty() {
            return;
        }
        // Re-check pending wake before parking so no event can be missed (M1).
        if sub.is_wake_pending() {
            continue;
        }

        let mut sock_events: libc::c_short = 0;
        if !read_eof {
            sock_events |= libc::POLLIN;
        }
        if !out.is_empty() {
            sock_events |= libc::POLLOUT;
        }
        // On macOS, XNU keeps POLLHUP asserted after peer `shutdown(SHUT_WR)`
        // even when `events == 0`, so disable `fds[0]` while idle after
        // `read_eof` (the next write catches full close via EPIPE). On Linux,
        // POLLHUP fires only on full close, so keeping `fds[0]` with `events == 0`
        // detects idle full close immediately without spinning.
        #[cfg(target_os = "macos")]
        let sock_fd = if read_eof && out.is_empty() {
            -1
        } else {
            sock.as_raw_fd()
        };
        #[cfg(not(target_os = "macos"))]
        let sock_fd = sock.as_raw_fd();

        let mut fds = [
            libc::pollfd {
                fd: sock_fd,
                events: sock_events,
                revents: 0,
            },
            libc::pollfd {
                fd: sub_wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 3-element pollfd array on owned open fds (or -1 on macOS idle read_eof).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if fds[2].revents != 0 {
            return;
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
            return;
        }
        if (fds[0].revents & libc::POLLHUP) != 0 {
            if is_peer_write_closed(&sock) {
                return;
            }
            // Peer only half-closed its write side (`shutdown(SHUT_WR)`): stop
            // polling `POLLIN` and keep streaming until a write error or full close.
            read_eof = true;
        }
        if !read_eof && (fds[0].revents & libc::POLLIN) != 0 {
            // Drain any client bytes or detect client EOF.
            let mut scratch = [0u8; 64];
            // SAFETY: non-blocking recv on owned socket fd.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    scratch.as_mut_ptr().cast(),
                    scratch.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n == 0 {
                if is_peer_write_closed(&sock) {
                    return;
                }
                read_eof = true;
            } else if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::Interrupted {
                    return;
                }
            }
        }
    }
}

/// Bidirectional non-blocking `poll(2)` splice between a local `stream.sock`
/// client and an in-process resolved service socket (`UnixStream::pair()`),
/// preserving half-close (`SHUT_WR`), pipelined `initial_c2s` bytes, bounded
/// 64 KiB directional buffers, and immediate wakeup on `stop_rd`.
pub(super) fn splice_local_stream(
    client: UnixStream,
    svc: UnixStream,
    initial_c2s: Vec<u8>,
    stop_rd: RawFd,
    stop: &AtomicBool,
    #[cfg(test)] hooks: &LocalStreamTestHooks,
) -> &'static str {
    const BUF_CAP: usize = 64 * 1024;
    if configure_nosigpipe(&svc).is_err() {
        return "io";
    }
    #[cfg(test)]
    if let Some(sz) = hooks.client_sndbuf {
        // SAFETY: valid owned UnixStream fd and c_int buffer size option.
        unsafe {
            libc::setsockopt(
                client.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&raw const sz).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    #[cfg(test)]
    if let Some(sz) = hooks.svc_rcvbuf {
        // SAFETY: valid owned UnixStream fd and c_int buffer size option.
        unsafe {
            libc::setsockopt(
                svc.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&raw const sz).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    let mut c2s = OutByteQueue::default();
    c2s.push(initial_c2s);
    let mut s2c = OutByteQueue::default();
    let mut client_rd_eof = false;
    let mut svc_rd_eof = false;
    let mut svc_wr_shut = false;
    #[cfg(test)]
    let mut s2c_full_notified = false;
    let mut tmp = [0u8; 16 * 1024];

    loop {
        if stop.load(Ordering::SeqCst) {
            return "shutdown";
        }
        if c2s.drain_to(&svc).is_err() {
            c2s.clear();
            svc_wr_shut = true;
        }
        if client_rd_eof && c2s.is_empty() && !svc_wr_shut {
            let _ = svc.shutdown(std::net::Shutdown::Write);
            svc_wr_shut = true;
        }
        if s2c.drain_to(&client).is_err() {
            return "peer_closed";
        }
        if svc_rd_eof && s2c.is_empty() {
            let _ = client.shutdown(std::net::Shutdown::Write);
            return "eof";
        }

        let mut c_events: libc::c_short = 0;
        if !client_rd_eof && c2s.bytes() < BUF_CAP && !svc_wr_shut {
            c_events |= libc::POLLIN;
        }
        if !s2c.is_empty() {
            c_events |= libc::POLLOUT;
        }
        let mut s_events: libc::c_short = 0;
        if !svc_rd_eof && s2c.bytes() < BUF_CAP {
            s_events |= libc::POLLIN;
        }
        if !c2s.is_empty() && !svc_wr_shut {
            s_events |= libc::POLLOUT;
        }

        #[cfg(target_os = "macos")]
        let c_fd = if client_rd_eof && s2c.is_empty() {
            -1
        } else {
            client.as_raw_fd()
        };
        #[cfg(not(target_os = "macos"))]
        let c_fd = client.as_raw_fd();

        // Mask `svc` whenever we have nothing to read or write on it (including
        // while `s2c.bytes() >= BUF_CAP`): otherwise a closed tailer reports
        // POLLHUP on every `poll(2)` call and busy-spins while the client is behind.
        let s_fd = if s_events == 0 { -1 } else { svc.as_raw_fd() };

        let mut fds = [
            libc::pollfd {
                fd: c_fd,
                events: c_events,
                revents: 0,
            },
            libc::pollfd {
                fd: s_fd,
                events: s_events,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        #[cfg(test)]
        if s2c.bytes() >= BUF_CAP && !s2c_full_notified {
            s2c_full_notified = true;
            if let Some(ref cb) = hooks.on_s2c_full {
                cb();
            }
        }
        #[cfg(test)]
        if let Some(ref counter) = hooks.splice_polls {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        // SAFETY: valid 3-element pollfd array on owned open fds (or -1).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return "io";
        }
        if fds[2].revents != 0 {
            return "shutdown";
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
            return "peer_closed";
        }
        if (fds[0].revents & libc::POLLHUP) != 0 {
            if is_peer_write_closed(&client) {
                return "peer_closed";
            }
            client_rd_eof = true;
        }
        if !client_rd_eof && (fds[0].revents & libc::POLLIN) != 0 {
            // SAFETY: non-blocking recv into stack buffer from owned client fd.
            let n = unsafe {
                libc::recv(
                    client.as_raw_fd(),
                    tmp.as_mut_ptr().cast(),
                    tmp.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                let n = n as usize;
                c2s.push(tmp[..n].to_vec());
            } else if n == 0 {
                if is_peer_write_closed(&client) {
                    return "peer_closed";
                }
                client_rd_eof = true;
            } else {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::Interrupted {
                    return "peer_closed";
                }
            }
        }
        if !svc_rd_eof && (fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
            loop {
                if s2c.bytes() >= BUF_CAP {
                    break;
                }
                // SAFETY: non-blocking recv into stack buffer from owned service fd.
                let n = unsafe {
                    libc::recv(
                        svc.as_raw_fd(),
                        tmp.as_mut_ptr().cast(),
                        tmp.len(),
                        libc::MSG_DONTWAIT,
                    )
                };
                if n > 0 {
                    let n = n as usize;
                    s2c.push(tmp[..n].to_vec());
                } else if n == 0 {
                    svc_rd_eof = true;
                    break;
                } else {
                    let e = io::Error::last_os_error();
                    if e.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    if e.kind() == io::ErrorKind::WouldBlock {
                        break;
                    }
                    svc_rd_eof = true;
                    break;
                }
            }
        }
    }
}
