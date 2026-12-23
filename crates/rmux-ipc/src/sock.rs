//! SIGPIPE-safe Unix socket I/O, half-close detection, `EINTR`-safe exact reads,
//! and single-deadline line + `SCM_RIGHTS` FD readers.

use std::io::{self, ErrorKind, Read};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::time::Instant;

use crate::fd_pass::{MAX_PASS_FDS, recv_with_fds_fd};

/// Configures a Unix socket descriptor to never deliver `SIGPIPE` on writes
/// (`SO_NOSIGPIPE` on macOS; Linux passes `MSG_NOSIGNAL` per syscall).
pub fn configure_nosigpipe_fd(fd: RawFd) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        let on: libc::c_int = 1;
        // SAFETY: `fd` is an open socket descriptor and `&on` is a valid `c_int`.
        let rc = unsafe {
            libc::setsockopt(
                fd,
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
    #[cfg(not(target_os = "macos"))]
    let _ = fd;
    Ok(())
}

/// Like [`configure_nosigpipe_fd`], returning `Ok(false)` on macOS when the peer
/// already closed before `setsockopt(SO_NOSIGPIPE)` ran (`EINVAL`/`ENOTCONN`/
/// `ECONNRESET`/`EPIPE`), allowing callers to still drain buffered unread bytes.
pub fn configure_nosigpipe_if_connected_fd(fd: RawFd) -> io::Result<bool> {
    #[cfg(target_os = "macos")]
    {
        if let Err(err) = configure_nosigpipe_fd(fd) {
            if matches!(
                err.raw_os_error(),
                Some(libc::EINVAL | libc::ENOTCONN | libc::ECONNRESET | libc::EPIPE)
            ) {
                return Ok(false);
            }
            return Err(err);
        }
    }
    #[cfg(not(target_os = "macos"))]
    let _ = fd;
    Ok(true)
}

/// Sends `buf` on raw Unix socket descriptor `fd` without `SIGPIPE`.
///
/// Callers on macOS must have called [`configure_nosigpipe_fd`] on `fd` first.
pub fn send_nosigpipe_fd(fd: RawFd, buf: &[u8], nonblock: bool) -> io::Result<usize> {
    #[allow(unused_mut)]
    let mut flags: libc::c_int = if nonblock { libc::MSG_DONTWAIT } else { 0 };
    #[cfg(target_os = "linux")]
    {
        flags |= libc::MSG_NOSIGNAL;
    }
    // SAFETY: `fd` is an open socket descriptor and `buf` is a valid readable slice.
    let n = unsafe { libc::send(fd, buf.as_ptr().cast(), buf.len(), flags) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// Portable non-blocking check whether the peer of connected Unix socket `fd`
/// has closed its **read** side (distinguishing a half-close `shutdown(SHUT_WR)`
/// from a full peer `close()`).
pub fn is_peer_write_closed_fd(fd: RawFd) -> bool {
    if let Err(e) = send_nosigpipe_fd(fd, &[], true)
        && matches!(e.raw_os_error(), Some(libc::EPIPE | libc::ECONNRESET))
    {
        return true;
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::FromRawFd;

        // SAFETY: scratch kqueue fd for a 0-timeout `EVFILT_WRITE` `EV_EOF` probe.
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
        let rc = unsafe { libc::kevent(probe_kq.as_raw_fd(), &add, 1, &raw mut out, 1, &zero) };
        rc > 0 && (out.flags & libc::EV_EOF) != 0
    }
    #[cfg(not(target_os = "macos"))]
    {
        false
    }
}

/// Reads exactly `buf.len()` bytes from `reader`, retrying `EINTR` cleanly.
pub fn read_exact_eintr<R: Read>(reader: &mut R, mut buf: &mut [u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match reader.read(buf) {
            Ok(0) => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "peer closed before completing read",
                ));
            }
            Ok(n) => buf = &mut buf[n..],
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Polls `fd` for `events` until `deadline` (or indefinitely if `deadline` is
/// `None`), optionally waking early if `stop_fd` becomes readable. Returns
/// `Ok(true)` when `fd` is ready and `Ok(false)` when `stop_fd` fired.
fn poll_until_or_stop(
    fd: RawFd,
    events: libc::c_short,
    deadline: Option<Instant>,
    stop_fd: Option<RawFd>,
) -> io::Result<bool> {
    loop {
        let timeout_ms: libc::c_int = match deadline {
            None => -1,
            Some(dl) => {
                let Some(rem) = dl.checked_duration_since(Instant::now()) else {
                    return Err(io::Error::new(ErrorKind::TimedOut, "socket I/O timed out"));
                };
                if rem.is_zero() {
                    return Err(io::Error::new(ErrorKind::TimedOut, "socket I/O timed out"));
                }
                let ms = rem.as_millis();
                if ms == 0 {
                    1
                } else if ms > libc::c_int::MAX as u128 {
                    libc::c_int::MAX
                } else {
                    ms as libc::c_int
                }
            }
        };
        let mut pfds = [
            libc::pollfd {
                fd,
                events,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_fd.unwrap_or(-1),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let nfds: libc::nfds_t = if stop_fd.is_some() { 2 } else { 1 };
        // SAFETY: `pfds[..nfds]` references open descriptors for this call.
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), nfds, timeout_ms) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            return Err(io::Error::new(ErrorKind::TimedOut, "socket I/O timed out"));
        }
        if stop_fd.is_some() && pfds[1].revents != 0 {
            return Ok(false);
        }
        if (pfds[0].revents & libc::POLLNVAL) != 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid socket descriptor in poll",
            ));
        }
        return Ok(true);
    }
}

fn poll_until(fd: RawFd, events: libc::c_short, deadline: Option<Instant>) -> io::Result<()> {
    let _ = poll_until_or_stop(fd, events, deadline, None)?;
    Ok(())
}

/// Writes all bytes of `buf` to `stream` under a single wall-clock `deadline`,
/// without mutating `stream`'s blocking mode or socket timeouts and without
/// delivering `SIGPIPE`.
pub fn write_all_deadline(stream: &UnixStream, buf: &[u8], deadline: Instant) -> io::Result<()> {
    let fd = stream.as_raw_fd();
    configure_nosigpipe_fd(fd)?;
    let mut off = 0usize;
    while off < buf.len() {
        match send_nosigpipe_fd(fd, &buf[off..], true) {
            Ok(0) => {
                return Err(io::Error::new(
                    ErrorKind::WriteZero,
                    "peer closed while writing",
                ));
            }
            Ok(n) => off += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                poll_until(fd, libc::POLLOUT, Some(deadline))?;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Reads a single `\n`-terminated line of at most `max_len` bytes (including
/// trailing `\n`) from `stream` under a single wall-clock `deadline`, without
/// consuming a single byte past `\n` and without mutating `stream`'s timeouts
/// or blocking mode.
///
/// Strips the terminating `\n` and an optional preceding `\r`. Returns
/// [`ErrorKind::InvalidData`] if the line exceeds `max_len` bytes,
/// [`ErrorKind::UnexpectedEof`] on clean EOF before `\n`, and
/// [`ErrorKind::TimedOut`] when `deadline` elapses.
pub fn read_line_exact_deadline(
    stream: &UnixStream,
    max_len: usize,
    deadline: Instant,
) -> io::Result<Vec<u8>> {
    match read_line_exact_deadline_or_stop(stream, max_len, deadline, None)? {
        Some(line) => Ok(line),
        None => unreachable!("stop_fd is None"),
    }
}

/// Like [`read_line_exact_deadline`], waking immediately and returning
/// `Ok(None)` if `stop_fd` becomes readable while waiting for bytes.
pub fn read_line_exact_deadline_or_stop(
    stream: &UnixStream,
    max_len: usize,
    deadline: Instant,
    stop_fd: Option<RawFd>,
) -> io::Result<Option<Vec<u8>>> {
    if max_len == 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "max_len must be > 0",
        ));
    }
    let fd = stream.as_raw_fd();
    let mut line = Vec::with_capacity(max_len.min(256));
    let mut byte = [0u8; 1];
    loop {
        // SAFETY: non-blocking 1-byte `recv` on an open socket descriptor leaves
        // `stream`'s blocking mode and socket timeouts untouched and never reads
        // past `\n` into upgraded stream bytes.
        let n = unsafe { libc::recv(fd, byte.as_mut_ptr().cast(), 1, libc::MSG_DONTWAIT) };
        if n == 1 {
            if byte[0] == b'\n' {
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                return Ok(Some(line));
            }
            if line.len() + 1 >= max_len {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("socket reply line exceeded {max_len} bytes"),
                ));
            }
            line.push(byte[0]);
        } else if n == 0 {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "peer closed before completing line",
            ));
        } else {
            let err = io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            if err.kind() == ErrorKind::WouldBlock {
                if !poll_until_or_stop(fd, libc::POLLIN, Some(deadline), stop_fd)? {
                    return Ok(None);
                }
                continue;
            }
            return Err(err);
        }
    }
}

/// Reads a single `\n`-terminated line of at most `max_len` bytes (including
/// trailing `\n`) together with up to `max_fds` `SCM_RIGHTS` file descriptors
/// from `stream`, accumulating across arbitrary `SOCK_STREAM` chunk boundaries
/// until `\n` arrives without consuming a single byte (or FD) of any following
/// pipelined message.
///
/// If `deadline` is `Some(t)`, enforces one total wall-clock deadline across
/// all reads; if `None`, blocks until the full line arrives or the peer closes.
/// Never mutates `stream`'s timeouts or blocking mode.
pub fn read_line_with_fds_deadline(
    stream: &UnixStream,
    max_len: usize,
    max_fds: usize,
    deadline: Option<Instant>,
) -> io::Result<(Vec<u8>, Vec<OwnedFd>)> {
    if max_len == 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "max_len must be > 0",
        ));
    }
    if max_fds > MAX_PASS_FDS {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("max_fds {max_fds} exceeds MAX_PASS_FDS ({MAX_PASS_FDS})"),
        ));
    }
    let fd = stream.as_raw_fd();
    let mut line = Vec::with_capacity(max_len.min(256));
    let mut fds: Vec<OwnedFd> = Vec::new();
    let mut byte = [0u8; 1];

    loop {
        let rem_fds = max_fds.saturating_sub(fds.len());
        match recv_with_fds_fd(fd, &mut byte, rem_fds, true) {
            Ok((0, _)) => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "peer closed before completing SCM_RIGHTS line",
                ));
            }
            Ok((_, got_fds)) => {
                fds.extend(got_fds);
                if byte[0] == b'\n' {
                    if line.last() == Some(&b'\r') {
                        line.pop();
                    }
                    return Ok((line, fds));
                }
                if line.len() + 1 >= max_len {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("SCM_RIGHTS reply line exceeded {max_len} bytes"),
                    ));
                }
                line.push(byte[0]);
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                poll_until(fd, libc::POLLIN, deadline)?;
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::os::fd::AsFd as _;
    use std::thread;
    use std::time::Duration;

    use super::*;
    use crate::fd_pass::send_with_fds;

    #[test]
    fn read_line_exact_deadline_preserves_pipelined_bytes_and_enforces_bounds() {
        let (mut tx, mut rx) = UnixStream::pair().expect("pair");
        tx.write_all(b"{\"ok\":true}\r\nRAW_PAYLOAD")
            .expect("write");

        let dl = Instant::now() + Duration::from_secs(2);
        let line = read_line_exact_deadline(&rx, 64, dl).expect("read line");
        assert_eq!(line, br#"{"ok":true}"#);

        // Next byte must be 'R' of RAW_PAYLOAD (zero over-read).
        let mut tail = [0u8; 11];
        read_exact_eintr(&mut rx, &mut tail).expect("read tail");
        assert_eq!(&tail, b"RAW_PAYLOAD");

        // Enforce max_len strictly (line + '\n' > max_len fails).
        tx.write_all(b"123456\n").expect("write over");
        let err = read_line_exact_deadline(&rx, 6, Instant::now() + Duration::from_secs(1))
            .expect_err("must reject line > max_len");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }

    #[test]
    fn read_line_exact_deadline_times_out_on_stall_without_mutating_timeouts() {
        let (_tx, rx) = UnixStream::pair().expect("pair");
        assert!(rx.read_timeout().unwrap().is_none());
        let dl = Instant::now() + Duration::from_millis(25);
        let err = read_line_exact_deadline(&rx, 64, dl).expect_err("must time out");
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert!(
            rx.read_timeout().unwrap().is_none(),
            "must not leave stale socket timeout"
        );
    }

    #[test]
    fn read_line_with_fds_deadline_handles_split_chunks_and_pipelined_deliveries() {
        let (server, client) = UnixStream::pair().expect("pair");
        let (mut p1_a, p1_b) = UnixStream::pair().expect("fd1");
        let (mut p2_a, p2_b) = UnixStream::pair().expect("fd2");
        let (mut p3_a, p3_b) = UnixStream::pair().expect("fd3");

        // Delivery 1 split across 3 separate send calls (FDs on chunk 1, '\n' on chunk 3),
        // immediately followed by pipelined Delivery 2 with its own FD.
        // Return the sender's copies `(p1_b, p2_b, p3_b)` so they stay open until
        // after the reader receives them (closing in-flight SCM_RIGHTS FDs early
        // can trigger XNU's `unp_gc` on macOS).
        let writer = thread::spawn(move || {
            send_with_fds(&server, b"{\"seq\":1,", &[p1_b.as_fd(), p2_b.as_fd()]).expect("c1");
            send_with_fds(&server, b"\"ok\":true}", &[]).expect("c2");
            send_with_fds(&server, b"\n", &[]).expect("c3");
            send_with_fds(&server, b"{\"seq\":2,\"ok\":true}\n", &[p3_b.as_fd()]).expect("d2");
            (p1_b, p2_b, p3_b)
        });

        let dl = Some(Instant::now() + Duration::from_secs(2));
        let (line1, mut fds1) =
            read_line_with_fds_deadline(&client, 4096, 2, dl).expect("delivery 1");
        assert_eq!(line1, br#"{"seq":1,"ok":true}"#);
        assert_eq!(fds1.len(), 2);

        let (line2, mut fds2) =
            read_line_with_fds_deadline(&client, 4096, 2, dl).expect("delivery 2");
        assert_eq!(line2, br#"{"seq":2,"ok":true}"#);
        assert_eq!(fds2.len(), 1);

        let _sender_copies = writer.join().expect("writer join");

        // Verify all 3 received FDs map cleanly to their intended peer streams.
        let mut s2 = UnixStream::from(fds1.pop().unwrap());
        let mut s1 = UnixStream::from(fds1.pop().unwrap());
        let mut s3 = UnixStream::from(fds2.pop().unwrap());

        p1_a.write_all(b"ONE").unwrap();
        p2_a.write_all(b"TWO").unwrap();
        p3_a.write_all(b"THREE").unwrap();

        let mut b1 = [0u8; 3];
        let mut b2 = [0u8; 3];
        let mut b3 = [0u8; 5];
        read_exact_eintr(&mut s1, &mut b1).unwrap();
        read_exact_eintr(&mut s2, &mut b2).unwrap();
        read_exact_eintr(&mut s3, &mut b3).unwrap();
        assert_eq!(&b1, b"ONE");
        assert_eq!(&b2, b"TWO");
        assert_eq!(&b3, b"THREE");
    }

    #[test]
    fn is_peer_write_closed_distinguishes_half_close_from_full_close() {
        let (a, b) = UnixStream::pair().expect("pair");
        assert!(!is_peer_write_closed_fd(a.as_raw_fd()));
        b.shutdown(std::net::Shutdown::Write).expect("shut wr");
        assert!(
            !is_peer_write_closed_fd(a.as_raw_fd()),
            "SHUT_WR leaves peer read side open"
        );
        drop(b);
        assert!(
            is_peer_write_closed_fd(a.as_raw_fd()),
            "full drop closes peer read side"
        );
    }
}
