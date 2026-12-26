//! Cross-platform Unix `SCM_RIGHTS` file-descriptor passing over `UnixStream`.
//!
//! Pure `libc`, works on both Linux (glibc and musl) and macOS:
//! - Uses `std::mem::zeroed::<libc::msghdr>()` so platform-private padding fields
//!   are always valid across glibc, musl, and Darwin.
//! - Uses a stack-allocated `usize`-aligned control-message buffer (zero heap
//!   allocation per call).
//! - Uses `MSG_NOSIGNAL` on Linux and `SO_NOSIGPIPE` on macOS, and maps macOS
//!   XNU transient `EMSGSIZE` on `sendmsg` with `SCM_RIGHTS` under backpressure
//!   to [`io::ErrorKind::WouldBlock`] (or polls `POLLOUT` on blocking streams).
//! - Uses `MSG_CMSG_CLOEXEC` on Linux and immediately applies
//!   `fcntl(fd, F_SETFD, FD_CLOEXEC)` on non-Linux Unix (macOS) so received FDs
//!   never leak across `exec`.
//! - Wraps every received FD in [`OwnedFd`] before checking `MSG_CTRUNC` so
//!   error paths never leak file descriptors.

use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;

use crate::sock::configure_nosigpipe_fd;

/// Maximum file descriptors transferred in a single `sendmsg`/`recvmsg` call.
pub const MAX_PASS_FDS: usize = 16;

/// Stack-allocated `usize`-aligned cmsg scratch space (`256` bytes on 64-bit,
/// `128` bytes on 32-bit; `CMSG_SPACE(16 * 4)` is at most 80 bytes on Linux and
/// macOS).
const CMSG_BUF_WORDS: usize = 32;

/// Maps macOS XNU's transient `EMSGSIZE` when sending `SCM_RIGHTS` into a full
/// `SOCK_STREAM` buffer to `WouldBlock`. Guarded on `has_fds` so genuine
/// payload-size `EMSGSIZE` errors without ancillary FDs are never masked.
#[cfg(any(target_os = "macos", test))]
#[inline]
fn normalize_scm_rights_send_err(err: io::Error, has_fds: bool) -> io::Error {
    if has_fds && err.raw_os_error() == Some(libc::EMSGSIZE) {
        io::Error::new(io::ErrorKind::WouldBlock, err)
    } else {
        err
    }
}

/// Single `sendmsg(2)` call transferring `payload` together with `fds` (`0..=16`)
/// over raw Unix socket descriptor `fd`.
///
/// Does **not** loop on `EINTR` or `WouldBlock`, making it directly usable from
/// async `try_io` bridges as well as blocking wrappers.
///
/// On macOS, XNU returns `EMSGSIZE` when sending ancillary `SCM_RIGHTS` rights
/// into a momentarily full `SOCK_STREAM` buffer; this function normalizes that
/// error to [`io::ErrorKind::WouldBlock`] so callers retry cleanly on `POLLOUT`.
pub fn send_with_fds_fd(
    fd: RawFd,
    payload: &[u8],
    fds: &[RawFd],
    nonblock: bool,
) -> io::Result<usize> {
    if fds.len() > MAX_PASS_FDS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "cannot pass {} fds in one SCM_RIGHTS message (max {MAX_PASS_FDS})",
                fds.len()
            ),
        ));
    }
    if payload.is_empty() && !fds.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCM_RIGHTS requires at least 1 payload byte",
        ));
    }
    if payload.is_empty() {
        return Ok(0);
    }

    let mut iov = libc::iovec {
        iov_base: payload.as_ptr().cast_mut().cast(),
        iov_len: payload.len(),
    };

    let fds_bytes = std::mem::size_of_val(fds) as u32;
    let cmsg_space = if fds.is_empty() {
        0usize
    } else {
        // SAFETY: `CMSG_SPACE` is a pure size calculation on `u32` byte lengths.
        unsafe { libc::CMSG_SPACE(fds_bytes) as usize }
    };
    let mut cmsg_buf = [0usize; CMSG_BUF_WORDS];
    assert!(
        cmsg_space <= std::mem::size_of_val(&cmsg_buf),
        "CMSG_SPACE({fds_bytes})={cmsg_space} exceeds stack cmsg buffer"
    );

    // SAFETY: zero-initializing `msghdr` handles platform-private padding fields on musl/macOS.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1 as _;

    if !fds.is_empty() {
        msg.msg_control = cmsg_buf.as_mut_ptr().cast();
        msg.msg_controllen = cmsg_space as _;
        // SAFETY: `msg.msg_control` is `usize`-aligned and sized to `CMSG_SPACE(fds_bytes)`.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            if cmsg.is_null() {
                return Err(io::Error::other("CMSG_FIRSTHDR returned null"));
            }
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(fds_bytes) as _;
            std::ptr::copy_nonoverlapping(
                fds.as_ptr().cast::<u8>(),
                libc::CMSG_DATA(cmsg),
                fds_bytes as usize,
            );
        }
    }

    #[allow(unused_mut)]
    let mut flags: libc::c_int = if nonblock { libc::MSG_DONTWAIT } else { 0 };
    #[cfg(target_os = "linux")]
    {
        flags |= libc::MSG_NOSIGNAL;
    }

    // SAFETY: `fd` is an open socket descriptor and `msg`, `iov`, `payload`, and `cmsg_buf`
    // remain live for the duration of `sendmsg`.
    let rc = unsafe { libc::sendmsg(fd, &msg, flags) };
    if rc < 0 {
        let err = io::Error::last_os_error();
        #[cfg(target_os = "macos")]
        return Err(normalize_scm_rights_send_err(err, !fds.is_empty()));
        #[cfg(not(target_os = "macos"))]
        return Err(err);
    }
    Ok(rc as usize)
}

/// Single `recvmsg(2)` call receiving payload bytes and up to `max_fds` file
/// descriptors from raw Unix socket descriptor `fd`.
///
/// Every received FD has `FD_CLOEXEC` set and is wrapped in [`OwnedFd`] before
/// checking `MSG_CTRUNC` or `max_fds` so error paths never leak descriptors.
///
/// Always provides the full `MAX_PASS_FDS` stack control buffer (pre-filled
/// with `-1` sentinel slots) and clamps every `cmsg` length to
/// `msg.msg_controllen`, preventing macOS XNU `MSG_CTRUNC` from reading
/// uncopied buffer slots as fd 0 or leaking excess FDs.
pub fn recv_with_fds_fd(
    fd: RawFd,
    buf: &mut [u8],
    max_fds: usize,
    nonblock: bool,
) -> io::Result<(usize, Vec<OwnedFd>)> {
    if buf.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "recv_with_fds requires a non-empty payload buffer",
        ));
    }
    if max_fds > MAX_PASS_FDS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("max_fds {max_fds} exceeds MAX_PASS_FDS ({MAX_PASS_FDS})"),
        ));
    }

    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };

    // Always provide room for `MAX_PASS_FDS` on the stack (even when `max_fds`
    // is smaller or 0) so excess FDs from a skewed peer are received, owned,
    // and closed cleanly rather than triggering XNU's `MSG_CTRUNC` leak.
    // Pre-fill with `!0` (`-1` for every `RawFd` slot) as defense-in-depth so
    // no uncopied slot can ever look like fd 0.
    let fds_bytes = (MAX_PASS_FDS * std::mem::size_of::<RawFd>()) as u32;
    // SAFETY: pure size calculation.
    let cmsg_space = unsafe { libc::CMSG_SPACE(fds_bytes) as usize };
    let mut cmsg_buf = [!0usize; CMSG_BUF_WORDS];
    assert!(
        cmsg_space <= std::mem::size_of_val(&cmsg_buf),
        "CMSG_SPACE({fds_bytes})={cmsg_space} exceeds stack cmsg buffer"
    );

    // SAFETY: zero-initializing `msghdr` handles platform-private padding fields on musl/macOS.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1 as _;
    msg.msg_control = cmsg_buf.as_mut_ptr().cast();
    msg.msg_controllen = cmsg_space as _;

    #[allow(unused_mut)]
    let mut flags: libc::c_int = if nonblock { libc::MSG_DONTWAIT } else { 0 };
    #[cfg(target_os = "linux")]
    {
        flags |= libc::MSG_CMSG_CLOEXEC;
    }

    // SAFETY: `fd` is an open socket descriptor and `msg`, `iov`, `buf`, and `cmsg_buf`
    // remain live for the duration of `recvmsg`.
    let rc = unsafe { libc::recvmsg(fd, &raw mut msg, flags) };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    let n = rc as usize;

    // Own every received FD first so error returns (`MSG_CTRUNC` or `> max_fds`)
    // close every descriptor installed by the kernel without leaking.
    let mut owned_fds = Vec::new();
    let control_len = (msg.msg_controllen as usize).min(cmsg_space);
    if control_len > 0 {
        let control_start = cmsg_buf.as_ptr().cast::<u8>() as usize;
        let control_end = control_start + control_len;
        // SAFETY: `msg` was populated by `recvmsg` using our aligned `cmsg_buf`.
        let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&msg) };
        while !cmsg.is_null() {
            let cmsg_start = cmsg as usize;
            if cmsg_start < control_start || cmsg_start >= control_end {
                break;
            }
            // SAFETY: `cmsg` is a valid header within `control_start..control_end`.
            let (level, kind, total_len) = unsafe {
                (
                    (*cmsg).cmsg_level,
                    (*cmsg).cmsg_type,
                    (*cmsg).cmsg_len as usize,
                )
            };
            if level == libc::SOL_SOCKET && kind == libc::SCM_RIGHTS {
                // SAFETY: `CMSG_DATA(cmsg)` lies inside `cmsg_buf` at or after `cmsg`.
                let data_ptr = unsafe { libc::CMSG_DATA(cmsg) };
                let data_start = data_ptr as usize;
                // Clamp against `msg.msg_controllen` so XNU `MSG_CTRUNC` (which
                // preserves the pre-truncation `cmsg_len`) never reads past the
                // bytes actually copied out by the kernel.
                let clamped_end = cmsg_start.saturating_add(total_len).min(control_end);
                if clamped_end > data_start {
                    let fd_count = (clamped_end - data_start) / std::mem::size_of::<RawFd>();
                    for idx in 0..fd_count {
                        // SAFETY: `idx * size_of::<RawFd>()` stays within
                        // `data_start..clamped_end` <= `control_end`.
                        let raw_fd = unsafe {
                            std::ptr::read_unaligned(
                                data_ptr
                                    .add(idx * std::mem::size_of::<RawFd>())
                                    .cast::<RawFd>(),
                            )
                        };
                        if raw_fd >= 0 {
                            #[cfg(not(target_os = "linux"))]
                            {
                                // macOS lacks `MSG_CMSG_CLOEXEC`: enforce `FD_CLOEXEC` immediately.
                                // SAFETY: `raw_fd` was just installed in this process by `recvmsg`.
                                let _ =
                                    unsafe { libc::fcntl(raw_fd, libc::F_SETFD, libc::FD_CLOEXEC) };
                            }
                            // SAFETY: `raw_fd` was installed in our process by the kernel.
                            owned_fds.push(unsafe { OwnedFd::from_raw_fd(raw_fd) });
                        }
                    }
                }
            }
            // SAFETY: advancing to the next control header within `msg`.
            cmsg = unsafe { libc::CMSG_NXTHDR(&msg, cmsg) };
        }
    }

    if (msg.msg_flags & libc::MSG_CTRUNC) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SCM_RIGHTS control data truncated (MSG_CTRUNC)",
        ));
    }
    if owned_fds.len() > max_fds {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "received {} SCM_RIGHTS fds, exceeding max_fds ({max_fds})",
                owned_fds.len()
            ),
        ));
    }
    Ok((n, owned_fds))
}

/// Send `payload` together with `fds` over `stream` in a single `sendmsg(2)` call using
/// `SCM_RIGHTS`.
///
/// Ensures `SO_NOSIGPIPE` on macOS and retries `EINTR` (plus `POLLOUT` wait on
/// macOS transient `EMSGSIZE` when `stream` is in blocking mode).
pub fn send_with_fds(
    stream: &UnixStream,
    payload: &[u8],
    fds: &[BorrowedFd<'_>],
) -> io::Result<usize> {
    if fds.len() > MAX_PASS_FDS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "cannot pass {} fds in one SCM_RIGHTS message (max {MAX_PASS_FDS})",
                fds.len()
            ),
        ));
    }
    configure_nosigpipe_fd(stream.as_raw_fd())?;

    let mut raw_fds = [0 as RawFd; MAX_PASS_FDS];
    for (slot, fd) in raw_fds.iter_mut().zip(fds.iter()) {
        *slot = fd.as_raw_fd();
    }
    let raw_slice = &raw_fds[..fds.len()];
    send_with_fds_blocking_loop(stream.as_raw_fd(), || {
        send_with_fds_fd(stream.as_raw_fd(), payload, raw_slice, false)
    })
}

fn send_with_fds_blocking_loop(
    #[cfg_attr(not(any(target_os = "macos", test)), allow(unused_variables))] fd: RawFd,
    mut try_send: impl FnMut() -> io::Result<usize>,
) -> io::Result<usize> {
    loop {
        match try_send() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            #[cfg(any(target_os = "macos", test))]
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                // On a blocking socket on macOS, `WouldBlock` arises from XNU's
                // transient `EMSGSIZE` under backpressure; wait for `POLLOUT`
                // and retry with the same ancillary FDs attached. Gated off on
                // Linux so a caller's `SO_SNDTIMEO` is never swallowed.
                // SAFETY: querying `O_NONBLOCK` on an open socket descriptor.
                let fl = unsafe { libc::fcntl(fd, libc::F_GETFL) };
                if fl >= 0 && (fl & libc::O_NONBLOCK) == 0 {
                    let mut pfd = libc::pollfd {
                        fd,
                        events: libc::POLLOUT,
                        revents: 0,
                    };
                    // SAFETY: valid 1-element `pollfd` on an open descriptor.
                    let rc = unsafe { libc::poll(&raw mut pfd, 1, -1) };
                    if rc < 0 {
                        let pe = io::Error::last_os_error();
                        if pe.kind() == io::ErrorKind::Interrupted {
                            continue;
                        }
                        return Err(pe);
                    }
                    if (pfd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "socket peer closed during SCM_RIGHTS send",
                        ));
                    }
                    continue;
                }
                return Err(e);
            }
            other => return other,
        }
    }
}

/// Sends all bytes of `payload` along with `fds` (attached once on the first
/// `sendmsg` chunk), looping cleanly on partial writes.
pub fn send_all_with_fds(
    stream: &UnixStream,
    payload: &[u8],
    fds: &[BorrowedFd<'_>],
) -> io::Result<usize> {
    if payload.is_empty() && fds.is_empty() {
        return Ok(0);
    }
    let mut written = send_with_fds(stream, payload, fds)?;
    if written == 0 && !payload.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "send_all_with_fds wrote 0 bytes",
        ));
    }
    while written < payload.len() {
        let n = send_with_fds(stream, &payload[written..], &[])?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "send_all_with_fds wrote 0 trailing bytes",
            ));
        }
        written += n;
    }
    Ok(written)
}

/// Receive payload bytes and up to `max_fds` file descriptors from `stream` via `recvmsg(2)` and
/// `SCM_RIGHTS`, retrying `EINTR`.
pub fn recv_with_fds(
    stream: &UnixStream,
    buf: &mut [u8],
    max_fds: usize,
) -> io::Result<(usize, Vec<OwnedFd>)> {
    loop {
        match recv_with_fds_fd(stream.as_raw_fd(), buf, max_fds, false) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => return other,
        }
    }
}

/// Send a split `(ctrl_fd, data_fd)` `UnixStream` pair together with `reply` bytes (for
/// `<bus_dir>/data.sock` `paired_control = true` handoffs), looping on partial `sendmsg` writes
/// so all `reply` bytes are delivered without re-sending ancillary descriptors.
pub fn send_split_pair(
    stream: &UnixStream,
    reply: &[u8],
    ctrl: &UnixStream,
    data: &UnixStream,
) -> io::Result<usize> {
    send_all_with_fds(stream, reply, &[ctrl.as_fd(), data.as_fd()])
}

/// Receive a split `(ctrl_fd, data_fd)` `UnixStream` pair together with its reply bytes from
/// `<bus_dir>/data.sock` in one `recvmsg(2)` call.
///
/// For callers reading a newline-terminated JSON reply line that may arrive across
/// multiple `SOCK_STREAM` chunks, prefer [`crate::sock::read_line_with_fds_deadline`].
pub fn recv_split_pair(
    stream: &UnixStream,
    reply_buf: &mut [u8],
) -> io::Result<(usize, UnixStream, UnixStream)> {
    let (n, mut fds) = recv_with_fds(stream, reply_buf, 2)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "peer closed before delivering split (ctrl_fd, data_fd) pair",
        ));
    }
    if fds.len() != 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected exactly 2 fds (ctrl_fd, data_fd), received {}",
                fds.len()
            ),
        ));
    }
    let data_fd = fds.pop().expect("len checked == 2");
    let ctrl_fd = fds.pop().expect("len checked == 2");
    Ok((n, UnixStream::from(ctrl_fd), UnixStream::from(data_fd)))
}

/// Receive a single `SCM_RIGHTS` `UnixStream` together with reply/notice bytes
/// in one `recvmsg(2)` call.
pub fn recv_one_fd(stream: &UnixStream, buf: &mut [u8]) -> io::Result<(usize, UnixStream)> {
    let (n, mut fds) = recv_with_fds(stream, buf, 1)?;
    if n == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "peer closed before delivering SCM_RIGHTS fd",
        ));
    }
    if fds.len() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected exactly 1 fd, received {}", fds.len()),
        ));
    }
    let fd = fds.pop().expect("len checked == 1");
    Ok((n, UnixStream::from(fd)))
}

#[cfg(test)]
mod tests {
    use std::io::{Read as _, Write as _};

    use super::*;

    #[test]
    fn scm_rights_split_ctrl_and_data_fd_roundtrip() {
        let (server_sock, client_sock) = UnixStream::pair().expect("control pair");
        let (mut ctrl_peer, ctrl_send) = UnixStream::pair().expect("ctrl pair");
        let (mut data_peer, data_send) = UnixStream::pair().expect("data pair");

        let reply = br#"{"ok":true,"mode":"latest_wins","paired_control":true}"#;
        let sent = send_split_pair(&server_sock, reply, &ctrl_send, &data_send).expect("send pair");
        assert_eq!(sent, reply.len());
        drop(ctrl_send);
        drop(data_send);

        let mut buf = [0u8; 256];
        let (n, mut ctrl_recv, mut data_recv) =
            recv_split_pair(&client_sock, &mut buf).expect("recv pair");
        assert_eq!(&buf[..n], reply);

        for fd in [ctrl_recv.as_raw_fd(), data_recv.as_raw_fd()] {
            // SAFETY: querying flags on a valid owned socket descriptor.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            assert!(flags >= 0, "F_GETFD failed");
            assert_ne!(flags & libc::FD_CLOEXEC, 0, "received fd must be CLOEXEC");
        }

        ctrl_peer.write_all(b"CTRL_HELLO").expect("write ctrl");
        data_peer.write_all(b"DATA_FRAME").expect("write data");

        let mut cbuf = [0u8; 10];
        let mut dbuf = [0u8; 10];
        ctrl_recv.read_exact(&mut cbuf).expect("read ctrl");
        data_recv.read_exact(&mut dbuf).expect("read data");
        assert_eq!(&cbuf, b"CTRL_HELLO");
        assert_eq!(&dbuf, b"DATA_FRAME");
    }

    #[test]
    fn scm_rights_rejects_empty_payload_with_fds_and_excess_fds() {
        let (a, b) = UnixStream::pair().expect("pair");
        let (x, _y) = UnixStream::pair().expect("fd");
        let err = send_with_fds(&a, &[], &[x.as_fd()]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let too_many = vec![x.as_fd(); MAX_PASS_FDS + 1];
        let err = send_with_fds(&a, b"x", &too_many).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let mut buf = [0u8; 8];
        let err = recv_with_fds(&b, &mut buf, MAX_PASS_FDS + 1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let err = recv_with_fds(&b, &mut [], 1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn scm_rights_zero_fds_roundtrips_payload_cleanly() {
        let (a, b) = UnixStream::pair().expect("pair");
        let sent = send_with_fds(&a, b"plain-bytes", &[]).expect("send");
        assert_eq!(sent, 11);
        let mut buf = [0u8; 32];
        let (n, fds) = recv_with_fds(&b, &mut buf, 2).expect("recv");
        assert_eq!(&buf[..n], b"plain-bytes");
        assert!(fds.is_empty());
    }

    #[test]
    fn scm_rights_excess_fds_rejected_and_closed_without_touching_stdio() {
        use std::time::Duration;

        fn fd_stat_id(fd: RawFd) -> Option<(u64, u64)> {
            // SAFETY: zeroed `libc::stat` filled by `fstat` on `fd`.
            unsafe {
                let mut st: libc::stat = std::mem::zeroed();
                (libc::fstat(fd, &raw mut st) == 0).then_some((st.st_dev as u64, st.st_ino as u64))
            }
        }
        let stdio_before = [fd_stat_id(0), fd_stat_id(1), fd_stat_id(2)];

        // Cross-platform (Linux + macOS): sending more FDs than `max_fds`
        // (including `max_fds = 0` and `max_fds = 1` where x86_64 CMSG_SPACE
        // padding fits 2 FDs) must return `InvalidData`, close every excess FD,
        // and never touch stdio fds 0..=2.
        let (a, b) = UnixStream::pair().expect("pair");
        let (x1, y1) = UnixStream::pair().expect("fd1");
        let (x2, y2) = UnixStream::pair().expect("fd2");
        let (x3, y3) = UnixStream::pair().expect("fd3");
        // Set read timeouts BEFORE closing the peer ends (`x1..x3`): on macOS XNU,
        // `setsockopt(SO_RCVTIMEO)` returns `EINVAL` once the peer has closed.
        y1.set_read_timeout(Some(Duration::from_secs(2)))
            .expect("set_read_timeout y1");
        y2.set_read_timeout(Some(Duration::from_secs(2)))
            .expect("set_read_timeout y2");
        y3.set_read_timeout(Some(Duration::from_secs(2)))
            .expect("set_read_timeout y3");

        // Send 3 FDs into `max_fds = 1`.
        assert_eq!(
            send_with_fds(&a, b"ok", &[x1.as_fd(), x2.as_fd(), x3.as_fd()]).expect("send 3 fds"),
            2
        );
        // Drop sender's ends of the transferred sockets so only `y1..y3` remain;
        // once `recv_with_fds` rejects and closes all 3 received duplicates,
        // reading from `y1..y3` MUST hit immediate EOF (proving every excess FD
        // was actually closed; short read timeout prevents hangs on regression).
        drop((x1, x2, x3));

        let mut buf = [0u8; 16];
        let err = recv_with_fds(&b, &mut buf, 1).expect_err("3 fds into max_fds=1 must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");

        for (i, mut peer) in [y1, y2, y3].into_iter().enumerate() {
            let mut one = [0u8; 1];
            assert_eq!(
                peer.read(&mut one).expect("peer read"),
                0,
                "received duplicate fd #{i} leaked instead of being closed"
            );
        }

        // Send 2 FDs into `max_fds = 1` (exercises Linux x86_64 CMSG_SPACE padding too).
        let (u1, mut v1) = UnixStream::pair().expect("u1");
        let (u2, mut v2) = UnixStream::pair().expect("u2");
        v1.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        v2.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        assert_eq!(
            send_with_fds(&a, b"p2", &[u1.as_fd(), u2.as_fd()]).expect("send 2 fds"),
            2
        );
        drop((u1, u2));
        let err2 = recv_with_fds(&b, &mut buf, 1).expect_err("2 fds into max_fds=1 must fail");
        assert_eq!(err2.kind(), io::ErrorKind::InvalidData, "{err2}");
        let mut one = [0u8; 1];
        assert_eq!(v1.read(&mut one).unwrap(), 0, "u1 leaked");
        assert_eq!(v2.read(&mut one).unwrap(), 0, "u2 leaked");

        // Send 2 FDs into `max_fds = 0`.
        let (z1, mut w1) = UnixStream::pair().expect("z1");
        let (z2, mut w2) = UnixStream::pair().expect("z2");
        w1.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        w2.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        assert_eq!(
            send_with_fds(&a, b"no", &[z1.as_fd(), z2.as_fd()]).expect("send 2 fds"),
            2
        );
        drop((z1, z2));
        let err0 = recv_with_fds(&b, &mut buf, 0).expect_err("2 fds into max_fds=0 must fail");
        assert_eq!(err0.kind(), io::ErrorKind::InvalidData, "{err0}");
        assert_eq!(w1.read(&mut one).unwrap(), 0, "z1 leaked");
        assert_eq!(w2.read(&mut one).unwrap(), 0, "z2 leaked");

        let stdio_after = [fd_stat_id(0), fd_stat_id(1), fd_stat_id(2)];
        assert_eq!(
            stdio_after, stdio_before,
            "stdio descriptors 0..=2 must remain untouched"
        );
    }

    #[test]
    fn scm_rights_emsgsize_normalization_and_blocking_retry() {
        // Guard L7: EMSGSIZE maps to WouldBlock ONLY when FDs are attached.
        let emsg = io::Error::from_raw_os_error(libc::EMSGSIZE);
        assert_eq!(
            normalize_scm_rights_send_err(emsg, true).kind(),
            io::ErrorKind::WouldBlock
        );
        let emsg_no_fds = io::Error::from_raw_os_error(libc::EMSGSIZE);
        assert_ne!(
            normalize_scm_rights_send_err(emsg_no_fds, false).kind(),
            io::ErrorKind::WouldBlock
        );

        // Blocking retry seam: N synthetic EMSGSIZE -> WouldBlock errors retry
        // via `poll(POLLOUT)` and deliver the payload + FDs exactly once.
        let (a, b) = UnixStream::pair().expect("pair");
        let (x1, _y1) = UnixStream::pair().expect("x1");
        let (x2, _y2) = UnixStream::pair().expect("x2");
        let raw = [x1.as_raw_fd(), x2.as_raw_fd()];
        let mut failures_left = 3usize;
        let sent = send_with_fds_blocking_loop(a.as_raw_fd(), || {
            if failures_left > 0 {
                failures_left -= 1;
                return Err(normalize_scm_rights_send_err(
                    io::Error::from_raw_os_error(libc::EMSGSIZE),
                    true,
                ));
            }
            send_with_fds_fd(a.as_raw_fd(), b"retry-ok", &raw, false)
        })
        .expect("retry loop must succeed after transient EMSGSIZE");
        assert_eq!(failures_left, 0);
        assert_eq!(sent, 8);
        let mut rbuf = [0u8; 16];
        let (n, fds) = recv_with_fds(&b, &mut rbuf, 4).expect("recv");
        assert_eq!(&rbuf[..n], b"retry-ok");
        assert_eq!(fds.len(), 2);
    }

    #[test]
    fn scm_rights_nonblocking_backpressure_delivers_fds_once_after_drain() {
        let (a, mut b) = UnixStream::pair().expect("pair");
        a.set_nonblocking(true).expect("set_nonblocking");
        let fill = [0x5Au8; 4096];
        let mut filled_bytes = 0usize;
        loop {
            match send_with_fds_fd(a.as_raw_fd(), &fill, &[], true) {
                Ok(n) if n > 0 => filled_bytes += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                other => panic!("unexpected fill result: {other:?}"),
            }
        }
        assert!(filled_bytes > 0);

        let (x1, _y1) = UnixStream::pair().expect("x1");
        let (x2, _y2) = UnixStream::pair().expect("x2");
        let raw = [x1.as_raw_fd(), x2.as_raw_fd()];
        let err = send_with_fds_fd(a.as_raw_fd(), b"AFTER", &raw, true)
            .expect_err("full non-blocking socket must WouldBlock");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

        // Drain the filler bytes so the socket becomes writable again.
        let mut drain = vec![0u8; filled_bytes];
        b.read_exact(&mut drain).expect("drain filler");

        let sent = send_with_fds_fd(a.as_raw_fd(), b"AFTER", &raw, true)
            .expect("retry after drain must succeed");
        assert_eq!(sent, 5);
        let mut rbuf = [0u8; 16];
        let (n, fds) = recv_with_fds(&b, &mut rbuf, 4).expect("recv after drain");
        assert_eq!(&rbuf[..n], b"AFTER");
        assert_eq!(fds.len(), 2);
    }
}
