//! Cross-platform (Linux + macOS) `SCM_RIGHTS` FD-passing local Unix socket
//! bridge (`<bus_dir>/dp.sock`) between Tokio-free `agent bus run` and
//! Tokio-based `agent-busd` (`B1`).
//!
//! Security:
//! - Socket file is atomically bound, `chmod 0600`, and renamed into a `0700`
//!   directory owned by the current user, with `(dev, ino)` unlink protection.
//! - Every accepted connection is kernel-UID-checked (`SO_PEERCRED` on Linux,
//!   `getpeereid` on macOS).
//! - Uses `libc` directly with zero extra crate dependencies and musl/glibc/macOS
//!   compatible `msghdr`/`cmsghdr` initialization.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use serde::{Deserialize, Serialize};
use tokio::io::Interest;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::dp::channel::ChannelAuditSink;
use crate::dp::endpoint::{
    DpDialOutcome, DpDialParams, DpEndpoint, DpStats, NudgeSender, ResolvedTarget, TargetResolver,
};
use crate::dp::preamble::DataChannelMode;
use crate::stream::{
    ResolvedService, ServiceResolver, StreamCloseHook, StreamDialError, StreamErrorCode,
};
use crate::zconfig::check_socket_path_len;

/// Socket filename inside `<bus_dir>/` bridging `agent bus run` <-> `agent-busd`.
pub const DP_SOCKET_FILE: &str = "dp.sock";

/// Hard upper bound on a single length-prefixed JSON control frame over `dp.sock`.
pub const MAX_IPC_FRAME_BYTES: usize = 128 * 1024;

/// Maximum file descriptors transferred in a single `SCM_RIGHTS` message
/// (matches `glyph3d-rs` `local-sock/src/fd_pass.rs`).
pub const MAX_PASS_FDS: usize = 16;

/// Returns `<bus_dir>/dp.sock`.
pub fn dp_socket_path(bus_dir: &Path) -> PathBuf {
    bus_dir.join(DP_SOCKET_FILE)
}

fn default_true() -> bool {
    true
}

/// Request sent by `agent bus run` (Tokio-free) to `agent-busd` over `dp.sock`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DpIpcReq {
    /// Caller-side dial: accompanied by an `SCM_RIGHTS` viewer socket FD.
    Dial {
        host: String,
        service: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        peer_addr: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        priority: Option<i32>,
        /// When `true` (default for `stream.sock`), `busd` writes `{"ok":true}\n`
        /// to the viewer FD before spawning the stream bridge.
        #[serde(default = "default_true")]
        write_ok_reply: bool,
        /// Optional base64-encoded pipelined bytes already read from the viewer
        /// after its initial JSON line.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        initial_b64: String,
    },
    /// Query Data Plane live stats and fallback metrics (`agent bus status`).
    Status,
    /// Notify `busd` that `host`'s Control Plane link came up (clears UDP-failed cache).
    NotifyLinkUp { host: String },
    /// Notify `busd` of a nudge event for `host` (clears UDP-failed cache).
    NotifyNudge { host: String },
    /// Ask a leaf `busd` to proactively open a QUIC connection to `host` at `peer_addr`
    /// (invoked upon receiving `rmux/<leaf>/rpc/dp_nudge/<hub>`).
    DialPeer { host: String, peer_addr: String },
    /// Upgrade this `dp.sock` connection into the persistent target-resolver
    /// reverse-RPC channel (`busd` -> `bus run` `ServiceResolver::connect`).
    RegisterTargetResolver,
    /// Upgrade this `dp.sock` connection into the persistent hub -> leaf nudge
    /// reverse-RPC channel (`busd` -> `bus run` Zenoh `OP_DP_NUDGE` RPC).
    RegisterNudgeHandler,
    /// Upgrade this `dp.sock` connection into the persistent metadata-only
    /// `data.sock` channel audit notification channel (`busd` -> `bus run`
    /// `command_log`, NEVER carrying payload bytes).
    RegisterAuditHandler,
}

/// Reply sent by `agent-busd` to `agent bus run` over `dp.sock`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DpIpcResp {
    Dial {
        ok: bool,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        code: String,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        message: String,
        #[serde(default)]
        fallback_zenoh: bool,
    },
    Status(DpStats),
    Ack,
    Error {
        message: String,
    },
}

/// Reverse-RPC message sent by `agent-busd` -> `agent bus run` on a registered
/// target-resolver connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DpIpcTargetReq {
    /// Resolve `(verified_caller, service)` via `ServiceResolver::connect` and
    /// reply with [`DpIpcTargetResp`] (+ `SCM_RIGHTS` target FD on `ok`).
    Resolve {
        req_id: u64,
        verified_caller: String,
        service: String,
    },
    /// Stream close notification so `agent bus run` invokes its `command_log`
    /// `on_close` audit hook (`I3`).
    Closed {
        req_id: u64,
        reason: String,
        duration_ms: u64,
    },
}

/// Reply sent by `agent bus run` -> `agent-busd` for [`DpIpcTargetReq::Resolve`].
/// When `ok == true`, carries the connected target service socket via `SCM_RIGHTS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpIpcTargetResp {
    pub req_id: u64,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub code: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
}

/// Reverse-RPC message sent by hub `agent-busd` -> `agent bus run` on a
/// registered nudge-handler connection (`I6`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpIpcNudgeReq {
    pub req_id: u64,
    pub leaf_host: String,
    #[serde(default)]
    pub dp_port: u16,
}

/// Reply sent by `agent bus run` -> hub `agent-busd` for [`DpIpcNudgeReq`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpIpcNudgeResp {
    pub req_id: u64,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
}

/// Metadata-only audit event sent by `agent-busd` -> `agent bus run` over a
/// registered audit connection (`command_log` for `data.sock` channels; NEVER
/// carries payload bytes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DpIpcAuditEvent {
    ChannelOpen {
        verified_caller: String,
        capability: String,
        mode: String,
    },
    ChannelClose {
        verified_caller: String,
        capability: String,
        mode: String,
        reason: String,
        duration_ms: u64,
    },
}

// ---------------------------------------------------------------------------
// Kernel UID verification (Linux SO_PEERCRED / macOS getpeereid)
// ---------------------------------------------------------------------------

/// Verifies that the connected Unix peer socket belongs to the current user UID.
pub fn verify_peer_uid(fd: RawFd) -> io::Result<()> {
    // SAFETY: getuid(2) is always safe.
    let want_uid = unsafe { libc::getuid() };
    verify_peer_uid_matches(fd, want_uid)
}

fn verify_peer_uid_matches(fd: RawFd, want_uid: libc::uid_t) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        // SAFETY: `fd` is an open connected Unix socket; `cred` and `len` are valid out-pointers.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut cred).cast(),
                &raw mut len,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        if cred.uid != want_uid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("dp.sock peer uid {} != expected {}", cred.uid, want_uid),
            ));
        }
        Ok(())
    }

    #[cfg(target_os = "macos")]
    {
        let mut uid: libc::uid_t = 0;
        let mut gid: libc::gid_t = 0;
        // SAFETY: `fd` is an open connected Unix socket; `uid` and `gid` are valid out-pointers.
        let rc = unsafe { libc::getpeereid(fd, &mut uid, &mut gid) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        if uid != want_uid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("dp.sock peer uid {uid} != expected {want_uid}"),
            ));
        }
        Ok(())
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (fd, want_uid);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "dp.sock peer credential verification unsupported on this OS",
        ))
    }
}

// ---------------------------------------------------------------------------
// Cross-platform SCM_RIGHTS framing (pure libc, Linux glibc/musl + macOS)
// ---------------------------------------------------------------------------

#[repr(C)]
union CmsgStorage {
    _align: libc::cmsghdr,
    bytes: [u8; 64],
}

fn cmsg_space_one_fd() -> usize {
    // SAFETY: CMSG_SPACE is a pure size calculation macro/fn.
    let space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as libc::c_uint) as usize };
    assert!(
        space <= std::mem::size_of::<CmsgStorage>(),
        "CMSG_SPACE({space}) exceeds CmsgStorage buffer"
    );
    space
}

fn sendmsg_once(
    fd: RawFd,
    buf: &[u8],
    pass_fd: Option<RawFd>,
    nonblock: bool,
) -> io::Result<usize> {
    let mut iov = libc::iovec {
        iov_base: buf.as_ptr() as *mut libc::c_void,
        iov_len: buf.len(),
    };
    // SAFETY: zero-initialized msghdr avoids musl private padding field mismatches.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1 as _;

    let mut cmsg_buf = CmsgStorage { bytes: [0u8; 64] };
    if let Some(send_fd) = pass_fd {
        let space = cmsg_space_one_fd();
        msg.msg_control = unsafe { cmsg_buf.bytes.as_mut_ptr().cast() };
        msg.msg_controllen = space as _;
        // SAFETY: `msg_control` is properly aligned via `CmsgStorage` and sized to `CMSG_SPACE(sizeof(RawFd))`.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            if cmsg.is_null() {
                return Err(io::Error::other("CMSG_FIRSTHDR returned null"));
            }
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as libc::c_uint) as _;
            std::ptr::copy_nonoverlapping(
                (&raw const send_fd).cast::<u8>(),
                libc::CMSG_DATA(cmsg),
                std::mem::size_of::<RawFd>(),
            );
            msg.msg_controllen = (*cmsg).cmsg_len as _;
        }
    }

    #[allow(unused_mut)]
    let mut flags: libc::c_int = if nonblock { libc::MSG_DONTWAIT } else { 0 };
    #[cfg(target_os = "linux")]
    {
        flags |= libc::MSG_NOSIGNAL;
    }

    // SAFETY: `fd` is open and `msg` references valid stack buffers for the call's lifetime.
    let n = unsafe { libc::sendmsg(fd, &msg, flags) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

fn recvmsg_once(fd: RawFd, buf: &mut [u8], nonblock: bool) -> io::Result<(usize, Option<OwnedFd>)> {
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    let mut cmsg_buf = CmsgStorage { bytes: [0u8; 64] };
    let space = cmsg_space_one_fd();
    // SAFETY: zero-initialized msghdr avoids musl private padding field mismatches.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1 as _;
    msg.msg_control = unsafe { cmsg_buf.bytes.as_mut_ptr().cast() };
    msg.msg_controllen = space as _;

    #[allow(unused_mut)]
    let mut flags: libc::c_int = if nonblock { libc::MSG_DONTWAIT } else { 0 };
    #[cfg(target_os = "linux")]
    {
        flags |= libc::MSG_CMSG_CLOEXEC;
    }

    // SAFETY: `fd` is open and `msg` points to valid aligned stack storage.
    let n = unsafe { libc::recvmsg(fd, &mut msg, flags) };
    if n < 0 {
        return Err(io::Error::last_os_error());
    }

    let mut received_fd: Option<OwnedFd> = None;
    let truncated = (msg.msg_flags & libc::MSG_CTRUNC) != 0;

    // SAFETY: walking kernel-populated control messages within `cmsg_buf`.
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let data_ptr = libc::CMSG_DATA(cmsg);
                let header_len = data_ptr.offset_from(cmsg.cast::<u8>()) as usize;
                let total_len = (*cmsg).cmsg_len as usize;
                if total_len >= header_len {
                    let fd_bytes = total_len - header_len;
                    let fd_count = fd_bytes / std::mem::size_of::<RawFd>();
                    for i in 0..fd_count {
                        let mut raw: RawFd = -1;
                        std::ptr::copy_nonoverlapping(
                            data_ptr.add(i * std::mem::size_of::<RawFd>()),
                            (&raw mut raw).cast::<u8>(),
                            std::mem::size_of::<RawFd>(),
                        );
                        if raw >= 0 {
                            #[cfg(not(target_os = "linux"))]
                            {
                                let cur = libc::fcntl(raw, libc::F_GETFD);
                                if cur >= 0 {
                                    let _ = libc::fcntl(raw, libc::F_SETFD, cur | libc::FD_CLOEXEC);
                                }
                            }
                            let owned = OwnedFd::from_raw_fd(raw);
                            if received_fd.is_none() && !truncated {
                                received_fd = Some(owned);
                            } else {
                                // Drop extra or truncated FDs immediately so we never leak.
                                drop(owned);
                            }
                        }
                    }
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }

    if truncated {
        drop(received_fd);
        return Err(io::Error::other("SCM_RIGHTS control message truncated"));
    }

    Ok((n as usize, received_fd))
}

fn configure_nosigpipe_fd(fd: RawFd) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        let on: libc::c_int = 1;
        // SAFETY: valid sockopt on open socket fd.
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

fn encode_frame(payload: &[u8]) -> io::Result<Vec<u8>> {
    if payload.len() > MAX_IPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "IPC frame size {} exceeds max {MAX_IPC_FRAME_BYTES}",
                payload.len()
            ),
        ));
    }
    let mut framed = Vec::with_capacity(4 + payload.len());
    framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    framed.extend_from_slice(payload);
    Ok(framed)
}

/// Sends a length-prefixed frame with an optional `SCM_RIGHTS` FD over a
/// blocking [`std::os::unix::net::UnixStream`] (for Tokio-free `agent bus run`).
pub fn send_fd_frame_blocking(
    sock: &StdUnixStream,
    payload: &[u8],
    fd: Option<RawFd>,
) -> io::Result<()> {
    configure_nosigpipe_fd(sock.as_raw_fd())?;
    let framed = encode_frame(payload)?;
    let mut off = 0usize;
    let mut pass_fd = fd;
    while off < framed.len() {
        match sendmsg_once(sock.as_raw_fd(), &framed[off..], pass_fd, false) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "dp.sock peer closed while sending frame",
                ));
            }
            Ok(n) => {
                off += n;
                pass_fd = None;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Receives a length-prefixed frame and optional `SCM_RIGHTS` FD from a
/// blocking [`std::os::unix::net::UnixStream`].
pub fn recv_fd_frame_blocking(sock: &StdUnixStream) -> io::Result<(Vec<u8>, Option<OwnedFd>)> {
    let mut hdr = [0u8; 4];
    let mut hdr_off = 0usize;
    let mut got_fd: Option<OwnedFd> = None;
    while hdr_off < 4 {
        match recvmsg_once(sock.as_raw_fd(), &mut hdr[hdr_off..], false) {
            Ok((0, _)) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "dp.sock peer closed",
                ));
            }
            Ok((n, fd)) => {
                if let Some(f) = fd
                    && got_fd.is_none()
                {
                    got_fd = Some(f);
                }
                hdr_off += n;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    let len = u32::from_be_bytes(hdr) as usize;
    if len > MAX_IPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("dp.sock frame length {len} exceeds max {MAX_IPC_FRAME_BYTES}"),
        ));
    }
    let mut body = vec![0u8; len];
    let mut off = 0usize;
    while off < len {
        // SAFETY: open socket fd and valid writable slice.
        let n = unsafe {
            libc::recv(
                sock.as_raw_fd(),
                body[off..].as_mut_ptr().cast(),
                len - off,
                0,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "dp.sock peer closed mid-frame",
            ));
        }
        off += n as usize;
    }
    Ok((body, got_fd))
}

/// Sends a length-prefixed frame with an optional `SCM_RIGHTS` FD over an
/// async [`tokio::net::UnixStream`] (for `agent-busd`).
pub async fn send_fd_frame_async(
    sock: &UnixStream,
    payload: &[u8],
    fd: Option<RawFd>,
) -> io::Result<()> {
    configure_nosigpipe_fd(sock.as_raw_fd())?;
    let framed = encode_frame(payload)?;
    let mut off = 0usize;
    let mut pass_fd = fd;
    while off < framed.len() {
        sock.writable().await?;
        match sock.try_io(Interest::WRITABLE, || {
            sendmsg_once(sock.as_raw_fd(), &framed[off..], pass_fd, true)
        }) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "dp.sock peer closed while sending frame",
                ));
            }
            Ok(n) => {
                off += n;
                pass_fd = None;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Receives a length-prefixed frame and optional `SCM_RIGHTS` FD from an
/// async [`tokio::net::UnixStream`].
pub async fn recv_fd_frame_async(sock: &UnixStream) -> io::Result<(Vec<u8>, Option<OwnedFd>)> {
    let mut hdr = [0u8; 4];
    let mut hdr_off = 0usize;
    let mut got_fd: Option<OwnedFd> = None;
    while hdr_off < 4 {
        sock.readable().await?;
        match sock.try_io(Interest::READABLE, || {
            recvmsg_once(sock.as_raw_fd(), &mut hdr[hdr_off..], true)
        }) {
            Ok((0, _)) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "dp.sock peer closed",
                ));
            }
            Ok((n, fd)) => {
                if let Some(f) = fd
                    && got_fd.is_none()
                {
                    got_fd = Some(f);
                }
                hdr_off += n;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    let len = u32::from_be_bytes(hdr) as usize;
    if len > MAX_IPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("dp.sock frame length {len} exceeds max {MAX_IPC_FRAME_BYTES}"),
        ));
    }
    let mut body = vec![0u8; len];
    let mut off = 0usize;
    while off < len {
        sock.readable().await?;
        match sock.try_io(Interest::READABLE, || {
            // SAFETY: open non-blocking socket fd and valid writable slice.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    body[off..].as_mut_ptr().cast(),
                    len - off,
                    libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        }) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "dp.sock peer closed mid-frame",
                ));
            }
            Ok(n) => off += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok((body, got_fd))
}

// ---------------------------------------------------------------------------
// Multi-FD `SCM_RIGHTS` raw message helpers (byte-for-byte compatible with
// `glyph3d-rs` `local-sock/src/fd_pass.rs` `send_with_fds` / `recv_split_pair`)
// ---------------------------------------------------------------------------

fn sendmsg_multi_once(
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
    let word_count = cmsg_space.div_ceil(std::mem::size_of::<usize>());
    let mut cmsg_buf = vec![0usize; word_count];

    // SAFETY: zero-initializing `msghdr` handles platform-private padding fields on musl/macOS.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1 as _;

    if !fds.is_empty() {
        msg.msg_control = cmsg_buf.as_mut_ptr().cast();
        msg.msg_controllen = cmsg_space as _;
        // SAFETY: `msg_control` is `usize`-aligned and sized to `CMSG_SPACE(fds_bytes)`.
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

    // SAFETY: `fd` is open and `msg`/`iov`/`payload`/`cmsg_buf` remain live across `sendmsg`.
    let rc = unsafe { libc::sendmsg(fd, &msg, flags) };
    if rc < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(rc as usize)
    }
}

fn recvmsg_multi_once(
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
    let fds_bytes = (max_fds * std::mem::size_of::<RawFd>()) as u32;
    let cmsg_space = if max_fds == 0 {
        0usize
    } else {
        // SAFETY: pure size calculation.
        unsafe { libc::CMSG_SPACE(fds_bytes) as usize }
    };
    let word_count = cmsg_space.div_ceil(std::mem::size_of::<usize>());
    let mut cmsg_buf = vec![0usize; word_count];

    // SAFETY: zero-initializing `msghdr` handles platform-private padding fields on musl/macOS.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1 as _;
    if cmsg_space > 0 {
        msg.msg_control = cmsg_buf.as_mut_ptr().cast();
        msg.msg_controllen = cmsg_space as _;
    }

    #[allow(unused_mut)]
    let mut flags: libc::c_int = if nonblock { libc::MSG_DONTWAIT } else { 0 };
    #[cfg(target_os = "linux")]
    {
        flags |= libc::MSG_CMSG_CLOEXEC;
    }

    // SAFETY: `fd` is open and `msg`/`iov`/`buf`/`cmsg_buf` remain live across `recvmsg`.
    let rc = unsafe { libc::recvmsg(fd, &mut msg, flags) };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    let n = rc as usize;

    // Wrap every received FD in `OwnedFd` BEFORE checking `MSG_CTRUNC` so errors never leak FDs.
    let mut owned_fds = Vec::new();
    if cmsg_space > 0 && (msg.msg_controllen as usize) > 0 {
        // SAFETY: walking kernel-populated control messages within `cmsg_buf`.
        unsafe {
            let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
            while !cmsg.is_null() {
                if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                    let data_ptr = libc::CMSG_DATA(cmsg);
                    let header_len = data_ptr.offset_from(cmsg.cast::<u8>()) as usize;
                    let total_len = (*cmsg).cmsg_len as usize;
                    if total_len >= header_len {
                        let fd_count = (total_len - header_len) / std::mem::size_of::<RawFd>();
                        for idx in 0..fd_count {
                            let raw_fd = std::ptr::read_unaligned(
                                data_ptr
                                    .add(idx * std::mem::size_of::<RawFd>())
                                    .cast::<RawFd>(),
                            );
                            if raw_fd >= 0 {
                                #[cfg(not(target_os = "linux"))]
                                {
                                    let _ = libc::fcntl(raw_fd, libc::F_SETFD, libc::FD_CLOEXEC);
                                }
                                owned_fds.push(OwnedFd::from_raw_fd(raw_fd));
                            }
                        }
                    }
                }
                cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
            }
        }
    }

    if (msg.msg_flags & libc::MSG_CTRUNC) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SCM_RIGHTS control data truncated (MSG_CTRUNC)",
        ));
    }
    Ok((n, owned_fds))
}

/// Sends `payload` together with `fds` (0..=16 FDs in ONE `SCM_RIGHTS` message)
/// completely over an async [`tokio::net::UnixStream`].
pub async fn send_with_fds_async(
    sock: &UnixStream,
    payload: &[u8],
    fds: &[RawFd],
) -> io::Result<usize> {
    configure_nosigpipe_fd(sock.as_raw_fd())?;
    if payload.is_empty() && fds.is_empty() {
        return Ok(0);
    }
    let mut off = 0usize;
    let mut attached = fds;
    while off < payload.len() {
        sock.writable().await?;
        match sock.try_io(Interest::WRITABLE, || {
            sendmsg_multi_once(sock.as_raw_fd(), &payload[off..], attached, true)
        }) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "peer closed while sending SCM_RIGHTS payload",
                ));
            }
            Ok(n) => {
                off += n;
                attached = &[];
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(off)
}

/// Sends a split `(ctrl_fd, data_fd)` pair together with `reply` bytes in ONE
/// `SCM_RIGHTS` message (matching `local-sock/src/fd_pass.rs::recv_split_pair`).
pub async fn send_split_pair_async(
    sock: &UnixStream,
    reply: &[u8],
    ctrl_fd: RawFd,
    data_fd: RawFd,
) -> io::Result<usize> {
    send_with_fds_async(sock, reply, &[ctrl_fd, data_fd]).await
}

/// Receives payload bytes and up to `max_fds` file descriptors from a blocking
/// [`StdUnixStream`] in one `recvmsg(2)` call (matching `local-sock/src/fd_pass.rs`).
pub fn recv_with_fds_blocking(
    sock: &StdUnixStream,
    buf: &mut [u8],
    max_fds: usize,
) -> io::Result<(usize, Vec<OwnedFd>)> {
    loop {
        match recvmsg_multi_once(sock.as_raw_fd(), buf, max_fds, false) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => return other,
        }
    }
}

/// Receives a split `(ctrl_fd, data_fd)` `UnixStream` pair together with reply
/// bytes from `<bus_dir>/data.sock` (blocking, matching `local_sock::recv_split_pair`).
pub fn recv_split_pair_blocking(
    sock: &StdUnixStream,
    reply_buf: &mut [u8],
) -> io::Result<(usize, StdUnixStream, StdUnixStream)> {
    let (n, mut fds) = recv_with_fds_blocking(sock, reply_buf, 2)?;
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
    Ok((
        n,
        StdUnixStream::from(ctrl_fd),
        StdUnixStream::from(data_fd),
    ))
}

/// Receives a single `SCM_RIGHTS` `UnixStream` together with reply/notice bytes
/// (blocking, used by `reliable_stream` `data.sock` listeners).
pub fn recv_one_fd_blocking(
    sock: &StdUnixStream,
    buf: &mut [u8],
) -> io::Result<(usize, StdUnixStream)> {
    let (n, mut fds) = recv_with_fds_blocking(sock, buf, 1)?;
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
    Ok((n, StdUnixStream::from(fd)))
}

// ---------------------------------------------------------------------------
// Socket binding with 0600 mode, parent 0700 + owner UID check, (dev, ino) guard
// ---------------------------------------------------------------------------

pub(crate) struct PrivateSocketGuard {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Drop for PrivateSocketGuard {
    fn drop(&mut self) {
        if std::fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.file_type().is_socket() && m.dev() == self.dev && m.ino() == self.ino)
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

static TMP_DP_SOCK_SEQ: AtomicU64 = AtomicU64::new(0);

pub(crate) fn bind_private_unix_socket(
    path: &Path,
    label: &str,
) -> anyhow::Result<(UnixListener, PrivateSocketGuard)> {
    check_socket_path_len(path)?;
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    let dir_meta = std::fs::symlink_metadata(dir)
        .map_err(|e| anyhow::anyhow!("stat {}: {e}", dir.display()))?;
    if !dir_meta.is_dir() {
        anyhow::bail!("{} is not a directory", dir.display());
    }
    // SAFETY: getuid(2) is always safe.
    let my_uid = unsafe { libc::getuid() };
    if dir_meta.uid() != my_uid {
        anyhow::bail!(
            "refusing to serve {label} in {}: directory uid {} != current uid {my_uid}",
            dir.display(),
            dir_meta.uid()
        );
    }
    let dir_mode = dir_meta.permissions().mode() & 0o777;
    if (dir_mode & 0o077) != 0 {
        anyhow::bail!(
            "refusing to serve {label} in {}: mode {dir_mode:o} is reachable by group/others (expected 0700)",
            dir.display()
        );
    }

    match std::fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_socket() => match StdUnixStream::connect(path) {
            Ok(_) => anyhow::bail!("something already serves on {}", path.display()),
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(path)
                    .map_err(|e| anyhow::anyhow!("removing stale {}: {e}", path.display()))?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => anyhow::bail!("{} may be in use ({e})", path.display()),
        },
        Ok(_) => anyhow::bail!("{} exists and is not a socket", path.display()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => anyhow::bail!("{}: {e}", path.display()),
    }

    let seq = TMP_DP_SOCK_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let candidate = dir.join(format!(".{label}.{pid}.{seq}"));
    let tmp_path = if check_socket_path_len(&candidate).is_ok() {
        candidate
    } else {
        let compact = dir.join(format!(".dp.{seq}"));
        check_socket_path_len(&compact)?;
        compact
    };

    let std_listener = StdUnixListener::bind(&tmp_path)
        .map_err(|e| anyhow::anyhow!("binding {}: {e}", tmp_path.display()))?;
    std_listener.set_nonblocking(true)?;
    let meta = std::fs::symlink_metadata(&tmp_path)?;
    let mut guard = PrivateSocketGuard {
        path: tmp_path.clone(),
        dev: meta.dev(),
        ino: meta.ino(),
    };
    std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))?;
    std::fs::rename(&tmp_path, path)
        .map_err(|e| anyhow::anyhow!("publishing {}: {e}", path.display()))?;
    guard.path = path.to_path_buf();

    let tokio_listener = UnixListener::from_std(std_listener)?;
    Ok((tokio_listener, guard))
}

// ---------------------------------------------------------------------------
// Non-spinning private Unix accept loop with `/dev/null` reserve-FD (`I3`)
// ---------------------------------------------------------------------------

/// RAII guard tracking an active local Unix socket connection so the accept
/// loop wakes immediately on connection close after an `EMFILE`/`ENFILE` pause.
pub(crate) struct AcceptConnGuard {
    active: Arc<AtomicUsize>,
    closed_notify: Arc<Notify>,
}

impl Drop for AcceptConnGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        self.closed_notify.notify_waiters();
    }
}

const EMFILE_FALLBACK_BACKOFF: Duration = Duration::from_millis(50);
const TRANSIENT_ACCEPT_BACKOFF: Duration = Duration::from_millis(25);

/// Runs an async private Unix listener accept loop for `dp.sock` / `data.sock`
/// using the `/dev/null` reserve-FD pattern so `EMFILE`/`ENFILE` NEVER spins
/// the Tokio runtime at 100% CPU (`I3`).
pub(crate) async fn run_private_accept_loop<F>(
    listener: UnixListener,
    label: &'static str,
    shutdown_rx: watch::Receiver<bool>,
    mut on_accept: F,
) where
    F: FnMut(UnixStream, AcceptConnGuard),
{
    let raw_listener_fd = listener.as_raw_fd();
    run_private_accept_loop_with_hooks(
        label,
        shutdown_rx,
        || listener.accept(),
        move || drain_one_queued_unix_conn(raw_listener_fd),
        || std::fs::File::open("/dev/null").ok(),
        EMFILE_FALLBACK_BACKOFF,
        |sock, guard| {
            if let Err(e) = verify_peer_uid(sock.as_raw_fd()) {
                tracing::warn!(error = %e, "{label} rejected connection with wrong UID");
                return;
            }
            on_accept(sock, guard);
        },
    )
    .await;
}

/// Immediately pops and drops one pending connection from `listener_fd` after
/// releasing the reserve FD so the kernel queue stops re-firing readiness on
/// `EMFILE`/`ENFILE` when zero connections are active.
fn drain_one_queued_unix_conn(listener_fd: RawFd) -> bool {
    // SAFETY: `listener_fd` is an owned non-blocking UnixListener descriptor.
    let fd = unsafe { libc::accept(listener_fd, std::ptr::null_mut(), std::ptr::null_mut()) };
    if fd >= 0 {
        // SAFETY: `fd` is a newly accepted descriptor we own and close right away.
        unsafe {
            libc::close(fd);
        }
        true
    } else {
        false
    }
}

/// Testable inner accept loop with injectable accept, reserve-FD, and drain
/// hooks so unit tests can verify zero-spin `EMFILE`/`ENFILE` behavior cleanly.
pub(crate) async fn run_private_accept_loop_with_hooks<T, A, AFut, D, R, H>(
    label: &'static str,
    mut shutdown_rx: watch::Receiver<bool>,
    mut accept_fn: A,
    mut drain_one_fn: D,
    mut open_reserve: R,
    emfile_backoff: Duration,
    mut on_accept: H,
) where
    A: FnMut() -> AFut,
    AFut: Future<Output = io::Result<(T, tokio::net::unix::SocketAddr)>>,
    D: FnMut() -> bool,
    R: FnMut() -> Option<std::fs::File>,
    H: FnMut(T, AcceptConnGuard),
{
    let active_conns = Arc::new(AtomicUsize::new(0));
    let closed_notify = Arc::new(Notify::new());
    let mut reserve_fd = open_reserve();
    let mut logged_emfile = false;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let accepted = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            res = accept_fn() => res,
        };
        match accepted {
            Ok((sock, _)) => {
                logged_emfile = false;
                if reserve_fd.is_none() {
                    reserve_fd = open_reserve();
                }
                active_conns.fetch_add(1, Ordering::AcqRel);
                let guard = AcceptConnGuard {
                    active: Arc::clone(&active_conns),
                    closed_notify: Arc::clone(&closed_notify),
                };
                on_accept(sock, guard);
            }
            Err(e) if matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) => {
                if !logged_emfile {
                    logged_emfile = true;
                    tracing::warn!(error = %e, "{label} accept hit fd limit; pausing without spinning");
                }
                let active = active_conns.load(Ordering::Acquire);
                if active > 0 {
                    // Wait for an active handler to drop its FD (or a short fallback
                    // backoff in case an unrelated task freed an FD).
                    let notified = closed_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if active_conns.load(Ordering::Acquire) > 0 {
                        tokio::select! {
                            biased;
                            _ = shutdown_rx.changed() => break,
                            _ = notified => {}
                            _ = tokio::time::sleep(emfile_backoff) => {}
                        }
                    }
                    if reserve_fd.is_none() {
                        reserve_fd = open_reserve();
                    }
                } else if let Some(spare) = reserve_fd.take() {
                    // Drop reserve FD so one queued peer can be popped and closed
                    // cleanly, preventing kernel readiness spin.
                    drop(spare);
                    let _ = drain_one_fn();
                    reserve_fd = open_reserve();
                    if reserve_fd.is_none() {
                        let notified = closed_notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        tokio::select! {
                            biased;
                            _ = shutdown_rx.changed() => break,
                            _ = notified => {}
                            _ = tokio::time::sleep(emfile_backoff) => {}
                        }
                        reserve_fd = open_reserve();
                    }
                } else {
                    let notified = closed_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    tokio::select! {
                        biased;
                        _ = shutdown_rx.changed() => break,
                        _ = notified => {}
                        _ = tokio::time::sleep(emfile_backoff) => {}
                    }
                    reserve_fd = open_reserve();
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::ConnectionAborted
                ) =>
            {
                continue;
            }
            Err(e) => {
                tracing::debug!(error = %e, "{label} accept error");
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    _ = tokio::time::sleep(TRANSIENT_ACCEPT_BACKOFF) => {}
                }
            }
        }
    }
    drop(reserve_fd);
}

// ---------------------------------------------------------------------------
// Async server inside `agent-busd` (`DpIpcServer`)
// ---------------------------------------------------------------------------

/// Async `<bus_dir>/dp.sock` server running inside `agent-busd`.
pub struct DpIpcServer {
    path: PathBuf,
    shutdown_tx: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
    _guard: PrivateSocketGuard,
}

impl DpIpcServer {
    /// Binds `<bus_dir>/dp.sock` (mode `0600`, `0700` dir) and starts serving
    /// local IPC requests against `endpoint`.
    pub fn bind(sock_path: &Path, endpoint: DpEndpoint) -> anyhow::Result<Self> {
        let (listener, guard) = bind_private_unix_socket(sock_path, DP_SOCKET_FILE)?;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let resolver_gen = Arc::new(AtomicU64::new(0));
        let nudge_gen = Arc::new(AtomicU64::new(0));
        let audit_gen = Arc::new(AtomicU64::new(0));

        let loop_shut = shutdown_rx.clone();
        let task = tokio::spawn(async move {
            run_private_accept_loop(
                listener,
                DP_SOCKET_FILE,
                loop_shut,
                move |sock, conn_guard| {
                    let ep = endpoint.clone();
                    let shut = shutdown_rx.clone();
                    let r_gen = Arc::clone(&resolver_gen);
                    let n_gen = Arc::clone(&nudge_gen);
                    let a_gen = Arc::clone(&audit_gen);
                    tokio::spawn(async move {
                        let _conn_guard = conn_guard;
                        handle_ipc_connection(sock, ep, shut, r_gen, n_gen, a_gen).await;
                    });
                },
            )
            .await;
        });

        Ok(Self {
            path: sock_path.to_path_buf(),
            shutdown_tx,
            task: Some(task),
            _guard: guard,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for DpIpcServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

async fn handle_ipc_connection(
    sock: UnixStream,
    endpoint: DpEndpoint,
    shutdown_rx: watch::Receiver<bool>,
    resolver_gen: Arc<AtomicU64>,
    nudge_gen: Arc<AtomicU64>,
    audit_gen: Arc<AtomicU64>,
) {
    let (raw, fd) = match recv_fd_frame_async(&sock).await {
        Ok(pair) => pair,
        Err(_) => return,
    };
    let req: DpIpcReq = match serde_json::from_slice(&raw) {
        Ok(r) => r,
        Err(e) => {
            let _ = send_ipc_resp(
                &sock,
                &DpIpcResp::Error {
                    message: format!("invalid IPC request: {e}"),
                },
            )
            .await;
            return;
        }
    };

    match req {
        DpIpcReq::Dial {
            host,
            service,
            peer_addr,
            priority,
            write_ok_reply,
            initial_b64,
        } => {
            let Some(viewer_fd) = fd else {
                let _ = send_ipc_resp(
                    &sock,
                    &DpIpcResp::Error {
                        message: "Dial request missing viewer SCM_RIGHTS FD".to_string(),
                    },
                )
                .await;
                return;
            };
            let initial_bytes = if initial_b64.is_empty() {
                Vec::new()
            } else {
                match base64::engine::general_purpose::STANDARD.decode(&initial_b64) {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = send_ipc_resp(
                            &sock,
                            &DpIpcResp::Error {
                                message: format!("invalid initial_b64: {e}"),
                            },
                        )
                        .await;
                        return;
                    }
                }
            };
            let viewer_stream = match owned_fd_to_tokio_unix(viewer_fd) {
                Ok(s) => s,
                Err(e) => {
                    let _ = send_ipc_resp(
                        &sock,
                        &DpIpcResp::Error {
                            message: format!("wrapping viewer FD: {e}"),
                        },
                    )
                    .await;
                    return;
                }
            };
            let outcome = endpoint
                .dial_and_bridge(
                    DpDialParams {
                        host,
                        service,
                        peer_addr,
                        priority,
                        write_ok_reply,
                        initial_bytes,
                    },
                    viewer_stream,
                )
                .await;
            let resp = match outcome {
                DpDialOutcome::Connected => DpIpcResp::Dial {
                    ok: true,
                    code: String::new(),
                    message: String::new(),
                    fallback_zenoh: false,
                },
                DpDialOutcome::RemoteRejected(reply) => DpIpcResp::Dial {
                    ok: false,
                    code: reply.code,
                    message: reply.message,
                    fallback_zenoh: false,
                },
                DpDialOutcome::FallbackZenoh { reason } => DpIpcResp::Dial {
                    ok: false,
                    code: crate::contract::STREAM_ERR_TIMEOUT.to_string(),
                    message: reason,
                    fallback_zenoh: true,
                },
            };
            let _ = send_ipc_resp(&sock, &resp).await;
        }
        DpIpcReq::Status => {
            let _ = send_ipc_resp(&sock, &DpIpcResp::Status(endpoint.stats())).await;
        }
        DpIpcReq::NotifyLinkUp { host } => {
            endpoint.on_peer_link_up(&host);
            let _ = send_ipc_resp(&sock, &DpIpcResp::Ack).await;
        }
        DpIpcReq::NotifyNudge { host } => {
            endpoint.on_peer_link_up(&host);
            let _ = send_ipc_resp(&sock, &DpIpcResp::Ack).await;
        }
        DpIpcReq::DialPeer { host, peer_addr } => {
            let resp = match endpoint.dial_peer(&host, &peer_addr).await {
                Ok(()) => DpIpcResp::Ack,
                Err(e) => DpIpcResp::Error {
                    message: e.to_string(),
                },
            };
            let _ = send_ipc_resp(&sock, &resp).await;
        }
        DpIpcReq::RegisterTargetResolver => {
            run_ipc_target_resolver_channel(sock, endpoint, shutdown_rx, resolver_gen).await;
        }
        DpIpcReq::RegisterNudgeHandler => {
            run_ipc_nudge_handler_channel(sock, endpoint, shutdown_rx, nudge_gen).await;
        }
        DpIpcReq::RegisterAuditHandler => {
            run_ipc_audit_handler_channel(sock, endpoint, shutdown_rx, audit_gen).await;
        }
    }
}

async fn send_ipc_resp(sock: &UnixStream, resp: &DpIpcResp) -> io::Result<()> {
    let bytes = serde_json::to_vec(resp).map_err(|e| io::Error::other(e.to_string()))?;
    send_fd_frame_async(sock, &bytes, None).await
}

fn owned_fd_to_tokio_unix(fd: OwnedFd) -> io::Result<UnixStream> {
    // SAFETY: `fd` is an owned Unix stream socket descriptor received via SCM_RIGHTS.
    let std_sock = StdUnixStream::from(fd);
    std_sock.set_nonblocking(true)?;
    UnixStream::from_std(std_sock)
}

type PendingTargetReply = oneshot::Sender<(DpIpcTargetResp, Option<OwnedFd>)>;

struct IpcTargetResolver {
    tx: mpsc::UnboundedSender<DpIpcTargetReq>,
    pending: Arc<Mutex<HashMap<u64, PendingTargetReply>>>,
    next_id: AtomicU64,
    resolve_timeout: Duration,
}

impl TargetResolver for IpcTargetResolver {
    fn resolve(
        &self,
        verified_caller: String,
        service: String,
    ) -> Pin<Box<dyn Future<Output = Result<ResolvedTarget, StreamDialError>> + Send + '_>> {
        Box::pin(async move {
            let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let (reply_tx, reply_rx) = oneshot::channel();
            {
                let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                map.insert(req_id, reply_tx);
            }
            if self
                .tx
                .send(DpIpcTargetReq::Resolve {
                    req_id,
                    verified_caller,
                    service,
                })
                .is_err()
            {
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&req_id);
                return Err(StreamDialError::new(
                    StreamErrorCode::NotReady,
                    "data plane target resolver disconnected",
                ));
            }
            let (resp, maybe_fd) = match tokio::time::timeout(self.resolve_timeout, reply_rx).await
            {
                Ok(Ok(pair)) => pair,
                Ok(Err(_)) => {
                    return Err(StreamDialError::new(
                        StreamErrorCode::NotReady,
                        "data plane target resolver closed while resolving",
                    ));
                }
                Err(_) => {
                    self.pending
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&req_id);
                    return Err(StreamDialError::new(
                        StreamErrorCode::Timeout,
                        format!(
                            "data plane target resolve timed out after {:?}",
                            self.resolve_timeout
                        ),
                    ));
                }
            };
            if !resp.ok {
                return Err(StreamDialError::new(
                    StreamErrorCode::parse(&resp.code),
                    resp.message,
                ));
            }
            let Some(target_fd) = maybe_fd else {
                return Err(StreamDialError::new(
                    StreamErrorCode::Refused,
                    "target resolver replied ok without SCM_RIGHTS target FD",
                ));
            };
            let stream = owned_fd_to_tokio_unix(target_fd).map_err(|e| {
                StreamDialError::new(
                    StreamErrorCode::Refused,
                    format!("wrapping resolved target FD: {e}"),
                )
            })?;

            let close_tx = self.tx.clone();
            let on_close = Box::new(move |reason: &str, dur: Duration| {
                let _ = close_tx.send(DpIpcTargetReq::Closed {
                    req_id,
                    reason: reason.to_string(),
                    duration_ms: dur.as_millis() as u64,
                });
            });

            Ok(ResolvedTarget {
                stream,
                on_close: Some(on_close),
            })
        })
    }
}

async fn run_ipc_target_resolver_channel(
    sock: UnixStream,
    endpoint: DpEndpoint,
    mut shutdown_rx: watch::Receiver<bool>,
    resolver_gen: Arc<AtomicU64>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel::<DpIpcTargetReq>();
    let pending: Arc<Mutex<HashMap<u64, PendingTargetReply>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let tx_late_close = tx.clone();
    let resolver = Arc::new(IpcTargetResolver {
        tx,
        pending: Arc::clone(&pending),
        next_id: AtomicU64::new(1),
        resolve_timeout: endpoint.config().resolve_timeout,
    });
    let my_gen = resolver_gen.fetch_add(1, Ordering::SeqCst) + 1;
    endpoint.set_resolver(Some(resolver));

    let sock_rd = sock;
    let sock_wr = match dup_tokio_unix(&sock_rd) {
        Ok(s) => s,
        Err(_) => {
            if resolver_gen.load(Ordering::SeqCst) == my_gen {
                endpoint.set_resolver(None);
            }
            return;
        }
    };

    // Install resolver BEFORE replying `Ack` so the caller has a strict
    // happens-before guarantee once `connect_target_resolver` returns.
    if send_ipc_resp(&sock_wr, &DpIpcResp::Ack).await.is_err() {
        if resolver_gen.load(Ordering::SeqCst) == my_gen {
            endpoint.set_resolver(None);
        }
        return;
    }

    let mut shut_wr = shutdown_rx.clone();
    let writer = tokio::spawn(async move {
        loop {
            let msg = tokio::select! {
                biased;
                _ = shut_wr.changed() => break,
                m = rx.recv() => match m {
                    Some(m) => m,
                    None => break,
                }
            };
            let Ok(bytes) = serde_json::to_vec(&msg) else {
                continue;
            };
            if send_fd_frame_async(&sock_wr, &bytes, None).await.is_err() {
                break;
            }
        }
    });

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let received = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            res = recv_fd_frame_async(&sock_rd) => res,
        };
        let (raw, fd) = match received {
            Ok(pair) => pair,
            Err(_) => break,
        };
        let Ok(resp) = serde_json::from_slice::<DpIpcTargetResp>(&raw) else {
            drop(fd);
            break;
        };
        let waiter = pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&resp.req_id);
        if let Some(tx_reply) = waiter {
            if let Err((late_resp, late_fd)) = tx_reply.send((resp, fd)) {
                drop(late_fd);
                if late_resp.ok {
                    let _ = tx_late_close.send(DpIpcTargetReq::Closed {
                        req_id: late_resp.req_id,
                        reason: "resolve_timeout".to_string(),
                        duration_ms: 0,
                    });
                }
            }
        } else {
            drop(fd);
            if resp.ok {
                let _ = tx_late_close.send(DpIpcTargetReq::Closed {
                    req_id: resp.req_id,
                    reason: "resolve_timeout".to_string(),
                    duration_ms: 0,
                });
            }
        }
    }

    if resolver_gen.load(Ordering::SeqCst) == my_gen {
        endpoint.set_resolver(None);
    }
    pending.lock().unwrap_or_else(|e| e.into_inner()).clear();
    writer.abort();
    let _ = writer.await;
}

type PendingNudgeReply = oneshot::Sender<DpIpcNudgeResp>;

struct IpcNudgeSender {
    tx: mpsc::UnboundedSender<DpIpcNudgeReq>,
    pending: Arc<Mutex<HashMap<u64, PendingNudgeReply>>>,
    next_id: AtomicU64,
    dp_port: u16,
}

impl NudgeSender for IpcNudgeSender {
    fn send_nudge(
        &self,
        leaf_host: String,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + '_>> {
        Box::pin(async move {
            let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let (reply_tx, reply_rx) = oneshot::channel();
            {
                let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                map.insert(req_id, reply_tx);
            }
            if self
                .tx
                .send(DpIpcNudgeReq {
                    req_id,
                    leaf_host: leaf_host.clone(),
                    dp_port: self.dp_port,
                })
                .is_err()
            {
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&req_id);
                anyhow::bail!("data plane nudge handler disconnected");
            }
            let resp = reply_rx
                .await
                .map_err(|_| anyhow::anyhow!("data plane nudge handler closed while nudging"))?;
            if resp.ok {
                Ok(())
            } else {
                anyhow::bail!(
                    "dp_nudge to {leaf_host} failed: {}",
                    if resp.message.is_empty() {
                        "unknown error"
                    } else {
                        &resp.message
                    }
                )
            }
        })
    }
}

async fn run_ipc_nudge_handler_channel(
    sock: UnixStream,
    endpoint: DpEndpoint,
    mut shutdown_rx: watch::Receiver<bool>,
    nudge_gen: Arc<AtomicU64>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel::<DpIpcNudgeReq>();
    let pending: Arc<Mutex<HashMap<u64, PendingNudgeReply>>> = Arc::new(Mutex::new(HashMap::new()));
    let dp_port = endpoint
        .local_addr()
        .ok()
        .map(|a| a.port())
        .filter(|&p| p > 0)
        .unwrap_or(endpoint.config().default_port);
    let sender = Arc::new(IpcNudgeSender {
        tx,
        pending: Arc::clone(&pending),
        next_id: AtomicU64::new(1),
        dp_port,
    });
    let my_gen = nudge_gen.fetch_add(1, Ordering::SeqCst) + 1;
    endpoint.set_nudge_sender(Some(sender));

    let sock_rd = sock;
    let sock_wr = match dup_tokio_unix(&sock_rd) {
        Ok(s) => s,
        Err(_) => {
            if nudge_gen.load(Ordering::SeqCst) == my_gen {
                endpoint.set_nudge_sender(None);
            }
            return;
        }
    };

    // Install nudge sender BEFORE replying `Ack` so callers have a strict
    // happens-before guarantee once `connect_nudge_handler` returns.
    if send_ipc_resp(&sock_wr, &DpIpcResp::Ack).await.is_err() {
        if nudge_gen.load(Ordering::SeqCst) == my_gen {
            endpoint.set_nudge_sender(None);
        }
        return;
    }

    let mut shut_wr = shutdown_rx.clone();
    let writer = tokio::spawn(async move {
        loop {
            let msg = tokio::select! {
                biased;
                _ = shut_wr.changed() => break,
                m = rx.recv() => match m {
                    Some(m) => m,
                    None => break,
                }
            };
            let Ok(bytes) = serde_json::to_vec(&msg) else {
                continue;
            };
            if send_fd_frame_async(&sock_wr, &bytes, None).await.is_err() {
                break;
            }
        }
    });

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let received = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            res = recv_fd_frame_async(&sock_rd) => res,
        };
        let (raw, fd) = match received {
            Ok(pair) => pair,
            Err(_) => break,
        };
        drop(fd);
        let Ok(resp) = serde_json::from_slice::<DpIpcNudgeResp>(&raw) else {
            break;
        };
        let waiter = pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&resp.req_id);
        if let Some(tx_reply) = waiter {
            let _ = tx_reply.send(resp);
        }
    }

    if nudge_gen.load(Ordering::SeqCst) == my_gen {
        endpoint.set_nudge_sender(None);
    }
    pending.lock().unwrap_or_else(|e| e.into_inner()).clear();
    writer.abort();
    let _ = writer.await;
}

struct IpcChannelAuditSink {
    tx: mpsc::UnboundedSender<DpIpcAuditEvent>,
}

impl ChannelAuditSink for IpcChannelAuditSink {
    fn on_channel_open(&self, verified_caller: &str, capability: &str, mode: DataChannelMode) {
        let _ = self.tx.send(DpIpcAuditEvent::ChannelOpen {
            verified_caller: verified_caller.to_string(),
            capability: capability.to_string(),
            mode: mode.as_str().to_string(),
        });
    }

    fn on_channel_close(
        &self,
        verified_caller: &str,
        capability: &str,
        mode: DataChannelMode,
        reason: &str,
        duration: Duration,
    ) {
        let _ = self.tx.send(DpIpcAuditEvent::ChannelClose {
            verified_caller: verified_caller.to_string(),
            capability: capability.to_string(),
            mode: mode.as_str().to_string(),
            reason: reason.to_string(),
            duration_ms: duration.as_millis() as u64,
        });
    }
}

async fn run_ipc_audit_handler_channel(
    sock: UnixStream,
    endpoint: DpEndpoint,
    mut shutdown_rx: watch::Receiver<bool>,
    audit_gen: Arc<AtomicU64>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel::<DpIpcAuditEvent>();
    let sink = Arc::new(IpcChannelAuditSink { tx });
    let my_gen = audit_gen.fetch_add(1, Ordering::SeqCst) + 1;
    endpoint.set_channel_audit_sink(Some(sink));

    // Install audit sink BEFORE replying `Ack` so callers have a strict
    // happens-before guarantee once `connect_audit_handler` returns.
    if send_ipc_resp(&sock, &DpIpcResp::Ack).await.is_err() {
        if audit_gen.load(Ordering::SeqCst) == my_gen {
            endpoint.set_channel_audit_sink(None);
        }
        return;
    }

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let ev = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => break,
            m = rx.recv() => match m {
                Some(ev) => ev,
                None => break,
            }
        };
        let Ok(bytes) = serde_json::to_vec(&ev) else {
            continue;
        };
        if send_fd_frame_async(&sock, &bytes, None).await.is_err() {
            break;
        }
    }

    if audit_gen.load(Ordering::SeqCst) == my_gen {
        endpoint.set_channel_audit_sink(None);
    }
}

fn dup_tokio_unix(sock: &UnixStream) -> io::Result<UnixStream> {
    // SAFETY: duplicating an owned open fd with CLOEXEC.
    let dup_fd = unsafe { libc::fcntl(sock.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if dup_fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `dup_fd` is a newly created independent fd for the same socket.
    let owned = unsafe { OwnedFd::from_raw_fd(dup_fd) };
    owned_fd_to_tokio_unix(owned)
}

// ---------------------------------------------------------------------------
// Blocking (Tokio-free) client helpers for `agent bus run` (`DpIpcClient`)
// ---------------------------------------------------------------------------

/// Callback invoked on `agent bus run` when `agent-busd` reports a metadata-only
/// `data.sock` channel open/close audit event (for `command_log`).
pub type DpAuditHandlerFn = Arc<dyn Fn(DpIpcAuditEvent) + Send + Sync>;

/// Callback invoked on a hub `agent bus run` when `agent-busd` requests a
/// one-shot `OP_DP_NUDGE` RPC (`leaf_host`, hub bound `dp_port`).
pub type DpNudgeHandlerFn = Arc<dyn Fn(&str, u16) -> anyhow::Result<()> + Send + Sync>;

/// Blocking, Tokio-free client for `<bus_dir>/dp.sock` used by `agent bus run`.
pub struct DpIpcClient;

impl DpIpcClient {
    /// Performs a single request/response IPC exchange (with optional attached FD).
    pub fn request(
        sock_path: &Path,
        req: &DpIpcReq,
        fd: Option<RawFd>,
    ) -> anyhow::Result<DpIpcResp> {
        let sock = StdUnixStream::connect(sock_path)
            .map_err(|e| anyhow::anyhow!("connecting to {}: {e}", sock_path.display()))?;
        let payload = serde_json::to_vec(req)?;
        send_fd_frame_blocking(&sock, &payload, fd)?;
        let (resp_bytes, _resp_fd) = recv_fd_frame_blocking(&sock)?;
        let resp: DpIpcResp = serde_json::from_slice(&resp_bytes)?;
        Ok(resp)
    }

    /// Passes an accepted `viewer` Unix socket FD to `agent-busd` to dial
    /// `(host, service)` over QUIC.
    ///
    /// On `fallback_zenoh == true` or `ok == false`, `agent-busd` leaves the
    /// viewer socket untouched so `agent bus run` can fall back cleanly to Zenoh
    /// or send an error line on the same socket.
    pub fn dial(
        sock_path: &Path,
        params: &DpDialParams,
        viewer_fd: RawFd,
    ) -> anyhow::Result<DpIpcResp> {
        let initial_b64 = if params.initial_bytes.is_empty() {
            String::new()
        } else {
            base64::engine::general_purpose::STANDARD.encode(&params.initial_bytes)
        };
        let req = DpIpcReq::Dial {
            host: params.host.clone(),
            service: params.service.clone(),
            peer_addr: params.peer_addr.clone(),
            priority: params.priority,
            write_ok_reply: params.write_ok_reply,
            initial_b64,
        };
        Self::request(sock_path, &req, Some(viewer_fd))
    }

    /// Fetches [`DpStats`] from `agent-busd`.
    pub fn status(sock_path: &Path) -> anyhow::Result<DpStats> {
        match Self::request(sock_path, &DpIpcReq::Status, None)? {
            DpIpcResp::Status(stats) => Ok(stats),
            DpIpcResp::Error { message } => anyhow::bail!("dp.sock status error: {message}"),
            other => anyhow::bail!("unexpected dp.sock status response: {other:?}"),
        }
    }

    /// Notifies `agent-busd` that `host`'s Control Plane link came up.
    pub fn notify_link_up(sock_path: &Path, host: &str) -> anyhow::Result<()> {
        match Self::request(
            sock_path,
            &DpIpcReq::NotifyLinkUp {
                host: host.to_string(),
            },
            None,
        )? {
            DpIpcResp::Ack => Ok(()),
            DpIpcResp::Error { message } => anyhow::bail!("dp.sock notify_link_up: {message}"),
            other => anyhow::bail!("unexpected dp.sock response: {other:?}"),
        }
    }

    /// Notifies `agent-busd` of a nudge event for `host`.
    pub fn notify_nudge(sock_path: &Path, host: &str) -> anyhow::Result<()> {
        match Self::request(
            sock_path,
            &DpIpcReq::NotifyNudge {
                host: host.to_string(),
            },
            None,
        )? {
            DpIpcResp::Ack => Ok(()),
            DpIpcResp::Error { message } => anyhow::bail!("dp.sock notify_nudge: {message}"),
            other => anyhow::bail!("unexpected dp.sock response: {other:?}"),
        }
    }

    /// Asks a leaf `agent-busd` to proactively dial `host` at `peer_addr`
    /// (typically after receiving `rmux/<leaf>/rpc/dp_nudge/<hub>`).
    pub fn dial_peer(sock_path: &Path, host: &str, peer_addr: &str) -> anyhow::Result<()> {
        match Self::request(
            sock_path,
            &DpIpcReq::DialPeer {
                host: host.to_string(),
                peer_addr: peer_addr.to_string(),
            },
            None,
        )? {
            DpIpcResp::Ack => Ok(()),
            DpIpcResp::Error { message } => anyhow::bail!("dp.sock dial_peer: {message}"),
            other => anyhow::bail!("unexpected dp.sock response: {other:?}"),
        }
    }

    /// Connects to `sock_path` and completes the `RegisterTargetResolver`
    /// handshake. When this returns `Ok`, `agent-busd` has already installed
    /// this connection as its active [`TargetResolver`].
    pub fn connect_target_resolver(sock_path: &Path) -> anyhow::Result<StdUnixStream> {
        let sock = StdUnixStream::connect(sock_path)
            .map_err(|e| anyhow::anyhow!("connecting to {}: {e}", sock_path.display()))?;
        let reg_bytes = serde_json::to_vec(&DpIpcReq::RegisterTargetResolver)?;
        send_fd_frame_blocking(&sock, &reg_bytes, None)?;
        let (ack_bytes, _) = recv_fd_frame_blocking(&sock)?;
        match serde_json::from_slice::<DpIpcResp>(&ack_bytes)? {
            DpIpcResp::Ack => Ok(sock),
            DpIpcResp::Error { message } => {
                anyhow::bail!("register target resolver refused: {message}")
            }
            other => anyhow::bail!("unexpected register target resolver reply: {other:?}"),
        }
    }

    /// Runs the blocking target-resolver dispatch loop on a socket returned by
    /// [`Self::connect_target_resolver`] until `stop` is set or the socket closes.
    pub fn run_target_resolver_loop(
        sock: StdUnixStream,
        resolver: Arc<dyn ServiceResolver>,
        stop: Arc<AtomicBool>,
    ) -> anyhow::Result<()> {
        Self::run_target_resolver_loop_inner(sock, resolver, stop, None)
    }

    /// Like [`Self::run_target_resolver_loop`], multiplexing `stop_wake_rd`
    /// with `sock` in `poll(2)` so shutdown returns immediately even while
    /// `agent-busd` is still alive (zero polling, zero timers).
    pub fn run_target_resolver_loop_with_wake(
        sock: StdUnixStream,
        resolver: Arc<dyn ServiceResolver>,
        stop: Arc<AtomicBool>,
        stop_wake_rd: RawFd,
    ) -> anyhow::Result<()> {
        Self::run_target_resolver_loop_inner(sock, resolver, stop, Some(stop_wake_rd))
    }

    fn run_target_resolver_loop_inner(
        sock: StdUnixStream,
        resolver: Arc<dyn ServiceResolver>,
        stop: Arc<AtomicBool>,
        stop_wake_rd: Option<RawFd>,
    ) -> anyhow::Result<()> {
        let write_sock = Arc::new(Mutex::new(sock.try_clone()?));
        let close_hooks: Arc<Mutex<HashMap<u64, StreamCloseHook>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let closed_early: Arc<Mutex<HashSet<u64>>> = Arc::new(Mutex::new(HashSet::new()));
        let disconnected = Arc::new(AtomicBool::new(false));
        let mut workers: Vec<std::thread::JoinHandle<()>> = Vec::new();

        while !stop.load(Ordering::SeqCst) {
            if let Some(wake_rd) = stop_wake_rd
                && !wait_readable_or_stop(sock.as_raw_fd(), wake_rd, &stop)
            {
                break;
            }
            let (raw, _) = match recv_fd_frame_blocking(&sock) {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let msg: DpIpcTargetReq = match serde_json::from_slice(&raw) {
                Ok(m) => m,
                Err(_) => break,
            };
            // Reap finished worker handles opportunistically so the Vec stays small.
            workers.retain(|h| !h.is_finished());
            match msg {
                DpIpcTargetReq::Resolve {
                    req_id,
                    verified_caller,
                    service,
                } => {
                    // Dispatch each resolve off the IPC loop thread so one slow
                    // target resolve (e.g. transcript-session) never stalls other
                    // concurrent opens (`I5`, matching Zenoh `stream.rs`).
                    let res_cl = Arc::clone(&resolver);
                    let ws = Arc::clone(&write_sock);
                    let hooks_cl = Arc::clone(&close_hooks);
                    let early_cl = Arc::clone(&closed_early);
                    let disc_cl = Arc::clone(&disconnected);
                    if let Ok(h) = std::thread::Builder::new()
                        .name(format!("bus-dp-resolve-{req_id}"))
                        .spawn(move || match res_cl.connect(&verified_caller, &service) {
                            Ok(ResolvedService { stream, on_close }) => {
                                if disc_cl.load(Ordering::Acquire) {
                                    if let Some(hook) = on_close {
                                        hook("disconnected", Duration::ZERO);
                                    }
                                    return;
                                }
                                let already_closed = early_cl
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&req_id);
                                if already_closed {
                                    if let Some(hook) = on_close {
                                        hook("closed_early", Duration::ZERO);
                                    }
                                    return;
                                }
                                if let Some(hook) = on_close {
                                    hooks_cl
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .insert(req_id, hook);
                                }
                                let resp = DpIpcTargetResp {
                                    req_id,
                                    ok: true,
                                    code: String::new(),
                                    message: String::new(),
                                };
                                let send_ok = serde_json::to_vec(&resp).ok().is_some_and(|bytes| {
                                    let guard = ws.lock().unwrap_or_else(|e| e.into_inner());
                                    send_fd_frame_blocking(&guard, &bytes, Some(stream.as_raw_fd()))
                                        .is_ok()
                                });
                                if !send_ok {
                                    let hook = hooks_cl
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .remove(&req_id);
                                    if let Some(h) = hook {
                                        h("ipc_error", Duration::ZERO);
                                    }
                                }
                            }
                            Err(err) => {
                                let resp = DpIpcTargetResp {
                                    req_id,
                                    ok: false,
                                    code: err.code.as_str().to_string(),
                                    message: err.message,
                                };
                                if let Ok(bytes) = serde_json::to_vec(&resp) {
                                    let guard = ws.lock().unwrap_or_else(|e| e.into_inner());
                                    let _ = send_fd_frame_blocking(&guard, &bytes, None);
                                }
                            }
                        })
                    {
                        workers.push(h);
                    } else {
                        let resp = DpIpcTargetResp {
                            req_id,
                            ok: false,
                            code: StreamErrorCode::Refused.as_str().to_string(),
                            message: "failed to spawn target resolve worker".to_string(),
                        };
                        if let Ok(bytes) = serde_json::to_vec(&resp) {
                            let guard = write_sock.lock().unwrap_or_else(|e| e.into_inner());
                            let _ = send_fd_frame_blocking(&guard, &bytes, None);
                        }
                    }
                }
                DpIpcTargetReq::Closed {
                    req_id,
                    reason,
                    duration_ms,
                } => {
                    let hook = close_hooks
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&req_id);
                    if let Some(hook) = hook {
                        hook(&reason, Duration::from_millis(duration_ms));
                    } else {
                        closed_early
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(req_id);
                    }
                }
            }
        }

        disconnected.store(true, Ordering::Release);
        // Flush any remaining open close hooks on channel disconnect.
        let remaining: Vec<StreamCloseHook> = {
            let mut map = close_hooks.lock().unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, h)| h).collect()
        };
        for hook in remaining {
            hook("disconnected", Duration::ZERO);
        }
        Ok(())
    }

    /// Connects to `sock_path` and completes the `RegisterNudgeHandler`
    /// handshake. When this returns `Ok`, hub `agent-busd` has already
    /// installed this connection as its active [`NudgeSender`].
    pub fn connect_nudge_handler(sock_path: &Path) -> anyhow::Result<StdUnixStream> {
        let sock = StdUnixStream::connect(sock_path)
            .map_err(|e| anyhow::anyhow!("connecting to {}: {e}", sock_path.display()))?;
        let reg_bytes = serde_json::to_vec(&DpIpcReq::RegisterNudgeHandler)?;
        send_fd_frame_blocking(&sock, &reg_bytes, None)?;
        let (ack_bytes, _) = recv_fd_frame_blocking(&sock)?;
        match serde_json::from_slice::<DpIpcResp>(&ack_bytes)? {
            DpIpcResp::Ack => Ok(sock),
            DpIpcResp::Error { message } => {
                anyhow::bail!("register nudge handler refused: {message}")
            }
            other => anyhow::bail!("unexpected register nudge handler reply: {other:?}"),
        }
    }

    /// Runs the blocking hub -> leaf nudge dispatch loop on a socket returned
    /// by [`Self::connect_nudge_handler`] until `stop` is set or `sock` closes.
    /// Each nudge runs on a short worker thread so concurrent nudges to
    /// different leaves do not serialize behind one offline leaf.
    pub fn run_nudge_handler_loop_with_wake(
        sock: StdUnixStream,
        handler: DpNudgeHandlerFn,
        stop: Arc<AtomicBool>,
        stop_wake_rd: RawFd,
    ) -> anyhow::Result<()> {
        let write_sock = Arc::new(Mutex::new(sock.try_clone()?));
        while !stop.load(Ordering::SeqCst) {
            if !wait_readable_or_stop(sock.as_raw_fd(), stop_wake_rd, &stop) {
                break;
            }
            let (raw, _) = match recv_fd_frame_blocking(&sock) {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let req: DpIpcNudgeReq = match serde_json::from_slice(&raw) {
                Ok(r) => r,
                Err(_) => break,
            };
            let h = Arc::clone(&handler);
            let ws = Arc::clone(&write_sock);
            let _ = std::thread::Builder::new()
                .name("bus-dp-nudge".into())
                .spawn(move || {
                    let resp = match h(&req.leaf_host, req.dp_port) {
                        Ok(()) => DpIpcNudgeResp {
                            req_id: req.req_id,
                            ok: true,
                            message: String::new(),
                        },
                        Err(e) => DpIpcNudgeResp {
                            req_id: req.req_id,
                            ok: false,
                            message: format!("{e:#}"),
                        },
                    };
                    if let Ok(bytes) = serde_json::to_vec(&resp) {
                        let guard = ws.lock().unwrap_or_else(|e| e.into_inner());
                        let _ = send_fd_frame_blocking(&guard, &bytes, None);
                    }
                });
        }
        Ok(())
    }

    /// Connects to `sock_path` and completes the `RegisterAuditHandler`
    /// handshake. When this returns `Ok`, `agent-busd` has already installed
    /// this connection as its active metadata-only [`ChannelAuditSink`].
    pub fn connect_audit_handler(sock_path: &Path) -> anyhow::Result<StdUnixStream> {
        let sock = StdUnixStream::connect(sock_path)
            .map_err(|e| anyhow::anyhow!("connecting to {}: {e}", sock_path.display()))?;
        let reg_bytes = serde_json::to_vec(&DpIpcReq::RegisterAuditHandler)?;
        send_fd_frame_blocking(&sock, &reg_bytes, None)?;
        let (ack_bytes, _) = recv_fd_frame_blocking(&sock)?;
        match serde_json::from_slice::<DpIpcResp>(&ack_bytes)? {
            DpIpcResp::Ack => Ok(sock),
            DpIpcResp::Error { message } => {
                anyhow::bail!("register audit handler refused: {message}")
            }
            other => anyhow::bail!("unexpected register audit handler reply: {other:?}"),
        }
    }

    /// Runs the blocking metadata-only audit event receiver loop on a socket
    /// returned by [`Self::connect_audit_handler`] until `stop` is set or `sock` closes.
    pub fn run_audit_handler_loop_with_wake(
        sock: StdUnixStream,
        handler: DpAuditHandlerFn,
        stop: Arc<AtomicBool>,
        stop_wake_rd: RawFd,
    ) -> anyhow::Result<()> {
        while !stop.load(Ordering::SeqCst) {
            if !wait_readable_or_stop(sock.as_raw_fd(), stop_wake_rd, &stop) {
                break;
            }
            let (raw, _) = match recv_fd_frame_blocking(&sock) {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let ev: DpIpcAuditEvent = match serde_json::from_slice(&raw) {
                Ok(e) => e,
                Err(_) => break,
            };
            handler(ev);
        }
        Ok(())
    }

    /// Connects to `sock_path`, registers as `agent-busd`'s target resolver,
    /// and serves [`DpIpcTargetReq::Resolve`] + [`DpIpcTargetReq::Closed`]
    /// synchronously until `stop` is set or the socket closes.
    ///
    /// Preserves all existing `--remote-ops`, `transcript/*` gates, caps, and
    /// `command_log` `on_close` audit hooks via `resolver` (`I3`).
    pub fn serve_target_resolver(
        sock_path: &Path,
        resolver: Arc<dyn ServiceResolver>,
        stop: Arc<AtomicBool>,
    ) -> anyhow::Result<()> {
        let sock = Self::connect_target_resolver(sock_path)?;
        Self::run_target_resolver_loop(sock, resolver, stop)
    }
}

/// Waits via `poll(2)` until `sock_fd` is readable/closed or `stop_wake_rd`
/// fires / `stop` is set. Returns `true` when `sock_fd` should be read next,
/// `false` on shutdown.
fn wait_readable_or_stop(sock_fd: RawFd, stop_wake_rd: RawFd, stop: &AtomicBool) -> bool {
    while !stop.load(Ordering::SeqCst) {
        let mut fds = [
            libc::pollfd {
                fd: sock_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_wake_rd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: `fds` holds two valid open descriptors owned by the caller.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return false;
        }
        if stop.load(Ordering::SeqCst) || fds[1].revents != 0 {
            return false;
        }
        if fds[0].revents != 0 {
            return true;
        }
    }
    false
}
