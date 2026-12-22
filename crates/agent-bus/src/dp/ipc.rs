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

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use serde::{Deserialize, Serialize};
use tokio::io::Interest;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch};

use crate::dp::endpoint::{
    DpDialOutcome, DpDialParams, DpEndpoint, DpStats, NudgeSender, ResolvedTarget, TargetResolver,
};
use crate::stream::{
    ResolvedService, ServiceResolver, StreamCloseHook, StreamDialError, StreamErrorCode,
};
use crate::zconfig::check_socket_path_len;

/// Socket filename inside `<bus_dir>/` bridging `agent bus run` <-> `agent-busd`.
pub const DP_SOCKET_FILE: &str = "dp.sock";

/// Hard upper bound on a single length-prefixed JSON control frame over `dp.sock`.
pub const MAX_IPC_FRAME_BYTES: usize = 128 * 1024;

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
// Socket binding with 0600 mode, parent 0700 + owner UID check, (dev, ino) guard
// ---------------------------------------------------------------------------

struct DpSocketGuard {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Drop for DpSocketGuard {
    fn drop(&mut self) {
        if std::fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.file_type().is_socket() && m.dev() == self.dev && m.ino() == self.ino)
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

static TMP_DP_SOCK_SEQ: AtomicU64 = AtomicU64::new(0);

fn bind_dp_socket(path: &Path) -> anyhow::Result<(UnixListener, DpSocketGuard)> {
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
            "refusing to serve dp.sock in {}: directory uid {} != current uid {my_uid}",
            dir.display(),
            dir_meta.uid()
        );
    }
    let dir_mode = dir_meta.permissions().mode() & 0o777;
    if (dir_mode & 0o077) != 0 {
        anyhow::bail!(
            "refusing to serve dp.sock in {}: mode {dir_mode:o} is reachable by group/others (expected 0700)",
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
    let candidate = dir.join(format!(".dp.sock.{pid}.{seq}"));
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
    let mut guard = DpSocketGuard {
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
// Async server inside `agent-busd` (`DpIpcServer`)
// ---------------------------------------------------------------------------

/// Async `<bus_dir>/dp.sock` server running inside `agent-busd`.
pub struct DpIpcServer {
    path: PathBuf,
    shutdown_tx: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
    _guard: DpSocketGuard,
}

impl DpIpcServer {
    /// Binds `<bus_dir>/dp.sock` (mode `0600`, `0700` dir) and starts serving
    /// local IPC requests against `endpoint`.
    pub fn bind(sock_path: &Path, endpoint: DpEndpoint) -> anyhow::Result<Self> {
        let (listener, guard) = bind_dp_socket(sock_path)?;
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let resolver_gen = Arc::new(AtomicU64::new(0));
        let nudge_gen = Arc::new(AtomicU64::new(0));

        let task = tokio::spawn(async move {
            loop {
                if *shutdown_rx.borrow() {
                    break;
                }
                let accepted = tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    res = listener.accept() => res,
                };
                let (sock, _) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::debug!(error = %e, "dp.sock accept error");
                        continue;
                    }
                };
                if let Err(e) = verify_peer_uid(sock.as_raw_fd()) {
                    tracing::warn!(error = %e, "dp.sock rejected connection with wrong UID");
                    continue;
                }
                let ep = endpoint.clone();
                let shut = shutdown_rx.clone();
                let r_gen = Arc::clone(&resolver_gen);
                let n_gen = Arc::clone(&nudge_gen);
                tokio::spawn(async move {
                    handle_ipc_connection(sock, ep, shut, r_gen, n_gen).await;
                });
            }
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
            let (resp, maybe_fd) = reply_rx.await.map_err(|_| {
                StreamDialError::new(
                    StreamErrorCode::NotReady,
                    "data plane target resolver closed while resolving",
                )
            })?;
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
    let resolver = Arc::new(IpcTargetResolver {
        tx,
        pending: Arc::clone(&pending),
        next_id: AtomicU64::new(1),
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
            let _ = tx_reply.send((resp, fd));
        } else {
            drop(fd);
        }
    }

    if resolver_gen.load(Ordering::SeqCst) == my_gen {
        endpoint.set_resolver(None);
    }
    pending.lock().unwrap_or_else(|e| e.into_inner()).clear();
    writer.abort();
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
        let mut close_hooks: HashMap<u64, StreamCloseHook> = HashMap::new();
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
            match msg {
                DpIpcTargetReq::Resolve {
                    req_id,
                    verified_caller,
                    service,
                } => match resolver.connect(&verified_caller, &service) {
                    Ok(ResolvedService { stream, on_close }) => {
                        if let Some(hook) = on_close {
                            close_hooks.insert(req_id, hook);
                        }
                        let resp = DpIpcTargetResp {
                            req_id,
                            ok: true,
                            code: String::new(),
                            message: String::new(),
                        };
                        let bytes = serde_json::to_vec(&resp)?;
                        if send_fd_frame_blocking(&sock, &bytes, Some(stream.as_raw_fd())).is_err()
                        {
                            if let Some(hook) = close_hooks.remove(&req_id) {
                                hook("ipc_error", Duration::ZERO);
                            }
                            break;
                        }
                    }
                    Err(err) => {
                        let resp = DpIpcTargetResp {
                            req_id,
                            ok: false,
                            code: err.code.as_str().to_string(),
                            message: err.message,
                        };
                        let bytes = serde_json::to_vec(&resp)?;
                        if send_fd_frame_blocking(&sock, &bytes, None).is_err() {
                            break;
                        }
                    }
                },
                DpIpcTargetReq::Closed {
                    req_id,
                    reason,
                    duration_ms,
                } => {
                    if let Some(hook) = close_hooks.remove(&req_id) {
                        hook(&reason, Duration::from_millis(duration_ms));
                    }
                }
            }
        }

        // Flush any remaining open close hooks on channel disconnect.
        for (_, hook) in close_hooks.drain() {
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
