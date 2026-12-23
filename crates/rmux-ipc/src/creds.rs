//! Kernel UID/PID and Unix-domain socket peer-credential verification.

use std::io::{self, ErrorKind};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;

/// Returns the current process's real user ID (`getuid(2)`).
#[must_use]
pub fn current_uid() -> u32 {
    // SAFETY: POSIX `getuid` takes no arguments, is thread-safe, and cannot fail.
    unsafe { libc::getuid() }
}

/// Returns the current process's effective user ID (`geteuid(2)`).
#[must_use]
pub fn current_euid() -> u32 {
    // SAFETY: POSIX `geteuid` takes no arguments, is thread-safe, and cannot fail.
    unsafe { libc::geteuid() }
}

/// Queries the kernel-authenticated effective UID of the peer connected to raw
/// Unix socket descriptor `fd`.
///
/// Fails closed with [`ErrorKind::Unsupported`] on Unix targets without a
/// supported peer-credential syscall.
#[cfg(target_os = "linux")]
pub fn peer_uid_fd(fd: RawFd) -> io::Result<u32> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: `fd` is an open Unix domain socket descriptor, `cred` is writable
    // storage of `len` bytes, and `len` is validated after `getsockopt` returns 0.
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut cred).cast::<libc::c_void>(),
            &raw mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if len as usize != std::mem::size_of::<libc::ucred>() {
        return Err(io::Error::other("unexpected SO_PEERCRED length"));
    }
    if cred.uid == libc::uid_t::MAX {
        return Err(io::Error::new(
            ErrorKind::NotConnected,
            "SO_PEERCRED returned invalid UID sentinel for unconnected socket",
        ));
    }
    Ok(cred.uid)
}

/// Queries the kernel-authenticated effective UID of the peer connected to `fd`.
#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
))]
pub fn peer_uid_fd(fd: RawFd) -> io::Result<u32> {
    let mut euid: libc::uid_t = 0;
    let mut egid: libc::gid_t = 0;
    // SAFETY: `fd` is an open Unix domain socket descriptor, and `&raw mut euid`
    // / `&raw mut egid` are valid aligned out-pointers for `getpeereid`.
    let rc = unsafe { libc::getpeereid(fd, &raw mut euid, &raw mut egid) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(euid)
}

/// Fails closed on Unix targets without a supported peer-credential syscall.
#[cfg(not(any(
    target_os = "linux",
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
)))]
pub fn peer_uid_fd(_fd: RawFd) -> io::Result<u32> {
    Err(io::Error::new(
        ErrorKind::Unsupported,
        "peer UID verification is not supported on this platform",
    ))
}

/// Queries the kernel-authenticated effective UID of the peer connected to `stream`.
pub fn peer_uid(stream: &UnixStream) -> io::Result<u32> {
    peer_uid_fd(stream.as_raw_fd())
}

/// Queries the kernel-authenticated PID of the peer connected to raw Unix
/// socket descriptor `fd`.
#[cfg(target_os = "linux")]
pub fn peer_pid_fd(fd: RawFd) -> io::Result<u32> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: `fd` is an open Unix socket descriptor and `cred`/`len` are valid.
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&raw mut cred).cast::<libc::c_void>(),
            &raw mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if len as usize != std::mem::size_of::<libc::ucred>() {
        return Err(io::Error::other("unexpected SO_PEERCRED length"));
    }
    if cred.pid <= 0 {
        return Err(io::Error::new(
            ErrorKind::NotConnected,
            "SO_PEERCRED returned non-positive PID",
        ));
    }
    Ok(cred.pid as u32)
}

/// Queries the kernel-authenticated PID of the peer connected to `fd`.
#[cfg(target_os = "macos")]
pub fn peer_pid_fd(fd: RawFd) -> io::Result<u32> {
    let mut pid: libc::pid_t = 0;
    let mut len = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
    // SAFETY: `fd` is an open Unix socket descriptor and `pid`/`len` are valid.
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_LOCAL,
            libc::LOCAL_PEERPID,
            (&raw mut pid).cast::<libc::c_void>(),
            &raw mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if len as usize != std::mem::size_of::<libc::pid_t>() || pid <= 0 {
        return Err(io::Error::new(
            ErrorKind::NotConnected,
            "LOCAL_PEERPID returned invalid PID",
        ));
    }
    Ok(pid as u32)
}

/// Fails closed on Unix targets without a supported peer-PID syscall.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn peer_pid_fd(_fd: RawFd) -> io::Result<u32> {
    Err(io::Error::new(
        ErrorKind::Unsupported,
        "peer PID query is not supported on this platform",
    ))
}

/// Queries the kernel-authenticated PID of the peer connected to `stream`.
pub fn peer_pid(stream: &UnixStream) -> io::Result<u32> {
    peer_pid_fd(stream.as_raw_fd())
}

/// Verifies that the peer connected to raw Unix socket descriptor `fd` belongs
/// to `expected_uid`.
///
/// Returns [`ErrorKind::PermissionDenied`] on mismatch and fails closed if
/// kernel credentials cannot be queried.
pub fn verify_peer_uid_fd(fd: RawFd, expected_uid: u32) -> io::Result<()> {
    let actual = peer_uid_fd(fd)?;
    if actual != expected_uid {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            format!("socket peer uid {actual} does not match expected uid {expected_uid}"),
        ));
    }
    Ok(())
}

/// Verifies that the peer connected to `stream` belongs to `expected_uid`.
pub fn verify_peer_uid(stream: &UnixStream, expected_uid: u32) -> io::Result<()> {
    verify_peer_uid_fd(stream.as_raw_fd(), expected_uid)
}

/// Verifies that the peer connected to raw Unix socket descriptor `fd` belongs
/// to the current process's effective UID ([`current_euid`]).
pub fn verify_peer_euid_fd(fd: RawFd) -> io::Result<()> {
    verify_peer_uid_fd(fd, current_euid())
}

/// Verifies that the peer connected to `stream` belongs to [`current_euid`].
pub fn verify_peer_euid(stream: &UnixStream) -> io::Result<()> {
    verify_peer_uid_fd(stream.as_raw_fd(), current_euid())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_uid_and_pid_match_current_process_on_socketpair() {
        let (a, _b) = UnixStream::pair().expect("socketpair");
        let euid = current_euid();
        assert_eq!(peer_uid(&a).expect("peer_uid"), euid);
        assert!(verify_peer_uid(&a, euid).is_ok());
        assert!(verify_peer_euid(&a).is_ok());
        assert_eq!(peer_pid(&a).expect("peer_pid"), std::process::id());

        let foreign = if euid == u32::MAX { 0 } else { euid + 1 };
        let err = verify_peer_uid(&a, foreign).expect_err("foreign uid must fail");
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    }
}
