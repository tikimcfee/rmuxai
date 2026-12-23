//! Hardened local Unix-domain IPC primitives shared across `rmuxai` and display/host
//! crates (`local-sock`, `g3d-desk`, etc.).
//!
//! Strictly `libc`-only on Unix: zero serialization crates, zero async runtime,
//! zero polling timers.

#[cfg(unix)]
pub mod creds;
pub mod dir;
#[cfg(unix)]
pub mod fd_pass;
pub mod fs_watch;
#[cfg(unix)]
pub mod pipe;
#[cfg(unix)]
pub mod server;
#[cfg(unix)]
pub mod sock;

#[cfg(unix)]
pub use creds::{
    current_euid, current_uid, peer_pid, peer_pid_fd, peer_uid, peer_uid_fd, verify_peer_euid,
    verify_peer_euid_fd, verify_peer_uid, verify_peer_uid_fd,
};
pub use dir::{
    check_replaceable, ensure_private_dir, ensure_trusted_output_parent, read_bounded,
    sweep_stale_tmp_files, verify_existing_private_dir, write_atomic,
};
#[cfg(unix)]
pub use dir::{
    check_socket_dir, check_socket_parent, check_socket_path_len, ensure_socket_dir,
    ensure_socket_parent, max_socket_path_len, sun_path_size,
};
#[cfg(unix)]
pub use fd_pass::{
    MAX_PASS_FDS, recv_one_fd, recv_split_pair, recv_with_fds, recv_with_fds_fd, send_all_with_fds,
    send_split_pair, send_with_fds, send_with_fds_fd,
};
pub use fs_watch::PathWatcher;
#[cfg(unix)]
pub use fs_watch::{BusDirWatcher, EntryFilter, SocketWatcher, WatchEvent, WatchWake};
#[cfg(unix)]
pub use pipe::{SelfPipe, drain_fd, drain_fd_eof, signal_fd};
#[cfg(unix)]
pub use server::{
    AcceptConfig, AcceptHandler, AcceptLoopHandle, AcceptLoopState, BindError, BindOptions,
    BoundSocket, ClientSlotGuard, SocketFile, SocketLock, bind_atomic_unix_socket,
    is_fatal_listener_error, is_transient_peer_accept_error, lock_file_path, run_accept_loop,
};
#[cfg(unix)]
pub use sock::{
    configure_nosigpipe_fd, configure_nosigpipe_if_connected_fd, is_peer_write_closed_fd,
    read_exact_eintr, read_line_exact_deadline, read_line_exact_deadline_or_stop,
    read_line_with_fds_deadline, send_nosigpipe_fd, write_all_deadline,
};

/// Cached hostname of the local machine (`gethostname(2)` on Unix, falling back to `HOSTNAME`).
#[must_use]
pub fn local_machine_hostname() -> Option<&'static str> {
    static HOST: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    HOST.get_or_init(detect_local_hostname).as_deref()
}

fn detect_local_hostname() -> Option<String> {
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        // SAFETY: `buf` is valid writable storage of length `buf.len()`; `gethostname` writes at
        // most `buf.len()` bytes and we search for NUL within `buf.len()`.
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
        if rc == 0 {
            let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            if let Ok(s) = std::str::from_utf8(&buf[..end]) {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_owned());
                }
            }
        }
    }
    std::env::var("HOSTNAME")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_machine_hostname_returns_non_empty_consistent_value() {
        let first = local_machine_hostname();
        let second = local_machine_hostname();
        assert_eq!(first, second);
        if let Some(h) = first {
            assert!(!h.is_empty());
            assert!(!h.contains('\0'));
        }
    }
}
