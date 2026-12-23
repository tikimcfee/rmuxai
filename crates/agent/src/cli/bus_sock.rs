//! Shared Unix-domain socket server helpers used by `bus_stream.rs` and
//! `bus_control.rs`: path/dir checks, `(dev, ino)` unlink guard, `flock`
//! restart handoff, non-blocking SIGPIPE-safe I/O, and the `poll(2)` +
//! `/dev/null` `EMFILE` reserve-FD accept loop.

use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

pub(crate) use agent_bus::check_socket_path_len;
pub(crate) use rmux_ipc::{SocketFile, drain_fd, signal_fd as wake_fd};

use super::signals::nonblocking_pipe;

/// Returns the absolute path `<bus_dir>/<filename>`.
pub(crate) fn bus_dir_file_path(bus_dir: &Path, filename: &str) -> PathBuf {
    let joined = bus_dir.join(filename);
    if joined.is_absolute() {
        return joined;
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(&joined))
        .unwrap_or(joined)
}

/// Validates `sock_path`'s length against `sun_path` and checks that its parent
/// directory is owned by this user with mode `0700`.
pub(crate) fn check_socket_dir_labeled(sock_path: &Path, what: &str) -> anyhow::Result<()> {
    check_socket_path_len(sock_path)?;
    let dir = match sock_path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    agent_termd::check_socket_dir(dir).map_err(|e| {
        anyhow::anyhow!(
            "refusing to serve {what} in {}: {e:#} (make it a directory of yours with mode 0700)",
            dir.display()
        )
    })
}

/// Binds `path` for serving: in a verified `0700` owner-UID directory (via
/// `rmux_ipc::bind_atomic_unix_socket`), in place of a dead stale socket, mode
/// `0600`, atomically renamed into place so watchers never observe a
/// bind-to-listen `ECONNREFUSED` window.
pub(crate) fn bind_socket_labeled(
    path: &Path,
    what: &str,
) -> anyhow::Result<(UnixListener, SocketFile)> {
    rmux_ipc::bind_atomic_unix_socket(path, what).map_err(anyhow::Error::from)
}

pub(crate) fn open_lock_file(lock_path: &Path) -> anyhow::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(lock_path)
        .map_err(|e| anyhow::anyhow!("opening {}: {e}", lock_path.display()))
}

pub(crate) enum LockAttempt {
    Acquired(std::fs::File),
    Contended(std::fs::File),
}

pub(crate) fn try_flock_nonblocking(file: std::fs::File) -> anyhow::Result<LockAttempt> {
    // SAFETY: exclusive non-blocking flock on an owned open file descriptor.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        return Ok(LockAttempt::Acquired(file));
    }
    let err = io::Error::last_os_error();
    if err.kind() == io::ErrorKind::WouldBlock {
        return Ok(LockAttempt::Contended(file));
    }
    Err(anyhow::anyhow!("locking socket lock file: {err}"))
}

pub(crate) fn flock_blocking(file: &std::fs::File) -> io::Result<()> {
    loop {
        // SAFETY: exclusive blocking flock on an owned open file descriptor.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }
}

/// Waits for a contended advisory `flock` to be acquired by a helper thread or
/// for `stop` (signaled on `stop_wake_rd`) to cancel the handoff. Returns
/// `Some(lock_file)` once acquired, or `None` if stopped/failed before handoff.
pub(crate) fn wait_for_contended_lock(
    lock_file: std::fs::File,
    lock_thread_name: &str,
    stop_wake_rd: RawFd,
    stop: &Arc<AtomicBool>,
) -> anyhow::Result<Option<std::fs::File>> {
    let (acq_rd, acq_wr) = nonblocking_pipe()?;
    let acquired_slot: Arc<Mutex<(bool, Option<std::fs::File>)>> =
        Arc::new(Mutex::new((false, None)));
    let slot_waiter = Arc::clone(&acquired_slot);
    let stop_waiter = Arc::clone(stop);
    let waiter = std::thread::Builder::new()
        .name(lock_thread_name.to_string())
        .spawn(move || {
            if flock_blocking(&lock_file).is_ok() {
                let mut guard = slot_waiter.lock().unwrap();
                if !guard.0 && !stop_waiter.load(Ordering::SeqCst) {
                    guard.1 = Some(lock_file);
                }
            }
            wake_fd(acq_wr.as_raw_fd());
            drop(acq_wr);
        })
        .map_err(|e| anyhow::anyhow!("spawning {lock_thread_name} thread: {e}"))?;

    let mut fds = [
        libc::pollfd {
            fd: acq_rd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: stop_wake_rd,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let mut got_lock = false;
    while !stop.load(Ordering::SeqCst) {
        // SAFETY: valid 2-element pollfd array for owned pipe fds.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if fds[1].revents != 0 {
            drain_fd(stop_wake_rd);
            if stop.load(Ordering::SeqCst) {
                break;
            }
        }
        if fds[0].revents != 0 {
            drain_fd(acq_rd.as_raw_fd());
            got_lock = true;
            break;
        }
    }
    drop(acq_rd);
    if !got_lock || stop.load(Ordering::SeqCst) {
        let mut guard = acquired_slot.lock().unwrap();
        guard.0 = true;
        guard.1.take();
        return Ok(None);
    }
    let _ = waiter.join();
    Ok(acquired_slot.lock().unwrap().1.take())
}

/// Tracks active connection handler threads for a socket server so shutdown
/// waits for every handler to exit and an EMFILE-paused accept loop wakes when
/// any connection closes.
#[derive(Clone)]
pub(crate) struct ActiveConns {
    pub(crate) state: Arc<(Mutex<usize>, Condvar)>,
    pub(crate) close_seq: Arc<AtomicU64>,
    pub(crate) accept_wake_wr: Arc<OwnedFd>,
}

impl ActiveConns {
    pub(crate) fn new(accept_wake_wr: Arc<OwnedFd>) -> Self {
        Self::with_state(
            accept_wake_wr,
            Arc::new((Mutex::new(0usize), Condvar::new())),
        )
    }

    pub(crate) fn with_state(
        accept_wake_wr: Arc<OwnedFd>,
        state: Arc<(Mutex<usize>, Condvar)>,
    ) -> Self {
        Self {
            state,
            close_seq: Arc::new(AtomicU64::new(0)),
            accept_wake_wr,
        }
    }

    pub(crate) fn enter(&self) -> ConnGuard {
        let mut n = self.state.0.lock().unwrap();
        *n += 1;
        self.state.1.notify_all();
        ConnGuard {
            conns: self.clone(),
        }
    }

    pub(crate) fn try_enter(&self, max: usize) -> Option<ConnGuard> {
        let mut n = self.state.0.lock().unwrap();
        if *n >= max {
            return None;
        }
        *n += 1;
        self.state.1.notify_all();
        Some(ConnGuard {
            conns: self.clone(),
        })
    }

    pub(crate) fn wait_zero(&self) {
        let (lock, cv) = &*self.state;
        let mut active = lock.lock().unwrap();
        while *active > 0 {
            active = cv.wait(active).unwrap();
        }
    }
}

pub(crate) struct ConnGuard {
    conns: ActiveConns,
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        let mut n = self.conns.state.0.lock().unwrap();
        *n = n.saturating_sub(1);
        self.conns.state.1.notify_all();
        drop(n);
        self.conns.close_seq.fetch_add(1, Ordering::Release);
        wake_fd(self.conns.accept_wake_wr.as_raw_fd());
    }
}

pub(crate) struct AcceptLoopConfig<'a> {
    pub(crate) label: &'a str,
    pub(crate) emfile_reply: &'a [u8],
}

pub(crate) struct AcceptLoopHooks<A, R, H, P> {
    pub(crate) accept_fn: A,
    pub(crate) open_reserve: R,
    pub(crate) on_accept: H,
    pub(crate) on_poll: P,
}

/// Event-driven `poll(2)` accept loop with UID peer verification and the
/// `/dev/null` reserve-FD trick for `EMFILE`/`ENFILE` (zero timers, zero
/// busy-spin).
pub(crate) fn run_accept_loop<A, R, H, P>(
    listener: &UnixListener,
    accept_wake_rd: &OwnedFd,
    stop: &AtomicBool,
    conn_state: &Arc<(Mutex<usize>, Condvar)>,
    conn_close_seq: &AtomicU64,
    cfg: AcceptLoopConfig<'_>,
    mut hooks: AcceptLoopHooks<A, R, H, P>,
) where
    A: FnMut(&UnixListener) -> io::Result<(UnixStream, std::os::unix::net::SocketAddr)>,
    R: FnMut() -> Option<std::fs::File>,
    H: FnMut(UnixStream),
    P: FnMut(),
{
    let mut reserve_fd = (hooks.open_reserve)();
    let mut accept_paused = false;
    let mut logged_emfile = false;
    let mut last_seen_close_seq = conn_close_seq.load(Ordering::Acquire);
    let mut fds = [
        libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: accept_wake_rd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    while !stop.load(Ordering::SeqCst) {
        (hooks.on_poll)();
        fds[0].revents = 0;
        fds[1].revents = 0;
        // SAFETY: valid 2-element pollfd array on owned open fds (or -1 while paused).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if fds[1].revents != 0 {
            drain_fd(accept_wake_rd.as_raw_fd());
            if stop.load(Ordering::SeqCst) {
                break;
            }
            let reopened_spare = if reserve_fd.is_none() {
                reserve_fd = (hooks.open_reserve)();
                reserve_fd.is_some()
            } else {
                false
            };
            let close_seq = conn_close_seq.load(Ordering::Acquire);
            let conn_closed = close_seq != last_seen_close_seq;
            last_seen_close_seq = close_seq;
            if accept_paused && (reopened_spare || conn_closed) {
                accept_paused = false;
                fds[0].fd = listener.as_raw_fd();
            }
        }
        if fds[0].revents != 0 {
            loop {
                match (hooks.accept_fn)(listener) {
                    Ok((sock, _)) => {
                        logged_emfile = false;
                        if reserve_fd.is_none() {
                            reserve_fd = (hooks.open_reserve)();
                        }
                        if agent_termd::verify_peer_creds(&sock).is_err() {
                            continue;
                        }
                        (hooks.on_accept)(sock);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) if matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) => {
                        if !logged_emfile {
                            logged_emfile = true;
                            eprintln!("agent bus: {} accept hit fd limit ({e})", cfg.label);
                        }
                        let active = *conn_state.0.lock().unwrap();
                        if active > 0 {
                            accept_paused = true;
                            fds[0].fd = -1;
                        } else if let Some(spare) = reserve_fd.take() {
                            drop(spare);
                            if let Ok((sock, _)) = (hooks.accept_fn)(listener) {
                                if agent_termd::verify_peer_creds(&sock).is_ok()
                                    && configure_nosigpipe(&sock).is_ok()
                                {
                                    let _ = send_nosigpipe(&sock, cfg.emfile_reply);
                                }
                                drop(sock);
                            }
                            reserve_fd = (hooks.open_reserve)();
                            if reserve_fd.is_none() {
                                accept_paused = true;
                                fds[0].fd = -1;
                            }
                        } else {
                            accept_paused = true;
                            fds[0].fd = -1;
                        }
                        break;
                    }
                    Err(_) => break,
                }
            }
        }
    }
    drop(reserve_fd);
}

pub(crate) fn configure_nosigpipe(sock: &UnixStream) -> io::Result<()> {
    sock.set_nonblocking(true)?;
    rmux_ipc::configure_nosigpipe_fd(sock.as_raw_fd())
}

/// Configures a `control.sock` peer socket non-blocking and SIGPIPE-safe.
pub(crate) fn configure_control_sock(sock: &UnixStream) -> io::Result<bool> {
    sock.set_nonblocking(true)?;
    rmux_ipc::configure_nosigpipe_if_connected_fd(sock.as_raw_fd())
}

pub(crate) fn send_nosigpipe(sock: &UnixStream, buf: &[u8]) -> io::Result<usize> {
    rmux_ipc::send_nosigpipe_fd(sock.as_raw_fd(), buf, true)
}

/// Writes a short JSON response line non-blockingly, waking on `POLLOUT` or
/// `stop_rd` (zero timers, zero SIGPIPE).
pub(crate) fn write_reply_line(
    sock: &UnixStream,
    line: &[u8],
    stop_rd: RawFd,
    stop: &AtomicBool,
) -> bool {
    let mut off = 0usize;
    while off < line.len() {
        if stop.load(Ordering::SeqCst) {
            return false;
        }
        match send_nosigpipe(sock, &line[off..]) {
            Ok(0) => return false,
            Ok(n) => off += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let mut fds = [
                    libc::pollfd {
                        fd: sock.as_raw_fd(),
                        events: libc::POLLOUT,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd: stop_rd,
                        events: libc::POLLIN,
                        revents: 0,
                    },
                ];
                // SAFETY: valid 2-element pollfd array.
                let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) };
                if rc < 0 {
                    if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return false;
                }
                if fds[1].revents != 0 || (fds[0].revents & (libc::POLLERR | libc::POLLHUP)) != 0 {
                    return false;
                }
            }
            Err(_) => return false,
        }
    }
    true
}

pub(crate) enum HeaderRead {
    Line { line: Vec<u8>, leftover: Vec<u8> },
    TooLong,
    Closed,
}

/// Reads an initial `\n`-terminated JSON header up to `max_len` bytes without
/// losing any bytes pipelined after `\n`, wakeable immediately on `stop_rd`.
pub(crate) fn read_header_line(
    sock: &UnixStream,
    max_len: usize,
    stop_rd: RawFd,
    stop: &AtomicBool,
) -> HeaderRead {
    let mut buf = Vec::with_capacity(256);
    let mut tmp = [0u8; 512];
    loop {
        if stop.load(Ordering::SeqCst) {
            return HeaderRead::Closed;
        }
        // SAFETY: non-blocking recv on owned socket fd into stack buffer.
        let n = unsafe {
            libc::recv(
                sock.as_raw_fd(),
                tmp.as_mut_ptr().cast(),
                tmp.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n > 0 {
            let chunk = &tmp[..n as usize];
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                if buf.len() + pos > max_len {
                    return HeaderRead::TooLong;
                }
                buf.extend_from_slice(&chunk[..pos]);
                if buf.last() == Some(&b'\r') {
                    buf.pop();
                }
                let leftover = chunk[pos + 1..].to_vec();
                return HeaderRead::Line {
                    line: buf,
                    leftover,
                };
            }
            if buf.len() + chunk.len() > max_len {
                return HeaderRead::TooLong;
            }
            buf.extend_from_slice(chunk);
            continue;
        }
        if n == 0 {
            return HeaderRead::Closed;
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() != io::ErrorKind::WouldBlock {
            return HeaderRead::Closed;
        }
        let mut fds = [
            libc::pollfd {
                fd: sock.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return HeaderRead::Closed;
        }
        if fds[1].revents != 0 {
            return HeaderRead::Closed;
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
            return HeaderRead::Closed;
        }
    }
}

/// Portable write-side-closed check distinguishing a client's write half-close
/// (`shutdown(SHUT_WR)`) from a full peer `close()`.
pub(crate) fn is_peer_write_closed(sock: &UnixStream) -> bool {
    rmux_ipc::is_peer_write_closed_fd(sock.as_raw_fd())
}

/// On macOS, waits for either `sock` to become writable (or report peer read
/// close via `EV_EOF`) or `wake_rd` to become readable, without spinning on a
/// permanent `POLLHUP` left by peer `shutdown(SHUT_WR)`. Returns `Ok(true)`
/// when `EVFILT_WRITE` observed `EV_EOF` (peer closed its read side).
#[cfg(target_os = "macos")]
pub(crate) fn wait_write_or_wake_macos(sock: &UnixStream, wake_rd: RawFd) -> io::Result<bool> {
    // SAFETY: scratch kqueue fd waiting for write readiness or wake pipe.
    let kq_raw = unsafe { libc::kqueue() };
    if kq_raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: freshly created owned kqueue fd.
    let kq = unsafe { <OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(kq_raw) };
    let changes = [
        libc::kevent {
            ident: sock.as_raw_fd() as usize,
            filter: libc::EVFILT_WRITE,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        },
        libc::kevent {
            ident: wake_rd as usize,
            filter: libc::EVFILT_READ,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        },
    ];
    let mut events = [
        libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        },
        libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        },
    ];
    // SAFETY: valid kevent arrays on owned kqueue fd, blocking until an event arrives.
    let rc = unsafe {
        libc::kevent(
            kq.as_raw_fd(),
            changes.as_ptr(),
            changes.len() as libc::c_int,
            events.as_mut_ptr(),
            events.len() as libc::c_int,
            std::ptr::null(),
        )
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut peer_closed = false;
    for ev in &events[..(rc as usize)] {
        if ev.filter == libc::EVFILT_WRITE && (ev.flags & libc::EV_EOF) != 0 {
            peer_closed = true;
        }
    }
    Ok(peer_closed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::time::{Duration, Instant};

    #[test]
    fn bind_socket_atomic_rename_connects_on_first_dir_event_without_econnrefused() {
        let dir = crate::cli::testenv::socket_temp_dir("bsock-", "control.sock");
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let sock_path = dir.path().join("control.sock");

        // Plant a stale temp socket from an earlier crashed bind to prove start
        // cleans it up automatically.
        let stale_tmp = dir.path().join(".control.sock.999999");
        {
            let _l = UnixListener::bind(&stale_tmp).unwrap();
        }
        assert!(stale_tmp.exists());

        // Watch `dir` from a client thread BEFORE `bind_socket_labeled` runs,
        // trying `UnixStream::connect(&sock_path)` on every directory wake and
        // asserting we NEVER observe `ConnectionRefused`.
        let mut watcher = super::super::bus_dir_watch::BusDirWatcher::open(dir.path());
        let watch_fd = watcher.raw_fd().expect("BusDirWatcher fd");
        let (armed_tx, armed_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let sock_for_client = sock_path.clone();

        let client = std::thread::spawn(move || {
            armed_tx.send(()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                match UnixStream::connect(&sock_for_client) {
                    Ok(stream) => {
                        let _ = done_tx.send(());
                        return stream;
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => panic!(
                        "client observed unexpected error while waiting for renamed socket (expected NotFound or Ok, never ECONNREFUSED): {e}"
                    ),
                }
                let left = deadline.saturating_duration_since(Instant::now());
                assert!(!left.is_zero(), "timed out waiting for control.sock event");
                let ms = libc::c_int::try_from(left.as_micros().div_ceil(1000))
                    .unwrap_or(libc::c_int::MAX);
                let mut pfd = libc::pollfd {
                    fd: watch_fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: valid pollfd on watcher fd.
                let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
                assert!(rc > 0, "dir watcher poll did not wake on rename");
                watcher.drain_events(pfd.revents);
            }
        });

        armed_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("client watcher armed");

        let (listener, sock_file) = bind_socket_labeled(&sock_path, "bus control").unwrap();
        assert!(!stale_tmp.exists(), "stale temp socket must be cleaned up");
        let meta = std::fs::symlink_metadata(&sock_path).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        assert_eq!((meta.dev(), meta.ino()), sock_file.dev_ino());

        // Client connects on the directory rename event and server accepts it.
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("client should connect immediately on rename event");
        let (_accepted, _) = listener.accept().expect("accept client connection");
        let _client_stream = client.join().unwrap();

        // Dropping `sock_file` removes `control.sock` because `(dev, ino)` matches.
        drop(listener);
        drop(sock_file);
        assert!(!sock_path.exists());
    }
}
