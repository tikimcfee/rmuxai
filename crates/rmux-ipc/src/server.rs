//! Advisory socket locks, atomic temp-bind+rename Unix socket publishing with
//! `(dev, ino)` unlink protection, and an event-driven EMFILE-safe `poll(2)`
//! accept loop.

use std::collections::BTreeSet;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::thread;
use std::time::Duration;

use crate::creds::{current_euid, verify_peer_uid};
use crate::dir::{check_socket_parent, check_socket_path_len, ensure_socket_parent};
use crate::pipe::{SelfPipe, drain_fd, signal_fd};

/// Lightweight RAII guard that removes a bound Unix socket on drop ONLY if the
/// file at `path` is still a socket with the exact `(dev, ino)` we created.
#[derive(Debug)]
pub struct SocketFile {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl SocketFile {
    /// Returns the socket path protected by this guard.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the `(dev, ino)` recorded when the socket was bound.
    #[must_use]
    pub const fn dev_ino(&self) -> (u64, u64) {
        (self.dev, self.ino)
    }

    fn ours(&self) -> bool {
        fs::symlink_metadata(&self.path)
            .is_ok_and(|m| m.file_type().is_socket() && m.dev() == self.dev && m.ino() == self.ino)
    }
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        if self.ours() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

static TMP_SOCK_SEQ: AtomicU64 = AtomicU64::new(0);
const COMPACT_TMP_PREFIX: &str = ".rs.";
const LEGACY_COMPACT_TMP_PREFIX: &str = ".bs.";

fn pid_is_alive(pid: u32) -> bool {
    if pid == 0 || pid > libc::pid_t::MAX as u32 {
        return false;
    }
    // SAFETY: `kill(pid, 0)` only checks process existence without sending a signal.
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn parse_temp_socket_pid(name: &str, named_prefix: &str) -> Option<u32> {
    if let Some(rest) = name.strip_prefix(named_prefix) {
        return rest.split('.').next()?.parse::<u32>().ok();
    }
    if let Some(rest) = name.strip_prefix(COMPACT_TMP_PREFIX) {
        let mut parts = rest.split('.');
        let first = parts.next()?;
        // Compact format `.rs.<pid_hex>.<seq>`: only treat as PID when a `.seq` follows.
        if parts.next().is_some() {
            return u32::from_str_radix(first, 16).ok();
        }
    }
    None
}

fn cleanup_stale_temp_sockets(dir: &Path, file_name: &str) {
    let named_prefix = format!(".{file_name}.");
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(&named_prefix)
            && !name.starts_with(COMPACT_TMP_PREFIX)
            && !name.starts_with(LEGACY_COMPACT_TMP_PREFIX)
        {
            continue;
        }
        // Never unlink a temp socket owned by another live process (prevents a
        // startup race between `bind` and `listen` across concurrent daemons).
        if let Some(pid) = parse_temp_socket_pid(&name, &named_prefix) {
            if pid_is_alive(pid) {
                continue;
            }
            let p = entry.path();
            if fs::symlink_metadata(&p).is_ok_and(|m| m.file_type().is_socket()) {
                let _ = fs::remove_file(&p);
            }
            continue;
        }
        let p = entry.path();
        if fs::symlink_metadata(&p).is_ok_and(|m| m.file_type().is_socket())
            && matches!(
                UnixStream::connect(&p),
                Err(e) if e.kind() == ErrorKind::ConnectionRefused
            )
        {
            let _ = fs::remove_file(&p);
        }
    }
}

fn temp_socket_path(dir: &Path, file_name: &str) -> io::Result<PathBuf> {
    let pid = std::process::id();
    let seq = TMP_SOCK_SEQ.fetch_add(1, Ordering::Relaxed);
    let named = if seq == 0 {
        dir.join(format!(".{file_name}.{pid}"))
    } else {
        dir.join(format!(".{file_name}.{pid}.{seq}"))
    };
    if check_socket_path_len(&named).is_ok() {
        return Ok(named);
    }
    let compact = dir.join(format!("{COMPACT_TMP_PREFIX}{pid:x}.{seq}"));
    check_socket_path_len(&compact)?;
    Ok(compact)
}

/// Validates `path`'s `sun_path` length and hardened `0700` owner-UID parent
/// directory (via `O_NOFOLLOW` + `fstat` + ancestor walk), safely removes a
/// dead stale socket (never clobbering a live listener or non-socket file),
/// binds + listens + `chmod 0600` on a sibling temp socket, and atomically
/// `rename(2)`s it into `path` so directory watchers never see a bind-to-listen
/// `ECONNREFUSED` race window.
pub fn bind_atomic_unix_socket(
    path: impl AsRef<Path>,
    label: &str,
) -> io::Result<(UnixListener, SocketFile)> {
    let path = path.as_ref();
    check_socket_path_len(path)?;
    check_socket_parent(path, current_euid()).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "refusing to serve {label} at {}: {e} (parent directory must be owned by you with mode 0700)",
                path.display()
            ),
        )
    })?;
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .ok_or_else(|| {
            io::Error::new(
                ErrorKind::InvalidInput,
                format!("socket path {} has no file name", path.display()),
            )
        })?;

    match fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_socket() => match UnixStream::connect(path) {
            Ok(_) => {
                return Err(io::Error::new(
                    ErrorKind::AddrInUse,
                    format!("something already serves on {}", path.display()),
                ));
            }
            Err(e) if e.kind() == ErrorKind::ConnectionRefused => {
                fs::remove_file(path).map_err(|re| {
                    io::Error::new(
                        re.kind(),
                        format!("removing stale socket {}: {re}", path.display()),
                    )
                })?;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => {
                return Err(io::Error::new(
                    e.kind(),
                    format!(
                        "{} is a socket that may be in use (connecting to it: {e})",
                        path.display()
                    ),
                ));
            }
        },
        Ok(_) => {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("{} exists and isn't a socket", path.display()),
            ));
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }

    cleanup_stale_temp_sockets(dir, &file_name);
    let tmp_path = temp_socket_path(dir, &file_name)?;
    let listener = UnixListener::bind(&tmp_path)
        .map_err(|e| io::Error::new(e.kind(), format!("listening on {}: {e}", path.display())))?;
    let meta = fs::symlink_metadata(&tmp_path)?;
    let mut file = SocketFile {
        path: tmp_path.clone(),
        dev: meta.dev(),
        ino: meta.ino(),
    };
    fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
    fs::rename(&tmp_path, path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "publishing socket {} from {}: {e}",
                path.display(),
                tmp_path.display()
            ),
        )
    })?;
    file.path = path.to_path_buf();
    Ok((listener, file))
}

/// Error returned while acquiring a lock or binding a private Unix-domain socket.
#[derive(Debug)]
pub enum BindError {
    /// The socket path's parent directory failed private-directory validation or creation.
    UnsafeParent(io::Error),
    /// An existing non-socket file or symlink occupies the target socket path.
    NotASocket(PathBuf),
    /// Another live server already holds the lock or answers on the socket.
    AlreadyRunning { path: PathBuf },
    /// Opening or locking `<socket>.lock` failed.
    Lock { path: PathBuf, source: io::Error },
    /// Underlying filesystem or socket I/O error.
    Io(io::Error),
}

impl fmt::Display for BindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsafeParent(e) => write!(f, "unsafe socket parent directory: {e}"),
            Self::NotASocket(p) => write!(f, "refusing to replace non-socket path {}", p.display()),
            Self::AlreadyRunning { path } => {
                write!(
                    f,
                    "socket already has an active listener at {}",
                    path.display()
                )
            }
            Self::Lock { path, source } => {
                write!(f, "failed locking {}: {source}", path.display())
            }
            Self::Io(e) => write!(f, "socket I/O error: {e}"),
        }
    }
}

impl std::error::Error for BindError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnsafeParent(e) | Self::Io(e) | Self::Lock { source: e, .. } => Some(e),
            Self::NotASocket(_) | Self::AlreadyRunning { .. } => None,
        }
    }
}

/// Computes the advisory lock file path `<socket>.lock` beside `socket_path`.
#[must_use]
pub fn lock_file_path(socket_path: &Path) -> PathBuf {
    let mut os = socket_path.as_os_str().to_owned();
    os.push(".lock");
    PathBuf::from(os)
}

/// Advisory exclusive `flock(2)` guard on `<socket>.lock`.
///
/// The lock file itself is never unlinked on drop so concurrent binders always contend on the
/// same inode.
#[derive(Debug)]
pub struct SocketLock {
    _file: File,
}

impl SocketLock {
    /// Acquires an exclusive non-blocking `flock(2)` on `<socket_path>.lock`, creating it `0o600`.
    pub fn acquire(socket_path: &Path) -> Result<Self, BindError> {
        let lock_path = lock_file_path(socket_path);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&lock_path)
            .map_err(|source| BindError::Lock {
                path: lock_path.clone(),
                source,
            })?;

        let meta = file.metadata().map_err(|source| BindError::Lock {
            path: lock_path.clone(),
            source,
        })?;
        if !meta.file_type().is_file() {
            return Err(BindError::Lock {
                path: lock_path,
                source: io::Error::new(ErrorKind::InvalidInput, "lock path is not a regular file"),
            });
        }
        let _ = file.set_permissions(fs::Permissions::from_mode(0o600));

        loop {
            // SAFETY: `file` owns an open descriptor and `LOCK_EX | LOCK_NB` is a valid `flock` op.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc == 0 {
                return Ok(Self { _file: file });
            }
            let err = io::Error::last_os_error();
            match err.kind() {
                ErrorKind::Interrupted => continue,
                ErrorKind::WouldBlock => {
                    return Err(BindError::AlreadyRunning {
                        path: socket_path.to_path_buf(),
                    });
                }
                _ => {
                    return Err(BindError::Lock {
                        path: lock_path,
                        source: err,
                    });
                }
            }
        }
    }
}

/// Options controlling [`BoundSocket::bind_private`].
#[derive(Clone, Copy, Debug)]
pub struct BindOptions {
    /// UID required to own the socket's `0700` parent directory.
    pub owner_uid: u32,
    /// Maximum wait when probing an existing pre-lock socket for liveness.
    pub probe_timeout: Duration,
}

impl Default for BindOptions {
    fn default() -> Self {
        Self {
            owner_uid: current_euid(),
            probe_timeout: Duration::from_secs(1),
        }
    }
}

enum Probe {
    Live,
    Dead,
    Unanswered,
    Failed(io::Error),
}

static PROBING: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

fn claim_probe(path: &Path) -> bool {
    PROBING
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(path.to_path_buf())
}

fn release_probe(path: &Path) {
    PROBING
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(path);
}

fn probe_socket(socket_path: &Path, wait: Duration) -> Probe {
    if !claim_probe(socket_path) {
        return Probe::Unanswered;
    }
    let (tx, rx) = mpsc::channel();
    let path = socket_path.to_path_buf();
    let spawned = thread::Builder::new()
        .name("rmux-ipc-probe".into())
        .spawn(move || {
            let _ = tx.send(UnixStream::connect(&path));
            release_probe(&path);
        });
    if spawned.is_err() {
        release_probe(socket_path);
        return Probe::Unanswered;
    }
    match rx.recv_timeout(wait) {
        Ok(Ok(_live)) => Probe::Live,
        Ok(Err(err))
            if matches!(
                err.kind(),
                ErrorKind::ConnectionRefused | ErrorKind::NotFound
            ) =>
        {
            Probe::Dead
        }
        Ok(Err(err)) => Probe::Failed(err),
        Err(_) => Probe::Unanswered,
    }
}

struct BindUnlinkGuard<'a> {
    path: &'a Path,
    armed: bool,
}

impl Drop for BindUnlinkGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(self.path);
        }
    }
}

/// A bound private (`0o600`) Unix-domain socket paired with its advisory lock and `(dev, ino)`
/// unlink guard.
#[derive(Debug)]
pub struct BoundSocket {
    listener: Option<UnixListener>,
    path: PathBuf,
    bound_dev_ino: (u64, u64),
    // Declared last so `Drop::drop` unlinks `path` BEFORE `_lock` releases `flock`.
    _lock: SocketLock,
}

impl BoundSocket {
    /// Validates/creates the private `0700` parent directory, rejects any non-socket at
    /// `socket_path`, acquires `<socket>.lock`, safely cleans up a dead stale socket, binds
    /// `socket_path` with mode `0o600`, and records its `(dev, ino)`.
    pub fn bind_private(
        socket_path: impl AsRef<Path>,
        opts: BindOptions,
    ) -> Result<Self, BindError> {
        let socket_path = socket_path.as_ref().to_path_buf();
        check_socket_path_len(&socket_path).map_err(BindError::Io)?;
        ensure_socket_parent(&socket_path, opts.owner_uid).map_err(BindError::UnsafeParent)?;

        if let Ok(meta) = fs::symlink_metadata(&socket_path)
            && !meta.file_type().is_socket()
        {
            return Err(BindError::NotASocket(socket_path));
        }

        let lock = SocketLock::acquire(&socket_path)?;

        match fs::symlink_metadata(&socket_path) {
            Ok(meta) => {
                if !meta.file_type().is_socket() {
                    return Err(BindError::NotASocket(socket_path));
                }
                match probe_socket(&socket_path, opts.probe_timeout) {
                    Probe::Live | Probe::Unanswered => {
                        return Err(BindError::AlreadyRunning { path: socket_path });
                    }
                    Probe::Dead => match fs::remove_file(&socket_path) {
                        Ok(()) => {}
                        Err(e) if e.kind() == ErrorKind::NotFound => {}
                        Err(e) => return Err(BindError::Io(e)),
                    },
                    Probe::Failed(err) => return Err(BindError::Io(err)),
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(BindError::Io(e)),
        }

        let listener = UnixListener::bind(&socket_path).map_err(BindError::Io)?;
        let mut guard = BindUnlinkGuard {
            path: &socket_path,
            armed: true,
        };
        fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))
            .map_err(BindError::Io)?;
        let meta = fs::symlink_metadata(&socket_path).map_err(BindError::Io)?;
        let bound_dev_ino = (meta.dev(), meta.ino());
        guard.armed = false;
        drop(guard);

        Ok(Self {
            listener: Some(listener),
            path: socket_path,
            bound_dev_ino,
            _lock: lock,
        })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub const fn dev_ino(&self) -> (u64, u64) {
        self.bound_dev_ino
    }

    pub fn take_listener(&mut self) -> Option<UnixListener> {
        self.listener.take()
    }

    #[must_use]
    pub fn listener(&self) -> Option<&UnixListener> {
        self.listener.as_ref()
    }
}

impl Drop for BoundSocket {
    fn drop(&mut self) {
        drop(self.listener.take());
        if let Ok(meta) = fs::symlink_metadata(&self.path)
            && meta.file_type().is_socket()
            && (meta.dev(), meta.ino()) == self.bound_dev_ino
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// RAII slot token handed to each accepted client handler. Dropping it decrements `active_clients`
/// and signals the accept loop's rearm pipe so an EMFILE-paused listener wakes immediately.
#[derive(Debug)]
pub struct ClientSlotGuard {
    active_clients: Arc<AtomicUsize>,
    rearm_wr: Arc<OwnedFd>,
}

impl Drop for ClientSlotGuard {
    fn drop(&mut self) {
        self.active_clients.fetch_sub(1, Ordering::AcqRel);
        signal_fd(self.rearm_wr.as_raw_fd());
    }
}

/// Control handle kept by the owning server to stop, inspect, or rearm [`run_accept_loop`].
#[derive(Debug)]
pub struct AcceptLoopHandle {
    shutdown: Arc<AtomicBool>,
    shutdown_wr: OwnedFd,
    shutdown_rd: Arc<OwnedFd>,
    rearm_wr: Arc<OwnedFd>,
    accept_alive: Arc<AtomicBool>,
    accept_paused: Arc<AtomicBool>,
    rearm_seq: Arc<AtomicU64>,
    active_clients: Arc<AtomicUsize>,
}

/// Half of the self-pipes moved into [`run_accept_loop`].
#[derive(Debug)]
pub struct AcceptLoopState {
    shutdown: Arc<AtomicBool>,
    shutdown_rd: Arc<OwnedFd>,
    rearm_rd: OwnedFd,
    rearm_wr: Arc<OwnedFd>,
    accept_alive: Arc<AtomicBool>,
    accept_paused: Arc<AtomicBool>,
    rearm_seq: Arc<AtomicU64>,
    active_clients: Arc<AtomicUsize>,
}

impl AcceptLoopHandle {
    /// Creates a matched `(AcceptLoopHandle, AcceptLoopState)` backed by two non-blocking
    /// `O_CLOEXEC` self-pipes (shutdown + client-done/rearm).
    pub fn pair() -> io::Result<(Self, AcceptLoopState)> {
        let (shutdown_rd, shutdown_wr) = SelfPipe::new()?.into_parts();
        let (rearm_rd, rearm_wr) = SelfPipe::new()?.into_parts();
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_rd = Arc::new(shutdown_rd);
        let rearm_wr = Arc::new(rearm_wr);
        let accept_alive = Arc::new(AtomicBool::new(true));
        let accept_paused = Arc::new(AtomicBool::new(false));
        let rearm_seq = Arc::new(AtomicU64::new(0));
        let active_clients = Arc::new(AtomicUsize::new(0));

        let handle = Self {
            shutdown: Arc::clone(&shutdown),
            shutdown_wr,
            shutdown_rd: Arc::clone(&shutdown_rd),
            rearm_wr: Arc::clone(&rearm_wr),
            accept_alive: Arc::clone(&accept_alive),
            accept_paused: Arc::clone(&accept_paused),
            rearm_seq: Arc::clone(&rearm_seq),
            active_clients: Arc::clone(&active_clients),
        };
        let state = AcceptLoopState {
            shutdown,
            shutdown_rd,
            rearm_rd,
            rearm_wr,
            accept_alive,
            accept_paused,
            rearm_seq,
            active_clients,
        };
        Ok((handle, state))
    }

    pub fn signal_shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        signal_fd(self.shutdown_wr.as_raw_fd());
    }

    pub fn rearm_if_paused(&self) {
        self.rearm_seq.fetch_add(1, Ordering::SeqCst);
        if self.accept_paused.load(Ordering::SeqCst) {
            signal_fd(self.rearm_wr.as_raw_fd());
        }
    }

    #[must_use]
    pub fn shutdown_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    #[must_use]
    pub fn shutdown_rd(&self) -> Arc<OwnedFd> {
        Arc::clone(&self.shutdown_rd)
    }

    #[must_use]
    pub fn is_alive(&self) -> bool {
        self.accept_alive.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn active_clients(&self) -> usize {
        self.active_clients.load(Ordering::Acquire)
    }
}

/// Configuration for [`run_accept_loop`].
#[derive(Clone, Copy, Debug)]
pub struct AcceptConfig {
    pub expected_uid: u32,
    pub max_clients: Option<usize>,
    pub nonblocking_streams: bool,
}

impl Default for AcceptConfig {
    fn default() -> Self {
        Self {
            expected_uid: current_euid(),
            max_clients: Some(32),
            nonblocking_streams: true,
        }
    }
}

fn open_reserve_fd() -> Option<OwnedFd> {
    // SAFETY: `c"/dev/null"` is a valid NUL-terminated static path.
    let fd = unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
    if fd < 0 {
        None
    } else {
        // SAFETY: `fd >= 0` is newly opened and uniquely owned here.
        Some(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// Returns `true` for per-peer transient `accept(2)` errors that should be skipped immediately.
#[must_use]
pub fn is_transient_peer_accept_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
    ) || matches!(
        err.raw_os_error(),
        Some(libc::ECONNABORTED | libc::ECONNRESET | libc::EPROTO)
    )
}

/// Returns `true` for fatal listener errors where retrying `accept(2)` can never succeed.
#[must_use]
pub fn is_fatal_listener_error(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::EBADF | libc::EINVAL | libc::ENOTSOCK | libc::EOPNOTSUPP)
    )
}

/// Callbacks invoked by [`run_accept_loop`] on the accept thread.
pub trait AcceptHandler {
    fn on_accept(&mut self, stream: UnixStream, slot: ClientSlotGuard);

    fn make_room(&mut self) -> bool {
        false
    }

    fn on_overflow(&mut self, stream: UnixStream) {
        let _ = stream.shutdown(Shutdown::Both);
    }

    fn on_reject(&mut self, stream: UnixStream, _err: io::Error) {
        let _ = stream.shutdown(Shutdown::Both);
    }

    fn on_reap(&mut self) {}

    fn on_warn(&mut self, _msg: &str) {}
}

enum ReserveFd {
    DevNull { _fd: OwnedFd },
    ClosedSocket { _fd: OwnedFd },
}

impl ReserveFd {
    fn open_devnull() -> Option<Self> {
        open_reserve_fd().map(|_fd| Self::DevNull { _fd })
    }

    fn restore_devnull(slot: &mut Option<Self>) {
        match slot {
            Some(Self::DevNull { .. }) => {}
            None => *slot = Self::open_devnull(),
            Some(Self::ClosedSocket { .. }) => {
                if let Some(devnull) = Self::open_devnull() {
                    *slot = Some(devnull);
                } else {
                    *slot = None;
                    *slot = Self::open_devnull();
                }
            }
        }
    }
}

/// Event-driven Unix-domain socket accept loop with zero timers and EMFILE reserve-FD protection.
pub fn run_accept_loop(
    listener: UnixListener,
    state: AcceptLoopState,
    config: AcceptConfig,
    handler: &mut dyn AcceptHandler,
) {
    if let Err(err) = listener.set_nonblocking(true) {
        handler.on_warn(&format!("failed setting listener non-blocking: {err}"));
        state.accept_alive.store(false, Ordering::Release);
        return;
    }

    let mut reserve_fd: Option<ReserveFd> = ReserveFd::open_devnull();
    let mut resource_warned = false;
    let mut listener_paused = false;
    let mut fds = [
        libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: state.shutdown_rd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: state.rearm_rd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];

    loop {
        if state.shutdown.load(Ordering::Acquire) {
            break;
        }
        fds[0].events = if listener_paused { 0 } else { libc::POLLIN };
        fds[0].revents = 0;
        fds[1].revents = 0;
        fds[2].revents = 0;

        // SAFETY: `fds` points to 3 valid `pollfd` structs holding live file descriptors.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), 3, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            handler.on_warn(&format!("accept thread exiting on poll error: {err}"));
            break;
        }
        if fds[1].revents != 0 || state.shutdown.load(Ordering::Acquire) {
            break;
        }
        if fds[2].revents != 0 {
            drain_fd(state.rearm_rd.as_raw_fd());
            handler.on_reap();
            ReserveFd::restore_devnull(&mut reserve_fd);
            if listener_paused {
                listener_paused = false;
                state.accept_paused.store(false, Ordering::SeqCst);
                resource_warned = false;
            }
        }
        if fds[0].revents & (libc::POLLERR | libc::POLLNVAL | libc::POLLHUP) != 0 {
            handler.on_warn(&format!(
                "accept thread exiting on listener revents=0x{:x}",
                fds[0].revents
            ));
            break;
        }
        if listener_paused || (fds[0].revents & libc::POLLIN) == 0 {
            continue;
        }

        let mut fatal_listener = false;
        loop {
            if state.shutdown.load(Ordering::Acquire) {
                break;
            }
            let seq_before = state.rearm_seq.load(Ordering::SeqCst);
            match listener.accept() {
                Ok((stream, _)) => {
                    resource_warned = false;
                    ReserveFd::restore_devnull(&mut reserve_fd);
                    if state.shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    if let Err(err) = verify_peer_uid(&stream, config.expected_uid) {
                        handler.on_reject(stream, err);
                        continue;
                    }
                    if config.nonblocking_streams && stream.set_nonblocking(true).is_err() {
                        let _ = stream.shutdown(Shutdown::Both);
                        continue;
                    }
                    handler.on_reap();
                    if let Some(cap) = config.max_clients {
                        let take_slot = || {
                            let taken = state.active_clients.fetch_add(1, Ordering::AcqRel) < cap;
                            if !taken {
                                state.active_clients.fetch_sub(1, Ordering::AcqRel);
                            }
                            taken
                        };
                        if !take_slot() && !(handler.make_room() && take_slot()) {
                            handler.on_overflow(stream);
                            continue;
                        }
                    } else {
                        state.active_clients.fetch_add(1, Ordering::AcqRel);
                    }
                    let slot = ClientSlotGuard {
                        active_clients: Arc::clone(&state.active_clients),
                        rearm_wr: Arc::clone(&state.rearm_wr),
                    };
                    handler.on_accept(stream, slot);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if is_transient_peer_accept_error(&e) => continue,
                Err(e) if matches!(e.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) => {
                    handler.on_reap();
                    if let Some(spare) = reserve_fd.take() {
                        drop(spare);
                        match listener.accept() {
                            Ok((s, _)) => {
                                let _ = s.shutdown(Shutdown::Both);
                                reserve_fd = Some(ReserveFd::open_devnull().unwrap_or_else(|| {
                                    ReserveFd::ClosedSocket {
                                        _fd: OwnedFd::from(s),
                                    }
                                }));
                            }
                            Err(_) => {
                                reserve_fd = ReserveFd::open_devnull();
                            }
                        }
                    }
                    // Pause listening until either a `ClientSlotGuard` drops or
                    // the owner calls `AcceptLoopHandle::rearm_if_paused()`,
                    // preventing a 100% CPU spin when a pending connection hits
                    // persistent descriptor exhaustion.
                    state.accept_paused.store(true, Ordering::SeqCst);
                    if state.rearm_seq.load(Ordering::SeqCst) != seq_before {
                        state.accept_paused.store(false, Ordering::SeqCst);
                    } else {
                        listener_paused = true;
                    }
                    if !resource_warned {
                        handler.on_warn(&format!("accept descriptor exhaustion ({e})"));
                        resource_warned = true;
                    }
                    break;
                }
                Err(e) if is_fatal_listener_error(&e) => {
                    if !state.shutdown.load(Ordering::Acquire) {
                        handler
                            .on_warn(&format!("listener fatal error ({e}); stopping accept loop"));
                    }
                    fatal_listener = true;
                    break;
                }
                Err(e) => {
                    if state.shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    // Pause until `ClientSlotGuard` drop or owner `rearm_if_paused()`
                    // so persistent kernel resource errors (`ENOMEM`/`ENOBUFS`) do
                    // not spin `poll -> accept -> error`.
                    state.accept_paused.store(true, Ordering::SeqCst);
                    if state.rearm_seq.load(Ordering::SeqCst) != seq_before {
                        state.accept_paused.store(false, Ordering::SeqCst);
                    } else {
                        listener_paused = true;
                    }
                    if !resource_warned {
                        handler.on_warn(&format!("transient accept error ({e})"));
                        resource_warned = true;
                    }
                    break;
                }
            }
        }
        if fatal_listener {
            break;
        }
    }

    state.accept_alive.store(false, Ordering::Release);
}

#[cfg(test)]
mod tests {
    use super::*;

    static SEQ: AtomicU64 = AtomicU64::new(0);

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "rmux-ipc-srv-{tag}-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("create scratch");
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn bind_atomic_unix_socket_publishes_0600_and_guards_dev_ino_on_drop() {
        let scratch = Scratch::new("atomic");
        let sock_path = scratch.0.join("svc.sock");
        let (listener, guard) = bind_atomic_unix_socket(&sock_path, "svc.sock").expect("bind");
        let meta = fs::symlink_metadata(&sock_path).expect("stat");
        assert!(meta.file_type().is_socket());
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        assert_eq!(guard.dev_ino(), (meta.dev(), meta.ino()));

        // Second bind while live must fail with AddrInUse.
        let err = bind_atomic_unix_socket(&sock_path, "svc.sock")
            .expect_err("live socket must refuse second bind");
        assert_eq!(err.kind(), ErrorKind::AddrInUse);

        drop(listener);
        drop(guard);
        assert!(
            !sock_path.exists(),
            "SocketFile drop must unlink owned socket"
        );
    }

    #[test]
    fn bind_atomic_unix_socket_replaces_dead_stale_socket() {
        let scratch = Scratch::new("stale");
        let sock_path = scratch.0.join("stale.sock");
        {
            let _l = UnixListener::bind(&sock_path).expect("create stale");
        }
        assert!(sock_path.exists());
        let (_listener, guard) =
            bind_atomic_unix_socket(&sock_path, "stale.sock").expect("replace stale");
        assert!(UnixStream::connect(&sock_path).is_ok());
        drop(guard);
    }
}
