//! Isolates test binaries in a private `0700` `g3d-termd` socket directory
//! (preferring `std::env::temp_dir()`, falling back to `/var/tmp`) and stops
//! every daemon started in it when tests finish.
//!
//! Port of Go `internal/termdtest`, adapted for Rust's parallel test runner:
//! - [`require`] (and [`init`]) sets up a process-wide private `G3D_TERMD_DIR`
//!   once via `OnceLock`, cleans up all daemons via `atexit`, and returns a
//!   shared read-lock guard so tests using the shared directory run in parallel
//!   without racing with tests that temporarily mutate environment variables.
//! - [`setup`] isolates a single test in its own private `G3D_TERMD_DIR` while
//!   holding an exclusive write-lock guard, restoring all environment variables
//!   and stopping its daemons on `Drop`.

use crate::client::{Client, DEFAULT_NAMESPACE, Options, TEST_SERVER_ENV};
use crate::paths::{check_test_server, daemon_binary};
use crate::wire::stop_socket;
use anyhow::{Result, bail};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap};
use std::ffi::OsString;
use std::marker::PhantomData;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

/// Keeps `"<dir>/termd-<64-char-ns>.sock"` within macOS's 104-byte `sun_path`
/// limit for reasonable test namespaces.
const MAX_SOCKET_PATH: usize = 103;

/// Upper bound when waiting for a stopped `g3d-termd` holder to finish exiting
/// before removing its socket directory.
const STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

static ENV_LOCK: RwLock<()> = RwLock::new(());
static SHARED_DIR: OnceLock<PathBuf> = OnceLock::new();

extern "C" fn cleanup_shared_dir() {
    if let Some(dir) = SHARED_DIR.get() {
        stop_all(dir);
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Creates a short `0700` temporary socket directory preferring
/// `std::env::temp_dir()` (RAM tmpfs on Linux) and falling back to `/var/tmp`
/// if unavailable or too long for the 103-byte Unix socket limit.
pub fn create_socket_dir(prefix: &str) -> Result<PathBuf> {
    let mut parents = vec![std::env::temp_dir(), PathBuf::from("/var/tmp")];
    parents.dedup();
    for parent in parents {
        if !parent.is_dir() {
            continue;
        }
        let Ok(tmp) = tempfile::Builder::new().prefix(prefix).tempdir_in(&parent) else {
            continue;
        };
        let dir = tmp.keep();
        if std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).is_err() {
            let _ = std::fs::remove_dir_all(&dir);
            continue;
        }
        let sample = dir.join("termd-agents-test.sock");
        if sample.as_os_str().len() <= MAX_SOCKET_PATH {
            return Ok(dir);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
    bail!("no temp directory short enough for a termd socket (at most {MAX_SOCKET_PATH} bytes)")
}

/// Event-driven wait handle for a `g3d-termd` holder process exiting.
///
/// `Op::Stop` replies from the brain and sends `exit_namespace` to the holder,
/// which removes the socket and drops the `.lock` flock. The holder then waits
/// for the brain to exit and reaps it (`waitpid` in `reap()` -> `brain_exited`
/// -> `end()`) before logging `exiting: stop` / `exited: stop` and exiting.
/// Removing the socket directory before the holder exits races with
/// `g3d-hold`'s log `follow()` recreating `termd-<ns>.log` in the directory;
/// once the holder exits, both brain and holder are gone. Pinning the holder
/// PID before `Op::Stop` lets cleanup wait on the kernel exit event with no
/// sleep or polling.
#[cfg(target_os = "linux")]
struct HolderWatch {
    pidfd: std::os::fd::OwnedFd,
}

#[cfg(target_os = "linux")]
impl HolderWatch {
    fn open(pid: i32, dir: &Path) -> Option<Self> {
        use std::os::fd::FromRawFd;
        if pid <= 0 {
            return None;
        }
        // SAFETY: pidfd_open(2) takes a pid and flags (0) and returns a new
        // CLOEXEC file descriptor owned by this process, or -1 on error.
        let fd =
            unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::c_int, 0 as libc::c_uint) };
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ESRCH) {
                eprintln!(
                    "termdtest: pidfd_open({pid}) failed for {}: {err}",
                    dir.display()
                );
            }
            return None;
        }
        // SAFETY: `fd` is a newly created descriptor returned by pidfd_open(2).
        let pidfd = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd as libc::c_int) };
        Some(Self { pidfd })
    }
}

#[cfg(target_os = "macos")]
struct HolderWatch {
    kq: std::os::fd::OwnedFd,
}

#[cfg(target_os = "macos")]
impl HolderWatch {
    fn open(pid: i32, dir: &Path) -> Option<Self> {
        use std::os::fd::{AsRawFd, FromRawFd};
        if pid <= 0 {
            return None;
        }
        // SAFETY: kqueue() takes no arguments and returns a new fd or -1.
        let fd = unsafe { libc::kqueue() };
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            eprintln!(
                "termdtest: kqueue() failed for {} (pid {pid}): {err}",
                dir.display()
            );
            return None;
        }
        // SAFETY: `fd` is a newly created kqueue descriptor.
        let kq = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) };
        let _ = rustix::io::fcntl_setfd(&kq, rustix::io::FdFlags::CLOEXEC);
        let change = libc::kevent {
            ident: pid as usize,
            filter: libc::EVFILT_PROC,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: libc::NOTE_EXIT,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let zero = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `kq` is valid and `change`/`zero` are initialized stack structs.
        let rc =
            unsafe { libc::kevent(kq.as_raw_fd(), &change, 1, std::ptr::null_mut(), 0, &zero) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ESRCH) {
                eprintln!(
                    "termdtest: kevent(NOTE_EXIT, {pid}) failed for {}: {err}",
                    dir.display()
                );
            }
            return None;
        }
        Some(Self { kq })
    }

    fn wait_until(&self, deadline: Instant, dir: &Path) -> bool {
        use std::os::fd::AsRawFd;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            let ts = libc::timespec {
                tv_sec: left.as_secs() as libc::time_t,
                tv_nsec: left.subsec_nanos() as libc::c_long,
            };
            // SAFETY: zeroed kevent is valid output storage for kevent(2).
            let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
            // SAFETY: `kq` is valid and `ev`/`ts` are valid stack structs.
            let rc =
                unsafe { libc::kevent(self.kq.as_raw_fd(), std::ptr::null(), 0, &mut ev, 1, &ts) };
            if rc < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                eprintln!("termdtest: kevent wait failed for {}: {err}", dir.display());
                return false;
            }
            return rc > 0;
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
struct HolderWatch;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl HolderWatch {
    fn open(_pid: i32, _dir: &Path) -> Option<Self> {
        None
    }
}

#[cfg(target_os = "linux")]
fn wait_holders_exit(watches: Vec<HolderWatch>, dir: &Path, timeout: Duration) {
    use std::os::fd::AsRawFd;
    if watches.is_empty() {
        return;
    }
    let deadline = Instant::now() + timeout;
    let mut pfds: Vec<libc::pollfd> = watches
        .iter()
        .map(|w| libc::pollfd {
            fd: w.pidfd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    while !pfds.is_empty() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            eprintln!(
                "termdtest: timed out waiting for {} holder(s) to exit in {}",
                pfds.len(),
                dir.display()
            );
            break;
        }
        let ms = libc::c_int::try_from(left.as_millis().max(1)).unwrap_or(libc::c_int::MAX);
        // SAFETY: `pfds` references open pidfds owned by `watches` for the call.
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, ms) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            eprintln!(
                "termdtest: poll on holder pidfd failed in {}: {err}",
                dir.display()
            );
            break;
        }
        if rc == 0 {
            eprintln!(
                "termdtest: timed out waiting for {} holder(s) to exit in {}",
                pfds.len(),
                dir.display()
            );
            break;
        }
        pfds.retain(|p| p.revents == 0);
        for p in &mut pfds {
            p.revents = 0;
        }
    }
}

#[cfg(target_os = "macos")]
fn wait_holders_exit(watches: Vec<HolderWatch>, dir: &Path, timeout: Duration) {
    if watches.is_empty() {
        return;
    }
    let deadline = Instant::now() + timeout;
    for w in watches {
        if !w.wait_until(deadline, dir) {
            eprintln!(
                "termdtest: timed out waiting for holder to exit in {}",
                dir.display()
            );
            break;
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn wait_holders_exit(_watches: Vec<HolderWatch>, _dir: &Path, _timeout: Duration) {}

/// Arms a [`HolderWatch`] for the `g3d-termd` holder owning `sock_path` (from
/// `<sock_path>.lock`), verifying identity while the watch is held so a stale
/// lock file cannot wait on a reused PID (without taking `flock`, which could
/// race with a holder starting up on that lock file).
fn watch_holder_for_socket(sock_path: &Path, dir: &Path) -> Option<HolderWatch> {
    use rustix::fs::{Mode, OFlags, open};
    use std::io::Read;

    let mut lock_os = sock_path.as_os_str().to_os_string();
    lock_os.push(".lock");
    let lock_path = PathBuf::from(lock_os);

    let fd = open(
        &lock_path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .ok()?;
    let mut file = std::fs::File::from(fd);
    let mut text = String::new();
    // Bounded read: `<sock>.lock` contains only `<pid>\n`.
    file.by_ref().take(64).read_to_string(&mut text).ok()?;
    let pid: i32 = text.trim().parse().ok()?;
    if pid <= 0 {
        return None;
    }

    let watch = HolderWatch::open(pid, dir)?;

    // Re-verify identity while holding the kernel watch so PID reuse cannot
    // cause us to wait on an unrelated process: confirm `pid` is a `g3d-termd`
    // process started for this test `dir`.
    let is_our_holder = agent_base::util::proc_env(pid, "G3D_TERMD_DIR")
        .is_some_and(|v| Path::new(&v) == dir)
        && agent_base::util::proc_args(pid).is_some_and(|args| {
            args.first()
                .is_some_and(|a| Path::new(a).file_name().is_some_and(|n| n == "g3d-termd"))
        });
    is_our_holder.then_some(watch)
}

/// Collects every `termd-<ns>.sock` base path in `dir`, including ones whose
/// `.sock` was already removed while `<sock>.lock` remains from a stopping holder.
fn collect_daemon_sockets(dir: &Path) -> BTreeSet<PathBuf> {
    let mut sockets = BTreeSet::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return sockets;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(s) = name.to_str() else {
            continue;
        };
        if s.starts_with("termd-") && s.ends_with(".sock") {
            sockets.insert(dir.join(s));
        } else if let Some(base) = s.strip_suffix(".lock")
            && base.starts_with("termd-")
            && base.ends_with(".sock")
        {
            sockets.insert(dir.join(base));
        }
    }
    sockets
}

/// Stops every `termd-*.sock` daemon in `dir` and waits for its holder process
/// to exit so no final log write races with directory removal.
pub fn stop_all(dir: &Path) {
    let mut watches = Vec::new();
    for sock in collect_daemon_sockets(dir) {
        if let Some(w) = watch_holder_for_socket(&sock, dir) {
            watches.push(w);
        }
        if sock.exists() {
            let _ = stop_socket(&sock);
        }
    }
    wait_holders_exit(watches, dir, STOP_WAIT_TIMEOUT);
}

fn assert_isolated_dir(dir: &Path) {
    assert!(
        !dir.as_os_str().is_empty() && dir != crate::paths::live_socket_dir(),
        "termdtest: isolated dir {dir:?} must not be empty or the live socket directory"
    );
}

fn dial_isolated_socket(dir: &Path, ns: &str) -> Result<g3d::Client> {
    assert_isolated_dir(dir);
    let path = dir.join(format!("termd-{ns}.sock"));
    let sock = crate::wire::connect_unix(&path, std::time::Duration::from_secs(2))?;
    let c = g3d::Client::handshake(sock, "termdtest-isolated")
        .map_err(|e| anyhow::anyhow!("handshake {}: {e}", path.display()))?;
    Ok(c)
}

/// Stops every `termd-*.sock` daemon in a dedicated per-host test socket
/// directory `dir` (when `dir` differs from the process-wide `SHARED_DIR`) and
/// waits for each holder to exit.
pub fn stop_isolated_dir(dir: &Path) {
    assert_isolated_dir(dir);
    let mut watches = Vec::new();
    for sock in collect_daemon_sockets(dir) {
        if let Some(w) = watch_holder_for_socket(&sock, dir) {
            watches.push(w);
        }
        if sock.exists()
            && let Some(ns) = sock
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|s| s.strip_prefix("termd-"))
                .and_then(|r| r.strip_suffix(".sock"))
            && let Ok(mut c) = dial_isolated_socket(dir, ns)
        {
            let _ = c.request::<g3d_wire::Empty>(g3d_wire::Op::Stop);
        }
    }
    wait_holders_exit(watches, dir, STOP_WAIT_TIMEOUT);
}

/// Starts `ns` in a dedicated per-host test socket directory `dir` (if not yet
/// running) and creates an unstaged terminal `id` there.
pub fn create_terminal_in_dir(dir: &Path, ns: &str, id: &str) -> Result<()> {
    assert_isolated_dir(dir);
    let mut c = match dial_isolated_socket(dir, ns) {
        Ok(c) => c,
        Err(_) => {
            let bin = daemon_binary("")?;
            let zdotdir = dir.join("zdotdir");
            let _ = std::fs::create_dir_all(&zdotdir);
            let _ = std::fs::set_permissions(&zdotdir, std::fs::Permissions::from_mode(0o700));
            let cfg = dir.join("termd-test.toml");
            let _ = std::fs::write(
                &cfg,
                "[env.set]\nBASH_SILENCE_DEPRECATION_WARNING = \"1\"\n",
            );
            let mut cmd = std::process::Command::new(&bin);
            cmd.args(["--ns", ns, "--daemon", "--config"])
                .arg(&cfg)
                .env("G3D_TERMD_DIR", dir)
                .env("ZDOTDIR", &zdotdir)
                .env_remove("G3D_TERMD_SOCKET")
                .env_remove("G3D_TERMD_ID");
            if let Some(bash) = ["/bin/bash", "/usr/bin/bash"]
                .iter()
                .find(|p| Path::new(p).is_file())
            {
                cmd.args(["--shell", bash]);
            }
            let _ = cmd.output()?;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            loop {
                match dial_isolated_socket(dir, ns) {
                    Ok(c) => break c,
                    Err(e) if std::time::Instant::now() >= deadline => return Err(e),
                    Err(_) => std::thread::sleep(std::time::Duration::from_millis(25)),
                }
            }
        }
    };
    let _: serde_json::Value = c
        .request(g3d_wire::Op::Create(g3d_wire::Create {
            id: id.to_owned(),
            cols: 120,
            rows: 40,
            ..Default::default()
        }))
        .map_err(|e| anyhow::anyhow!("create {id} in {ns}: {e}"))?;
    Ok(())
}

/// Captures plain screen text from terminal `id` in `ns` inside `dir`.
pub fn capture_terminal_in_dir(dir: &Path, ns: &str, id: &str) -> Result<String> {
    #[derive(serde::Deserialize)]
    struct CaptureBody {
        #[serde(default)]
        text: String,
    }
    let mut c = dial_isolated_socket(dir, ns)?;
    let reply: CaptureBody = c
        .request(g3d_wire::Op::Capture(g3d_wire::Capture {
            id: id.to_owned(),
            format: Some(g3d_wire::CaptureFormat::Plain),
            history_rows: Some(0),
            unwrap: None,
        }))
        .map_err(|e| anyhow::anyhow!("capture {id} in {ns}: {e}"))?;
    Ok(reply.text.replace("\r\n", "\n"))
}

fn ensure_shared_initialized() -> &'static Path {
    SHARED_DIR
        .get_or_init(|| {
            let _write = ENV_LOCK.write().unwrap_or_else(|e| e.into_inner());
            let dir = create_socket_dir("gmxt").expect("termdtest: create socket dir");
            let zdotdir = dir.join("zdotdir");
            std::fs::create_dir_all(&zdotdir).expect("termdtest: create zdotdir");
            std::fs::set_permissions(&zdotdir, std::fs::Permissions::from_mode(0o700))
                .expect("termdtest: chmod zdotdir");
            // SAFETY: protected by exclusive `ENV_LOCK` write guard.
            unsafe {
                std::env::remove_var("G3D_TERMD_SOCKET");
                std::env::remove_var("G3D_TERMD_ID");
                std::env::set_var("G3D_TERMD_DIR", &dir);
                std::env::set_var(TEST_SERVER_ENV, &dir);
                std::env::set_var("ZDOTDIR", &zdotdir);
                libc::atexit(cleanup_shared_dir);
            }
            dir
        })
        .as_path()
}

struct ThreadRead {
    depth: usize,
    guard: Option<RwLockReadGuard<'static, ()>>,
}

thread_local! {
    static THREAD_READ: RefCell<ThreadRead> = const {
        RefCell::new(ThreadRead { depth: 0, guard: None })
    };
    static THREAD_WRITE: Cell<bool> = const { Cell::new(false) };
}

/// Hold for the duration of a test using the shared test socket directory.
///
/// Re-entrant per thread so a test holding one `SharedGuard` (e.g. a multi-host
/// test) can acquire another without deadlocking behind a waiting [`EnvGuard`]
/// writer.
pub struct SharedGuard {
    dir: &'static Path,
    _not_send: PhantomData<RwLockReadGuard<'static, ()>>,
}

impl SharedGuard {
    pub fn dir(&self) -> &Path {
        self.dir
    }
}

impl Drop for SharedGuard {
    fn drop(&mut self) {
        let _ = THREAD_READ.try_with(|cell| {
            let mut state = cell.borrow_mut();
            state.depth = state.depth.saturating_sub(1);
            if state.depth == 0 {
                state.guard = None;
            }
        });
    }
}

/// Initializes the process-wide isolated `G3D_TERMD_DIR` (if not yet started)
/// and returns a [`SharedGuard`].
pub fn init() -> SharedGuard {
    assert!(
        !THREAD_WRITE.get(),
        "termdtest::init called on a thread already holding EnvGuard or setup()"
    );
    let dir = ensure_shared_initialized();
    THREAD_READ.with(|cell| {
        let mut state = cell.borrow_mut();
        if state.depth == 0 {
            state.guard = Some(ENV_LOCK.read().unwrap_or_else(|e| e.into_inner()));
        }
        state.depth += 1;
    });
    SharedGuard {
        dir,
        _not_send: PhantomData,
    }
}

/// Reports whether a `g3d-termd` binary is available on this machine.
pub fn available() -> bool {
    daemon_binary("").is_ok()
}

/// Ensures the test binary has an isolated `G3D_TERMD_DIR`, verifies
/// [`check_test_server`], and asserts that `g3d-termd` is available.
pub fn require() -> SharedGuard {
    let guard = init();
    check_test_server().expect("termdtest: check_test_server");
    daemon_binary("").expect("g3d-termd not available");
    guard
}

/// Exclusive environment guard for tests that mutate process environment
/// variables (`G3D_TERMD_DIR`, `G3D_TERMD_SOCKET`, `HOME`, etc.). Restores all
/// modified variables when dropped.
pub struct EnvGuard {
    saved: HashMap<String, Option<OsString>>,
    _write: RwLockWriteGuard<'static, ()>,
}

impl EnvGuard {
    pub fn lock() -> Self {
        let read_depth = THREAD_READ.with(|cell| cell.borrow().depth);
        assert_eq!(
            read_depth, 0,
            "termdtest::EnvGuard::lock called on a thread already holding SharedGuard"
        );
        assert!(
            !THREAD_WRITE.get(),
            "termdtest::EnvGuard::lock called twice on the same thread"
        );
        let write = ENV_LOCK.write().unwrap_or_else(|e| e.into_inner());
        THREAD_WRITE.set(true);
        Self {
            saved: HashMap::new(),
            _write: write,
        }
    }

    fn record(&mut self, key: &str) {
        self.saved
            .entry(key.to_owned())
            .or_insert_with(|| std::env::var_os(key));
    }

    pub fn set(&mut self, key: &str, val: impl AsRef<std::ffi::OsStr>) {
        self.record(key);
        let v = val.as_ref();
        // SAFETY: protected by exclusive `ENV_LOCK` write guard.
        unsafe {
            if v.is_empty() {
                std::env::remove_var(key);
            } else {
                std::env::set_var(key, v);
            }
        }
    }

    pub fn remove(&mut self, key: &str) {
        self.record(key);
        // SAFETY: protected by exclusive `ENV_LOCK` write guard.
        unsafe {
            std::env::remove_var(key);
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (k, v) in self.saved.drain() {
            // SAFETY: protected by exclusive `ENV_LOCK` write guard.
            unsafe {
                match v {
                    Some(val) => std::env::set_var(&k, val),
                    None => std::env::remove_var(&k),
                }
            }
        }
        let _ = THREAD_WRITE.try_with(|c| c.set(false));
    }
}

/// Isolates a single test in its own private `G3D_TERMD_DIR`, stopping any
/// daemons in it and removing the directory on `Drop`.
pub struct TestServer {
    dir: PathBuf,
    env: EnvGuard,
}

impl TestServer {
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn env(&mut self) -> &mut EnvGuard {
        &mut self.env
    }

    pub fn new_client(&self, ns: &str) -> Result<Client> {
        Client::new(Options {
            namespace: ns.to_owned(),
            ..Default::default()
        })
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        stop_all(&self.dir);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Isolates a single test in its own private `G3D_TERMD_DIR` separate from the
/// shared test directory.
pub fn setup() -> TestServer {
    let mut env = EnvGuard::lock();
    let dir = create_socket_dir("gmxt").expect("termdtest::setup: create socket dir");
    let zdotdir = dir.join("zdotdir");
    std::fs::create_dir_all(&zdotdir).expect("termdtest::setup: create zdotdir");
    std::fs::set_permissions(&zdotdir, std::fs::Permissions::from_mode(0o700))
        .expect("termdtest::setup: chmod zdotdir");

    env.remove("G3D_TERMD_SOCKET");
    env.remove("G3D_TERMD_ID");
    env.set("G3D_TERMD_DIR", &dir);
    env.set(TEST_SERVER_ENV, &dir);
    env.set("ZDOTDIR", &zdotdir);

    TestServer { dir, env }
}

/// RAII wrapper around [`Client`] for tests: stops dedicated test-namespace
/// daemons on `Drop` while leaving [`DEFAULT_NAMESPACE`] alive across tests in
/// the same binary.
pub struct TestClient {
    pub client: Client,
    stop_on_drop: bool,
}

impl std::ops::Deref for TestClient {
    type Target = Client;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl Drop for TestClient {
    fn drop(&mut self) {
        if self.stop_on_drop {
            let sock = crate::paths::socket_path(self.client.namespace());
            let dir = sock.parent();
            let watch = dir.and_then(|d| watch_holder_for_socket(&sock, d));
            let _ = self.client.stop_daemon();
            if let (Some(w), Some(d)) = (watch, dir) {
                wait_holders_exit(vec![w], d, STOP_WAIT_TIMEOUT);
            }
        }
    }
}

/// Creates a [`TestClient`] against `ns` inside an active [`SharedGuard`] or
/// [`TestServer`].
pub fn new_test_client(ns: &str) -> TestClient {
    let client = Client::new(Options {
        namespace: ns.to_owned(),
        ..Default::default()
    })
    .unwrap_or_else(|e| panic!("Client::new({ns:?}): {e:#}"));
    let stop_on_drop = ns != DEFAULT_NAMESPACE;
    TestClient {
        client,
        stop_on_drop,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier, mpsc};
    use std::time::Duration;

    #[test]
    fn reentrant_shared_guard_does_not_deadlock_behind_waiting_writer() {
        let (done_tx, done_rx) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            let g1 = init();
            let writer_entered = Arc::new(Barrier::new(2));
            let writer_entered_bg = Arc::clone(&writer_entered);
            let writer_acquired = Arc::new(AtomicBool::new(false));
            let writer_acquired_bg = Arc::clone(&writer_acquired);

            let writer = std::thread::spawn(move || {
                writer_entered_bg.wait();
                let mut env = EnvGuard::lock();
                writer_acquired_bg.store(true, Ordering::SeqCst);
                env.set("RMUXAI_TESTING_PROBE", "1");
            });

            writer_entered.wait();
            // Give the writer thread time to park on ENV_LOCK.write() and set
            // std::sync::RwLock's WRITERS_WAITING bit.
            std::thread::sleep(Duration::from_millis(50));
            assert!(!writer_acquired.load(Ordering::SeqCst));

            // Acquiring a second SharedGuard on the same thread must succeed
            // without blocking behind the waiting writer.
            let g2 = init();
            assert_eq!(g1.dir(), g2.dir());

            // Dropping only the inner guard must keep the read lock held.
            drop(g2);
            std::thread::sleep(Duration::from_millis(20));
            assert!(
                !writer_acquired.load(Ordering::SeqCst),
                "writer acquired ENV_LOCK while outer SharedGuard was still alive"
            );

            drop(g1);
            writer.join().expect("writer thread");
            assert!(writer_acquired.load(Ordering::SeqCst));
            let _ = done_tx.send(());
        });

        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("re-entrant SharedGuard deadlocked behind waiting EnvGuard writer");
        reader.join().expect("reader thread");
    }

    #[test]
    fn concurrent_nested_shared_guards_and_writers() {
        let (done_tx, done_rx) = mpsc::channel();
        let coordinator = std::thread::spawn(move || {
            let start = Arc::new(Barrier::new(6));
            let mut handles = Vec::new();
            for _ in 0..4 {
                let start = Arc::clone(&start);
                handles.push(std::thread::spawn(move || {
                    start.wait();
                    for _ in 0..10 {
                        let g1 = init();
                        std::thread::yield_now();
                        let g2 = init();
                        assert_eq!(g1.dir(), g2.dir());
                        check_test_server().expect("shared dir remains active under SharedGuard");
                        drop(g2);
                        check_test_server()
                            .expect("shared dir remains active under outer SharedGuard");
                        drop(g1);
                    }
                }));
            }
            for _ in 0..2 {
                let start = Arc::clone(&start);
                handles.push(std::thread::spawn(move || {
                    start.wait();
                    for _ in 0..5 {
                        let _srv = setup();
                        check_test_server().expect("private dir active under TestServer");
                    }
                }));
            }
            for h in handles {
                h.join().expect("worker thread");
            }
            let _ = done_tx.send(());
        });

        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("concurrent SharedGuard + setup() stress deadlocked");
        coordinator.join().expect("coordinator thread");
    }

    #[test]
    fn create_socket_dir_prefers_temp_dir() {
        let dir = create_socket_dir("gmxt-pref-").expect("create_socket_dir");
        let temp = std::env::temp_dir();
        let sample = temp.join("gmxt-pref-XXXXXX").join("termd-agents-test.sock");
        let temp_usable = temp.is_dir()
            && sample.as_os_str().len() <= MAX_SOCKET_PATH
            && tempfile::Builder::new()
                .prefix("gmxt-probe-")
                .tempdir_in(&temp)
                .is_ok();
        if temp_usable {
            assert_eq!(
                dir.parent(),
                Some(temp.as_path()),
                "expected socket dir under {}, got {}",
                temp.display(),
                dir.display()
            );
        }
        assert!(dir.join("termd-agents-test.sock").as_os_str().len() <= MAX_SOCKET_PATH);
        std::fs::remove_dir_all(&dir).expect("remove test dir");
    }

    #[test]
    fn stop_all_waits_for_holder_exit_and_leaves_no_dir() {
        if !available() {
            return;
        }
        let srv = setup();
        let dir = srv.dir().to_path_buf();
        let client = srv.new_client("stop-wait").expect("client");
        crate::Ops::create_session(&client, "t1", &HashMap::new()).expect("create session");

        // Stop explicitly before dropping TestServer so we can assert the
        // holder finished its final log write before directory removal runs.
        stop_all(&dir);
        let log = std::fs::read_to_string(dir.join("termd-stop-wait.log")).unwrap_or_default();
        assert!(
            log.contains("exited: stop"),
            "holder had not finished exiting when stop_all returned; log:\n{log}"
        );

        drop(srv);
        assert!(
            !dir.exists(),
            "socket dir {} leaked after TestServer drop (contents: {:?})",
            dir.display(),
            std::fs::read_dir(&dir)
                .ok()
                .map(|rd| rd.flatten().map(|e| e.file_name()).collect::<Vec<_>>())
        );
    }
}
