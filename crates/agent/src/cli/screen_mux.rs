//! Multiplexed terminal screen bridge over one g3d-termd-compatible Unix socket
//! (AGREED v1 protocol).
//!
//! Normally hosted inside `agent bus run` at `<data dir>/bus/mux.sock` (with
//! `agent screen --mux --socket PATH` kept as a thin dev/test entry point over
//! the same `serve_mux_with` server function). Shares one bus connection across
//! many `<host>/<ns>/<terminal>` (and `<name>@<host>` shorthand) subscriptions
//! on a single `0600` Unix socket, with a dedicated viewer liveliness token per
//! client connection so closing one wall connection immediately reaps its
//! remote streams and input sessions. Liveness is driven purely by events
//! (`Alive`, Zenoh session drops, stream failures, stream-0 `probe`, and
//! shutdown wake/signals) with no retry pacing, pauses, or terminal timers.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read as _};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use agent_bus::{
    AgentRef, CancelFn, Conn, Context, DoneGuard, InputDims, InputItem, InputKey, InputMouse,
    InputOpened, InputSent, InputTake, MAX_INPUT_BATCH, MAX_INPUT_ITEMS, MAX_INPUT_SESSIONS,
    MAX_SCREEN_STREAMS, PROBE_REASON_MANUAL, PROBE_REASON_NETWORK, PROBE_REASON_WAKE, ProbeRequest,
    RemoteError, RpcClient, ScreenOpened, ViewerToken, host_of_key, subject_alive,
};
use g3d_wire::frame::{self, FrameDecoder, ty};
use serde_json::{Value, json};

use super::root::{BusConnector, Ctx};
use super::screen::{
    Args, LinkExit, LinkTarget, MAX_VIEW_FRAME, MAX_VIEWS, ViewReader, WRITE_TIMEOUT, bind_socket,
    check_event, check_geometry, clip, encode_link_ended, encode_link_live, encode_link_lost,
    encode_link_reconnecting, generation_changed, now_unix_ms, parse_exit_event, parse_owner_event,
    sanitize_one_line,
};
use super::screen_input::{
    InFlightRoleRpc, MAX_QUEUE_BYTES, MAX_QUEUE_ITEMS, RoleEmit, RoleTracker, ScreenOwnerObs,
    encode_role_event, owned_reply_json, parse_opt_dims_field, parse_req_size, parse_take_args,
    splice_role_events, take_reply_json,
};
use super::watch::{Interrupts, nonblocking_pipe};

/// Socket filename inside `<data dir>/bus/` served by `agent bus run`
/// (always alongside `bus.sock`).
pub(crate) const BUS_MUX_SOCKET_FILE: &str = "mux.sock";

/// Advisory flock guarding `mux.sock` so a newly started `agent bus run` waits
/// on a kernel lock event for a previous `agent bus run` shutting down in its
/// grace period instead of giving up permanently.
pub(crate) const BUS_MUX_LOCK_FILE: &str = "mux.lock";

/// Returns the absolute path `<bus_dir>/mux.sock`.
pub(crate) fn mux_socket_path(bus_dir: &Path) -> PathBuf {
    let joined = bus_dir.join(BUS_MUX_SOCKET_FILE);
    if joined.is_absolute() {
        return joined;
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(&joined))
        .unwrap_or(joined)
}

/// Returns the absolute path `<bus_dir>/mux.lock`.
pub(crate) fn mux_lock_path(bus_dir: &Path) -> PathBuf {
    let joined = bus_dir.join(BUS_MUX_LOCK_FILE);
    if joined.is_absolute() {
        return joined;
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(&joined))
        .unwrap_or(joined)
}

/// OS `sockaddr_un.sun_path` limit (excluding the trailing NUL byte):
/// 107 bytes on Linux, 103 bytes on macOS.
pub(crate) fn max_socket_path_len() -> usize {
    // SAFETY: zeroed sockaddr_un is only inspected for its fixed-size `sun_path` array length.
    let un: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    un.sun_path.len().saturating_sub(1)
}

/// Checks up front that Unix socket `path` fits within `sockaddr_un.sun_path`
/// so callers get a clear error instead of an opaque OS bind failure.
pub(crate) fn check_socket_path_len(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let len = path.as_os_str().as_bytes().len();
    let max = max_socket_path_len();
    if len > max {
        anyhow::bail!(
            "socket path {} is {len} bytes, over this OS's {max}-byte Unix socket limit (use a shorter path or data dir)",
            path.display()
        );
    }
    Ok(())
}

/// Most active subscriptions on one client connection (well above 48 per host
/// across multiple serving hosts while bounding per-connection threads).
const MAX_HANDLES_PER_CONN: usize = 128;

/// Most pending async `list`/`view`/`repaint` requests queued on one connection.
const MAX_ASYNC_REQS: usize = 64;

/// Bounded queue for best-effort background `screen_close`/`input_close` calls.
const MAX_PENDING_CLOSES: usize = 256;

/// Bound for local bus flush / liveliness / probe RPC calls so a hung router
/// cannot wedge shutdown.
const LOCAL_OP_BOUND: Duration = Duration::from_secs(5);

/// Short bound for best-effort `screen_close` / `input_close` cleanup RPCs.
const CLOSE_RPC_BOUND: Duration = Duration::from_secs(2);

/// Legacy idle keepalive used ONLY when an older serving host returned
/// `watched: false` on `input` `open`. Watched sessions send zero keepalives.
const UNWATCHED_KEEPALIVE: Duration = Duration::from_secs(20);

/// Retries for an unanswered `input_send` batch with the same `seq` while the
/// handle is still live (never retried once canceled/offline).
const INPUT_SEND_RETRIES: usize = 2;

/// How a mux subscription opens its remote screen and input session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum OpenKind {
    /// Explicit `<host>/<ns>/<terminal>` address.
    Terminal,
    /// Agent shorthand `<name>@<host>`: opened via `screen_open_agent` /
    /// `input_open_agent` so the serving host resolves `screen_target`
    /// (covering adopted sessions and non-default `agents` namespaces).
    Agent(String),
}

/// Parsed subscription target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MuxTarget {
    pub link: LinkTarget,
    pub open_kind: OpenKind,
    /// Set for `<name>@<host>` or `<host>/agents/agent-<name>`, used to query
    /// the host's recorded end timestamp when found gone on reopen.
    pub agent_name: Option<String>,
}

impl MuxTarget {
    fn open_screen(
        &self,
        bus: &BusHandle,
        ctx: &Context,
        history_rows: u32,
        viewer_id: &str,
    ) -> anyhow::Result<ScreenOpened> {
        match &self.open_kind {
            OpenKind::Agent(name) => bus.client.screen_open_agent(
                ctx,
                &AgentRef {
                    name: name.clone(),
                    host: self.link.host.clone(),
                },
                history_rows,
                viewer_id,
            ),
            OpenKind::Terminal => bus.client.screen_open_terminal(
                ctx,
                &self.link.host,
                &self.link.ns,
                &self.link.terminal,
                history_rows,
                viewer_id,
            ),
        }
    }

    fn open_input(
        &self,
        bus: &BusHandle,
        ctx: &Context,
        from: &str,
        viewer_id: &str,
        viewport: Option<InputDims>,
    ) -> anyhow::Result<InputOpened> {
        match &self.open_kind {
            OpenKind::Agent(name) => bus.client.input_open_agent_with(
                ctx,
                &AgentRef {
                    name: name.clone(),
                    host: self.link.host.clone(),
                },
                from,
                viewer_id,
                viewport,
            ),
            OpenKind::Terminal => bus.client.input_open_terminal_with(
                ctx,
                &self.link.host,
                &self.link.ns,
                &self.link.terminal,
                from,
                viewer_id,
                viewport,
            ),
        }
    }
}

/// Parses `<host>/<ns>/<terminal>` or `<name>@<host>` (shorthand for an agent
/// resolved on `<host>` via `screen_target`), canonicalizing the host name.
pub(crate) fn parse_mux_id(raw: &str, bus_dir: &Path, own_host: &str) -> anyhow::Result<MuxTarget> {
    if raw.contains('/') {
        let mut parts = raw.split('/');
        let (Some(raw_host), Some(ns), Some(terminal), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            anyhow::bail!(
                "invalid terminal id {:?}: expected <host>/<ns>/<terminal> or <name>@<host>",
                raw
            );
        };
        agent_bus::validate_host(raw_host)?;
        agent_base::config::validate_termd_name("termd namespace", ns)?;
        agent_base::config::validate_termd_name("terminal id", terminal)?;
        let host = agent_bus::canonical_host(bus_dir, own_host, raw_host);
        let agent_name = (ns == "agents")
            .then(|| terminal.strip_prefix("agent-"))
            .flatten()
            .filter(|name| agent_bus::validate_agent(name).is_ok())
            .map(str::to_string);
        return Ok(MuxTarget {
            link: LinkTarget {
                host,
                ns: ns.to_string(),
                terminal: terminal.to_string(),
            },
            open_kind: OpenKind::Terminal,
            agent_name,
        });
    }
    if let Some((name, raw_host)) = raw.split_once('@') {
        agent_bus::validate_agent(name)?;
        agent_bus::validate_host(raw_host)?;
        let terminal = format!("agent-{name}");
        agent_base::config::validate_termd_name("terminal id", &terminal)?;
        let host = agent_bus::canonical_host(bus_dir, own_host, raw_host);
        return Ok(MuxTarget {
            link: LinkTarget {
                host,
                ns: "agents".to_string(),
                terminal,
            },
            open_kind: OpenKind::Agent(name.to_string()),
            agent_name: Some(name.to_string()),
        });
    }
    anyhow::bail!(
        "invalid terminal id {:?}: expected <host>/<ns>/<terminal> or <name>@<host>",
        raw
    )
}

/// Generates 32 random lowercase hex digits for `WELCOME.instance`.
fn random_instance_id() -> anyhow::Result<String> {
    let mut b = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut b))
        .map_err(|e| anyhow::anyhow!("reading /dev/urandom: {e}"))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

/// Thin CLI entry point for `agent screen --mux --socket PATH` (for tests and
/// development; production walls dial `<data dir>/bus/mux.sock` served by
/// `agent bus run`).
pub(crate) fn run_mux(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.socket.is_empty() {
        anyhow::bail!(
            "agent screen --mux needs --socket <path>: the socket to serve the bridge on"
        );
    }
    let me = ctx.caller_agent();
    let own_host = ctx.cfg().host.clone();
    let from = format!("{}@{own_host}", if me.is_empty() { "user" } else { &me });
    let bus_dir = PathBuf::from(ctx.cfg().bus_dir());
    let path = PathBuf::from(&args.socket);
    let (listener, _socket_file) = bind_socket(&path)?;
    let interrupts =
        Interrupts::with_wake().map_err(|e| anyhow::anyhow!("setting up signal wake pipe: {e}"))?;

    let cfg = MuxConfig {
        own_host,
        bus_dir,
        connect: ctx.bus_connector(),
        from,
        read_only: args.read_only,
        write_timeout: WRITE_TIMEOUT,
    };
    let bridge = MuxBridge::start(cfg)?;

    ctx.notice(format!(
        "Serving multiplexed remote screens on {} ({}; Ctrl-C stops)",
        path.display(),
        if args.read_only {
            "read-only"
        } else {
            "views may type"
        }
    ));
    serve_mux_with(listener, bridge, None, None, Some(&interrupts), &|m| {
        ctx.notice(m)
    })
}

/// Configuration for a mux bridge instance (used by `agent bus run`, CLI, and tests).
pub(crate) struct MuxConfig {
    pub own_host: String,
    pub bus_dir: PathBuf,
    pub connect: BusConnector,
    pub from: String,
    pub read_only: bool,
    pub write_timeout: Duration,
}

/// Background mux server hosted inside `agent bus run` (and in-process tests).
///
/// When given a `lock_path` (`<bus dir>/mux.lock`), holds an exclusive `flock`
/// for the lifetime of the listener. If a previous `agent bus run` is still
/// shutting down in its grace period and holds the lock, startup logs once and
/// waits on a blocking `flock` on a background thread (pure kernel event, never
/// a poll) before binding `mux.sock`, while remaining immediately cancellable
/// via [`MuxServer::stop`].
pub(crate) struct MuxServer {
    serving: Arc<AtomicBool>,
    #[cfg_attr(not(test), allow(dead_code))]
    serving_notify: Arc<(Mutex<bool>, Condvar)>,
    stop: Arc<AtomicBool>,
    wake_wr: OwnedFd,
    thread: Option<JoinHandle<()>>,
    #[cfg(test)]
    bridge: Option<Arc<MuxBridge>>,
}

fn open_lock_file(lock_path: &Path) -> anyhow::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(lock_path)
        .map_err(|e| anyhow::anyhow!("opening {}: {e}", lock_path.display()))
}

enum LockAttempt {
    Acquired(std::fs::File),
    Contended(std::fs::File),
}

fn try_flock_nonblocking(file: std::fs::File) -> anyhow::Result<LockAttempt> {
    // SAFETY: exclusive non-blocking flock on an owned open file descriptor.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        return Ok(LockAttempt::Acquired(file));
    }
    let err = io::Error::last_os_error();
    if err.kind() == io::ErrorKind::WouldBlock {
        return Ok(LockAttempt::Contended(file));
    }
    Err(anyhow::anyhow!("locking mux lock file: {err}"))
}

fn flock_blocking(file: &std::fs::File) -> io::Result<()> {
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

impl MuxServer {
    pub(crate) fn start(sock_path: &Path, cfg: MuxConfig) -> anyhow::Result<Self> {
        Self::start_with_lock(sock_path, None, cfg)
    }

    pub(crate) fn start_with_lock(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: MuxConfig,
    ) -> anyhow::Result<Self> {
        check_socket_path_len(sock_path)?;
        let dir = match sock_path.parent() {
            Some(d) if !d.as_os_str().is_empty() => d,
            _ => Path::new("."),
        };
        agent_termd::check_socket_dir(dir).map_err(|e| {
            anyhow::anyhow!(
                "refusing to serve the screen in {}: {e:#} (make it a directory of yours with mode 0700)",
                dir.display()
            )
        })?;
        // Allocate wake pipe BEFORE starting any bridge or background threads
        // so partial startup can never leak threads.
        let (wake_rd, wake_wr) = nonblocking_pipe()?;
        let stop = Arc::new(AtomicBool::new(false));

        let lock_state = match lock_path {
            Some(lp) => Some((
                lp.to_path_buf(),
                try_flock_nonblocking(open_lock_file(lp)?)?,
            )),
            None => None,
        };

        match lock_state {
            None | Some((_, LockAttempt::Acquired(_))) => {
                let lock_file = lock_state.map(|(_, att)| match att {
                    LockAttempt::Acquired(f) => f,
                    LockAttempt::Contended(_) => unreachable!(),
                });
                let (listener, socket_file) = bind_socket(sock_path)?;
                let bridge = MuxBridge::start(cfg)?;
                let serving = Arc::new(AtomicBool::new(true));
                let serving_notify = Arc::new((Mutex::new(true), Condvar::new()));
                let stop_cl = Arc::clone(&stop);
                let serving_cl = Arc::clone(&serving);
                let notify_cl = Arc::clone(&serving_notify);
                let bridge_cl = Arc::clone(&bridge);
                let thread = match std::thread::Builder::new()
                    .name("bus-screen-mux".into())
                    .spawn(move || {
                        let _ = serve_mux_with(
                            listener,
                            bridge_cl,
                            Some(wake_rd.as_raw_fd()),
                            Some(stop_cl),
                            None,
                            &|m| eprintln!("{m}"),
                        );
                        serving_cl.store(false, Ordering::SeqCst);
                        *notify_cl.0.lock().unwrap() = false;
                        notify_cl.1.notify_all();
                        drop(wake_rd);
                        // Unlink mux.sock BEFORE releasing mux.lock so a waiting
                        // successor never observes our stale socket path.
                        drop(socket_file);
                        drop(lock_file);
                    }) {
                    Ok(t) => t,
                    Err(e) => {
                        bridge.shutdown();
                        return Err(anyhow::anyhow!("spawning screen mux server thread: {e}"));
                    }
                };
                Ok(Self {
                    serving,
                    serving_notify,
                    stop,
                    wake_wr,
                    thread: Some(thread),
                    #[cfg(test)]
                    bridge: Some(bridge),
                })
            }
            Some((lp, LockAttempt::Contended(lock_file))) => {
                eprintln!(
                    "agent bus: waiting for previous screen mux on {} to release {}",
                    sock_path.display(),
                    lp.display()
                );
                let (acq_rd, acq_wr) = nonblocking_pipe()?;
                let serving = Arc::new(AtomicBool::new(false));
                let serving_notify = Arc::new((Mutex::new(false), Condvar::new()));
                let stop_waiter = Arc::clone(&stop);
                let stop_main = Arc::clone(&stop);
                let serving_cl = Arc::clone(&serving);
                let notify_cl = Arc::clone(&serving_notify);
                let sock_owned = sock_path.to_path_buf();
                // (cancelled, acquired_lock_file) guarded by one mutex so stop
                // racing with flock acquisition can never leak the lock file.
                let acquired_slot: Arc<Mutex<(bool, Option<std::fs::File>)>> =
                    Arc::new(Mutex::new((false, None)));
                let slot_waiter = Arc::clone(&acquired_slot);

                let waiter = std::thread::Builder::new()
                    .name("bus-mux-lock".into())
                    .spawn(move || {
                        if flock_blocking(&lock_file).is_ok() {
                            let mut guard = slot_waiter.lock().unwrap();
                            if !guard.0 && !stop_waiter.load(Ordering::SeqCst) {
                                guard.1 = Some(lock_file);
                            }
                        }
                        let byte = [1u8];
                        // SAFETY: non-blocking 1-byte write to owned wake pipe.
                        let _ = unsafe { libc::write(acq_wr.as_raw_fd(), byte.as_ptr().cast(), 1) };
                        drop(acq_wr);
                    })
                    .map_err(|e| anyhow::anyhow!("spawning mux lock waiter thread: {e}"))?;

                let slot_cancel = Arc::clone(&acquired_slot);
                let thread = match std::thread::Builder::new()
                    .name("bus-screen-mux".into())
                    .spawn(move || {
                        let mut fds = [
                            libc::pollfd {
                                fd: acq_rd.as_raw_fd(),
                                events: libc::POLLIN,
                                revents: 0,
                            },
                            libc::pollfd {
                                fd: wake_rd.as_raw_fd(),
                                events: libc::POLLIN,
                                revents: 0,
                            },
                        ];
                        let mut got_lock = false;
                        while !stop_main.load(Ordering::SeqCst) {
                            // SAFETY: valid 2-element pollfd array for open pipe fds.
                            let rc =
                                unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
                            if rc < 0 {
                                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                                    continue;
                                }
                                break;
                            }
                            if fds[1].revents != 0 {
                                drain_fd(wake_rd.as_raw_fd());
                                if stop_main.load(Ordering::SeqCst) {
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
                        if !got_lock || stop_main.load(Ordering::SeqCst) {
                            // Stop arrived while an external holder still holds the lock:
                            // mark cancelled under the mutex and drop any raced file.
                            let mut guard = acquired_slot.lock().unwrap();
                            guard.0 = true;
                            guard.1.take();
                            drop(wake_rd);
                            return;
                        }
                        let _ = waiter.join();
                        let lock_file = acquired_slot.lock().unwrap().1.take();
                        let Some(lock_file) = lock_file else {
                            drop(wake_rd);
                            return;
                        };
                        let (listener, socket_file) = match bind_socket(&sock_owned) {
                            Ok(pair) => pair,
                            Err(e) => {
                                eprintln!(
                                    "agent bus: screen mux failed to bind {} after acquiring lock: {e:#}",
                                    sock_owned.display()
                                );
                                drop(wake_rd);
                                drop(lock_file);
                                return;
                            }
                        };
                        let bridge = match MuxBridge::start(cfg) {
                            Ok(b) => b,
                            Err(e) => {
                                eprintln!("agent bus: screen mux failed to start: {e:#}");
                                drop(wake_rd);
                                drop(socket_file);
                                drop(lock_file);
                                return;
                            }
                        };
                        serving_cl.store(true, Ordering::SeqCst);
                        *notify_cl.0.lock().unwrap() = true;
                        notify_cl.1.notify_all();
                        let _ = serve_mux_with(
                            listener,
                            bridge,
                            Some(wake_rd.as_raw_fd()),
                            Some(stop_main),
                            None,
                            &|m| eprintln!("{m}"),
                        );
                        serving_cl.store(false, Ordering::SeqCst);
                        *notify_cl.0.lock().unwrap() = false;
                        notify_cl.1.notify_all();
                        drop(wake_rd);
                        drop(socket_file);
                        drop(lock_file);
                    }) {
                    Ok(t) => t,
                    Err(e) => {
                        stop.store(true, Ordering::SeqCst);
                        let mut guard = slot_cancel.lock().unwrap();
                        guard.0 = true;
                        guard.1.take();
                        return Err(anyhow::anyhow!("spawning screen mux server thread: {e}"));
                    }
                };

                Ok(Self {
                    serving,
                    serving_notify,
                    stop,
                    wake_wr,
                    thread: Some(thread),
                    #[cfg(test)]
                    bridge: None,
                })
            }
        }
    }

    pub(crate) fn serving_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.serving)
    }

    #[cfg(test)]
    pub(crate) fn wait_serving(&self, timeout: Duration) -> bool {
        let (lock, cvar) = &*self.serving_notify;
        let guard = lock.lock().unwrap();
        let (guard, _) = cvar
            .wait_timeout_while(guard, timeout, |serving| !*serving)
            .unwrap();
        *guard
    }

    pub(crate) fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let byte = [1u8];
        // SAFETY: non-blocking 1-byte write to owned wake pipe.
        let _ = unsafe { libc::write(self.wake_wr.as_raw_fd(), byte.as_ptr().cast(), 1) };
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        self.serving.store(false, Ordering::SeqCst);
    }
}

impl Drop for MuxServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// In-process mux bridge handle for integration tests that need a shorter
/// `write_timeout` without waiting 30 s.
#[doc(hidden)]
pub struct TestMuxHandle {
    _server: MuxServer,
}

/// Starts a mux bridge on `sock_path` in a background thread with a custom
/// `write_timeout` (for integration tests only).
#[doc(hidden)]
pub fn spawn_test_mux(
    sock_path: &Path,
    bus_dir: &Path,
    own_host: &str,
    write_timeout: Duration,
) -> anyhow::Result<TestMuxHandle> {
    let dir_cl = bus_dir.to_path_buf();
    let host_cl = own_host.to_string();
    let cfg = MuxConfig {
        own_host: own_host.to_string(),
        bus_dir: bus_dir.to_path_buf(),
        connect: Arc::new(move || agent_bus::connect_local(&dir_cl, &host_cl)),
        from: format!("user@{own_host}"),
        read_only: false,
        write_timeout,
    };
    let server = MuxServer::start(sock_path, cfg)?;
    Ok(TestMuxHandle { _server: server })
}

/// Runs the mux server on `listener` until a stop event fires (`stop_flag` +
/// `stop_wake_fd`, or `interrupts`). Closes every connection, undeclares every
/// connection's viewer token, and joins every thread before returning.
fn serve_mux_with(
    listener: UnixListener,
    bridge: Arc<MuxBridge>,
    stop_wake_fd: Option<RawFd>,
    stop_flag: Option<Arc<AtomicBool>>,
    interrupts: Option<&Interrupts>,
    notice: &dyn Fn(String),
) -> anyhow::Result<()> {
    listener.set_nonblocking(true)?;
    let conns: Arc<Mutex<HashMap<u64, ConnEntry>>> = Arc::default();
    let mut next_conn_id = 0u64;

    loop {
        if should_stop(interrupts, stop_flag.as_deref()) {
            break;
        }
        let mut fds = Vec::with_capacity(3);
        let idx_listener = fds.len();
        fds.push(libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        let idx_sig = interrupts.and_then(Interrupts::wake_fd).map(|fd| {
            let i = fds.len();
            fds.push(libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            });
            i
        });
        let idx_stop = stop_wake_fd.map(|fd| {
            let i = fds.len();
            fds.push(libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            });
            i
        });

        // SAFETY: `fds` points to valid open file descriptors for the duration of poll(2).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            notice(format!("agent screen --mux: poll: {err}"));
            break;
        }
        if let Some(i) = idx_sig
            && fds[i].revents != 0
        {
            if let Some(int) = interrupts {
                int.drain_wake();
            }
            if should_stop(interrupts, stop_flag.as_deref()) {
                break;
            }
        }
        if let Some(i) = idx_stop
            && fds[i].revents != 0
        {
            drain_fd(fds[i].fd);
            if should_stop(interrupts, stop_flag.as_deref()) {
                break;
            }
        }
        if fds[idx_listener].revents != 0 {
            loop {
                let sock = match listener.accept() {
                    Ok((sock, _)) => sock,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        notice(format!("agent screen --mux: accepting a view: {e}"));
                        break;
                    }
                };
                accept_mux_conn(sock, &bridge, &conns, &mut next_conn_id);
            }
        }
    }

    // Shutdown: cancel all bus RPC contexts first so blocked connection actors
    // unwind immediately, then shut down client sockets, join every connection
    // thread (undeclaring every connection's viewer token), and tear down the
    // bridge (no thread left behind).
    bridge.begin_shutdown();
    let (socks, threads): (Vec<UnixStream>, Vec<JoinHandle<()>>) = {
        let mut map = conns.lock().unwrap();
        let mut socks = Vec::with_capacity(map.len());
        let mut threads = Vec::with_capacity(map.len());
        for (_, entry) in map.drain() {
            if let Some(s) = entry.sock {
                socks.push(s);
            }
            if let Some(h) = entry.thread {
                threads.push(h);
            }
        }
        (socks, threads)
    };
    for sock in socks {
        let _ = sock.shutdown(std::net::Shutdown::Both);
    }
    for t in threads {
        let _ = t.join();
    }
    bridge.shutdown();
    Ok(())
}

fn should_stop(interrupts: Option<&Interrupts>, stop_flag: Option<&AtomicBool>) -> bool {
    interrupts.is_some_and(Interrupts::fired) || stop_flag.is_some_and(|f| f.load(Ordering::SeqCst))
}

fn drain_fd(fd: RawFd) {
    let mut buf = [0u8; 64];
    loop {
        // SAFETY: non-blocking drain of an owned wake pipe fd.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n <= 0 {
            break;
        }
    }
}

// ---------------------------------------------------------------------------
// Connection Writer (`MuxWriter`) — single bounded timeout + fail-closed close
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
const SEND_FLAGS: libc::c_int = libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
#[cfg(not(target_os = "linux"))]
const SEND_FLAGS: libc::c_int = libc::MSG_DONTWAIT;

/// Writes all of `buf` to non-blocking/blocking Unix stream `fd` within a
/// SINGLE overall `timeout` deadline (unlike `write_all` + `SO_SNDTIMEO` on
/// Linux, which takes ~2× `SO_SNDTIMEO` when the first `send` returns a partial
/// count right at the timeout).
fn write_all_bounded(fd: RawFd, mut buf: &[u8], timeout: Duration) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    while !buf.is_empty() {
        // SAFETY: `buf` points to valid memory of length `buf.len()`, `fd` is
        // an open Unix stream socket owned by the caller.
        let n = unsafe { libc::send(fd, buf.as_ptr().cast(), buf.len(), SEND_FLAGS) };
        if n > 0 {
            buf = &buf[n as usize..];
            continue;
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "mux socket write returned 0",
            ));
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() == io::ErrorKind::WouldBlock {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "mux socket write timed out",
                ));
            }
            let wait_ms = left.as_millis().clamp(1, i32::MAX as u128) as libc::c_int;
            let mut pfd = libc::pollfd {
                fd,
                events: libc::POLLOUT,
                revents: 0,
            };
            // SAFETY: valid 1-element pollfd for open socket fd.
            let rc = unsafe { libc::poll(&mut pfd, 1, wait_ms) };
            if rc < 0 {
                let perr = io::Error::last_os_error();
                if perr.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(perr);
            }
            if rc == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "mux socket write timed out",
                ));
            }
            if (pfd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "mux socket closed while waiting to write",
                ));
            }
            continue;
        }
        return Err(err);
    }
    Ok(())
}

struct MuxWriterInner {
    sock: UnixStream,
    timeout: Duration,
    dead: bool,
}

/// Serialized connection writer shared across a connection's reader, handle
/// actors, input pumps, and async request worker.
///
/// Any write failure (including a partial-frame timeout) immediately marks the
/// writer dead and calls `shutdown(Shutdown::Both)` under the lock so no other
/// writer can ever append bytes after a truncated frame, and the connection
/// reader wakes up at once to tear down all handles on that connection.
struct MuxWriter {
    inner: Mutex<MuxWriterInner>,
}

type ConnWriter = Arc<MuxWriter>;

impl MuxWriter {
    fn new(sock: UnixStream, timeout: Duration) -> ConnWriter {
        Arc::new(Self {
            inner: Mutex::new(MuxWriterInner {
                sock,
                timeout,
                dead: false,
            }),
        })
    }

    fn write_frame(&self, bytes: &[u8]) -> io::Result<()> {
        let mut g = self.inner.lock().unwrap();
        if g.dead {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "mux connection closed",
            ));
        }
        let res = write_all_bounded(g.sock.as_raw_fd(), bytes, g.timeout);
        if res.is_err() {
            g.dead = true;
            let _ = g.sock.shutdown(std::net::Shutdown::Both);
        }
        res
    }

    fn write_json(&self, ty: u8, v: &Value) -> io::Result<()> {
        self.write_frame(&frame::encode_json(ty, 0, v))
    }

    fn reply_err(&self, req: u64, code: &str, message: &str) -> io::Result<()> {
        self.write_json(
            ty::REPLY,
            &json!({"req": req, "ok": false, "error": {"code": code, "message": clip(message)}}),
        )
    }

    fn write_event_error(&self, handle: u32, code: &str, message: &str) -> io::Result<()> {
        let ev = json!({"ev": "error", "code": code, "message": clip(message)});
        self.write_frame(&frame::encode_json(ty::EVENT, handle, &ev))
    }

    fn write_error(&self, code: &str, message: &str) {
        let mut g = self.inner.lock().unwrap();
        if !g.dead {
            let bytes = frame::encode_json(
                ty::ERROR,
                0,
                &json!({"code": code, "message": clip(message)}),
            );
            let _ = write_all_bounded(
                g.sock.as_raw_fd(),
                &bytes,
                g.timeout.min(Duration::from_secs(1)),
            );
            g.dead = true;
            let _ = g.sock.shutdown(std::net::Shutdown::Both);
        }
    }

    fn shutdown(&self) {
        let mut g = self.inner.lock().unwrap();
        g.dead = true;
        let _ = g.sock.shutdown(std::net::Shutdown::Both);
    }
}

struct ConnEntry {
    sock: Option<UnixStream>,
    thread: Option<JoinHandle<()>>,
}

fn accept_mux_conn(
    sock: UnixStream,
    bridge: &Arc<MuxBridge>,
    conns: &Arc<Mutex<HashMap<u64, ConnEntry>>>,
    next_conn_id: &mut u64,
) {
    let _ = sock.set_nonblocking(false);
    if agent_termd::verify_peer_creds(&sock).is_err() {
        return;
    }
    let (Ok(handle_sock), Ok(wsock), Ok(teardown_sock)) =
        (sock.try_clone(), sock.try_clone(), sock.try_clone())
    else {
        return;
    };
    let w = MuxWriter::new(wsock, bridge.write_timeout);
    let id = *next_conn_id;
    {
        let mut open = conns.lock().unwrap();
        // Reap finished connection handles first so stale closed clients don't
        // count against MAX_VIEWS.
        let done_ids: Vec<u64> = open
            .iter()
            .filter_map(|(&cid, e)| {
                e.thread
                    .as_ref()
                    .is_some_and(JoinHandle::is_finished)
                    .then_some(cid)
            })
            .collect();
        for cid in done_ids {
            if let Some(mut e) = open.remove(&cid)
                && let Some(t) = e.thread.take()
            {
                let _ = t.join();
            }
        }
        if open.len() >= MAX_VIEWS {
            drop(open);
            w.write_error(
                "unavailable",
                &format!("agent screen --mux serves at most {MAX_VIEWS} connections at once"),
            );
            return;
        }
        open.insert(
            id,
            ConnEntry {
                sock: Some(handle_sock),
                thread: None,
            },
        );
    }
    *next_conn_id += 1;
    let bridge_cl = Arc::clone(bridge);
    let conns_cl = Arc::clone(conns);
    let w_cl = Arc::clone(&w);
    let spawned = std::thread::Builder::new()
        .name(format!("screen-mux-conn-{id}"))
        .spawn(move || {
            serve_mux_conn(sock, teardown_sock, w_cl, bridge_cl);
            // Release the duplicated socket fd immediately on disconnect while
            // keeping the JoinHandle in `conns` to be joined on next accept or shutdown.
            if let Some(entry) = conns_cl.lock().unwrap().get_mut(&id) {
                entry.sock = None;
            }
        });
    match spawned {
        Ok(t) => {
            if let Some(entry) = conns.lock().unwrap().get_mut(&id) {
                entry.thread = Some(t);
            }
        }
        Err(e) => {
            conns.lock().unwrap().remove(&id);
            w.write_error(
                "unavailable",
                &format!("agent screen --mux: no thread for connection: {e}"),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Shared Bus & Host Coordinator (`MuxBridge`)
// ---------------------------------------------------------------------------

struct BusSession {
    session_id: u64,
    /// Local Zenoh client session for RPCs, viewer tokens, `probe`, and
    /// uncached `alive_now` queries. Never registers `follow_alive`.
    conn: Conn,
    /// Dedicated local Zenoh client session solely for `follow_alive("rmux/*/alive")`,
    /// opened and closed together with `conn` under the same `session_id` (one
    /// per `MuxBridge`, not per handle or connection).
    ///
    /// Kept separate from `conn` because in Zenoh 1.10.2:
    /// - `Face::send_close()` (`zenoh-1.10.2/src/net/routing/dispatcher/face.rs:726-853`)
    ///   calls `finalize_pending_queries` (L729, delivering `ResponseFinal` ->
    ///   `NoRespondersError`) BEFORE `ctrl_lock` + `wtables` atomically remove
    ///   queryables and tokens (L731-849), and writes `UndeclareQueryable` then
    ///   `UndeclareToken` last (L850-852).
    /// - A client session holding a liveliness subscriber (`follow_alive`) answers
    ///   `liveliness().get()` immediately from its own cached `remote_tokens`
    ///   (`zenoh-1.10.2/src/net/routing/dispatcher/interests.rs:309-324`,
    ///   `zenoh-1.10.2/src/net/routing/hat/client/token.rs:242-252`) before
    ///   `UndeclareToken` is read from `bus.sock`, even after `agent-busd` has
    ///   already removed the token from its router tables.
    ///
    /// With `follow_alive` isolated on `alive_conn`, `conn`'s client
    /// `remote_tokens` cache stays empty so `conn.alive_now_ctx` always queries
    /// `agent-busd` directly under `ctrl_lock` (`face.rs:567`). Do NOT merge
    /// these two sessions back together.
    alive_conn: Conn,
    client: RpcClient,
    /// Cancels `follow_alive` when tearing down or replacing this session.
    sub_cancel: CancelFn,
}

impl BusSession {
    fn snapshot(&self) -> BusHandle {
        BusHandle {
            session_id: self.session_id,
            conn: self.conn.clone(),
            client: self.client.clone(),
        }
    }
}

#[derive(Clone)]
struct BusHandle {
    session_id: u64,
    conn: Conn,
    client: RpcClient,
}

#[derive(Default)]
struct ConnViewerInner {
    session_id: u64,
    closed: bool,
    /// One viewer liveliness token per serving host this wall connection talks
    /// to: dropped together on wall disconnect (so remote hosts reap this
    /// connection's streams and input sessions at once even while `agent bus
    /// run` stays up), and rotated per host on `Alive up:false` so a host flap
    /// reaps any orphaned or canceled-in-flight watched opens without affecting
    /// other hosts.
    tokens: HashMap<String, ViewerToken>,
}

/// Per-wall-connection viewer liveliness token manager.
struct ConnViewer {
    inner: Mutex<ConnViewerInner>,
}

impl ConnViewer {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(ConnViewerInner::default()),
        })
    }

    fn viewer_id_for(&self, bus: &BusHandle, host: &str) -> anyhow::Result<String> {
        {
            let inner = self.inner.lock().unwrap();
            if inner.closed {
                anyhow::bail!("mux connection closed");
            }
            if inner.session_id == bus.session_id
                && let Some(tok) = inner.tokens.get(host)
            {
                return Ok(tok.id().to_string());
            }
        }
        let tok = bus.conn.declare_viewer()?;
        let _ = bus.conn.flush_timeout(LOCAL_OP_BOUND);
        let id = tok.id().to_string();
        let (stale_tokens, extra_tok, ret_id) = {
            let mut inner = self.inner.lock().unwrap();
            if inner.closed {
                (Vec::new(), Some(tok), None)
            } else {
                let stale = if inner.session_id != bus.session_id {
                    inner.session_id = bus.session_id;
                    inner.tokens.drain().map(|(_, t)| t).collect()
                } else {
                    Vec::new()
                };
                if let Some(existing) = inner.tokens.get(host) {
                    (stale, Some(tok), Some(existing.id().to_string()))
                } else {
                    inner.tokens.insert(host.to_string(), tok);
                    (stale, None, Some(id))
                }
            }
        };
        drop(stale_tokens);
        drop(extra_tok);
        ret_id.ok_or_else(|| anyhow::anyhow!("mux connection closed"))
    }

    fn drop_host(&self, host: &str) {
        let old = self.inner.lock().unwrap().tokens.remove(host);
        drop(old);
    }

    fn close_all(&self) {
        let old: Vec<ViewerToken> = {
            let mut inner = self.inner.lock().unwrap();
            inner.closed = true;
            inner.tokens.drain().map(|(_, t)| t).collect()
        };
        drop(old);
    }
}

struct BridgeState {
    bus: Option<BusSession>,
    /// Hosts whose `rmux/<host>/alive` token is currently held on the bus.
    alive_hosts: HashSet<String>,
    /// Per-host monotonic sequence bumped on every `Alive` up/down event so a
    /// slower `probe` snapshot (`alive_now`) never overwrites a newer event.
    alive_seq: HashMap<String, u64>,
    next_alive_seq: u64,
    /// Hosts observed alive at any point during this bridge's life (covers
    /// transitive peers reachable via a hub).
    seen_hosts: HashSet<String>,
    /// Active handles grouped by canonical host name.
    by_host: HashMap<String, Vec<Arc<HandleShared>>>,
    /// When a `probe` with `wake`/`network` is running, `Alive up:false`
    /// events caused by it use this `reconnecting` reason.
    active_probe_down_reason: Option<&'static str>,
    /// Why each host that is down went down, recorded where the down was
    /// decided (an `Alive` down, or a probe finding it dead) and dropped when
    /// it is seen up again. A handle whose own pull fails because the same
    /// link died reports this reason, so every path agrees even after the
    /// probe that found it has finished.
    host_down_reasons: HashMap<String, &'static str>,
    /// Per-host `alive_seq` advanced only after `signal_down` / `signal_up` has
    /// finished delivering to every handle, so `wait_alive_seq` cannot observe
    /// a bump before `ctrl.host_down` / `ctrl.down_reason` is set.
    #[cfg(test)]
    delivered_alive_seq: HashMap<String, u64>,
}

impl BridgeState {
    fn record_alive(&mut self, host: &str, up: bool) -> u64 {
        self.next_alive_seq += 1;
        let seq = self.next_alive_seq;
        self.alive_seq.insert(host.to_string(), seq);
        if up {
            self.alive_hosts.insert(host.to_string());
            self.seen_hosts.insert(host.to_string());
            self.host_down_reasons.remove(host);
        } else {
            self.alive_hosts.remove(host);
        }
        seq
    }

    #[cfg(test)]
    fn mark_alive_delivered(&mut self, host: &str, seq: u64) {
        let entry = self
            .delivered_alive_seq
            .entry(host.to_string())
            .or_insert(0);
        *entry = (*entry).max(seq);
    }

    /// The `reconnecting` reason for `host` being down: the one recorded
    /// when its down was decided, else a running probe's, else
    /// `host_offline`.
    fn down_reason(&self, host: &str) -> &'static str {
        self.host_down_reasons
            .get(host)
            .copied()
            .or(self.active_probe_down_reason)
            .unwrap_or("host_offline")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CloseTarget {
    Screen(String),
    Input(String),
}

struct CloseJob {
    client: RpcClient,
    host: String,
    target: CloseTarget,
}

#[derive(Clone, Copy, Debug)]
enum ProbeKind {
    Wake,
    Network,
    Manual,
}

impl ProbeKind {
    fn bus_reason(self) -> &'static str {
        match self {
            ProbeKind::Wake => PROBE_REASON_WAKE,
            ProbeKind::Network => PROBE_REASON_NETWORK,
            ProbeKind::Manual => PROBE_REASON_MANUAL,
        }
    }

    fn down_reason(self) -> &'static str {
        match self {
            ProbeKind::Wake => "waking",
            ProbeKind::Network => "network_changed",
            ProbeKind::Manual => "host_offline",
        }
    }
}

struct ProbeSlot {
    pending: Option<ProbeKind>,
    closed: bool,
}

/// Per-host deferred remote stream/input closes recorded when a handle hits a
/// serving-host `busy` `lost failed` or when `run_closer` receives `busy` (so
/// we never fire `screen_close` into a still-saturated host and never leak
/// watched streams across wall resubscribe cycles). Flushed at most one target
/// per slot-freeing `ScreenOpHub` completion or live handle on that host; leaf
/// mutex (never held across I/O or channel sends).
///
/// A deferred close can wait until the next slot-freeing event on that host,
/// or indefinitely if the bridge has no handles left on that host. That is
/// acceptable because the serving host reaps unpulled streams (and viewer-
/// watched ones on wall disconnect), bridge shutdown flushes all entries via
/// `take_all`, and each host's list is capped at `MAX_PENDING_CLOSES`.
#[derive(Default)]
struct PendingHostCloses {
    has_any: AtomicBool,
    by_host: Mutex<HashMap<String, Vec<CloseTarget>>>,
    #[cfg(test)]
    cond: Condvar,
}

impl PendingHostCloses {
    fn record(&self, host: &str, stream_id: Option<String>, input_sid: Option<String>) {
        let mut targets = Vec::new();
        if let Some(sid) = input_sid
            && !sid.is_empty()
        {
            targets.push(CloseTarget::Input(sid));
        }
        if let Some(sid) = stream_id
            && !sid.is_empty()
        {
            targets.push(CloseTarget::Screen(sid));
        }
        self.put_back(host, targets);
    }

    fn put_back(&self, host: &str, targets: Vec<CloseTarget>) {
        if targets.is_empty() {
            return;
        }
        let mut map = self.by_host.lock().unwrap();
        let list = map.entry(host.to_string()).or_default();
        for t in targets {
            if list.len() >= MAX_PENDING_CLOSES {
                break;
            }
            if !list.contains(&t) {
                list.push(t);
            }
        }
        if !list.is_empty() {
            self.has_any.store(true, Ordering::Release);
        }
        #[cfg(test)]
        self.cond.notify_all();
    }

    /// Pops at most one deferred close target for `host` (FIFO, so a target
    /// re-deferred to the back on `busy` rotates behind any peers).
    fn take_one(&self, host: &str) -> Option<CloseTarget> {
        if !self.has_any.load(Ordering::Acquire) {
            return None;
        }
        let mut map = self.by_host.lock().unwrap();
        let list = map.get_mut(host)?;
        let item = if list.is_empty() {
            None
        } else {
            Some(list.remove(0))
        };
        if list.is_empty() {
            map.remove(host);
        }
        self.has_any.store(!map.is_empty(), Ordering::Release);
        #[cfg(test)]
        self.cond.notify_all();
        item
    }

    fn take_all(&self) -> Vec<(String, Vec<CloseTarget>)> {
        if !self.has_any.load(Ordering::Acquire) {
            return Vec::new();
        }
        let mut map = self.by_host.lock().unwrap();
        self.has_any.store(false, Ordering::Release);
        let all = map.drain().collect();
        #[cfg(test)]
        self.cond.notify_all();
        all
    }

    #[cfg(test)]
    fn wait_host_len(&self, host: &str, want: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut map = self.by_host.lock().unwrap();
        loop {
            let cur = map.get(host).map_or(0, Vec::len);
            if cur == want {
                return;
            }
            let rem = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_else(|| {
                    panic!(
                        "timed out waiting for pending_host_closes[{host:?}] len={want} (got {cur}: {:?})",
                        map.get(host)
                    )
                });
            let (next, res) = self.cond.wait_timeout(map, rem).unwrap();
            map = next;
            if res.timed_out() {
                let cur = map.get(host).map_or(0, Vec::len);
                assert_eq!(
                    cur,
                    want,
                    "timed out waiting for pending_host_closes[{host:?}] len={want} (got {:?})",
                    map.get(host)
                );
            }
        }
    }
}

struct MuxBridge {
    own_host: String,
    bus_dir: PathBuf,
    connect: BusConnector,
    from: String,
    read_only: bool,
    write_timeout: Duration,
    instance: String,
    next_handle: AtomicU64,
    next_bus_session: AtomicU64,
    shutting_down: AtomicBool,
    /// Canceled at the start of shutdown to unwind live stream/probe/alive RPCs
    /// immediately.
    shutdown_ctx: Context,
    shutdown_cancel: CancelFn,
    /// Separate context for explicit `input_close`/`screen_close` cleanup RPCs
    /// (each bounded by `CLOSE_RPC_BOUND`), kept live while connections tear
    /// down and `run_closer` drains so `watched: false` hosts still receive
    /// explicit closes on bridge stop.
    close_ctx: Context,
    close_cancel: CancelFn,
    state: Mutex<BridgeState>,
    bus_wake_wr: OwnedFd,
    probe_slot: Arc<(Mutex<ProbeSlot>, Condvar)>,
    close_tx: Mutex<Option<std::sync::mpsc::SyncSender<CloseJob>>>,
    closer_thread: Mutex<Option<JoinHandle<()>>>,
    pending_host_closes: Arc<PendingHostCloses>,
    screen_op_hub: Arc<ScreenOpHub>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    #[cfg(test)]
    alive_seq_cv: Condvar,
}

#[derive(Default)]
struct HostScreenOps {
    /// Count of this mux's own `OP_SCREEN` RPCs currently in flight to this
    /// host (pulls, repaints, views, lists, opens, closes).
    in_flight: usize,
    /// Count of waiters currently parked on this host (busy `screen_next`
    /// pulls and busy `repaint`s).
    parked: usize,
    /// Monotonically bumped on every non-busy `OP_SCREEN` completion for this
    /// host while `in_flight > 0 || parked > 0`.
    done_gen: u64,
    /// Monotonically bumped whenever `in_flight` drops to `0` while
    /// `parked > 0` (e.g. our last in-flight op also hit `busy`, leaving
    /// nothing of ours in flight to wake parked waiters).
    idle_gen: u64,
}

#[derive(Default)]
struct ScreenOpState {
    /// Per-host in-flight/parked tracking. Entries exist ONLY while
    /// `in_flight > 0 || parked > 0`, so arbitrary `list` host queries never
    /// grow this map after completion.
    hosts: HashMap<String, HostScreenOps>,
    next_waiter_id: u64,
    waiters: HashMap<u64, Arc<(Mutex<AsyncQueue>, Condvar)>>,
}

type SlotFreedFn = Box<dyn Fn(&str) + Send + Sync>;

struct ScreenOpHub {
    state: Mutex<ScreenOpState>,
    /// Condvar waking parked busy `HandleActor::run_live` pulls on a host
    /// `OP_SCREEN` completion, `in_flight -> 0` drop, or `pull_ctx` cancel.
    pull_cv: Condvar,
    /// Optional bridge hook invoked outside `self.state` whenever one of this
    /// mux's own requests completes non-busy and frees a remote slot on `host`,
    /// flushing at most one deferred host close.
    on_slot_freed: OnceLock<SlotFreedFn>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TicketStatus {
    Waiting,
    Completed,
    HostIdle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WaitOutcome {
    Completed,
    HostIdle,
    Canceled,
}

struct ScreenParkGuard {
    hub: Arc<ScreenOpHub>,
    host: String,
}

impl Drop for ScreenParkGuard {
    fn drop(&mut self) {
        let mut st = self.hub.state.lock().unwrap();
        if let Some(entry) = st.hosts.get_mut(&self.host) {
            entry.parked = entry.parked.saturating_sub(1);
            if entry.in_flight == 0 && entry.parked == 0 {
                st.hosts.remove(&self.host);
            }
        }
    }
}

/// Ticket registered atomically when an `OP_SCREEN` RPC gets `busy` while
/// another of this mux's `OP_SCREEN` RPCs is still in flight to the same host.
struct ScreenParkTicket {
    since_done_gen: u64,
    since_idle_gen: u64,
    _guard: ScreenParkGuard,
}

/// RAII guard tracking one in-flight `OP_SCREEN` RPC to `host`.
///
/// Dropping without calling `finish_*` decrements `in_flight` safely (waking
/// any parked waiters if `in_flight` hits `0`), so `in_flight` can never leak.
struct ScreenOpGuard {
    hub: Arc<ScreenOpHub>,
    host: String,
    active: bool,
}

impl ScreenOpGuard {
    /// Marks one discrete `OP_SCREEN` request completed non-busy with a remote
    /// reply (freeing a remote slot): wakes parked waiters AND flushes at most
    /// one deferred close for `self.host`.
    fn finish_done(mut self) {
        self.active = false;
        self.hub.finish_op_internal(&self.host, true, true, false);
    }

    /// Marks one `OP_SCREEN` request completed without flushing deferred host
    /// closes (used when a handle will flush once upon going live, or when the
    /// RPC failed locally/unanswered without freeing a remote slot).
    fn finish_done_no_flush(mut self) {
        self.active = false;
        self.hub.finish_op_internal(&self.host, true, false, false);
    }

    fn finish_busy_no_park(mut self) {
        self.active = false;
        self.hub.finish_op_internal(&self.host, false, false, false);
    }

    /// Atomically decrements `in_flight` for a `busy` reply and, iff another
    /// `OP_SCREEN` op of ours is still in flight on `host`, registers a parked
    /// waiter ticket under the SAME `hub.state` lock (zero window for a
    /// completion or `in_flight -> 0` drop to slip past). Returns `None` when
    /// `in_flight` reached `0`, also waking any already-parked waiters on
    /// `host`.
    fn finish_busy_and_try_park(mut self) -> Option<ScreenParkTicket> {
        self.active = false;
        self.hub.finish_op_internal(&self.host, false, false, true)
    }

    /// Records that one `OP_SCREEN` RPC in an active pull loop completed
    /// normally (bumping `done_gen` and waking any parked waiters) without
    /// dropping `in_flight` while the loop forwards frames and immediately
    /// issues the next pull. Does NOT flush deferred host closes because the
    /// pull loop immediately re-occupies its slot on a saturated host.
    fn notify_completed(&self) {
        if self.active {
            self.hub.notify_in_flight_completed(&self.host);
        }
    }

    fn finish_result<T>(self, res: &anyhow::Result<T>) {
        match res {
            Ok(_) => self.finish_done(),
            Err(e) if is_structured_busy(e) => self.finish_busy_no_park(),
            Err(e)
                if agent_bus::is_unanswered(e)
                    || agent_bus::is_no_bus(e)
                    || agent_bus::is_canceled(e) =>
            {
                self.finish_done_no_flush();
            }
            Err(_) => self.finish_done(),
        }
    }
}

impl Drop for ScreenOpGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.hub.finish_op_internal(&self.host, false, false, false);
        }
    }
}

impl ScreenOpHub {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ScreenOpState::default()),
            pull_cv: Condvar::new(),
            on_slot_freed: OnceLock::new(),
        })
    }

    fn set_on_slot_freed(&self, cb: SlotFreedFn) {
        let _ = self.on_slot_freed.set(cb);
    }

    fn notify_freed_slot(&self, host: &str) {
        if let Some(cb) = self.on_slot_freed.get() {
            cb(host);
        }
    }

    fn register_waiter(&self, queue: Arc<(Mutex<AsyncQueue>, Condvar)>) -> u64 {
        let mut st = self.state.lock().unwrap();
        let id = st.next_waiter_id;
        st.next_waiter_id = st.next_waiter_id.wrapping_add(1);
        st.waiters.insert(id, queue);
        id
    }

    fn unregister_waiter(&self, id: u64) {
        self.state.lock().unwrap().waiters.remove(&id);
    }

    fn begin_op(self: &Arc<Self>, host: &str) -> ScreenOpGuard {
        let mut st = self.state.lock().unwrap();
        if let Some(entry) = st.hosts.get_mut(host) {
            entry.in_flight += 1;
        } else {
            st.hosts.insert(
                host.to_string(),
                HostScreenOps {
                    in_flight: 1,
                    ..Default::default()
                },
            );
        }
        ScreenOpGuard {
            hub: Arc::clone(self),
            host: host.to_string(),
            active: true,
        }
    }

    fn finish_op_internal(
        self: &Arc<Self>,
        host: &str,
        completed_non_busy: bool,
        freed_remote_slot: bool,
        try_park: bool,
    ) -> Option<ScreenParkTicket> {
        let (ticket, waiters_to_notify) = {
            let mut st = self.state.lock().unwrap();
            let entry = st.hosts.get_mut(host)?;
            entry.in_flight = entry.in_flight.saturating_sub(1);

            if completed_non_busy {
                if entry.parked > 0 {
                    entry.done_gen = entry.done_gen.wrapping_add(1);
                    self.pull_cv.notify_all();
                    let waiters: Vec<Arc<(Mutex<AsyncQueue>, Condvar)>> =
                        st.waiters.values().cloned().collect();
                    (None, waiters)
                } else if entry.in_flight > 0 {
                    entry.done_gen = entry.done_gen.wrapping_add(1);
                    #[cfg(test)]
                    self.pull_cv.notify_all();
                    (None, Vec::new())
                } else {
                    st.hosts.remove(host);
                    #[cfg(test)]
                    self.pull_cv.notify_all();
                    (None, Vec::new())
                }
            } else if entry.in_flight == 0 {
                if entry.parked > 0 {
                    entry.idle_gen = entry.idle_gen.wrapping_add(1);
                    self.pull_cv.notify_all();
                    let waiters: Vec<Arc<(Mutex<AsyncQueue>, Condvar)>> =
                        st.waiters.values().cloned().collect();
                    (None, waiters)
                } else {
                    st.hosts.remove(host);
                    #[cfg(test)]
                    self.pull_cv.notify_all();
                    (None, Vec::new())
                }
            } else if try_park {
                // Capture generations AFTER the `busy` reply and increment
                // `parked` atomically under `self.state`: closes both the
                // spin window (F2) and any missed-completion / `in_flight -> 0`
                // window between `busy` and parking (R1).
                entry.parked += 1;
                let since_done_gen = entry.done_gen;
                let since_idle_gen = entry.idle_gen;
                #[cfg(test)]
                self.pull_cv.notify_all();
                let ticket = ScreenParkTicket {
                    since_done_gen,
                    since_idle_gen,
                    _guard: ScreenParkGuard {
                        hub: Arc::clone(self),
                        host: host.to_string(),
                    },
                };
                (Some(ticket), Vec::new())
            } else {
                (None, Vec::new())
            }
        };
        // Lock order: `self.state` is dropped before acquiring each queue
        // mutex, avoiding inversion with `run_async_reqs` (which calls
        // `check_ticket` while holding its queue mutex). Locking each queue
        // mutex briefly before `notify_all` prevents lost condvar wakeups.
        for q in waiters_to_notify {
            let (lock, cv) = &*q;
            let g = lock.lock().unwrap();
            drop(g);
            cv.notify_all();
        }
        if freed_remote_slot {
            self.notify_freed_slot(host);
        }
        ticket
    }

    fn notify_in_flight_completed(&self, host: &str) {
        let waiters_to_notify: Vec<Arc<(Mutex<AsyncQueue>, Condvar)>> = {
            let mut st = self.state.lock().unwrap();
            let Some(entry) = st.hosts.get_mut(host) else {
                return;
            };
            entry.done_gen = entry.done_gen.wrapping_add(1);
            if entry.parked > 0 {
                self.pull_cv.notify_all();
                st.waiters.values().cloned().collect()
            } else {
                Vec::new()
            }
        };
        for q in waiters_to_notify {
            let (lock, cv) = &*q;
            let g = lock.lock().unwrap();
            drop(g);
            cv.notify_all();
        }
    }

    fn check_ticket(&self, host: &str, ticket: &ScreenParkTicket) -> TicketStatus {
        let st = self.state.lock().unwrap();
        let Some(entry) = st.hosts.get(host) else {
            return TicketStatus::HostIdle;
        };
        if entry.done_gen != ticket.since_done_gen {
            TicketStatus::Completed
        } else if entry.idle_gen != ticket.since_idle_gen || entry.in_flight == 0 {
            TicketStatus::HostIdle
        } else {
            TicketStatus::Waiting
        }
    }

    /// Parks a busy `HandleActor::run_live` pull until a fresh non-busy
    /// `OP_SCREEN` completes on `host` (`Completed`), this mux's in-flight
    /// count on `host` drops to `0` (`HostIdle`), or `ctx` cancels (`Canceled`).
    fn wait_for_ticket(
        self: &Arc<Self>,
        host: &str,
        ticket: ScreenParkTicket,
        ctx: &Context,
    ) -> WaitOutcome {
        if ctx.is_done() {
            return WaitOutcome::Canceled;
        }
        let canceled = Arc::new(AtomicBool::new(false));
        let canceled_cb = Arc::clone(&canceled);
        let hub_cb = Arc::clone(self);
        // `on_done` contract (`agent-bus/src/runtime.rs`): `self.state` is
        // never held across `is_done()`, `err()`, `cancel()`, or
        // `DoneGuard::drop`, so locking `self.state` briefly here to serialize
        // with `pull_cv.wait` cannot deadlock even if `ctx` has a deadline.
        let _done_guard = ctx.on_done(move || {
            canceled_cb.store(true, Ordering::Release);
            let g = hub_cb.state.lock().unwrap();
            drop(g);
            hub_cb.pull_cv.notify_all();
        });
        let outcome = {
            let mut st = self.state.lock().unwrap();
            loop {
                if canceled.load(Ordering::Acquire) {
                    break WaitOutcome::Canceled;
                }
                let Some(entry) = st.hosts.get(host) else {
                    break WaitOutcome::HostIdle;
                };
                if entry.done_gen != ticket.since_done_gen {
                    break WaitOutcome::Completed;
                }
                if entry.idle_gen != ticket.since_idle_gen || entry.in_flight == 0 {
                    break WaitOutcome::HostIdle;
                }
                st = self.pull_cv.wait(st).unwrap();
            }
        };
        // `_done_guard` and `ticket` drop outside `self.state`.
        drop(_done_guard);
        drop(ticket);
        outcome
    }

    #[cfg(test)]
    fn wait_parked(&self, host: &str, min_parked: usize, timeout: Duration) -> usize {
        let deadline = Instant::now() + timeout;
        let mut st = self.state.lock().unwrap();
        loop {
            let cur = st.hosts.get(host).map_or(0, |e| e.parked);
            if cur >= min_parked {
                return cur;
            }
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                return cur;
            };
            let (next, res) = self.pull_cv.wait_timeout(st, rem).unwrap();
            st = next;
            if res.timed_out() {
                return st.hosts.get(host).map_or(0, |e| e.parked);
            }
        }
    }

    #[cfg(test)]
    fn wait_in_flight_le(&self, host: &str, max_in_flight: usize, timeout: Duration) -> usize {
        let deadline = Instant::now() + timeout;
        let mut st = self.state.lock().unwrap();
        loop {
            let cur = st.hosts.get(host).map_or(0, |e| e.in_flight);
            if cur <= max_in_flight {
                return cur;
            }
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                return cur;
            };
            let (next, res) = self.pull_cv.wait_timeout(st, rem).unwrap();
            st = next;
            if res.timed_out() {
                return st.hosts.get(host).map_or(0, |e| e.in_flight);
            }
        }
    }
}

impl MuxBridge {
    fn start(cfg: MuxConfig) -> anyhow::Result<Arc<Self>> {
        let instance = random_instance_id()?;
        let (shutdown_ctx, shutdown_cancel) = Context::with_cancel(&Context::background());
        let (close_ctx, close_cancel) = Context::with_cancel(&Context::background());
        let (bus_wake_rd, bus_wake_wr) = nonblocking_pipe()?;
        let (close_tx, close_rx) = std::sync::mpsc::sync_channel::<CloseJob>(MAX_PENDING_CLOSES);

        let next_bus_session = AtomicU64::new(1);
        // Try connecting to the local bus synchronously before accepting clients
        // so `alive_hosts` is already seeded on the very first `subscribe`.
        let initial_id = next_bus_session.fetch_add(1, Ordering::Relaxed);
        let initial = open_bus_session(initial_id, &cfg.connect, &shutdown_ctx);
        let mut init_state = BridgeState {
            bus: None,
            alive_hosts: HashSet::new(),
            alive_seq: HashMap::new(),
            next_alive_seq: 0,
            seen_hosts: HashSet::new(),
            by_host: HashMap::new(),
            active_probe_down_reason: None,
            host_down_reasons: HashMap::new(),
            #[cfg(test)]
            delivered_alive_seq: HashMap::new(),
        };
        let initial_sub = match initial {
            Ok((sess, sub, alive_now)) => {
                for h in alive_now {
                    let seq = init_state.record_alive(&h, true);
                    #[cfg(test)]
                    init_state.mark_alive_delivered(&h, seq);
                    #[cfg(not(test))]
                    let _ = seq;
                }
                let sid = sess.session_id;
                init_state.bus = Some(sess);
                Some((sid, sub))
            }
            Err(_) => None,
        };

        let bridge = Arc::new(Self {
            own_host: cfg.own_host,
            bus_dir: cfg.bus_dir,
            connect: cfg.connect,
            from: cfg.from,
            read_only: cfg.read_only,
            write_timeout: cfg.write_timeout,
            instance,
            next_handle: AtomicU64::new(1),
            next_bus_session,
            shutting_down: AtomicBool::new(false),
            shutdown_ctx,
            shutdown_cancel,
            close_ctx,
            close_cancel,
            state: Mutex::new(init_state),
            bus_wake_wr,
            probe_slot: Arc::new((
                Mutex::new(ProbeSlot {
                    pending: None,
                    closed: false,
                }),
                Condvar::new(),
            )),
            close_tx: Mutex::new(Some(close_tx)),
            closer_thread: Mutex::new(None),
            pending_host_closes: Arc::new(PendingHostCloses::default()),
            screen_op_hub: ScreenOpHub::new(),
            threads: Mutex::new(Vec::new()),
            #[cfg(test)]
            alive_seq_cv: Condvar::new(),
        });

        let weak_bridge = Arc::downgrade(&bridge);
        bridge
            .screen_op_hub
            .set_on_slot_freed(Box::new(move |host| {
                if let Some(b) = weak_bridge.upgrade() {
                    b.flush_one_host_pending_close_if_up(host);
                }
            }));

        let spawn_all = (|| -> anyhow::Result<()> {
            // 1. Background best-effort stream/input closer (uses `close_ctx`
            //    so queued closes drain cleanly on shutdown).
            let ctx = bridge.close_ctx.clone();
            let op_hub = Arc::clone(&bridge.screen_op_hub);
            let pending_closes = Arc::clone(&bridge.pending_host_closes);
            let closer = std::thread::Builder::new()
                .name("screen-mux-closer".into())
                .spawn(move || run_closer(close_rx, ctx, op_hub, pending_closes))
                .map_err(|e| anyhow::anyhow!("spawning mux closer: {e}"))?;
            *bridge.closer_thread.lock().unwrap() = Some(closer);

            // 2. Bus alive watcher (follows rmux/*/alive, handles bus_down & reconnect).
            let b = Arc::clone(&bridge);
            let alive_t = std::thread::Builder::new()
                .name("screen-mux-alive".into())
                .spawn(move || b.run_alive_loop(initial_sub, bus_wake_rd))
                .map_err(|e| anyhow::anyhow!("spawning mux alive watcher: {e}"))?;
            bridge.threads.lock().unwrap().push(alive_t);

            // 3. Serialized probe worker (stream-0 `probe`).
            let b = Arc::clone(&bridge);
            let probe_t = std::thread::Builder::new()
                .name("screen-mux-probe".into())
                .spawn(move || b.run_probe_loop())
                .map_err(|e| anyhow::anyhow!("spawning mux probe worker: {e}"))?;
            bridge.threads.lock().unwrap().push(probe_t);
            Ok(())
        })();

        if let Err(e) = spawn_all {
            bridge.shutdown();
            return Err(e);
        }
        Ok(bridge)
    }

    /// Allocates a monotonically increasing handle in `1..=u32::MAX`. Once
    /// exhausted, stays at `u32::MAX + 1` and returns `None` forever (never
    /// wraps back to 1).
    fn alloc_handle(&self) -> Option<u32> {
        alloc_handle_from(&self.next_handle)
    }

    /// Whether `host` (already canonicalized) is a linked/known host: this host
    /// itself, a trusted peer in `bus_dir`, or a host observed alive on the bus.
    fn is_known_host(&self, host: &str) -> bool {
        if host == self.own_host {
            return true;
        }
        {
            let st = self.state.lock().unwrap();
            if st.alive_hosts.contains(host) || st.seen_hosts.contains(host) {
                return true;
            }
        }
        agent_bus::load_peers(&self.bus_dir)
            .unwrap_or_default()
            .iter()
            .any(|p| p.host == host)
    }

    fn bus_and_host_up(&self, host: &str) -> (Option<BusHandle>, bool) {
        let st = self.state.lock().unwrap();
        let bus = st.bus.as_ref().map(BusSession::snapshot);
        let up = st.alive_hosts.contains(host);
        (bus, up)
    }

    fn is_host_up(&self, host: &str) -> bool {
        self.state.lock().unwrap().alive_hosts.contains(host)
    }

    fn alive_seq(&self, host: &str) -> u64 {
        self.state
            .lock()
            .unwrap()
            .alive_seq
            .get(host)
            .copied()
            .unwrap_or(0)
    }

    #[cfg(test)]
    fn wait_alive_seq(&self, host: &str, min_seq: u64, timeout: Duration) -> u64 {
        let deadline = Instant::now() + timeout;
        let mut st = self.state.lock().unwrap();
        loop {
            let cur = st.delivered_alive_seq.get(host).copied().unwrap_or(0);
            if cur >= min_seq {
                return cur;
            }
            let rem = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or_else(|| {
                    panic!("timed out waiting for alive_seq[{host:?}] >= {min_seq} (got {cur})")
                });
            let (next, res) = self.alive_seq_cv.wait_timeout(st, rem).unwrap();
            st = next;
            if res.timed_out() {
                let cur = st.delivered_alive_seq.get(host).copied().unwrap_or(0);
                assert!(
                    cur >= min_seq,
                    "timed out waiting for alive_seq[{host:?}] >= {min_seq} (got {cur})"
                );
            }
        }
    }

    fn bus_handle(&self) -> Option<BusHandle> {
        self.state
            .lock()
            .unwrap()
            .bus
            .as_ref()
            .map(BusSession::snapshot)
    }

    /// Atomically registers `handle` under `host` and returns `(bus, host_up)`
    /// as of registration, so no `Alive` transition can be missed.
    fn register_handle(&self, handle: &Arc<HandleShared>) -> (Option<BusHandle>, bool) {
        let mut st = self.state.lock().unwrap();
        let host = &handle.target.link.host;
        st.by_host
            .entry(host.clone())
            .or_default()
            .push(Arc::clone(handle));
        let bus = st.bus.as_ref().map(BusSession::snapshot);
        let up = st.alive_hosts.contains(host);
        (bus, up)
    }

    fn unregister_handle(&self, host: &str, handle_id: u32) {
        let mut st = self.state.lock().unwrap();
        if let Some(list) = st.by_host.get_mut(host) {
            list.retain(|h| h.handle != handle_id);
            if list.is_empty() {
                st.by_host.remove(host);
            }
        }
    }

    fn enqueue_close(&self, client: RpcClient, host: String, target: CloseTarget) -> bool {
        let label = match &target {
            CloseTarget::Screen(id) => format!("screen stream {id}"),
            CloseTarget::Input(id) => format!("input session {id}"),
        };
        let guard = self.close_tx.lock().unwrap();
        let Some(tx) = guard.as_ref() else {
            eprintln!("agent bus: screen mux dropped close of {label} on {host}: closer stopped");
            return false;
        };
        match tx.try_send(CloseJob {
            client,
            host: host.clone(),
            target,
        }) {
            Ok(()) => true,
            Err(e) => {
                eprintln!(
                    "agent bus: screen mux dropped close of {label} on {host}: {}",
                    sanitize_one_line(&e.to_string())
                );
                false
            }
        }
    }

    fn record_host_pending_close(
        &self,
        host: &str,
        stream_id: Option<String>,
        input_sid: Option<String>,
    ) {
        self.pending_host_closes.record(host, stream_id, input_sid);
    }

    /// Flushes at most one deferred close for `host` to `run_closer`. If
    /// `run_closer` succeeds, its non-busy completion chains the next pending
    /// close for `host`; if it gets `busy`, it puts the target back without
    /// re-flushing, so a saturated host gets at most one close attempt per
    /// freed slot (or live handle).
    fn flush_one_host_pending_close(&self, host: &str, client: &RpcClient) {
        let Some(target) = self.pending_host_closes.take_one(host) else {
            return;
        };
        if !self.enqueue_close(client.clone(), host.to_string(), target.clone()) {
            self.pending_host_closes.put_back(host, vec![target]);
        }
    }

    fn flush_one_host_pending_close_if_up(&self, host: &str) {
        if !self.pending_host_closes.has_any.load(Ordering::Acquire)
            || self.shutting_down.load(Ordering::Acquire)
        {
            return;
        }
        let client = {
            let st = self.state.lock().unwrap();
            if !st.alive_hosts.contains(host) {
                return;
            }
            st.bus.as_ref().map(|b| b.client.clone())
        };
        if let Some(client) = client {
            self.flush_one_host_pending_close(host, &client);
        }
    }

    fn register_screen_op_waiter(&self, queue: Arc<(Mutex<AsyncQueue>, Condvar)>) -> u64 {
        self.screen_op_hub.register_waiter(queue)
    }

    fn unregister_screen_op_waiter(&self, id: u64) {
        self.screen_op_hub.unregister_waiter(id);
    }

    fn begin_screen_op(&self, host: &str) -> ScreenOpGuard {
        self.screen_op_hub.begin_op(host)
    }

    fn check_screen_ticket(&self, host: &str, ticket: &ScreenParkTicket) -> TicketStatus {
        self.screen_op_hub.check_ticket(host, ticket)
    }

    fn wait_for_screen_ticket(
        &self,
        host: &str,
        ticket: ScreenParkTicket,
        ctx: &Context,
    ) -> WaitOutcome {
        self.screen_op_hub.wait_for_ticket(host, ticket, ctx)
    }

    #[cfg(test)]
    fn wait_screen_parked(&self, host: &str, min_parked: usize, timeout: Duration) -> usize {
        self.screen_op_hub.wait_parked(host, min_parked, timeout)
    }

    fn wake_bus_watcher(&self) {
        let byte = [1u8];
        // SAFETY: non-blocking 1-byte write to owned wake pipe.
        let _ = unsafe { libc::write(self.bus_wake_wr.as_raw_fd(), byte.as_ptr().cast(), 1) };
    }

    fn request_probe(&self, kind: ProbeKind) {
        let (lock, cv) = &*self.probe_slot;
        let mut slot = lock.lock().unwrap();
        if !slot.closed {
            // Preserve a specific wake/network reason over a manual one.
            slot.pending = Some(match (slot.pending, kind) {
                (Some(ProbeKind::Wake), ProbeKind::Manual) => ProbeKind::Wake,
                (Some(ProbeKind::Network), ProbeKind::Manual) => ProbeKind::Network,
                _ => kind,
            });
            cv.notify_one();
        }
    }

    /// Marks the local bus down iff `failed_session_id` is still the active
    /// session. Returns `true` if the session was torn down, `false` if the
    /// failure came from an already-replaced stale session.
    fn mark_local_bus_down(&self, failed_session_id: u64) -> bool {
        #[cfg(test)]
        let mut downed_seqs: Vec<(String, u64)> = Vec::new();
        let (old_bus, all_handles) = {
            let mut st = self.state.lock().unwrap();
            let Some(cur) = st.bus.as_ref() else {
                return false;
            };
            if cur.session_id != failed_session_id {
                // Stale failure from an earlier bus session; leave the newer session intact.
                return false;
            }
            let old_bus = st.bus.take();
            let hosts: Vec<String> = st.alive_hosts.iter().cloned().collect();
            for h in hosts {
                let seq = st.record_alive(&h, false);
                #[cfg(test)]
                downed_seqs.push((h, seq));
                #[cfg(not(test))]
                let _ = seq;
            }
            st.alive_hosts.clear();
            let handles: Vec<Arc<HandleShared>> = st.by_host.values().flatten().cloned().collect();
            (old_bus, handles)
        };
        if let Some(old) = old_bus {
            old.sub_cancel.cancel();
            old.alive_conn.close();
            old.conn.close();
        }
        for h in all_handles {
            h.signal_down("bus_down");
        }
        #[cfg(test)]
        {
            let mut st = self.state.lock().unwrap();
            for (h, seq) in downed_seqs {
                st.mark_alive_delivered(&h, seq);
            }
            self.alive_seq_cv.notify_all();
        }
        self.wake_bus_watcher();
        true
    }

    fn run_alive_loop(
        self: &Arc<Self>,
        mut current_sub: Option<(u64, (agent_bus::Subscription, Context))>,
        wake_rd: OwnedFd,
    ) {
        loop {
            if self.shutting_down.load(Ordering::SeqCst) {
                return;
            }
            if let Some((sess_id, (mut sub, sub_ctx))) = current_sub.take() {
                loop {
                    match sub.next_msg_ctx(&sub_ctx) {
                        Ok(msg) => {
                            let host = host_of_key(&msg.subject, "alive");
                            if host.is_empty() {
                                continue;
                            }
                            if msg.is_delete() {
                                #[cfg(test)]
                                fire_alive_down_hold_hook();
                                self.on_host_down(sess_id, host);
                            } else {
                                self.on_host_up(sess_id, host);
                            }
                        }
                        Err(_) => {
                            let _ = sub.unsubscribe();
                            if self.shutting_down.load(Ordering::SeqCst) {
                                return;
                            }
                            // Local bus connection dropped or was replaced.
                            self.mark_local_bus_down(sess_id);
                            break;
                        }
                    }
                }
            }

            if self.shutting_down.load(Ordering::SeqCst) {
                return;
            }

            let mut watcher = BusDirWatcher::open(&self.bus_dir);
            loop {
                if self.shutting_down.load(Ordering::SeqCst) {
                    return;
                }
                // Drain any stale wake byte (from `mark_local_bus_down`) before
                // trying `open_bus_session`, then re-check `shutting_down` so a
                // concurrent shutdown wake cannot be lost.
                drain_fd(wake_rd.as_raw_fd());
                if self.shutting_down.load(Ordering::SeqCst) {
                    return;
                }
                watcher.refresh(&self.bus_dir);
                let next_id = self.next_bus_session.fetch_add(1, Ordering::Relaxed);
                if let Ok((sess, sub, alive_now)) =
                    open_bus_session(next_id, &self.connect, &self.shutdown_ctx)
                {
                    if self.shutting_down.load(Ordering::SeqCst) {
                        sess.sub_cancel.cancel();
                        drop(sub);
                        sess.alive_conn.close();
                        sess.conn.close();
                        return;
                    }
                    let sid = sess.session_id;
                    #[cfg(test)]
                    let mut up_seqs: Vec<(String, u64)> = Vec::with_capacity(alive_now.len());
                    let handles_to_wake: Vec<Arc<HandleShared>> = {
                        let mut st = self.state.lock().unwrap();
                        st.bus = Some(sess);
                        st.alive_hosts.clear();
                        for h in &alive_now {
                            let seq = st.record_alive(h, true);
                            #[cfg(test)]
                            up_seqs.push((h.clone(), seq));
                            #[cfg(not(test))]
                            let _ = seq;
                        }
                        let mut wake = Vec::new();
                        for h in &alive_now {
                            if let Some(list) = st.by_host.get(h) {
                                wake.extend(list.iter().cloned());
                            }
                        }
                        wake
                    };
                    for h in handles_to_wake {
                        h.signal_up();
                    }
                    #[cfg(test)]
                    {
                        let mut st = self.state.lock().unwrap();
                        for (h, seq) in up_seqs {
                            st.mark_alive_delivered(&h, seq);
                        }
                        self.alive_seq_cv.notify_all();
                    }
                    current_sub = Some((sid, sub));
                    break;
                }
                if self.shutting_down.load(Ordering::SeqCst) {
                    return;
                }
                // Disconnected from local bus: wait on the persistent directory
                // watcher (armed BEFORE `open_bus_session`, so a `bus.sock`
                // create or rename during a failed connect is already queued
                // and cannot be missed) or wake pipe.
                watcher.wait_or_wake(wake_rd.as_raw_fd(), &self.shutting_down);
            }
        }
    }

    fn is_local_bus_down(&self) -> bool {
        UnixStream::connect(agent_bus::zconfig::local_socket(&self.bus_dir)).is_err()
    }

    fn on_host_down(&self, session_id: u64, host: &str) {
        // Distinguish local bus daemon gone vs one remote host's `agent bus run` down.
        if self.is_local_bus_down() {
            self.mark_local_bus_down(session_id);
            return;
        }
        let (seq, reason, handles) = {
            let mut st = self.state.lock().unwrap();
            if st.bus.as_ref().is_none_or(|b| b.session_id != session_id) {
                return;
            }
            let seq = st.record_alive(host, false);
            let reason = st.active_probe_down_reason.unwrap_or("host_offline");
            st.host_down_reasons.insert(host.to_string(), reason);
            let handles = st.by_host.get(host).cloned().unwrap_or_default();
            (seq, reason, handles)
        };
        #[cfg(not(test))]
        let _ = seq;
        for h in &handles {
            h.conn_viewer.drop_host(host);
        }
        for h in handles {
            h.signal_down(reason);
        }
        #[cfg(test)]
        {
            self.state.lock().unwrap().mark_alive_delivered(host, seq);
            self.alive_seq_cv.notify_all();
        }
    }

    fn on_host_up(&self, session_id: u64, host: &str) {
        let (seq, handles) = {
            let mut st = self.state.lock().unwrap();
            if st.bus.as_ref().is_none_or(|b| b.session_id != session_id) {
                return;
            }
            let seq = st.record_alive(host, true);
            let handles = st.by_host.get(host).cloned().unwrap_or_default();
            (seq, handles)
        };
        #[cfg(not(test))]
        let _ = seq;
        for h in handles {
            h.signal_up();
        }
        #[cfg(test)]
        {
            self.state.lock().unwrap().mark_alive_delivered(host, seq);
            self.alive_seq_cv.notify_all();
        }
    }

    fn run_probe_loop(self: &Arc<Self>) {
        let (lock, cv) = &*self.probe_slot;
        loop {
            let kind = {
                let mut slot = lock.lock().unwrap();
                while slot.pending.is_none() && !slot.closed {
                    slot = cv.wait(slot).unwrap();
                }
                if slot.closed {
                    return;
                }
                slot.pending.take().unwrap()
            };
            self.execute_probe(kind);
        }
    }

    fn execute_probe(&self, kind: ProbeKind) {
        let Some(bus) = self.bus_handle() else {
            // Try waking the bus reconnect loop; ensure handles reflect bus_down.
            self.wake_bus_watcher();
            let handles: Vec<Arc<HandleShared>> = self
                .state
                .lock()
                .unwrap()
                .by_host
                .values()
                .flatten()
                .cloned()
                .collect();
            for h in handles {
                h.signal_down("bus_down");
            }
            return;
        };

        let down_reason = kind.down_reason();
        {
            let mut st = self.state.lock().unwrap();
            st.active_probe_down_reason = Some(down_reason);
        }

        // 1. Ask local agent-busd to probe its peer TLS links (t111 Conn::probe),
        //    cancellable immediately through `shutdown_ctx`.
        let req = ProbeRequest {
            reason: kind.bus_reason().to_string(),
            gone_addrs: Vec::new(),
        };
        if let Err(e) = bus.conn.probe_ctx(&self.shutdown_ctx, &req, LOCAL_OP_BOUND) {
            if self.shutdown_ctx.is_done() || agent_bus::is_canceled(&e) {
                self.state.lock().unwrap().active_probe_down_reason = None;
                return;
            }
            let msg = format!("{e:#}");
            if agent_bus::is_no_bus(&e) || msg.contains("closed") || msg.contains("Session closed")
            {
                self.state.lock().unwrap().active_probe_down_reason = None;
                self.mark_local_bus_down(bus.session_id);
                return;
            }
            // Older agent-busd that doesn't answer local/probe: carry on with
            // the liveliness check across our watched hosts.
        }

        // Snapshot per-host `alive_seq` BEFORE querying `alive_now` so a slower
        // probe snapshot never overwrites a newer `Alive` event from `run_alive_loop`.
        let snap_seq = self.state.lock().unwrap().alive_seq.clone();

        // 2. Check current liveliness of every host we have handles on.
        let alive_res =
            bus.conn
                .alive_now_ctx(&self.shutdown_ctx, &subject_alive("*"), LOCAL_OP_BOUND);
        let alive_now: HashSet<String> = match alive_res {
            Ok(keys) => keys
                .iter()
                .filter_map(|k| {
                    let h = host_of_key(k, "alive");
                    (!h.is_empty()).then(|| h.to_string())
                })
                .collect(),
            Err(e) => {
                self.state.lock().unwrap().active_probe_down_reason = None;
                if !self.shutdown_ctx.is_done() && !agent_bus::is_canceled(&e) {
                    self.mark_local_bus_down(bus.session_id);
                }
                return;
            }
        };

        let (to_down, to_up, live_hosts_to_check) = {
            let mut st = self.state.lock().unwrap();
            if st
                .bus
                .as_ref()
                .is_none_or(|b| b.session_id != bus.session_id)
            {
                st.active_probe_down_reason = None;
                return;
            }
            // Update `alive_hosts` ONLY for hosts that did not receive a newer
            // `Alive` event while `alive_now` was in flight.
            let mut candidates: HashSet<String> = alive_now.clone();
            candidates.extend(st.alive_hosts.iter().cloned());
            candidates.extend(st.by_host.keys().cloned());
            for host in &candidates {
                let before = snap_seq.get(host).copied().unwrap_or(0);
                let cur = st.alive_seq.get(host).copied().unwrap_or(0);
                if cur != before {
                    continue;
                }
                if alive_now.contains(host) {
                    st.alive_hosts.insert(host.clone());
                    st.seen_hosts.insert(host.clone());
                    st.host_down_reasons.remove(host);
                } else if st.alive_hosts.remove(host) {
                    // This probe found it down.
                    st.host_down_reasons.insert(host.clone(), down_reason);
                } else {
                    st.host_down_reasons
                        .entry(host.clone())
                        .or_insert(down_reason);
                }
            }
            let mut to_down = Vec::new();
            let mut to_up = Vec::new();
            let mut live_hosts = Vec::new();
            for (host, list) in &st.by_host {
                let before = snap_seq.get(host).copied().unwrap_or(0);
                let cur = st.alive_seq.get(host).copied().unwrap_or(0);
                if cur != before {
                    // Newer `Alive` event already signaled this host's handles.
                    continue;
                }
                if alive_now.contains(host) {
                    to_up.extend(list.iter().cloned());
                    if matches!(kind, ProbeKind::Wake | ProbeKind::Network)
                        && list.iter().any(|h| h.live.lock().unwrap().is_some())
                    {
                        live_hosts.push(host.clone());
                    }
                } else {
                    to_down.extend(list.iter().cloned());
                }
            }
            (to_down, to_up, live_hosts)
        };

        for h in &to_down {
            h.conn_viewer.drop_host(&h.target.link.host);
        }
        for h in to_down {
            h.signal_down(down_reason);
        }
        for h in to_up {
            h.signal_up();
        }

        // For wake/network probes on hosts still in the local liveliness cache
        // with live handles, run one round-trip check in parallel while
        // `active_probe_down_reason` is still armed so a half-open link that
        // RSTs surfaces with `waking`/`network_changed` instead of waiting.
        if !live_hosts_to_check.is_empty() {
            let snap_seq2 = self.state.lock().unwrap().alive_seq.clone();
            let dead_hosts: Mutex<Vec<String>> = Mutex::new(Vec::new());
            std::thread::scope(|scope| {
                for host in &live_hosts_to_check {
                    let client = bus.client.clone();
                    let ctx = self.shutdown_ctx.clone();
                    let op_hub = Arc::clone(&self.screen_op_hub);
                    let dead = &dead_hosts;
                    scope.spawn(move || {
                        let op_guard = op_hub.begin_op(host);
                        let res = client.screen_close(&ctx, host, "probe");
                        op_guard.finish_result(&res);
                        if let Err(e) = res
                            && !ctx.is_done()
                            && (agent_bus::is_unanswered(&e) || agent_bus::is_no_bus(&e))
                        {
                            dead.lock().unwrap().push(host.clone());
                        }
                    });
                }
            });
            let dead = dead_hosts.into_inner().unwrap();
            if !dead.is_empty() {
                let mut handles = Vec::new();
                {
                    let mut st = self.state.lock().unwrap();
                    if st
                        .bus
                        .as_ref()
                        .is_some_and(|b| b.session_id == bus.session_id)
                    {
                        for host in &dead {
                            let before = snap_seq2.get(host).copied().unwrap_or(0);
                            let cur = st.alive_seq.get(host).copied().unwrap_or(0);
                            if cur != before {
                                continue;
                            }
                            st.alive_hosts.remove(host);
                            st.host_down_reasons.insert(host.clone(), down_reason);
                            if let Some(list) = st.by_host.get(host) {
                                handles.extend(list.iter().cloned());
                            }
                        }
                    }
                }
                for h in &handles {
                    h.conn_viewer.drop_host(&h.target.link.host);
                }
                for h in handles {
                    h.signal_down(down_reason);
                }
            }
        }

        self.state.lock().unwrap().active_probe_down_reason = None;
    }

    fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.shutdown_cancel.cancel();
        self.wake_bus_watcher();
    }

    fn shutdown(&self) {
        self.begin_shutdown();
        {
            let (lock, cv) = &*self.probe_slot;
            lock.lock().unwrap().closed = true;
            cv.notify_all();
        }
        // Drain queued best-effort closes while `close_ctx` and the local bus
        // session are still live so `watched: false` hosts receive explicit
        // `input_close` / `screen_close` RPCs (each bounded by CLOSE_RPC_BOUND).
        if let Some(bus) = self.bus_handle() {
            for (host, targets) in self.pending_host_closes.take_all() {
                for target in targets {
                    let _ = self.enqueue_close(bus.client.clone(), host.clone(), target);
                }
            }
        }
        self.close_tx.lock().unwrap().take();
        if let Some(closer) = self.closer_thread.lock().unwrap().take() {
            let _ = closer.join();
        }
        self.close_cancel.cancel();

        // Drop bus session (closing the local Zenoh connection).
        let old_bus = self.state.lock().unwrap().bus.take();
        if let Some(old) = old_bus {
            old.sub_cancel.cancel();
            old.alive_conn.close();
            old.conn.close();
        }

        let threads: Vec<JoinHandle<()>> = std::mem::take(&mut *self.threads.lock().unwrap());
        for t in threads {
            let _ = t.join();
        }
    }
}

/// Pure CAS handle allocator in `1..=u32::MAX` (never wraps back to 1).
fn alloc_handle_from(counter: &AtomicU64) -> Option<u32> {
    let mut cur = counter.load(Ordering::Relaxed);
    loop {
        if cur == 0 || cur > u64::from(u32::MAX) {
            return None;
        }
        match counter.compare_exchange_weak(cur, cur + 1, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Some(cur as u32),
            Err(next) => cur = next,
        }
    }
}

/// Opens a paired local bus session (`alive_conn` for `follow_alive`, `conn` for
/// RPCs and uncached `alive_now`), flushes `follow_alive` BEFORE snapshotting
/// `alive_now` on `conn`, and closes both sessions together if either step fails.
///
/// Ordering guarantee across reconnects: `alive_conn.follow_alive("rmux/*/alive")`
/// is registered and flushed on `agent-busd` before `conn.alive_now_ctx` runs, so
/// every up or down transition from that instant onward is queued in `sub` in
/// causal order and cannot be missed between reconnect and `run_alive_loop`
/// resuming. Viewer liveliness tokens are declared per wall connection by
/// [`ConnViewer`] on `conn`.
fn open_bus_session(
    session_id: u64,
    connect: &BusConnector,
    shutdown_ctx: &Context,
) -> anyhow::Result<(BusSession, (agent_bus::Subscription, Context), Vec<String>)> {
    let alive_conn = connect()?;
    let sub = match alive_conn.follow_alive(&subject_alive("*")) {
        Ok(s) => s,
        Err(e) => {
            alive_conn.close();
            return Err(e);
        }
    };
    if let Err(e) = alive_conn.flush_timeout(LOCAL_OP_BOUND) {
        drop(sub);
        alive_conn.close();
        return Err(e);
    }
    let conn = match connect() {
        Ok(c) => c,
        Err(e) => {
            drop(sub);
            alive_conn.close();
            return Err(e);
        }
    };
    if let Err(e) = conn.flush_timeout(LOCAL_OP_BOUND) {
        drop(sub);
        alive_conn.close();
        conn.close();
        return Err(e);
    }
    // Keep `alive_now_ctx` failure-tolerant (`.unwrap_or_default()`, matching
    // pre-split behavior): `conn.flush_timeout` above already fails on a dead
    // session, and `alive_conn.follow_alive` subscribes with `.history(true)`,
    // so a transient `alive_now_ctx` error never strands `run_alive_loop` on
    // `BusDirWatcher` when `bus.sock` is already up.
    let alive_keys = conn
        .alive_now_ctx(shutdown_ctx, &subject_alive("*"), LOCAL_OP_BOUND)
        .unwrap_or_default();
    let alive_hosts: Vec<String> = alive_keys
        .iter()
        .filter_map(|k| {
            let h = host_of_key(k, "alive");
            (!h.is_empty()).then(|| h.to_string())
        })
        .collect();
    let (sub_ctx, sub_cancel) = Context::with_cancel(shutdown_ctx);
    let client = RpcClient::new(conn.clone(), Duration::ZERO);
    let sess = BusSession {
        session_id,
        conn,
        alive_conn,
        client,
        sub_cancel,
    };
    Ok((sess, (sub, sub_ctx), alive_hosts))
}

fn run_closer(
    rx: std::sync::mpsc::Receiver<CloseJob>,
    shutdown_ctx: Context,
    op_hub: Arc<ScreenOpHub>,
    pending_host_closes: Arc<PendingHostCloses>,
) {
    while let Ok(job) = rx.recv() {
        if shutdown_ctx.is_done() {
            break;
        }
        let (ctx, cancel) = Context::with_timeout(&shutdown_ctx, CLOSE_RPC_BOUND);
        match job.target {
            CloseTarget::Screen(stream) => {
                let op_guard = op_hub.begin_op(&job.host);
                let res = job.client.screen_close(&ctx, &job.host, &stream);
                if let Err(e) = &res
                    && !shutdown_ctx.is_done()
                {
                    if is_structured_busy(e) {
                        // Host is still saturated: defer back to per-host
                        // pending closes BEFORE releasing `op_guard` (which
                        // finishes as busy and does NOT trigger a re-flush).
                        pending_host_closes.put_back(&job.host, vec![CloseTarget::Screen(stream)]);
                    } else {
                        eprintln!(
                            "agent bus: screen mux background close of screen stream {stream} on {} failed: {}",
                            job.host,
                            sanitize_one_line(&format!("{e:#}"))
                        );
                    }
                }
                op_guard.finish_result(&res);
            }
            CloseTarget::Input(session) => {
                let res = job.client.input_close(&ctx, &job.host, &session);
                match res {
                    Ok(()) => {
                        // Non-busy completion: advance at most one remaining
                        // deferred close on `job.host`.
                        op_hub.notify_freed_slot(&job.host);
                    }
                    Err(e) if !shutdown_ctx.is_done() => {
                        if structured_remote_code(&e, RemoteOpKind::Input) == Some("busy") {
                            pending_host_closes
                                .put_back(&job.host, vec![CloseTarget::Input(session)]);
                        } else {
                            eprintln!(
                                "agent bus: screen mux background close of input session {session} on {} failed: {}",
                                job.host,
                                sanitize_one_line(&format!("{e:#}"))
                            );
                            if !agent_bus::is_unanswered(&e)
                                && !agent_bus::is_no_bus(&e)
                                && !agent_bus::is_canceled(&e)
                            {
                                op_hub.notify_freed_slot(&job.host);
                            }
                        }
                    }
                    Err(_) => {}
                }
            }
        }
        cancel.cancel();
    }
}

/// Drains all queued events from a non-blocking Linux inotify fd and returns
/// `true` if the watch was invalidated (`IN_IGNORED`, `IN_DELETE_SELF`,
/// `IN_MOVE_SELF`, or `IN_Q_OVERFLOW`, which can drop a queued `IN_IGNORED`)
/// or the fd returned an unexpected error.
#[cfg(target_os = "linux")]
fn drain_inotify_events(fd: RawFd) -> bool {
    const WATCH_DEAD_MASK: u32 =
        libc::IN_IGNORED | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_Q_OVERFLOW;
    let mut buf = [0u8; 4096];
    let hdr_size = std::mem::size_of::<libc::inotify_event>();
    let mut watch_dead = false;
    loop {
        // SAFETY: non-blocking read into stack buffer from owned inotify fd.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            if err.kind() != io::ErrorKind::WouldBlock {
                watch_dead = true;
            }
            break;
        }
        if n == 0 {
            break;
        }
        let n = n as usize;
        let mut off = 0usize;
        while off + hdr_size <= n {
            // SAFETY: `off + hdr_size <= n <= buf.len()`; `read_unaligned`
            // avoids alignment assumptions on the byte buffer.
            let ev = unsafe {
                std::ptr::read_unaligned(buf.as_ptr().add(off).cast::<libc::inotify_event>())
            };
            if (ev.mask & WATCH_DEAD_MASK) != 0 {
                watch_dead = true;
            }
            let Some(step) = hdr_size.checked_add(ev.len as usize) else {
                watch_dead = true;
                break;
            };
            if step == 0 || off + step > n {
                break;
            }
            off += step;
        }
    }
    watch_dead
}

/// Persistent filesystem watcher on `bus_dir` (or its parent until `bus_dir`
/// exists), kept open across failed `open_bus_session` attempts so an event
/// (e.g. `bus.sock` created or renamed back) arriving during a failed connect
/// is already queued when `wait_or_wake` enters `poll()`.
#[cfg(target_os = "linux")]
struct BusDirWatcher {
    inotify_fd: Option<OwnedFd>,
    watch_ino: Option<(u64, u64)>,
    /// Forced re-open flag set when drained inotify events report `IN_IGNORED`,
    /// `IN_DELETE_SELF`, or `IN_MOVE_SELF`, so recreating `bus_dir` with a
    /// reused inode number still re-arms the watch.
    watch_dead: bool,
}

#[cfg(target_os = "linux")]
impl BusDirWatcher {
    fn dir_ino(path: &Path) -> Option<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        let md = std::fs::metadata(path).ok()?;
        Some((md.dev(), md.ino()))
    }

    fn target_dir(bus_dir: &Path) -> &Path {
        if bus_dir.is_dir() {
            bus_dir
        } else {
            bus_dir.parent().unwrap_or_else(|| Path::new("/"))
        }
    }

    fn open(bus_dir: &Path) -> Self {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let watch_dir = Self::target_dir(bus_dir);
        let watch_ino = Self::dir_ino(watch_dir);
        // SAFETY: Linux inotify_init1 with valid flags.
        let ifd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if ifd < 0 {
            return Self {
                inotify_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        // SAFETY: fresh fd from inotify_init1.
        let inotify_fd = unsafe { OwnedFd::from_raw_fd(ifd) };
        let Ok(cpath) = CString::new(watch_dir.as_os_str().as_bytes()) else {
            return Self {
                inotify_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        };
        // SAFETY: valid open inotify fd and NUL-terminated path.
        let wd = unsafe {
            libc::inotify_add_watch(
                inotify_fd.as_raw_fd(),
                cpath.as_ptr(),
                libc::IN_CREATE
                    | libc::IN_MOVED_TO
                    | libc::IN_ATTRIB
                    | libc::IN_MODIFY
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF,
            )
        };
        if wd < 0 {
            return Self {
                inotify_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        Self {
            inotify_fd: Some(inotify_fd),
            watch_ino,
            watch_dead: false,
        }
    }

    fn refresh(&mut self, bus_dir: &Path) {
        let cur_ino = Self::dir_ino(Self::target_dir(bus_dir));
        if self.inotify_fd.is_none() || self.watch_dead || self.watch_ino != cur_ino {
            *self = Self::open(bus_dir);
        }
    }

    fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        let Some(inotify_fd) = self.inotify_fd.as_ref() else {
            poll_single_wake(wake_fd);
            return;
        };
        let mut fds = [
            libc::pollfd {
                fd: inotify_fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array.
        let _ = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if fds[0].revents != 0
            && ((fds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0
                || drain_inotify_events(inotify_fd.as_raw_fd()))
        {
            self.watch_dead = true;
        }
        if fds[1].revents != 0 {
            drain_fd(wake_fd);
        }
    }
}

#[cfg(target_os = "macos")]
struct BusDirWatcher {
    _dir_fd: Option<OwnedFd>,
    kq_fd: Option<OwnedFd>,
    watch_ino: Option<(u64, u64)>,
    watch_dead: bool,
}

#[cfg(target_os = "macos")]
impl BusDirWatcher {
    fn dir_ino(path: &Path) -> Option<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        let md = std::fs::metadata(path).ok()?;
        Some((md.dev(), md.ino()))
    }

    fn target_dir(bus_dir: &Path) -> &Path {
        if bus_dir.is_dir() {
            bus_dir
        } else {
            bus_dir.parent().unwrap_or_else(|| Path::new("/"))
        }
    }

    fn open(bus_dir: &Path) -> Self {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let watch_dir = Self::target_dir(bus_dir);
        let watch_ino = Self::dir_ino(watch_dir);
        let Ok(cpath) = CString::new(watch_dir.as_os_str().as_bytes()) else {
            return Self {
                _dir_fd: None,
                kq_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        };
        // SAFETY: open directory with O_EVTONLY|O_CLOEXEC on macOS.
        let dfd = unsafe {
            libc::open(
                cpath.as_ptr(),
                libc::O_RDONLY | libc::O_EVTONLY | libc::O_CLOEXEC,
            )
        };
        if dfd < 0 {
            return Self {
                _dir_fd: None,
                kq_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        let dir_fd = unsafe { OwnedFd::from_raw_fd(dfd) };
        let kq = unsafe { libc::kqueue() };
        if kq < 0 {
            return Self {
                _dir_fd: None,
                kq_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        let kq_fd = unsafe { OwnedFd::from_raw_fd(kq) };
        let flags = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_GETFD) };
        if flags >= 0 {
            let _ =
                unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
        }
        let kev = libc::kevent {
            ident: dir_fd.as_raw_fd() as usize,
            filter: libc::EVFILT_VNODE,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: libc::NOTE_WRITE
                | libc::NOTE_EXTEND
                | libc::NOTE_RENAME
                | libc::NOTE_ATTRIB
                | libc::NOTE_DELETE
                | libc::NOTE_REVOKE,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let rc = unsafe {
            libc::kevent(
                kq_fd.as_raw_fd(),
                &kev,
                1,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if rc < 0 {
            return Self {
                _dir_fd: None,
                kq_fd: None,
                watch_ino: None,
                watch_dead: true,
            };
        }
        Self {
            _dir_fd: Some(dir_fd),
            kq_fd: Some(kq_fd),
            watch_ino,
            watch_dead: false,
        }
    }

    fn refresh(&mut self, bus_dir: &Path) {
        let cur_ino = Self::dir_ino(Self::target_dir(bus_dir));
        if self.kq_fd.is_none() || self.watch_dead || self.watch_ino != cur_ino {
            *self = Self::open(bus_dir);
        }
    }

    fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        let Some(kq_fd) = self.kq_fd.as_ref() else {
            poll_single_wake(wake_fd);
            return;
        };
        let mut fds = [
            libc::pollfd {
                fd: kq_fd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let _ = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if fds[0].revents != 0 {
            let mut ev = libc::kevent {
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
            let rc =
                unsafe { libc::kevent(kq_fd.as_raw_fd(), std::ptr::null(), 0, &mut ev, 1, &zero) };
            if rc < 0
                || (rc > 0
                    && (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE))
                        != 0)
            {
                self.watch_dead = true;
            }
        }
        if fds[1].revents != 0 {
            drain_fd(wake_fd);
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
struct BusDirWatcher;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl BusDirWatcher {
    fn open(_bus_dir: &Path) -> Self {
        Self
    }
    fn refresh(&mut self, _bus_dir: &Path) {}
    fn wait_or_wake(&mut self, wake_fd: RawFd, stop: &AtomicBool) {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        poll_single_wake(wake_fd);
    }
}

fn poll_single_wake(wake_fd: RawFd) {
    let mut pfd = libc::pollfd {
        fd: wake_fd,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: valid 1-element pollfd for owned wake pipe.
    let _ = unsafe { libc::poll(&mut pfd, 1, -1) };
    if pfd.revents != 0 {
        drain_fd(wake_fd);
    }
}

// ---------------------------------------------------------------------------
// Per-Connection Handler (`serve_mux_conn`)
// ---------------------------------------------------------------------------

enum AsyncReq {
    List {
        req: u64,
        host: String,
        ns: String,
    },
    View {
        req: u64,
        host: String,
        stream: String,
        delta: Option<i64>,
        live: Option<bool>,
        live_ctx: Context,
        bus: BusHandle,
    },
}

struct ParkedRepaint {
    ticket: ScreenParkTicket,
    busy_msg: String,
}

/// Coalesced pending repaint for one handle (at most one pending per handle,
/// exempt from `MAX_ASYNC_REQS`; joined `reqs` capped at `MAX_ASYNC_REQS`).
/// Any further `repaint` arriving while one is pending joins `reqs` and takes
/// the max `history_rows`.
struct PendingRepaint {
    handle: u32,
    reqs: Vec<u64>,
    host: String,
    stream: String,
    history_rows: u32,
    live_ctx: Context,
    bus: BusHandle,
    epoch: u64,
    /// Flipped to `true` by `live_ctx.on_done` so queue mutex holders never
    /// call `live_ctx.is_done()` under lock (obeying `runtime.rs` `on_done`
    /// contract even if `live_ctx` ever carries a deadline).
    canceled: Arc<AtomicBool>,
    /// When `Some(...)`, a serving-host `busy` reply parked this repaint while
    /// another `OP_SCREEN` op of this mux was in flight to `host`. Wakes to
    /// retry on the next non-busy completion, fails visibly with `busy_msg` if
    /// `in_flight` drops to `0` with no completion, or replies `unavailable`
    /// if `canceled` flips `true`.
    parked: Option<ParkedRepaint>,
    _wake_on_done: Option<DoneGuard>,
}

struct AsyncQueue {
    /// Non-repaint async requests (`List`, `View`), bounded by `MAX_ASYNC_REQS`.
    items: VecDeque<AsyncReq>,
    /// Per-handle coalesced pending repaints (at most one pending per handle;
    /// never counted against `MAX_ASYNC_REQS`).
    repaints: HashMap<u32, PendingRepaint>,
    /// Dispatch order of handle IDs present in `repaints`.
    repaint_order: VecDeque<u32>,
    closed: bool,
}

enum RepaintAction {
    Run(PendingRepaint),
    FailBusy { p: PendingRepaint, msg: String },
    Unavailable(PendingRepaint),
}

enum AsyncWork {
    Req(AsyncReq),
    Repaint(RepaintAction),
}

struct ConnAsyncWorker {
    queue: Arc<(Mutex<AsyncQueue>, Condvar)>,
    bridge: Arc<MuxBridge>,
    waiter_id: u64,
    cancel: CancelFn,
    thread: Option<JoinHandle<()>>,
}

impl ConnAsyncWorker {
    fn start(bridge: Arc<MuxBridge>, w: ConnWriter) -> anyhow::Result<Self> {
        let queue = Arc::new((
            Mutex::new(AsyncQueue {
                items: VecDeque::new(),
                repaints: HashMap::new(),
                repaint_order: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));
        let waiter_id = bridge.register_screen_op_waiter(Arc::clone(&queue));
        let (ctx, cancel) = Context::with_cancel(&bridge.shutdown_ctx);
        let q_cl = Arc::clone(&queue);
        let bridge_cl = Arc::clone(&bridge);
        let thread = match std::thread::Builder::new()
            .name("screen-mux-req".into())
            .spawn(move || run_async_reqs(q_cl, bridge_cl, w, ctx))
        {
            Ok(t) => t,
            Err(e) => {
                bridge.unregister_screen_op_waiter(waiter_id);
                return Err(anyhow::anyhow!("spawning mux request worker: {e}"));
            }
        };
        Ok(Self {
            queue,
            bridge,
            waiter_id,
            cancel,
            thread: Some(thread),
        })
    }

    fn push(&self, w: &ConnWriter, req_id: u64, item: AsyncReq) {
        let (lock, cv) = &*self.queue;
        let mut q = lock.lock().unwrap();
        if q.closed {
            drop(q);
            let _ = w.reply_err(req_id, "unavailable", "connection is closing");
            return;
        }
        if q.items.len() >= MAX_ASYNC_REQS {
            drop(q);
            let _ = w.reply_err(
                req_id,
                "busy",
                "too many pending requests on this connection",
            );
            return;
        }
        q.items.push_back(item);
        cv.notify_one();
    }

    #[allow(clippy::too_many_arguments)]
    fn push_repaint(
        &self,
        w: &ConnWriter,
        req_id: u64,
        handle: u32,
        host: String,
        stream: String,
        history_rows: u32,
        live_ctx: Context,
        bus: BusHandle,
        epoch: u64,
    ) {
        let (lock, cv) = &*self.queue;
        let stale: Option<PendingRepaint> = {
            let mut q = lock.lock().unwrap();
            if q.closed {
                drop(q);
                let _ = w.reply_err(req_id, "unavailable", "connection is closing");
                return;
            }
            if let Some(existing) = q.repaints.get_mut(&handle) {
                if existing.epoch == epoch && !existing.canceled.load(Ordering::Acquire) {
                    if existing.reqs.len() >= MAX_ASYNC_REQS {
                        drop(q);
                        let _ = w.reply_err(
                            req_id,
                            "bad_request",
                            "too many repaints pending on this handle",
                        );
                        return;
                    }
                    existing.reqs.push(req_id);
                    existing.history_rows = existing.history_rows.max(history_rows);
                    if existing.parked.is_none() {
                        cv.notify_one();
                    }
                    return;
                }
                let old = q.repaints.insert(
                    handle,
                    PendingRepaint {
                        handle,
                        reqs: vec![req_id],
                        host,
                        stream,
                        history_rows,
                        live_ctx,
                        bus,
                        epoch,
                        canceled: Arc::new(AtomicBool::new(false)),
                        parked: None,
                        _wake_on_done: None,
                    },
                );
                cv.notify_one();
                old
            } else {
                q.repaints.insert(
                    handle,
                    PendingRepaint {
                        handle,
                        reqs: vec![req_id],
                        host,
                        stream,
                        history_rows,
                        live_ctx,
                        bus,
                        epoch,
                        canceled: Arc::new(AtomicBool::new(false)),
                        parked: None,
                        _wake_on_done: None,
                    },
                );
                q.repaint_order.push_back(handle);
                cv.notify_one();
                None
            }
        };
        if let Some(old) = stale {
            for r in old.reqs {
                let _ = w.reply_err(r, "unavailable", "terminal handle is not live");
            }
        }
    }
}

impl Drop for ConnAsyncWorker {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.bridge.unregister_screen_op_waiter(self.waiter_id);
        let dropped_repaints = {
            let (lock, cv) = &*self.queue;
            let mut q = lock.lock().unwrap();
            q.closed = true;
            q.repaint_order.clear();
            let r = std::mem::take(&mut q.repaints);
            cv.notify_all();
            r
        };
        // Drop any `DoneGuard`s outside `queue` lock.
        drop(dropped_repaints);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn pop_ready_repaint(q: &mut AsyncQueue, bridge: &MuxBridge) -> Option<RepaintAction> {
    let len = q.repaint_order.len();
    for _ in 0..len {
        let handle = q.repaint_order.pop_front()?;
        let Some(p) = q.repaints.get(&handle) else {
            continue;
        };
        let action_kind = match &p.parked {
            None => Some(0u8),
            Some(parked) => {
                if p.canceled.load(Ordering::Acquire) {
                    Some(2u8)
                } else {
                    match bridge.check_screen_ticket(&p.host, &parked.ticket) {
                        TicketStatus::Waiting => None,
                        TicketStatus::Completed => Some(0u8),
                        TicketStatus::HostIdle => Some(1u8),
                    }
                }
            }
        };
        if let Some(kind) = action_kind {
            let mut p = q.repaints.remove(&handle)?;
            return Some(match kind {
                0 => RepaintAction::Run(p),
                1 => {
                    let msg = p
                        .parked
                        .take()
                        .map(|pk| pk.busy_msg)
                        .unwrap_or_else(|| "busy: serving host screen busy".to_string());
                    RepaintAction::FailBusy { p, msg }
                }
                _ => RepaintAction::Unavailable(p),
            });
        }
        q.repaint_order.push_back(handle);
    }
    None
}

fn run_async_reqs(
    queue: Arc<(Mutex<AsyncQueue>, Condvar)>,
    bridge: Arc<MuxBridge>,
    w: ConnWriter,
    conn_ctx: Context,
) {
    let (lock, cv) = &*queue;
    let mut prefer_repaint = false;
    loop {
        let work = {
            let mut q = lock.lock().unwrap();
            loop {
                if q.closed {
                    let dropped = std::mem::take(&mut q.repaints);
                    q.repaint_order.clear();
                    drop(q);
                    drop(dropped);
                    return;
                }
                let next = if prefer_repaint {
                    pop_ready_repaint(&mut q, &bridge)
                        .map(AsyncWork::Repaint)
                        .or_else(|| q.items.pop_front().map(AsyncWork::Req))
                } else {
                    q.items
                        .pop_front()
                        .map(AsyncWork::Req)
                        .or_else(|| pop_ready_repaint(&mut q, &bridge).map(AsyncWork::Repaint))
                };
                if let Some(w_item) = next {
                    prefer_repaint = !prefer_repaint;
                    break w_item;
                }
                q = cv.wait(q).unwrap();
            }
        };
        match work {
            AsyncWork::Req(AsyncReq::List { req, host, ns }) => {
                handle_list_req(&bridge, &w, &conn_ctx, req, &host, &ns);
            }
            AsyncWork::Req(AsyncReq::View {
                req,
                host,
                stream,
                delta,
                live,
                live_ctx,
                bus,
            }) => {
                if live_ctx.is_done() || conn_ctx.is_done() {
                    let _ = w.reply_err(req, "unavailable", "terminal handle is not live");
                    continue;
                }
                let op_guard = bridge.begin_screen_op(&host);
                let res = bus
                    .client
                    .screen_view(&live_ctx, &host, &stream, delta, live);
                op_guard.finish_result(&res);
                match res {
                    Ok(v) => {
                        let _ = w.write_json(
                            ty::REPLY,
                            &json!({"req": req, "ok": true, "offset": v.offset, "max": v.max}),
                        );
                    }
                    Err(e) => {
                        let (code, msg) = classify_live_screen_op_err(
                            &bridge,
                            &conn_ctx,
                            &live_ctx,
                            &bus,
                            &host,
                            &e,
                            RemoteOpKind::View,
                        );
                        let _ = w.reply_err(req, code, &msg);
                    }
                }
            }
            AsyncWork::Repaint(RepaintAction::Unavailable(mut p)) => {
                // Drop `DoneGuard` and `ScreenParkTicket` outside `queue` lock.
                p._wake_on_done = None;
                p.parked = None;
                for req in p.reqs {
                    let _ = w.reply_err(req, "unavailable", "terminal handle is not live");
                }
            }
            AsyncWork::Repaint(RepaintAction::FailBusy { mut p, msg }) => {
                // Drop `DoneGuard` and `ScreenParkTicket` outside `queue` lock.
                p._wake_on_done = None;
                p.parked = None;
                if p.live_ctx.is_done() || conn_ctx.is_done() {
                    for req in p.reqs {
                        let _ = w.reply_err(req, "unavailable", "terminal handle is not live");
                    }
                } else {
                    for req in p.reqs {
                        let _ = w.reply_err(req, "failed", &msg);
                    }
                }
            }
            AsyncWork::Repaint(RepaintAction::Run(mut p)) => {
                // Drop any prior `DoneGuard` and `ScreenParkTicket` outside
                // `queue` lock before executing the RPC.
                p._wake_on_done = None;
                p.parked = None;
                if p.live_ctx.is_done() || conn_ctx.is_done() {
                    for req in p.reqs {
                        let _ = w.reply_err(req, "unavailable", "terminal handle is not live");
                    }
                    continue;
                }
                let op_guard = bridge.begin_screen_op(&p.host);
                let res =
                    p.bus
                        .client
                        .screen_repaint(&p.live_ctx, &p.host, &p.stream, p.history_rows);
                match res {
                    Ok(()) => {
                        op_guard.finish_done();
                        for req in p.reqs {
                            let _ = w.write_json(ty::REPLY, &json!({"req": req, "ok": true}));
                        }
                    }
                    Err(e) if structured_remote_code(&e, RemoteOpKind::Repaint) == Some("busy") => {
                        // Repaint never replies `busy`: atomically park iff
                        // this mux still has another `OP_SCREEN` op in flight
                        // to `p.host`; otherwise fail visibly (`failed` naming
                        // `busy`) instead of parking forever waiting on other
                        // clients.
                        let busy_msg = format_busy_failed_msg(&e);
                        let maybe_ticket = op_guard.finish_busy_and_try_park();
                        if p.live_ctx.is_done() || conn_ctx.is_done() {
                            drop(maybe_ticket);
                            for req in p.reqs {
                                let _ =
                                    w.reply_err(req, "unavailable", "terminal handle is not live");
                            }
                            continue;
                        }
                        let Some(ticket) = maybe_ticket else {
                            for req in p.reqs {
                                let _ = w.reply_err(req, "failed", &busy_msg);
                            }
                            continue;
                        };
                        let canceled = Arc::new(AtomicBool::new(false));
                        let canceled_cb = Arc::clone(&canceled);
                        let q_wake = Arc::clone(&queue);
                        // `on_done` contract (`agent-bus/src/runtime.rs`):
                        // `queue`'s mutex is NEVER held across `is_done()`,
                        // `err()`, `cancel()`, or `DoneGuard::drop`, so locking
                        // `queue` briefly here to serialize with `cv.wait`
                        // cannot deadlock even if `live_ctx` has a deadline.
                        let wake_guard = p.live_ctx.on_done(move || {
                            canceled_cb.store(true, Ordering::Release);
                            let (lk, cvar) = &*q_wake;
                            let g = lk.lock().unwrap();
                            drop(g);
                            cvar.notify_all();
                        });
                        let parked = ParkedRepaint { ticket, busy_msg };
                        let (unavail_reqs, overflow_reqs, dropped_guard, dropped_park) = {
                            let mut q = lock.lock().unwrap();
                            if q.closed {
                                (Vec::new(), Vec::new(), wake_guard, Some(parked))
                            } else if canceled.load(Ordering::Acquire) {
                                (p.reqs, Vec::new(), wake_guard, Some(parked))
                            } else if let Some(existing) = q.repaints.get_mut(&p.handle) {
                                if existing.epoch == p.epoch
                                    && !existing.canceled.load(Ordering::Acquire)
                                {
                                    let mut merged = p.reqs;
                                    merged.append(&mut existing.reqs);
                                    let overflow = if merged.len() > MAX_ASYNC_REQS {
                                        merged.split_off(MAX_ASYNC_REQS)
                                    } else {
                                        Vec::new()
                                    };
                                    existing.reqs = merged;
                                    existing.history_rows =
                                        existing.history_rows.max(p.history_rows);
                                    existing.canceled = Arc::clone(&canceled);
                                    let old_guard =
                                        std::mem::replace(&mut existing._wake_on_done, wake_guard);
                                    let old_park = existing.parked.replace(parked);
                                    (Vec::new(), overflow, old_guard, old_park)
                                } else {
                                    (p.reqs, Vec::new(), wake_guard, Some(parked))
                                }
                            } else {
                                let h = p.handle;
                                p.canceled = canceled;
                                p.parked = Some(parked);
                                p._wake_on_done = wake_guard;
                                q.repaints.insert(h, p);
                                q.repaint_order.push_back(h);
                                (Vec::new(), Vec::new(), None, None)
                            }
                        };
                        drop(dropped_guard);
                        drop(dropped_park);
                        for req in unavail_reqs {
                            let _ = w.reply_err(req, "unavailable", "terminal handle is not live");
                        }
                        for req in overflow_reqs {
                            let _ = w.reply_err(
                                req,
                                "bad_request",
                                "too many repaints pending on this handle",
                            );
                        }
                    }
                    Err(e) => {
                        op_guard.finish_done();
                        let (code, msg) = classify_live_screen_op_err(
                            &bridge,
                            &conn_ctx,
                            &p.live_ctx,
                            &p.bus,
                            &p.host,
                            &e,
                            RemoteOpKind::Repaint,
                        );
                        for req in p.reqs {
                            let _ = w.reply_err(req, code, &msg);
                        }
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RemoteOpKind {
    Repaint,
    View,
    List,
    ScreenNext,
    Input,
    /// Open, reopen, pull (`screen_next`), and session-lifecycle errors on the
    /// remote `screen` / `input` path.
    Pull,
}

/// Strips one Go/JSON-style double-quoted string (`"..."`, honoring `\"` and
/// `\\` escapes) from the start of `s`, returning the remainder after the
/// closing `"`.
fn strip_quoted(s: &str) -> Option<&str> {
    let rest = s.strip_prefix('"')?;
    let mut escaped = false;
    for (idx, ch) in rest.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' => escaped = true,
            '"' => return Some(&rest[idx + 1..]),
            _ => {}
        }
    }
    None
}

/// Strips a fixed `"termd refused <op>: "` (where `<op>` is `[a-z_]+`) or
/// `"termd refused: "` prefix so the structured wire code appears at byte 0.
fn strip_termd_refused_prefix(msg: &str) -> Option<&str> {
    let rest = msg.strip_prefix("termd refused")?;
    if let Some(after) = rest.strip_prefix(": ") {
        return Some(after);
    }
    let rest = rest.strip_prefix(' ')?;
    let (op, after) = rest.split_once(": ")?;
    (!op.is_empty() && op.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')).then_some(after)
}

/// Peels one fixed-position outer error wrapper produced by `agent-termd` or
/// `agent-service` when wrapping an underlying `g3d_wire::WireError` on the
/// screen/input open, subscribe, or pull path. Quoted identifiers (terminal,
/// namespace) are skipped via `strip_quoted` so their text can never spoof a
/// wire code.
fn strip_pull_wrapper(msg: &str) -> Option<&str> {
    if let Some(after) = strip_termd_refused_prefix(msg) {
        return Some(after);
    }
    if let Some(after) = msg.strip_prefix("termd ended this stream's connection: ") {
        return Some(after);
    }
    if let Some(rest) = msg
        .strip_prefix("termd dropped this stream's connection (")
        .or_else(|| msg.strip_prefix("termd dropped this session's connection ("))
        && let Some((_, after_why)) = rest.split_once("), and subscribing to terminal ")
        && let Some(after_id) = strip_quoted(after_why)
    {
        if let Some(after) = after_id.strip_prefix(" again failed: ") {
            return Some(after);
        }
        if let Some(after) = after_id.strip_prefix(" again kept failing: ") {
            return Some(after);
        }
        if let Some(secs_rest) = after_id.strip_prefix(" again failed for ")
            && let Some((digits, after)) = secs_rest.split_once("s: ")
            && !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
        {
            return Some(after);
        }
    }
    if let Some(rest) = msg.strip_prefix("subscribing to terminal ")
        && let Some(after_id) = strip_quoted(rest)
        && let Some(after) = after_id.strip_prefix(": ")
    {
        return Some(after);
    }
    if let Some(rest) = msg.strip_prefix("listing terminals in namespace ")
        && let Some(after_ns) = strip_quoted(rest)
        && let Some(after) = after_ns.strip_prefix(": ")
    {
        return Some(after);
    }
    if let Some(rest) = msg.strip_prefix("terminal ")
        && let Some(after_id) = strip_quoted(rest)
        && let Some(after_nf) = after_id.strip_prefix(" not found")
    {
        let after_inst = if let Some(inst_rest) = after_nf.strip_prefix(" (namespace instance ") {
            inst_rest.split_once(')').map(|(_, tail)| tail)?
        } else {
            after_nf
        };
        if let Some(after) = after_inst.strip_prefix(": ") {
            return Some(after);
        }
    }
    if let Some(rest) = msg.strip_prefix("termd at ")
        && let Some((path, after)) = rest.split_once(" refused us: ")
        && !path.is_empty()
        && !path.contains('\n')
    {
        return Some(after);
    }
    if let Some(rest) = msg.strip_prefix("termd restarted during ")
        && let Some((op, after)) = rest.split_once(": ")
        && !op.is_empty()
        && op.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
    {
        return Some(after);
    }
    None
}

/// Extracts a structured wire code token at byte 0 after peeling up to 4
/// fixed-position `agent-termd` / `agent-service` error wrappers.
fn extract_pull_wire_code(msg: &str) -> Option<&str> {
    let mut cur = msg;
    for _ in 0..4 {
        match strip_pull_wrapper(cur) {
            Some(next) => cur = next,
            None => break,
        }
    }
    let token = cur.split_once(':').map(|(c, _)| c).unwrap_or(cur);
    (!token.is_empty()
        && token
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'))
    .then_some(token)
}

fn is_cap_msg(msg: &str, resource: &str) -> bool {
    let rest = if let Some(r) = msg.strip_prefix("this host already serves ") {
        r
    } else if let Some((host, r)) = msg.split_once(" already serves ") {
        if host.is_empty()
            || !host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return false;
        }
        r
    } else {
        return false;
    };
    let Some((digits, after_digits)) = rest.split_once(' ') else {
        return false;
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let Some(tail) = after_digits.strip_prefix(resource) else {
        return false;
    };
    tail.is_empty() || tail.starts_with(',') || tail.starts_with(':')
}

fn is_namespace_reset_msg(msg: &str) -> bool {
    if let Some(rest) = msg.strip_prefix("termd's namespace ")
        && let Some(after) = strip_quoted(rest)
        && after.starts_with(" started over as a new one ")
    {
        return true;
    }
    if let Some(rest) = msg.strip_prefix("terminal ")
        && let Some(after) = strip_quoted(rest)
        && after.starts_with(" came back as handle ")
    {
        return true;
    }
    false
}

fn is_terminal_gone_msg(msg: &str) -> bool {
    msg.strip_prefix("terminal ")
        .and_then(strip_quoted)
        .is_some_and(|after| after.starts_with(" is gone:"))
}

fn is_not_found_msg(msg: &str) -> bool {
    if let Some(rest) = msg
        .strip_prefix("terminal ")
        .or_else(|| msg.strip_prefix("session "))
        && let Some(after) = strip_quoted(rest)
        && (after == " not found"
            || after.starts_with(" not found:")
            || after.starts_with(" not found ("))
    {
        return true;
    }
    if let Some(rest) = msg.strip_prefix("agent ") {
        if let Some(after) = strip_quoted(rest)
            && (after == " not found"
                || after.starts_with(" not found ")
                || after.starts_with(" not found:")
                || after.starts_with(" not found;")
                || after.starts_with(" not found("))
        {
            return true;
        }
        if let Some((name_poss, after_name)) = rest.split_once(' ')
            && name_poss.len() > 2
            && name_poss.ends_with("'s")
            && let Some(after_sess_kw) = after_name.strip_prefix("session ")
            && let Some((sess, after_sess)) = after_sess_kw.split_once(' ')
            && !sess.is_empty()
            && (after_sess == "is gone"
                || after_sess.starts_with("is gone ")
                || after_sess.starts_with("is gone:")
                || after_sess.starts_with("is gone("))
        {
            return true;
        }
    }
    false
}

fn is_termd_restart_msg(msg: &str) -> bool {
    msg.starts_with("termd dropped this stream's connection (")
        || msg.starts_with("termd dropped this session's connection (")
        || msg.starts_with("termd dropped connection during ")
        || msg.starts_with("termd dropped the input connection during ")
        || msg == "termd restarted"
        || msg.starts_with("termd restarted:")
        || msg.starts_with("termd restarted ")
        || msg == "termd stream connection is reconnecting"
}

fn is_relay_stream_closed_msg(msg: &str) -> bool {
    msg.strip_prefix("screen stream ")
        .and_then(strip_quoted)
        .is_some_and(|rest| rest == " closed")
}

fn is_no_resource_msg(msg: &str, prefix: &str) -> bool {
    let Some(rest) = msg.strip_prefix(prefix) else {
        return false;
    };
    if let Some(after) = strip_quoted(rest) {
        return after.starts_with(':');
    }
    rest.split_once(':')
        .is_some_and(|(id, _)| !id.is_empty() && !id.chars().any(char::is_whitespace))
}

fn is_viewer_token_gone_msg(msg: &str) -> bool {
    let Some(rest) = msg.strip_prefix("viewer token ") else {
        return false;
    };
    let Some((tok, after)) = rest.split_once(' ') else {
        return false;
    };
    !tok.is_empty() && (after == "is no longer live" || after == "is not live")
}

fn match_wire_code(code: &str, op: RemoteOpKind) -> Option<&'static str> {
    match op {
        RemoteOpKind::Repaint => match code {
            "unsupported" | "unknown_op" => Some("unsupported"),
            "bad_request" => Some("bad_request"),
            "busy" => Some("busy"),
            "refused" => Some("refused"),
            _ => None,
        },
        RemoteOpKind::View => match code {
            "alt_screen" => Some("alt_screen"),
            "unsupported" | "unknown_op" => Some("unsupported"),
            "bad_request" => Some("bad_request"),
            "busy" => Some("busy"),
            "refused" => Some("refused"),
            _ => None,
        },
        RemoteOpKind::List => match code {
            "unsupported" | "unknown_op" => Some("unsupported"),
            "bad_request" => Some("bad_request"),
            "busy" => Some("busy"),
            "refused" => Some("refused"),
            _ => None,
        },
        RemoteOpKind::ScreenNext => match code {
            "busy" => Some("busy"),
            _ => None,
        },
        RemoteOpKind::Input => match code {
            "owned" => Some("owned"),
            "not_owner" => Some("not_owner"),
            "no_lease" => Some("no_lease"),
            "unsupported" | "unknown_op" => Some("unsupported"),
            "too_large" => Some("too_large"),
            "busy" => Some("busy"),
            "bad_request" => Some("bad_request"),
            _ => None,
        },
        RemoteOpKind::Pull => match code {
            g3d_wire::code::BRAIN_FAILED => Some("brain_failed"),
            g3d_wire::code::NO_TERMINAL => Some("no_terminal"),
            g3d_wire::code::EXITING => Some("exiting"),
            g3d_wire::code::RESTART => Some("restart"),
            g3d_wire::code::NO_DESCRIPTORS => Some("no_descriptors"),
            "refused" => Some("refused"),
            _ => None,
        },
    }
}

/// Classifies a remote handler's `RemoteError.msg` strictly by fixed-position
/// structured codes/prefixes, so host, terminal, or stream names embedded in
/// free text never change the error code.
fn remote_msg_code(msg: &str, op: RemoteOpKind) -> Option<&'static str> {
    match op {
        RemoteOpKind::Repaint | RemoteOpKind::View | RemoteOpKind::List => {
            if msg.starts_with("unknown screen action ") {
                return Some("unsupported");
            }
            if msg.starts_with("this host doesn't serve non-agent namespace ") {
                return Some("refused");
            }
        }
        RemoteOpKind::ScreenNext => {}
        RemoteOpKind::Input => {
            if msg.starts_with("unknown input action ") {
                return Some("unsupported");
            }
        }
        RemoteOpKind::Pull => {
            if msg.starts_with("this host doesn't serve non-agent namespace ") {
                return Some("refused");
            }
            if is_namespace_reset_msg(msg) {
                return Some("namespace_reset");
            }
            if is_viewer_token_gone_msg(msg) {
                return Some("viewer_token_gone");
            }
            if is_cap_msg(msg, "screen streams") {
                return Some("screen_cap");
            }
            if is_cap_msg(msg, "input sessions") {
                return Some("input_cap");
            }
            if is_relay_stream_closed_msg(msg) {
                return Some("relay_stream_closed");
            }
            if is_no_resource_msg(msg, "no screen stream ") {
                return Some("no_screen_stream");
            }
            if is_no_resource_msg(msg, "no input session ") {
                return Some("no_input_session");
            }
            if is_terminal_gone_msg(msg) {
                return Some("terminal_gone");
            }
            if let Some(code) =
                extract_pull_wire_code(msg).and_then(|c| match_wire_code(c, RemoteOpKind::Pull))
            {
                return Some(code);
            }
            if is_not_found_msg(msg) {
                return Some("not_found");
            }
            if is_termd_restart_msg(msg) {
                return Some("termd_restart");
            }
            return None;
        }
    }
    let head = strip_termd_refused_prefix(msg).unwrap_or(msg);
    let token = head.split_once(':').map(|(c, _)| c).unwrap_or(head);
    if let Some(code) = match_wire_code(token, op) {
        return Some(code);
    }
    if op == RemoteOpKind::Input {
        if head == agent_termd::input::OWNED || head.starts_with("already has an owner:") {
            return Some("owned");
        }
        if let Some(rest) = head.strip_prefix("terminal ")
            && let Some(after) = strip_quoted(rest)
            && after.starts_with(" already has an owner")
        {
            return Some("owned");
        }
        if head == agent_termd::input::NOT_OWNER
            || head.starts_with("isn't the owner:")
            || head.starts_with("this session isn't the owner of terminal ")
        {
            return Some("not_owner");
        }
    }
    None
}

/// Extracts a structured remote error code by downcasting `g3d_wire::WireError`
/// or `agent_bus::RemoteError`. Non-remote errors (`TimeoutError`,
/// `NoRespondersError`, `ErrNoBus`, malformed reply errors) return `None` so
/// host names inside them can never spoof a remote code.
fn structured_remote_code(err: &anyhow::Error, op: RemoteOpKind) -> Option<&'static str> {
    if let Some(we) = err
        .chain()
        .find_map(|c| c.downcast_ref::<g3d_wire::WireError>())
    {
        return match_wire_code(we.code.as_str(), op);
    }
    let re = err.chain().find_map(|c| c.downcast_ref::<RemoteError>())?;
    remote_msg_code(re.msg.as_str(), op)
}

fn is_structured_busy(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::ScreenNext) == Some("busy")
}

/// Formats a sanitized one-line failure message for a `busy`-induced `failed`
/// reply or `EVENT link lost {reason:"failed"}`, guaranteeing it names `busy`.
fn format_busy_failed_msg(err: &anyhow::Error) -> String {
    let msg = sanitize_one_line(&format!("{err:#}"));
    if msg.to_ascii_lowercase().contains("busy") {
        msg
    } else {
        format!("busy: {msg}")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UnansweredState {
    HostOffline,
    Refused,
    Transient,
}

/// Performs at most ONE `alive_now_ctx` query (bounded by existing
/// `LOCAL_OP_BOUND`, no new timer) when `err` is unanswered, distinguishing an
/// offline host (`HostOffline`), an up host that does not serve the op
/// (`Refused`), and a transient timeout while the host is up (`Transient`).
fn classify_unanswered(
    bridge: &MuxBridge,
    bus: &BusHandle,
    ctx: &Context,
    host: &str,
    err: &anyhow::Error,
) -> UnansweredState {
    if ctx.is_done() || !bridge.is_host_up(host) {
        return UnansweredState::HostOffline;
    }
    if !agent_bus::is_unanswered(err) {
        return UnansweredState::Transient;
    }
    match bus
        .conn
        .alive_now_ctx(ctx, &subject_alive(host), LOCAL_OP_BOUND)
    {
        Ok(held) if held.is_empty() => UnansweredState::HostOffline,
        Ok(_) if ctx.is_done() => UnansweredState::HostOffline,
        Ok(_) if agent_bus::is_no_responders(err) => UnansweredState::Refused,
        Ok(_) => UnansweredState::Transient,
        Err(_) if ctx.is_done() || bridge.is_local_bus_down() => UnansweredState::HostOffline,
        Err(_) => UnansweredState::Transient,
    }
}

/// Maps a live-handle `view` or `repaint` error to `(code, sanitized_message)`.
/// Control ops NEVER change link state (`HandleActor`'s pull stays the single
/// source of `EVENT link`).
fn classify_live_screen_op_err(
    bridge: &MuxBridge,
    conn_ctx: &Context,
    live_ctx: &Context,
    bus: &BusHandle,
    host: &str,
    err: &anyhow::Error,
    op: RemoteOpKind,
) -> (&'static str, String) {
    if live_ctx.is_done() || conn_ctx.is_done() {
        return ("unavailable", "terminal handle is not live".to_string());
    }
    let msg = sanitize_one_line(&format!("{err:#}"));
    if let Some(code) = structured_remote_code(err, op) {
        // `repaint` retries `busy` before calling here; guard defensively so
        // repaint can never answer `busy`.
        if !(op == RemoteOpKind::Repaint && code == "busy") {
            return (code, msg);
        }
    }
    if agent_bus::is_no_bus(err) || bridge.is_local_bus_down() {
        bridge.mark_local_bus_down(bus.session_id);
        return ("unavailable", msg);
    }
    let code = match classify_unanswered(bridge, bus, live_ctx, host, err) {
        UnansweredState::HostOffline => "unavailable",
        UnansweredState::Refused => "refused",
        UnansweredState::Transient => "failed",
    };
    (code, msg)
}

fn handle_list_req(
    bridge: &MuxBridge,
    w: &ConnWriter,
    ctx: &Context,
    req: u64,
    host: &str,
    ns: &str,
) {
    let (bus, up) = bridge.bus_and_host_up(host);
    let Some(bus) = bus else {
        let _ = w.reply_err(req, "unavailable", "local bus is down");
        return;
    };
    if !up {
        let _ = w.reply_err(req, "unavailable", &format!("host {host} is offline"));
        return;
    }
    let op_guard = bridge.begin_screen_op(host);
    let res = bus.client.screen_list(ctx, host, ns);
    op_guard.finish_result(&res);
    match res {
        Ok(list) => {
            let terminals: Vec<Value> = list
                .terminals
                .into_iter()
                .map(|t| {
                    let mut obj = serde_json::Map::new();
                    obj.insert("ns".into(), json!(t.ns));
                    obj.insert("id".into(), json!(t.id));
                    if t.handle > 0 {
                        obj.insert("handle_hint".into(), json!(t.handle));
                    }
                    if !t.title.is_empty() {
                        obj.insert("title".into(), json!(t.title));
                    }
                    obj.insert("cols".into(), json!(t.cols));
                    obj.insert("rows".into(), json!(t.rows));
                    Value::Object(obj)
                })
                .collect();
            let _ = w.write_json(
                ty::REPLY,
                &json!({"req": req, "ok": true, "terminals": terminals}),
            );
        }
        Err(e) => {
            let msg = sanitize_one_line(&format!("{e:#}"));
            let code = if let Some(code) = structured_remote_code(&e, RemoteOpKind::List) {
                code
            } else if agent_bus::is_no_bus(&e) || bridge.is_local_bus_down() {
                bridge.mark_local_bus_down(bus.session_id);
                "unavailable"
            } else {
                match classify_unanswered(bridge, &bus, ctx, host, &e) {
                    UnansweredState::HostOffline => "unavailable",
                    UnansweredState::Refused => "refused",
                    UnansweredState::Transient => "failed",
                }
            };
            let _ = w.reply_err(req, code, &msg);
        }
    }
}

struct HandleSlot {
    shared: Arc<HandleShared>,
    thread: Option<JoinHandle<()>>,
}

type ConnHandles = Arc<Mutex<HashMap<u32, HandleSlot>>>;

fn serve_mux_conn(
    sock: UnixStream,
    teardown_sock: UnixStream,
    w: ConnWriter,
    bridge: Arc<MuxBridge>,
) {
    let mut r = ViewReader::new(sock, MAX_VIEW_FRAME);

    // Handshake: HELLO -> WELCOME (PROTOCOL.md 1.8 + mux/link_state).
    let hello = match r.next() {
        Ok(Some(f)) if f.ty == ty::HELLO => f,
        Ok(None) | Err(_) => return,
        Ok(Some(_)) => return w.write_error("bad_frame", "the first frame must be HELLO"),
    };
    let proto = serde_json::from_slice::<g3d_wire::Hello>(&hello.payload).map(|h| h.proto);
    match proto {
        Ok([1, _]) => {}
        Ok(p) => {
            return w.write_error(
                "version",
                &format!("this speaks termd protocol 1.x, not {}.{}", p[0], p[1]),
            );
        }
        Err(e) => return w.write_error("bad_frame", &format!("HELLO: {e}")),
    }

    let features = if bridge.read_only {
        vec![
            "raw".into(),
            "view".into(),
            "link_state".into(),
            "mux".into(),
            "owner_meta".into(),
            "writer_meta".into(),
        ]
    } else {
        vec![
            "raw".into(),
            "key".into(),
            "paste".into(),
            "mouse".into(),
            "view".into(),
            "link_state".into(),
            "mux".into(),
            "take_if_vacant".into(),
            "release".into(),
            "transient_take".into(),
            "lease_recall".into(),
            "viewport".into(),
            "owner_meta".into(),
            "writer_meta".into(),
        ]
    };
    let welcome = g3d_wire::Welcome {
        proto: g3d_wire::PROTO,
        daemon: format!("agent-screen-mux/{}", env!("CARGO_PKG_VERSION")),
        engine: "relay".into(),
        ns: None,
        pid: Some(std::process::id()),
        features,
        max_frame: frame::DEFAULT_MAX_FRAME as u64,
        instance: Some(bridge.instance.clone()),
        generation: Some(1),
        holder: None,
        conn: None,
    };
    if w.write_frame(&frame::encode_json(ty::WELCOME, 0, &welcome))
        .is_err()
    {
        return;
    }

    let Ok(async_worker) = ConnAsyncWorker::start(Arc::clone(&bridge), Arc::clone(&w)) else {
        w.write_error(
            "unavailable",
            "agent screen --mux: no request worker thread",
        );
        return;
    };

    let handles: ConnHandles = Arc::default();
    let refused_threads: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::default();
    let conn_viewer = ConnViewer::new();

    loop {
        let f = match r.next() {
            Ok(Some(f)) => f,
            Ok(None) => break,
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                w.write_error("bad_frame", &e.to_string());
                break;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        };
        match f.ty {
            ty::INPUT => {
                if handle_input_frame(&handles, &w, f.stream, &f.payload).is_err() {
                    break;
                }
            }
            ty::REQUEST => {
                let Ok(req) = serde_json::from_slice::<Value>(&f.payload) else {
                    w.write_error("bad_frame", "a REQUEST's payload must be one JSON object");
                    break;
                };
                let Some(id) = req.get("req").and_then(Value::as_u64) else {
                    w.write_error("bad_frame", "a REQUEST needs an integer req");
                    break;
                };
                let op = req.get("op").and_then(Value::as_str).unwrap_or_default();
                reap_finished_threads(&refused_threads);
                if handle_request(
                    &bridge,
                    &handles,
                    &refused_threads,
                    &conn_viewer,
                    &async_worker,
                    &w,
                    id,
                    op,
                    &req,
                )
                .is_err()
                {
                    break;
                }
            }
            ty::HELLO => {
                w.write_error("bad_frame", "a second HELLO");
                break;
            }
            _ => {
                w.write_error("bad_frame", &format!("unknown frame type {:#04x}", f.ty));
                break;
            }
        }
    }

    // Connection teardown:
    // 1. Shut down the socket via our lock-free clone so any writer blocked in
    //    poll(POLLOUT) unblocks immediately.
    // 2. Undeclare this connection's viewer liveliness token(s) immediately so
    //    remote hosts reap all watched streams/input sessions for this wall
    //    without affecting other wall connections or the bus process.
    // 3. Stop async worker, stop and join every handle actor (which ALSO runs
    //    explicit synchronous `input_close` + `screen_close` for older hosts
    //    and Fix 2), join any refused subscribe threads, and mark writer dead.
    let _ = teardown_sock.shutdown(std::net::Shutdown::Both);
    conn_viewer.close_all();
    drop(async_worker);
    let slots: Vec<HandleSlot> = handles.lock().unwrap().drain().map(|(_, s)| s).collect();
    for slot in &slots {
        bridge.unregister_handle(&slot.shared.target.link.host, slot.shared.handle);
        slot.shared.request_stop();
    }
    for mut slot in slots {
        if let Some(t) = slot.thread.take() {
            let _ = t.join();
        }
    }
    let leftover: Vec<JoinHandle<()>> = std::mem::take(&mut *refused_threads.lock().unwrap());
    for t in leftover {
        let _ = t.join();
    }
    w.shutdown();
}

fn reap_finished_threads(list: &Arc<Mutex<Vec<JoinHandle<()>>>>) {
    let mut ready = Vec::new();
    {
        let mut guard = list.lock().unwrap();
        let mut i = 0;
        while i < guard.len() {
            if guard[i].is_finished() {
                ready.push(guard.swap_remove(i));
            } else {
                i += 1;
            }
        }
    }
    for t in ready {
        let _ = t.join();
    }
}

fn handle_input_frame(
    handles: &ConnHandles,
    w: &ConnWriter,
    stream: u32,
    payload: &[u8],
) -> io::Result<()> {
    let shared = handles
        .lock()
        .unwrap()
        .get(&stream)
        .map(|s| Arc::clone(&s.shared));
    let Some(shared) = shared else {
        return w.write_event_error(
            stream,
            "not_subscribed",
            &format!("INPUT for handle {stream} without a subscription"),
        );
    };
    let live = shared.live.lock().unwrap().clone();
    let Some(live) = live else {
        return w.write_event_error(stream, "unavailable", "terminal handle is not live");
    };
    let Some(input) = &live.input else {
        wait_role_write_for_watch(&shared);
        return w.write_event_error(stream, "read_only", "watch subscription is read-only");
    };
    input.push_bytes(&shared, w, payload);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn handle_request(
    bridge: &Arc<MuxBridge>,
    handles: &ConnHandles,
    refused_threads: &Arc<Mutex<Vec<JoinHandle<()>>>>,
    conn_viewer: &Arc<ConnViewer>,
    async_worker: &ConnAsyncWorker,
    w: &ConnWriter,
    req_id: u64,
    op: &str,
    body: &Value,
) -> io::Result<()> {
    match op {
        "ping" => w.write_json(ty::REPLY, &json!({"req": req_id, "ok": true})),

        "probe" => {
            let kind = match body.get("reason") {
                None | Some(Value::Null) => ProbeKind::Manual,
                Some(Value::String(s)) => match s.as_str() {
                    "" | "manual" => ProbeKind::Manual,
                    "wake" => ProbeKind::Wake,
                    "network" => ProbeKind::Network,
                    other => {
                        return w.reply_err(
                            req_id,
                            "bad_request",
                            &format!(
                                "probe: unknown reason {:?} (expected wake or network)",
                                other
                            ),
                        );
                    }
                },
                Some(_) => {
                    return w.reply_err(req_id, "bad_request", "probe: reason must be a string");
                }
            };
            w.write_json(ty::REPLY, &json!({"req": req_id, "ok": true}))?;
            bridge.request_probe(kind);
            Ok(())
        }

        "list" => {
            let Some(raw_host) = body.get("host").and_then(Value::as_str) else {
                return w.reply_err(req_id, "bad_request", "list: missing host");
            };
            if let Err(e) = agent_bus::validate_host(raw_host) {
                return w.reply_err(req_id, "bad_request", &format!("list: {e}"));
            }
            let Some(ns) = body.get("ns").and_then(Value::as_str) else {
                return w.reply_err(req_id, "bad_request", "list: missing ns");
            };
            if ns != "*"
                && let Err(e) = agent_base::config::validate_termd_name("termd namespace", ns)
            {
                return w.reply_err(req_id, "bad_request", &format!("list: {e}"));
            }
            let host = agent_bus::canonical_host(&bridge.bus_dir, &bridge.own_host, raw_host);
            if !bridge.is_known_host(&host) {
                return w.reply_err(
                    req_id,
                    "no_host",
                    &format!("host {host:?} is not a linked host"),
                );
            }
            async_worker.push(
                w,
                req_id,
                AsyncReq::List {
                    req: req_id,
                    host,
                    ns: ns.to_string(),
                },
            );
            Ok(())
        }

        "subscribe" => handle_subscribe(
            bridge,
            handles,
            refused_threads,
            conn_viewer,
            w,
            req_id,
            body,
        ),

        "unsubscribe" => {
            let Some(h_u64) = body.get("handle").and_then(Value::as_u64) else {
                return w.reply_err(req_id, "bad_request", "unsubscribe: missing handle");
            };
            let Ok(h) = u32::try_from(h_u64) else {
                return w.reply_err(
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {h_u64}"),
                );
            };
            let slot = handles.lock().unwrap().remove(&h);
            let Some(mut slot) = slot else {
                return w.reply_err(
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {h}"),
                );
            };
            bridge.unregister_handle(&slot.shared.target.link.host, h);
            slot.shared.request_stop();
            if let Some(t) = slot.thread.take() {
                let _ = t.join();
            }
            w.write_json(ty::REPLY, &json!({"req": req_id, "ok": true}))
        }

        "own" => w.reply_err(
            req_id,
            "unsupported",
            "own: use subscribe (role \"attach\") followed by take",
        ),

        "take" | "release" | "resize" | "viewport" => {
            let Some(h_u64) = body.get("handle").and_then(Value::as_u64) else {
                return w.reply_err(req_id, "bad_request", &format!("{op}: missing handle"));
            };
            let Ok(h) = u32::try_from(h_u64) else {
                return w.reply_err(
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {h_u64}"),
                );
            };
            let shared = handles
                .lock()
                .unwrap()
                .get(&h)
                .map(|s| Arc::clone(&s.shared));
            let Some(shared) = shared else {
                return w.reply_err(
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {h}"),
                );
            };
            let mut live = shared.live.lock().unwrap().clone();
            if live.is_none() && op == "release" {
                if shared.want_role == "watch" {
                    return w.reply_err(
                        req_id,
                        "not_owner",
                        "watch subscription cannot release ownership",
                    );
                }
                if let Err(e) = parse_opt_dims_field(body, "restore") {
                    return w.reply_err(req_id, "bad_request", &format!("release: {e}"));
                }
                // Lock order: `role_write -> live -> role`, drop `role` and
                // `live`, then write `REPLY attach` under `role_write` so a
                // concurrent `try_reopen` or actor role push can neither race
                // clearing `saved_lease` nor invert wire frame order, while
                // `live` stays free for `signal_down` during socket I/O.
                let role_write_guard = shared.role_write.lock().unwrap();
                let live_guard = shared.live.lock().unwrap();
                if let Some(l) = live_guard.as_ref() {
                    live = Some(l.clone());
                    drop(live_guard);
                    drop(role_write_guard);
                } else {
                    let mut r = shared.role.lock().unwrap();
                    if r.last_told_role() == ClientRole::Watch {
                        drop(r);
                        drop(live_guard);
                        let res = w.reply_err(
                            req_id,
                            "not_owner",
                            "watch subscription cannot release ownership",
                        );
                        drop(role_write_guard);
                        return res;
                    }
                    r.tracker.clear_for_release();
                    r.client_watch = false;
                    r.saved_lease = None;
                    r.pending_demote_reason = None;
                    drop(r);
                    drop(live_guard);
                    let res = w.write_json(
                        ty::REPLY,
                        &json!({"req": req_id, "ok": true, "role": "attach"}),
                    );
                    drop(role_write_guard);
                    return res;
                }
            }
            let Some(live) = live else {
                return w.reply_err(req_id, "unavailable", "terminal handle is not live");
            };
            let Some(input) = &live.input else {
                wait_role_write_for_watch(&shared);
                let (code, msg) = match op {
                    "take" => ("read_only", "watch subscription cannot take ownership"),
                    "resize" => ("not_owner", "watch subscription cannot resize"),
                    "release" => ("not_owner", "watch subscription cannot release ownership"),
                    "viewport" => ("unsupported", "viewport requires an attach subscription"),
                    _ => unreachable!(),
                };
                return w.reply_err(req_id, code, msg);
            };
            match op {
                // Mux follows PROTOCOL.md strictly: omitted `if_vacant` and
                // `transient` both default to `false`; omitted `cols`/`rows`
                // take at the current PTY size.
                "take" => match parse_take_args(body, false, false, true) {
                    Ok(opts) => {
                        input.push(&shared, w, MuxQueued::Take { req: req_id, opts });
                        Ok(())
                    }
                    Err(e) => w.reply_err(req_id, "bad_request", &format!("take: {e}")),
                },
                "release" => match parse_opt_dims_field(body, "restore") {
                    Ok(restore) => {
                        input.push(
                            &shared,
                            w,
                            MuxQueued::Release {
                                req: req_id,
                                restore,
                            },
                        );
                        Ok(())
                    }
                    Err(e) => w.reply_err(req_id, "bad_request", &format!("release: {e}")),
                },
                "resize" => match parse_req_size(body) {
                    Ok((cols, rows)) => {
                        input.push(
                            &shared,
                            w,
                            MuxQueued::Resize {
                                req: req_id,
                                cols,
                                rows,
                            },
                        );
                        Ok(())
                    }
                    Err(e) => w.reply_err(req_id, "bad_request", &format!("resize: {e}")),
                },
                "viewport" => match parse_req_size(body) {
                    Ok((cols, rows)) => {
                        input.push(
                            &shared,
                            w,
                            MuxQueued::Viewport {
                                req: req_id,
                                cols,
                                rows,
                            },
                        );
                        Ok(())
                    }
                    Err(e) => w.reply_err(req_id, "bad_request", &format!("viewport: {e}")),
                },
                _ => unreachable!(),
            }
        }

        "key" | "paste" | "mouse" => {
            let Some(h_u64) = body.get("handle").and_then(Value::as_u64) else {
                return w.reply_err(req_id, "bad_request", &format!("{op}: missing handle"));
            };
            let Ok(h) = u32::try_from(h_u64) else {
                return w.reply_err(
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {h_u64}"),
                );
            };
            let shared = handles
                .lock()
                .unwrap()
                .get(&h)
                .map(|s| Arc::clone(&s.shared));
            let Some(shared) = shared else {
                return w.reply_err(
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {h}"),
                );
            };
            let live = shared.live.lock().unwrap().clone();
            let Some(live) = live else {
                return w.reply_err(req_id, "unavailable", "terminal handle is not live");
            };
            let Some(input) = &live.input else {
                wait_role_write_for_watch(&shared);
                return w.reply_err(req_id, "read_only", "watch subscription is read-only");
            };
            match op {
                "key" => match serde_json::from_value::<g3d_wire::Key>(body.clone()) {
                    Ok(k) => {
                        input.push(
                            &shared,
                            w,
                            MuxQueued::Key {
                                req: req_id,
                                key: InputKey::from_wire(&k),
                            },
                        );
                        Ok(())
                    }
                    Err(e) => w.reply_err(req_id, "bad_request", &format!("key: {e}")),
                },
                "paste" => match serde_json::from_value::<g3d_wire::Paste>(body.clone()) {
                    Ok(p) if p.more == Some(true) => w.reply_err(
                        req_id,
                        "unsupported",
                        "paste: mux takes a paste in one request (no paste_stream)",
                    ),
                    Ok(p) if p.text.len() > MAX_INPUT_BATCH => w.reply_err(
                        req_id,
                        "too_large",
                        &format!("paste: {} bytes (at most {MAX_INPUT_BATCH})", p.text.len()),
                    ),
                    Ok(p) => {
                        input.push(
                            &shared,
                            w,
                            MuxQueued::Paste {
                                req: req_id,
                                text: p.text,
                                allow_unsafe: p.allow_unsafe == Some(true),
                            },
                        );
                        Ok(())
                    }
                    Err(e) => w.reply_err(req_id, "bad_request", &format!("paste: {e}")),
                },
                "mouse" => match serde_json::from_value::<g3d_wire::Mouse>(body.clone()) {
                    Ok(m) if !m.col.is_finite() || !m.row.is_finite() => w.reply_err(
                        req_id,
                        "bad_request",
                        "mouse: coordinates must be finite numbers",
                    ),
                    Ok(m) => {
                        input.push(
                            &shared,
                            w,
                            MuxQueued::Mouse {
                                req: req_id,
                                mouse: InputMouse::from_wire(&m),
                            },
                        );
                        Ok(())
                    }
                    Err(e) => w.reply_err(req_id, "bad_request", &format!("mouse: {e}")),
                },
                _ => unreachable!(),
            }
        }

        "view" => {
            let v = match serde_json::from_value::<g3d_wire::View>(body.clone()) {
                Ok(v) => v,
                Err(e) => return w.reply_err(req_id, "bad_request", &format!("view: {e}")),
            };
            let shared = handles
                .lock()
                .unwrap()
                .get(&v.handle)
                .map(|s| Arc::clone(&s.shared));
            let Some(shared) = shared else {
                return w.reply_err(
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {}", v.handle),
                );
            };
            let live = shared.live.lock().unwrap().clone();
            let Some(live) = live else {
                return w.reply_err(req_id, "unavailable", "terminal handle is not live");
            };
            async_worker.push(
                w,
                req_id,
                AsyncReq::View {
                    req: req_id,
                    host: shared.target.link.host.clone(),
                    stream: live.stream_id,
                    delta: v.delta,
                    live: v.live,
                    live_ctx: live.live_ctx,
                    bus: live.bus,
                },
            );
            Ok(())
        }

        "repaint" => {
            let rp = match serde_json::from_value::<g3d_wire::RepaintOp>(body.clone()) {
                Ok(rp) => rp,
                Err(e) => return w.reply_err(req_id, "bad_request", &format!("repaint: {e}")),
            };
            let shared = handles
                .lock()
                .unwrap()
                .get(&rp.handle)
                .map(|s| Arc::clone(&s.shared));
            let Some(shared) = shared else {
                return w.reply_err(
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {}", rp.handle),
                );
            };
            let live = shared.live.lock().unwrap().clone();
            let Some(live) = live else {
                return w.reply_err(req_id, "unavailable", "terminal handle is not live");
            };
            async_worker.push_repaint(
                w,
                req_id,
                rp.handle,
                shared.target.link.host.clone(),
                live.stream_id,
                rp.history_rows.unwrap_or(0),
                live.live_ctx,
                live.bus,
                live.epoch,
            );
            Ok(())
        }

        _ => w.reply_err(
            req_id,
            "unsupported",
            &format!(
                "{}: unsupported op in mux mode",
                if op.is_empty() { "request" } else { op }
            ),
        ),
    }
}

fn handle_subscribe(
    bridge: &Arc<MuxBridge>,
    handles: &ConnHandles,
    refused_threads: &Arc<Mutex<Vec<JoinHandle<()>>>>,
    conn_viewer: &Arc<ConnViewer>,
    w: &ConnWriter,
    req_id: u64,
    body: &Value,
) -> io::Result<()> {
    let Some(raw_id) = body.get("id").and_then(Value::as_str) else {
        return w.reply_err(req_id, "bad_request", "subscribe: missing id");
    };
    let target = match parse_mux_id(raw_id, &bridge.bus_dir, &bridge.own_host) {
        Ok(t) => t,
        Err(e) => return w.reply_err(req_id, "bad_request", &format!("subscribe: {e}")),
    };
    let mode = body.get("mode").and_then(Value::as_str).unwrap_or_default();
    if mode != "raw" {
        let code = if mode.is_empty() {
            "bad_request"
        } else {
            "unsupported"
        };
        return w.reply_err(req_id, code, "subscribe: mux serves mode \"raw\" only");
    }
    let role = match body.get("role").and_then(Value::as_str).unwrap_or_default() {
        "watch" => "watch",
        "attach" => {
            if bridge.read_only {
                return w.reply_err(
                    req_id,
                    "read_only",
                    "subscribe: bridge is running --read-only (subscribe with role \"watch\")",
                );
            }
            "attach"
        }
        "own" | "take" => {
            return w.reply_err(
                req_id,
                "unsupported",
                "subscribe: use role \"attach\" followed by take",
            );
        }
        other => {
            return w.reply_err(
                req_id,
                "bad_request",
                &format!("subscribe: invalid role {other:?} (expected \"watch\" or \"attach\")"),
            );
        }
    };
    if !bridge.is_known_host(&target.link.host) {
        return w.reply_err(
            req_id,
            "no_host",
            &format!("host {:?} is not a linked host", target.link.host),
        );
    }
    let history_rows = body
        .get("history_rows")
        .and_then(Value::as_u64)
        .map_or(0, |n| u32::try_from(n).unwrap_or(u32::MAX));
    let viewport = match parse_opt_dims_field(body, "viewport") {
        Ok(v) => v,
        Err(e) => return w.reply_err(req_id, "bad_request", &format!("subscribe: {e}")),
    };

    {
        let open = handles.lock().unwrap();
        if open.len() >= MAX_HANDLES_PER_CONN {
            return w.reply_err(
                req_id,
                "too_many",
                &format!("connection already has {MAX_HANDLES_PER_CONN} subscriptions"),
            );
        }
    }
    let Some(handle_id) = bridge.alloc_handle() else {
        return w.reply_err(req_id, "too_many", "bridge handle space exhausted");
    };

    let shared = Arc::new(HandleShared {
        handle: handle_id,
        target,
        want_role: role,
        conn_viewer: Arc::clone(conn_viewer),
        role_write: Arc::new(Mutex::new(())),
        role: Arc::new(Mutex::new(HandleRole {
            client_watch: role == "watch",
            viewport,
            ..Default::default()
        })),
        live: Mutex::new(None),
        next_live_epoch: AtomicU64::new(0),
        ctrl: Mutex::new(CtrlState::default()),
        ctrl_cv: Condvar::new(),
        active_cancel: Mutex::new(None),
        pending_closes: Mutex::new(Vec::new()),
        has_pending_closes: AtomicBool::new(false),
    });

    // Insert into connection map BEFORE spawning actor so `unsubscribe` or
    // connection teardown always finds it.
    handles.lock().unwrap().insert(
        handle_id,
        HandleSlot {
            shared: Arc::clone(&shared),
            thread: None,
        },
    );

    let b_cl = Arc::clone(bridge);
    let s_cl = Arc::clone(&shared);
    let h_cl = Arc::clone(handles);
    let r_cl = Arc::clone(refused_threads);
    let w_cl = Arc::clone(w);
    let spawned = std::thread::Builder::new()
        .name(format!("screen-mux-h{handle_id}"))
        .spawn(move || {
            let mut actor = HandleActor {
                bridge: b_cl,
                shared: s_cl,
                conn_handles: h_cl,
                refused_threads: r_cl,
                w: w_cl,
                initial_history_rows: history_rows,
                ever_live: false,
                local_retry_attempted: false,
                refused_strikes: RefusedStrikes::default(),
                prev_instance: None,
                prev_remote_handle: None,
                live_generation: 0,
                live_instance: String::new(),
                last_exit: None,
                state: ActorState::Init,
            };
            actor.run(req_id);
        });
    match spawned {
        Ok(t) => {
            let mut map = handles.lock().unwrap();
            if let Some(slot) = map.get_mut(&handle_id) {
                slot.thread = Some(t);
            } else {
                // Actor already finished on an instant refusal and removed itself.
                drop(map);
                refused_threads.lock().unwrap().push(t);
            }
            Ok(())
        }
        Err(e) => {
            handles.lock().unwrap().remove(&handle_id);
            w.reply_err(
                req_id,
                "unavailable",
                &format!("no thread for subscription: {e}"),
            )
        }
    }
}

// ---------------------------------------------------------------------------
// Per-Handle Actor (`HandleActor`) & Shared State (`HandleShared`)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct LiveHandle {
    epoch: u64,
    stream_id: String,
    live_ctx: Context,
    live_cancel: CancelFn,
    input: Option<Arc<MuxInput>>,
    bus: BusHandle,
}

#[derive(Default)]
struct CtrlState {
    unsubscribed: bool,
    host_down: bool,
    down_reason: Option<&'static str>,
    need_reopen: bool,
}

/// Last transient lease granted on a handle, kept across link reconnects
/// (`host_offline`, `bus_down`, `probe`, stream error) so the mux recalls it
/// automatically when the serving host returns on the same brain generation.
#[derive(Clone, Debug)]
struct SavedLease {
    lease: String,
    generation: u64,
    cols: Option<u16>,
    rows: Option<u16>,
}

/// Last role communicated to the client on a mux handle (`REPLY` or `EVENT role`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClientRole {
    Watch,
    Attach,
    Own,
}

impl ClientRole {
    fn as_str(self) -> &'static str {
        match self {
            Self::Watch => "watch",
            Self::Attach => "attach",
            Self::Own => "own",
        }
    }
}

/// Per-handle ownership, transient lease, and advisory viewport state shared
/// between `HandleActor` (screen `EVENT owner` derivation, reopen recall,
/// generation changes) and `MuxInput` (client `take`/`resize`/`release`/
/// `viewport`/`send`).
#[derive(Default)]
struct HandleRole {
    tracker: RoleTracker,
    saved_lease: Option<SavedLease>,
    /// True iff the last role told to the client (`REPLY` or `EVENT role`) was
    /// `"watch"`. Paired with `tracker.client_owner` (`"own"` vs `"attach"`),
    /// this defines the handle's exact last-told role (`last_told_role()`) with
    /// zero duplicate `own`/`attach` state. Never true while `client_owner` is
    /// true.
    client_watch: bool,
    /// Pending `reason` (e.g. `"upgrade"`) to attach to the next `own -> attach`
    /// `EVENT role` emitted on reopen if a reopen observed a generation upgrade
    /// and flapped before writing `EVENT link live`. Cleared once emitted,
    /// adopted as `own`, downgraded to `watch`, or superseded by a non-live
    /// wall `release`.
    pending_demote_reason: Option<&'static str>,
    viewport: Option<InputDims>,
}

impl HandleRole {
    /// Returns the last role communicated to the client via `REPLY` or `EVENT role`.
    fn last_told_role(&self) -> ClientRole {
        if self.client_watch {
            debug_assert!(!self.tracker.client_owner);
            ClientRole::Watch
        } else if self.tracker.client_owner {
            ClientRole::Own
        } else {
            ClientRole::Attach
        }
    }

    /// Reconciles role state when `try_reopen` publishes a non-owner live handle
    /// (`Watch` or `Attach`) under `role_write -> live -> role`. Returns the
    /// `(role, reason)` for an `EVENT role` frame iff `effective` differs from
    /// what the client was last told.
    fn publish_reopen_non_owner(
        &mut self,
        effective: ClientRole,
        opened_gen: u64,
        input_opened_meta: Option<(u64, u64, u64)>,
    ) -> Option<(&'static str, Option<&'static str>)> {
        let prev = self.last_told_role();
        let demote_reason = self.pending_demote_reason.take();
        self.saved_lease = None;
        match effective {
            ClientRole::Watch => {
                self.tracker.clear_for_watch(opened_gen);
                self.client_watch = true;
                (prev != ClientRole::Watch).then_some(("watch", None))
            }
            ClientRole::Attach => {
                if let Some((in_gen, in_conn, in_seq)) = input_opened_meta {
                    let eff_gen = if in_gen > 0 { in_gen } else { opened_gen };
                    self.tracker.on_input_opened(eff_gen, in_conn, in_seq);
                } else {
                    self.tracker.on_input_opened(opened_gen, 0, 0);
                }
                self.tracker.clear_for_release();
                self.client_watch = false;
                if prev != ClientRole::Attach {
                    let reason = (prev == ClientRole::Own).then_some(demote_reason).flatten();
                    Some(("attach", reason))
                } else {
                    None
                }
            }
            ClientRole::Own => unreachable!("recall adoption handles ClientRole::Own"),
        }
    }

    /// Applies a successful `take` reply to this handle's role state.
    /// Returns `Some(RoleEmit)` when the reply was already superseded by a
    /// newer brain generation or `owner_seq` (meaning ownership was NOT adopted,
    /// so the caller must follow the `take` reply with `EVENT role attach`
    /// atomically).
    fn adopt_take_reply(
        &mut self,
        sz: &agent_bus::InputSize,
        want_transient: bool,
    ) -> Option<RoleEmit> {
        let is_transient = sz.transient.unwrap_or(want_transient);
        let (adopted, follow_up) =
            self.tracker
                .finish_take(sz.generation, sz.conn, sz.owner_seq, is_transient);
        self.pending_demote_reason = None;
        if !adopted {
            self.saved_lease = None;
            return follow_up;
        }
        let generation = self.tracker.generation;
        if self.tracker.transient && !sz.lease.is_empty() && generation > 0 {
            self.saved_lease = Some(SavedLease {
                lease: sz.lease.clone(),
                generation,
                cols: (sz.cols > 0).then_some(sz.cols),
                rows: (sz.rows > 0).then_some(sz.rows),
            });
        } else {
            self.saved_lease = None;
        }
        follow_up
    }
}

/// RAII guard setting `RoleTracker.rpc_in_flight` across an input RPC and
/// restoring the previous value on early return / drop so nested `reopen()`
/// inside `do_take`/`do_release` never clears the outer RPC state.
struct InFlightRpcGuard {
    role: Arc<Mutex<HandleRole>>,
    prev: Option<InFlightRoleRpc>,
    armed: bool,
}

impl InFlightRpcGuard {
    fn begin(role: &Arc<Mutex<HandleRole>>, kind: InFlightRoleRpc) -> Self {
        let prev = {
            let mut r = role.lock().unwrap();
            let prev = r.tracker.rpc_in_flight;
            r.tracker.rpc_in_flight = Some(kind);
            prev
        };
        Self {
            role: Arc::clone(role),
            prev,
            armed: true,
        }
    }

    /// Restores the saved outer `rpc_in_flight` under an already-held `role`
    /// lock and disarms the `Drop` fallback.
    fn finish(mut self, r: &mut HandleRole) {
        r.tracker.rpc_in_flight = self.prev;
        self.armed = false;
    }

    /// Disarms the `Drop` fallback without touching `role` (used when a newer
    /// live epoch has already superseded this pump's epoch).
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for InFlightRpcGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut r = self.role.lock().unwrap();
            r.tracker.rpc_in_flight = self.prev;
            if self.prev.is_none() {
                r.tracker.needs_reconcile = true;
            }
        }
    }
}

/// Serializes a `live.input == None` watch-refusal reply (`read_only` /
/// `not_owner` / `unsupported`) behind any in-flight `initial_subscribe` or
/// `try_reopen` publish on an `attach`-requested handle so the client never
/// observes `read_only` ahead of `[EVENT link live, EVENT role watch]`.
/// Caller must hold no locks (`role_write` is strictly outermost).
fn wait_role_write_for_watch(shared: &HandleShared) {
    if shared.want_role == "attach" {
        #[cfg(test)]
        fire_watch_reply_wait_hook();
        drop(shared.role_write.lock().unwrap());
    }
}

/// Outcome of [`HandleShared::clear_role_if_current`] for a closed-queue `Release`.
enum ClearRoleOutcome {
    /// Cleared ownership on the current/non-live epoch; caller writes `REPLY attach`.
    Cleared,
    /// Last-told role is `watch` (or a newer live epoch is `watch` with `input == None`);
    /// caller replies `not_owner` without mutating `role`.
    WatchNotOwner,
    /// Superseded by a newer live `attach`/`own` epoch; caller forwards `Release` to it.
    Forward(Arc<MuxInput>),
}

/// Handles a `Release` arriving on a closed `MuxInput` queue (either from the
/// connection thread or from the stopping pump), serializing `clear_role_if_current`
/// and the reply (`REPLY attach` or `not_owner`) under `role_write` and returning
/// `Some(newer)` (after dropping `role_write`) when a newer live `attach`/`own`
/// epoch superseded `epoch`.
fn handle_closed_release(
    shared: Option<&HandleShared>,
    fallback_role_write: &Arc<Mutex<()>>,
    fallback_role: &Arc<Mutex<HandleRole>>,
    epoch: u64,
    w: &ConnWriter,
    req: u64,
) -> Option<Arc<MuxInput>> {
    if let Some(shared) = shared {
        let wg = shared.role_write.lock().unwrap();
        match shared.clear_role_if_current(epoch) {
            ClearRoleOutcome::Cleared => {
                let _ = w.write_json(
                    ty::REPLY,
                    &json!({"req": req, "ok": true, "role": "attach"}),
                );
                drop(wg);
                None
            }
            ClearRoleOutcome::WatchNotOwner => {
                let _ = w.reply_err(
                    req,
                    "not_owner",
                    "watch subscription cannot release ownership",
                );
                drop(wg);
                None
            }
            ClearRoleOutcome::Forward(newer) => {
                drop(wg);
                Some(newer)
            }
        }
    } else {
        let _wg = fallback_role_write.lock().unwrap();
        let is_watch = {
            let mut r = fallback_role.lock().unwrap();
            if r.last_told_role() == ClientRole::Watch {
                true
            } else {
                r.tracker.clear_for_release();
                r.client_watch = false;
                r.saved_lease = None;
                r.pending_demote_reason = None;
                false
            }
        };
        if is_watch {
            let _ = w.reply_err(
                req,
                "not_owner",
                "watch subscription cannot release ownership",
            );
        } else {
            let _ = w.write_json(
                ty::REPLY,
                &json!({"req": req, "ok": true, "role": "attach"}),
            );
        }
        None
    }
}

/// Shared per-handle control, live snapshot, and ownership state.
///
/// Lock order: `role_write -> live -> role -> MuxWriter::inner`.
/// - `role_write` is strictly outermost (never acquired while holding any other
///   lock, and never touched by the global `alive_thread` or `probe` worker).
///   Every path that changes `client_owner` and writes a role-bearing frame
///   acquires `role_write` first, drops `live` and `role` before socket I/O,
///   and holds only `role_write` across `MuxWriter::write_frame`.
/// - `live` and `role` are strictly in-memory (zero I/O), so a slow client
///   socket never stalls `signal_down` / `invalidate_live`.
/// - `MuxWriter::inner` is a private strict leaf lock.
struct HandleShared {
    handle: u32,
    target: MuxTarget,
    want_role: &'static str,
    conn_viewer: Arc<ConnViewer>,
    role_write: Arc<Mutex<()>>,
    role: Arc<Mutex<HandleRole>>,
    live: Mutex<Option<LiveHandle>>,
    next_live_epoch: AtomicU64,
    ctrl: Mutex<CtrlState>,
    ctrl_cv: Condvar,
    active_cancel: Mutex<Option<CancelFn>>,
    /// Remote screen/input ids left behind when a host dropped, flapped
    /// mid-open, or when `close_and_reopen_attach` could not hand off an old
    /// session before opening a fresh one; leaf mutex (never held across I/O).
    pending_closes: Mutex<Vec<CloseTarget>>,
    /// Fast-path indicator mirroring `!pending_closes.is_empty()` so live paths
    /// skip locking `pending_closes` when empty.
    has_pending_closes: AtomicBool,
}

impl HandleShared {
    fn alloc_live_epoch(&self) -> u64 {
        self.next_live_epoch.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn record_pending_close(&self, stream_id: Option<String>, input_sid: Option<String>) {
        let mut list = self.pending_closes.lock().unwrap();
        let before = list.len();
        if let Some(sid) = input_sid
            && !sid.is_empty()
        {
            list.push(CloseTarget::Input(sid));
        }
        if let Some(sid) = stream_id
            && !sid.is_empty()
        {
            list.push(CloseTarget::Screen(sid));
        }
        if list.len() > before {
            self.has_pending_closes.store(true, Ordering::Release);
        }
    }

    /// Moves any recorded pending closes onto the background closer while the
    /// handle is live, retaining any target the closer still refuses.
    fn flush_pending_closes(&self, bridge: &MuxBridge, client: &RpcClient) {
        if !self.has_pending_closes.load(Ordering::Acquire) {
            return;
        }
        let items = {
            let mut list = self.pending_closes.lock().unwrap();
            if list.is_empty() {
                self.has_pending_closes.store(false, Ordering::Release);
                return;
            }
            std::mem::take(&mut *list)
        };
        let host = self.target.link.host.clone();
        let mut kept = Vec::new();
        for target in items {
            if !bridge.enqueue_close(client.clone(), host.clone(), target.clone()) {
                kept.push(target);
            }
        }
        let mut list = self.pending_closes.lock().unwrap();
        if !kept.is_empty() {
            list.extend(kept);
        }
        self.has_pending_closes
            .store(!list.is_empty(), Ordering::Release);
    }

    /// Clears ownership and any saved lease under the strict `live` -> `role`
    /// lock order (callers hold `role_write` across this call and the
    /// accompanying reply), only when no newer `LiveHandle` (higher `epoch`)
    /// has superseded `epoch` and the handle's last-told role is not `watch`.
    /// When superseded by a newer live `attach`/`own` epoch, returns `Forward`
    /// without touching `role`; when last-told role is `watch` or a newer live
    /// epoch is `watch` (`input == None`), returns `WatchNotOwner`.
    fn clear_role_if_current(&self, epoch: u64) -> ClearRoleOutcome {
        let live_guard = self.live.lock().unwrap();
        if let Some(cur) = live_guard.as_ref()
            && cur.epoch > epoch
        {
            return match &cur.input {
                Some(newer) => ClearRoleOutcome::Forward(Arc::clone(newer)),
                None => ClearRoleOutcome::WatchNotOwner,
            };
        }
        let mut r = self.role.lock().unwrap();
        if r.last_told_role() == ClientRole::Watch {
            return ClearRoleOutcome::WatchNotOwner;
        }
        r.tracker.clear_for_release();
        r.client_watch = false;
        r.saved_lease = None;
        r.pending_demote_reason = None;
        ClearRoleOutcome::Cleared
    }
    fn take_down_reason(&self) -> Option<&'static str> {
        self.ctrl.lock().unwrap().down_reason.take()
    }

    fn set_active_cancel(&self, cancel: Option<CancelFn>) {
        let mut guard = self.active_cancel.lock().unwrap();
        let should_cancel = {
            let ctrl = self.ctrl.lock().unwrap();
            ctrl.unsubscribed || ctrl.host_down || ctrl.down_reason.is_some()
        };
        if let Some(c) = cancel {
            if should_cancel {
                c.cancel();
            }
            *guard = Some(c);
        } else {
            *guard = None;
        }
    }

    /// Non-blocking invalidation of the client-facing `live` snapshot: takes
    /// `self.live`, cancels `live_cancel`, and signals the input pump to stop
    /// WITHOUT joining threads or touching the socket writer. Joining and
    /// closing remote sessions belong strictly to the owning `HandleActor`.
    fn invalidate_live(&self) {
        let old = self.live.lock().unwrap().take();
        if let Some(live) = old {
            live.live_cancel.cancel();
            if let Some(input) = live.input {
                input.signal_stop();
            }
            #[cfg(test)]
            fire_live_invalidated_hook();
        }
    }

    /// Called from the bus alive thread or probe worker: MUST NEVER block on
    /// socket writes or thread joins!
    fn signal_down(&self, reason: &'static str) {
        {
            let mut ctrl = self.ctrl.lock().unwrap();
            if ctrl.unsubscribed {
                return;
            }
            ctrl.host_down = true;
            ctrl.down_reason = Some(reason);
            ctrl.need_reopen = false;
            self.ctrl_cv.notify_all();
        }
        // Drop live view immediately so concurrent client requests get `unavailable`
        // and any in-flight `screen_view` / `screen_repaint` / `input_send` cancels
        // right away, without joining the input pump thread on the alive thread.
        self.invalidate_live();
        if let Some(cancel) = self.active_cancel.lock().unwrap().as_ref() {
            cancel.cancel();
        }
    }

    fn signal_up(&self) {
        let mut ctrl = self.ctrl.lock().unwrap();
        if ctrl.unsubscribed {
            return;
        }
        ctrl.host_down = false;
        ctrl.need_reopen = true;
        self.ctrl_cv.notify_all();
    }

    /// Signals the owning `HandleActor` to stop (non-blocking; the caller
    /// joins the actor thread, which joins `MuxInput` and closes remote
    /// screen + input sessions).
    fn request_stop(&self) {
        {
            let mut ctrl = self.ctrl.lock().unwrap();
            ctrl.unsubscribed = true;
            self.ctrl_cv.notify_all();
        }
        if let Some(cancel) = self.active_cancel.lock().unwrap().as_ref() {
            cancel.cancel();
        }
        self.invalidate_live();
    }
}

fn close_remote_sync(bridge: &MuxBridge, client: &RpcClient, host: &str, target: CloseTarget) {
    let (ctx, cancel) = Context::with_timeout(&bridge.close_ctx, CLOSE_RPC_BOUND);
    let (kind, sid, res) = match target {
        CloseTarget::Input(sid) => {
            let res = client.input_close(&ctx, host, &sid);
            ("input session", sid, res)
        }
        CloseTarget::Screen(sid) => {
            let op_guard = bridge.begin_screen_op(host);
            let res = client.screen_close(&ctx, host, &sid);
            op_guard.finish_result(&res);
            ("screen stream", sid, res)
        }
    };
    if let Err(e) = res
        && !bridge.close_ctx.is_done()
    {
        eprintln!(
            "agent bus: screen mux close of {kind} {sid} on {host} failed: {}",
            sanitize_one_line(&format!("{e:#}"))
        );
    }
    cancel.cancel();
}

/// Closes a live handle's `MuxInput` pump (joining on the caller's actor
/// thread, never the alive thread) and releases its remote screen + input
/// sessions when `close_remote` is true.
///
/// When `sync_close` is true (unsubscribe / connection close while host is up),
/// `input_close` and `screen_close` run directly under `bridge.close_ctx`
/// (bounded by `CLOSE_RPC_BOUND`) so remote caps are freed before `unsubscribe`
/// replies `ok:true` and `watched: false` hosts receive explicit closes on
/// bridge stop.
fn finish_live_resources(
    bridge: &MuxBridge,
    bus: &BusHandle,
    host: &str,
    stream_id: Option<&str>,
    input: Option<Arc<MuxInput>>,
    close_remote: bool,
    sync_close: bool,
) {
    let input_sid = input.map(|m| m.join_and_take_session()).unwrap_or_default();
    if !close_remote {
        return;
    }
    let has_stream = stream_id.is_some_and(|s| !s.is_empty());
    let has_input = !input_sid.is_empty();
    if !has_stream && !has_input {
        return;
    }
    if sync_close {
        let (ctx, cancel) = Context::with_timeout(&bridge.close_ctx, CLOSE_RPC_BOUND);
        if has_input
            && let Err(e) = bus.client.input_close(&ctx, host, &input_sid)
            && !bridge.close_ctx.is_done()
        {
            eprintln!(
                "agent bus: screen mux close of input session {input_sid} on {host} failed: {}",
                sanitize_one_line(&format!("{e:#}"))
            );
        }
        if let Some(sid) = stream_id
            && !sid.is_empty()
        {
            let op_guard = bridge.begin_screen_op(host);
            let res = bus.client.screen_close(&ctx, host, sid);
            op_guard.finish_result(&res);
            if let Err(e) = res
                && !bridge.close_ctx.is_done()
            {
                eprintln!(
                    "agent bus: screen mux close of screen stream {sid} on {host} failed: {}",
                    sanitize_one_line(&format!("{e:#}"))
                );
            }
        }
        cancel.cancel();
    } else {
        if has_input {
            bridge.enqueue_close(
                bus.client.clone(),
                host.to_string(),
                CloseTarget::Input(input_sid),
            );
        }
        if let Some(sid) = stream_id
            && !sid.is_empty()
        {
            bridge.enqueue_close(
                bus.client.clone(),
                host.to_string(),
                CloseTarget::Screen(sid.to_string()),
            );
        }
    }
}

enum ActorState {
    Init,
    Live {
        bus: BusHandle,
        stream_id: String,
        remote_handle: u32,
        input: Option<Arc<MuxInput>>,
    },
    /// Immediate single reopen triggered by a non-offline stream error while
    /// the host stays up (no `Alive` transition will arrive). When
    /// `deferred_reconnecting` is true, the caller (a live pull that saw
    /// `NoResponders` while `alive` still looked held) has not yet emitted
    /// `EVENT link reconnecting`, so `try_reopen` emits it with the real
    /// `down_reason` on offline/flap, emits `"termd_restart"` right before
    /// `live` on recovery, or emits `lost`/`ended` directly on terminal errors.
    ReopenNow {
        deferred_reconnecting: bool,
    },
    /// Waiting for `Alive up:true`, local bus reconnect, or `probe`.
    Reconnecting,
    Terminal,
}

/// Structural cap on consecutive event-free `ReopenNow` (or inline
/// `initial_subscribe`) confirmation attempts triggered by `NoResponders`
/// while `rmux/<host>/alive` stays held — i.e., with no answered `screen_next`
/// pull and no host-down / `Reconnecting` cycle in between.
///
/// Separate strike slots per op (`Screen` and `Input`) prevent alternating
/// strikes from resetting each other, and `MAX_EVENT_FREE_REFUSED_REOPENS` (2)
/// structurally caps total event-free confirmations even under repeated
/// `alive_seq`-only PUT moves with no host-down event.
const MAX_EVENT_FREE_REFUSED_REOPENS: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RefusedOp {
    Screen,
    Input,
}

/// Captures the host's alive sequence and bus session at a first `NoResponders`
/// while `alive_now` was still held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RefusedStrike {
    alive_seq: u64,
    session_id: u64,
}

/// Per-op two-strike `NoResponders` state kept separate from
/// `local_retry_attempted` so a `NoResponders` after a non-`NoResponders`
/// reopen still confirms once, alternating `Screen`/`Input` strikes never
/// erase each other, and consecutive event-free reopens are structurally
/// bounded by [`MAX_EVENT_FREE_REFUSED_REOPENS`].
#[derive(Clone, Copy, Debug, Default)]
struct RefusedStrikes {
    screen: Option<RefusedStrike>,
    input: Option<RefusedStrike>,
    event_free_reopens: u8,
}

impl RefusedStrikes {
    fn clear(&mut self) {
        *self = Self::default();
    }

    /// Clears pending per-op strike markers while keeping `event_free_reopens`
    /// intact (used on an answered `Ok` pull before real frames are forwarded
    /// so an open -> empty pull -> `NoResponders` cycle stays bounded by
    /// [`MAX_EVENT_FREE_REFUSED_REOPENS`]).
    fn clear_strikes(&mut self) {
        self.screen = None;
        self.input = None;
    }

    #[cfg(test)]
    fn any(&self) -> bool {
        self.screen.is_some() || self.input.is_some()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RefusedAction {
    /// Confirmed second `NoResponders` on the same op at an unchanged
    /// `alive_seq`/`session_id` with no host-down event: emit `lost refused`
    /// (`Screen`) or downgrade to `watch` (`Input`).
    ConfirmRefused,
    /// `MAX_EVENT_FREE_REFUSED_REOPENS` reached without a matching second
    /// strike (e.g. repeated `alive_seq`-only moves with no host-down event,
    /// alternating `Screen`/`Input` flaps, or an open -> empty pull ->
    /// `NoResponders` cycle without forwarded frames): flapping, not refusal —
    /// fail with `lost failed` + message.
    BoundExceeded,
    /// `ctrl.host_down` or `ctrl.down_reason` is set, so entering
    /// `ActorState::Reconnecting` is guaranteed to wake on `signal_up` or an
    /// already-queued `need_reopen`.
    EnterReconnecting,
    /// First strike on this op, or only `alive_seq`/`session_id` moved with
    /// neither `host_down` nor `down_reason` set (N2): a fresh strike has been
    /// recorded at the current seq/session; retry once via `ReopenNow`.
    RetryNow,
}

struct HandleActor {
    bridge: Arc<MuxBridge>,
    shared: Arc<HandleShared>,
    conn_handles: ConnHandles,
    refused_threads: Arc<Mutex<Vec<JoinHandle<()>>>>,
    w: ConnWriter,
    initial_history_rows: u32,
    ever_live: bool,
    /// True once we have already performed an immediate reopen for a
    /// non-offline failure without observing healthy frames since.
    local_retry_attempted: bool,
    /// Active two-strike `NoResponders` confirmation state (separate slots for
    /// `Screen` and `Input`, capped by [`MAX_EVENT_FREE_REFUSED_REOPENS`]).
    refused_strikes: RefusedStrikes,
    prev_instance: Option<String>,
    /// The remote terminal's termd handle last observed on this subscription;
    /// if a terminal id exits and is recreated in the same namespace instance
    /// and generation while offline, its handle changes and `owner_seq`
    /// restarts at 1.
    prev_remote_handle: Option<u32>,
    /// The termd brain generation the handle last announced in `link live`
    /// (0 if the host reported none). A pull reporting another one means the
    /// host's relay rode an engine restart: announced again before its frames.
    live_generation: u64,
    /// The namespace instance the handle last announced in `link live`; an
    /// engine restart the relay rides keeps it.
    live_instance: String,
    last_exit: Option<LinkExit>,
    state: ActorState,
}

impl HandleActor {
    /// Classifies a `NoResponders` on `op` after `host_is_offline` returned
    /// `false` (alive still held).
    ///
    /// Parks in `Reconnecting` ONLY when `ctrl.host_down` or `ctrl.down_reason`
    /// is set (so `Reconnecting` is guaranteed to wake). If only `alive_seq`
    /// (or `session_id`) moved with no down event, refreshes the strike at the
    /// new seq and retries via `ReopenNow` once more, structurally bounded by
    /// [`MAX_EVENT_FREE_REFUSED_REOPENS`].
    fn on_live_no_responders(
        &mut self,
        op: RefusedOp,
        bus: &BusHandle,
        host: &str,
    ) -> RefusedAction {
        let down_recorded = {
            let ctrl = self.shared.ctrl.lock().unwrap();
            ctrl.host_down || ctrl.down_reason.is_some()
        };
        if down_recorded {
            return RefusedAction::EnterReconnecting;
        }

        let cur = RefusedStrike {
            alive_seq: self.bridge.alive_seq(host),
            session_id: bus.session_id,
        };
        let slot = match op {
            RefusedOp::Screen => &mut self.refused_strikes.screen,
            RefusedOp::Input => &mut self.refused_strikes.input,
        };
        if *slot == Some(cur) {
            *slot = None;
            return RefusedAction::ConfirmRefused;
        }
        if self.refused_strikes.event_free_reopens >= MAX_EVENT_FREE_REFUSED_REOPENS {
            self.refused_strikes.clear();
            return RefusedAction::BoundExceeded;
        }

        *slot = Some(cur);
        self.refused_strikes.event_free_reopens += 1;
        RefusedAction::RetryNow
    }

    /// If `ctrl.host_down` or `ctrl.down_reason` is set, consumes
    /// `ctrl.down_reason`, drops `ctrl`, and then resolves any fallback reason
    /// from `bridge.state` (never locking `bridge.state` while holding `ctrl`).
    fn take_ctrl_down_reason(&self, host: &str) -> Option<&'static str> {
        let down = {
            let mut ctrl = self.shared.ctrl.lock().unwrap();
            if ctrl.host_down || ctrl.down_reason.is_some() {
                Some(ctrl.down_reason.take())
            } else {
                None
            }
        };
        down.map(|r| r.unwrap_or_else(|| self.bridge.state.lock().unwrap().down_reason(host)))
    }

    fn enter_reconnecting(
        &mut self,
        link: &LinkTarget,
        deferred_reconnecting: bool,
        reason: Option<&'static str>,
    ) {
        self.refused_strikes.clear();
        if deferred_reconnecting
            && !self.is_unsubscribed()
            && !self.bridge.shutting_down.load(Ordering::SeqCst)
        {
            let r =
                reason.unwrap_or_else(|| self.bridge.state.lock().unwrap().down_reason(&link.host));
            let _ = self
                .w
                .write_frame(&encode_link_reconnecting(self.shared.handle, link, r));
        }
        self.state = ActorState::Reconnecting;
    }

    fn record_pending_close(&mut self, stream_id: Option<String>, input_sid: Option<String>) {
        self.shared.record_pending_close(stream_id, input_sid);
    }

    /// Moves pending offline/flap closes onto the background closer so they
    /// never block `open_screen` / `link live` on the reopen path. Any target
    /// the closer refuses (full/stopped) is retained in `pending_closes`.
    fn enqueue_pending_closes(&mut self, bus: &BusHandle, sync_inputs_if_lease: bool) {
        let items = {
            let mut list = self.shared.pending_closes.lock().unwrap();
            if list.is_empty() {
                self.shared
                    .has_pending_closes
                    .store(false, Ordering::Release);
                return;
            }
            std::mem::take(&mut *list)
        };
        let host = self.shared.target.link.host.clone();
        let sync_inputs =
            sync_inputs_if_lease && self.shared.role.lock().unwrap().saved_lease.is_some();
        let mut kept = Vec::new();
        for target in items {
            if sync_inputs && let CloseTarget::Input(sid) = target {
                // Ensure our previous input session releases its active lease
                // into termd's `last_lease` before we try to recall it.
                close_remote_sync(&self.bridge, &bus.client, &host, CloseTarget::Input(sid));
                continue;
            }
            if !self
                .bridge
                .enqueue_close(bus.client.clone(), host.clone(), target.clone())
            {
                kept.push(target);
            }
        }
        let mut list = self.shared.pending_closes.lock().unwrap();
        if !kept.is_empty() {
            list.extend(kept);
        }
        self.shared
            .has_pending_closes
            .store(!list.is_empty(), Ordering::Release);
    }

    fn run(&mut self, subscribe_req: u64) {
        // Register with the bridge BEFORE checking host state so no Alive
        // transition is missed.
        let (bus, up) = self.bridge.register_handle(&self.shared);

        if !self.initial_subscribe(subscribe_req, bus, up) {
            // Refused before allocating handle to the client.
            self.bridge
                .unregister_handle(&self.shared.target.link.host, self.shared.handle);
            let slot = self
                .conn_handles
                .lock()
                .unwrap()
                .remove(&self.shared.handle);
            if let Some(mut slot) = slot
                && let Some(t) = slot.thread.take()
            {
                self.refused_threads.lock().unwrap().push(t);
            }
            return;
        }

        loop {
            if self.is_unsubscribed() {
                break;
            }
            match std::mem::replace(&mut self.state, ActorState::Terminal) {
                ActorState::Live {
                    bus,
                    stream_id,
                    remote_handle,
                    input,
                } => {
                    self.run_live(bus, stream_id, remote_handle, input);
                }
                ActorState::ReopenNow {
                    deferred_reconnecting,
                } => {
                    self.try_reopen(true, deferred_reconnecting);
                }
                ActorState::Reconnecting => {
                    // Wait for `Alive up:true` / `probe` (`need_reopen`) or unsubscribe.
                    let should_reopen = {
                        let mut ctrl = self.shared.ctrl.lock().unwrap();
                        while !ctrl.unsubscribed && (ctrl.host_down || !ctrl.need_reopen) {
                            ctrl = self.shared.ctrl_cv.wait(ctrl).unwrap();
                        }
                        if ctrl.unsubscribed {
                            false
                        } else {
                            ctrl.need_reopen = false;
                            ctrl.down_reason = None;
                            true
                        }
                    };
                    if !should_reopen {
                        break;
                    }
                    // External event (`Alive up:true` or `probe`) resets the
                    // single local-retry allowance and any pending refused strikes.
                    self.local_retry_attempted = false;
                    self.refused_strikes.clear();
                    self.try_reopen(false, false);
                }
                ActorState::Terminal | ActorState::Init => {
                    // Ended or Lost: handle stays allocated, sending nothing,
                    // until the client sends `unsubscribe` or disconnects.
                    let mut ctrl = self.shared.ctrl.lock().unwrap();
                    while !ctrl.unsubscribed {
                        ctrl = self.shared.ctrl_cv.wait(ctrl).unwrap();
                    }
                    break;
                }
            }
        }

        // Clean exit on unsubscribe or disconnect: ensure any remaining Live
        // resources (if unsubscribed between state transitions) are closed.
        if let ActorState::Live {
            bus,
            stream_id,
            input,
            ..
        } = std::mem::replace(&mut self.state, ActorState::Terminal)
        {
            self.shared.invalidate_live();
            let host_up = self.bridge.is_host_up(&self.shared.target.link.host);
            finish_live_resources(
                &self.bridge,
                &bus,
                &self.shared.target.link.host,
                Some(&stream_id),
                input,
                host_up,
                true,
            );
        } else {
            self.shared.invalidate_live();
        }
        let pending_exit = {
            let mut list = self.shared.pending_closes.lock().unwrap();
            self.shared
                .has_pending_closes
                .store(false, Ordering::Release);
            std::mem::take(&mut *list)
        };
        if !pending_exit.is_empty()
            && let Some(bus) = self.bridge.bus_handle()
            && self.bridge.is_host_up(&self.shared.target.link.host)
        {
            let host = self.shared.target.link.host.clone();
            for target in pending_exit {
                close_remote_sync(&self.bridge, &bus.client, &host, target);
            }
        }
        self.shared.set_active_cancel(None);
    }

    fn is_unsubscribed(&self) -> bool {
        self.shared.ctrl.lock().unwrap().unsubscribed
    }

    /// Checks whether `host` is actually absent from the bus (`!alive_hosts` or
    /// `alive_now` empty). Distinguishes a host-down race from a live host that
    /// simply failed/timed out one RPC.
    fn host_is_offline(&self, bus: &BusHandle, host: &str) -> bool {
        !self.bridge.is_host_up(host)
            || bus
                .conn
                .alive_now_ctx(
                    &self.bridge.shutdown_ctx,
                    &subject_alive(host),
                    LOCAL_OP_BOUND,
                )
                .is_ok_and(|held| held.is_empty())
    }

    /// Performs the initial subscribe: either replies `ok:false` (returning
    /// `false`) or replies `ok:true` + first `EVENT link` and sets `self.state`.
    ///
    /// Runs on this handle's dedicated actor thread (spawned by
    /// `handle_subscribe`), so an inline `NoResponders` confirmation retry
    /// before `REPLY` never blocks the connection's request loop or other
    /// handles.
    fn initial_subscribe(&mut self, req_id: u64, bus: Option<BusHandle>, up: bool) -> bool {
        let mut initial_role = self.shared.want_role;
        let Some(mut bus) = bus else {
            return self.accept_offline(req_id, "bus_down", false, initial_role);
        };
        if !up {
            return self.accept_offline(req_id, "host_offline", false, initial_role);
        }

        let link = self.shared.target.link.clone();
        let mut screen_strike: Option<RefusedStrike> = None;
        let mut screen_inline_reopens: u8 = 0;

        let (opened, viewer_id) = loop {
            let (open_ctx, open_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
            self.shared.set_active_cancel(Some(open_cancel));
            let viewer_id = match self.shared.conn_viewer.viewer_id_for(&bus, &link.host) {
                Ok(id) => id,
                Err(e) => {
                    self.shared.set_active_cancel(None);
                    if self.is_unsubscribed() {
                        return false;
                    }
                    if agent_bus::is_no_bus(&e) || self.bridge.is_local_bus_down() {
                        self.bridge.mark_local_bus_down(bus.session_id);
                        return self.accept_offline(req_id, "bus_down", false, initial_role);
                    }
                    let _ = self.w.reply_err(
                        req_id,
                        "unavailable",
                        &sanitize_one_line(&format!("{e:#}")),
                    );
                    return false;
                }
            };
            let op_guard = self.bridge.begin_screen_op(&link.host);
            let res = self.shared.target.open_screen(
                &bus,
                &open_ctx,
                self.initial_history_rows,
                &viewer_id,
            );
            if res.is_ok() {
                // Defer flushing pending host closes until this handle goes live
                // below so one subscribe triggers at most one close attempt.
                op_guard.finish_done_no_flush();
            } else {
                op_guard.finish_result(&res);
            }
            self.shared.set_active_cancel(None);

            if self.is_unsubscribed() {
                if let Ok(o) = res {
                    finish_live_resources(
                        &self.bridge,
                        &bus,
                        &link.host,
                        Some(&o.stream),
                        None,
                        true,
                        true,
                    );
                }
                return false;
            }

            match res {
                Ok(o) => break (o, viewer_id),
                Err(e) => {
                    // If `signal_down` canceled open_ctx mid-call (even if host
                    // flapped right back up!), accept as offline and let
                    // `ActorState::Reconnecting` immediately reopen if `need_reopen` is set.
                    let down_reason = self.shared.take_down_reason();
                    if let Some(reason) = down_reason {
                        return self.accept_offline(req_id, reason, false, initial_role);
                    }
                    if open_ctx.is_done()
                        || agent_bus::is_canceled(&e)
                        || self.shared.ctrl.lock().unwrap().host_down
                    {
                        return self.accept_offline(req_id, "host_offline", false, initial_role);
                    }
                    let raw = format!("{e:#}");
                    let msg = sanitize_one_line(&raw);
                    if agent_bus::is_no_bus(&e) || self.bridge.is_local_bus_down() {
                        let torn_down = self.bridge.mark_local_bus_down(bus.session_id);
                        let newer_up = !torn_down
                            && self.bridge.bus_handle().is_some()
                            && self.bridge.is_host_up(&link.host);
                        return self.accept_offline(req_id, "bus_down", newer_up, initial_role);
                    }
                    if is_viewer_token_gone_error(&e) {
                        // Rotate this connection's viewer token for `host` and retry ONCE
                        // while host is up (never spin on a cached stale token).
                        self.shared.conn_viewer.drop_host(&link.host);
                        if self.host_is_offline(&bus, &link.host) {
                            return self.accept_offline(
                                req_id,
                                "host_offline",
                                false,
                                initial_role,
                            );
                        }
                        return self.accept_offline(req_id, "termd_restart", true, initial_role);
                    }
                    if is_explicit_refused_error(&e) {
                        let _ = self.w.reply_err(req_id, "refused", &msg);
                        return false;
                    }
                    if is_screen_cap_error(&e) {
                        let _ = self.w.reply_err(
                            req_id,
                            "too_many",
                            &format!(
                                "{} already serves {MAX_SCREEN_STREAMS} screen streams",
                                link.host
                            ),
                        );
                        return false;
                    }
                    if agent_bus::is_no_responders(&e) {
                        if self.host_is_offline(&bus, &link.host) {
                            let reason = self.shared.take_down_reason().unwrap_or_else(|| {
                                self.bridge.state.lock().unwrap().down_reason(&link.host)
                            });
                            return self.accept_offline(req_id, reason, false, initial_role);
                        }
                        if let Some(reason) = self.take_ctrl_down_reason(&link.host) {
                            return self.accept_offline(req_id, reason, false, initial_role);
                        }
                        let cur = RefusedStrike {
                            alive_seq: self.bridge.alive_seq(&link.host),
                            session_id: bus.session_id,
                        };
                        if screen_strike == Some(cur) {
                            // Confirmed second `NoResponders` at unchanged
                            // `alive_seq`/`session_id` while host stays alive:
                            // answer `REPLY refused` directly, matching main's
                            // wire contract.
                            let _ = self.w.reply_err(req_id, "refused", &msg);
                            return false;
                        }
                        if screen_inline_reopens >= MAX_EVENT_FREE_REFUSED_REOPENS {
                            // Flapping bound reached without a matching second
                            // strike (seq/session moved without host_down):
                            // report `unavailable` rather than misclassifying
                            // as `refused` or parking in `Reconnecting`.
                            let _ = self.w.reply_err(req_id, "unavailable", &msg);
                            return false;
                        }
                        // First `NoResponders` while alive (or `alive_seq`
                        // moved without a down event): confirm once inline
                        // before sending `REPLY` so the reply carries the true
                        // outcome (`REPLY refused` vs `ok` + `reconnecting` vs
                        // `ok` + `live`).
                        screen_strike = Some(cur);
                        screen_inline_reopens += 1;
                        #[cfg(test)]
                        fire_reopen_after_no_responders_hook();
                        let post_hook = {
                            let mut ctrl = self.shared.ctrl.lock().unwrap();
                            if ctrl.unsubscribed {
                                Some(None)
                            } else if ctrl.host_down || ctrl.down_reason.is_some() {
                                Some(Some(ctrl.down_reason.take()))
                            } else {
                                None
                            }
                        };
                        match post_hook {
                            Some(None) => return false,
                            Some(Some(down_reason)) => {
                                let reason = down_reason.unwrap_or_else(|| {
                                    self.bridge.state.lock().unwrap().down_reason(&link.host)
                                });
                                return self.accept_offline(req_id, reason, false, initial_role);
                            }
                            None => {}
                        }
                        match self.bridge.bus_handle() {
                            Some(b) => bus = b,
                            None => {
                                return self.accept_offline(
                                    req_id,
                                    "bus_down",
                                    false,
                                    initial_role,
                                );
                            }
                        }
                        continue;
                    }
                    if agent_bus::is_unanswered(&e) {
                        if self.host_is_offline(&bus, &link.host) {
                            let reason = self.bridge.state.lock().unwrap().down_reason(&link.host);
                            return self.accept_offline(req_id, reason, false, initial_role);
                        }
                        // Host is still up: reopen at once, once.
                        return self.accept_offline(req_id, "termd_restart", true, initial_role);
                    }
                    if is_not_found_error(&e) {
                        let _ = self.w.reply_err(req_id, "no_terminal", &msg);
                        return false;
                    }
                    if is_brain_failed_error(&e) {
                        let write_res = {
                            let _wg = self.shared.role_write.lock().unwrap();
                            {
                                let _live_guard = self.shared.live.lock().unwrap();
                                self.shared.role.lock().unwrap().client_watch =
                                    initial_role == "watch";
                            }
                            let mut frames = frame::encode_json(
                                ty::REPLY,
                                0,
                                &json!({
                                    "req": req_id,
                                    "ok": true,
                                    "handle": self.shared.handle,
                                    "role": initial_role,
                                }),
                            );
                            frames.extend_from_slice(&encode_link_lost(
                                self.shared.handle,
                                &link,
                                "brain_failed",
                                Some(&msg),
                            ));
                            self.w.write_frame(&frames)
                        };
                        if write_res.is_err() {
                            return false;
                        }
                        self.state = ActorState::Terminal;
                        return true;
                    }
                    if is_termd_restart_error(&e) {
                        return self.accept_offline(req_id, "termd_restart", true, initial_role);
                    }
                    let _ = self.w.reply_err(req_id, "unavailable", &msg);
                    return false;
                }
            }
        };

        if let Err(e) = check_geometry(opened.handle, opened.cols, opened.rows) {
            self.bridge.enqueue_close(
                bus.client,
                link.host.clone(),
                CloseTarget::Screen(opened.stream),
            );
            let _ = self.w.reply_err(
                req_id,
                "unavailable",
                &format!("invalid remote terminal geometry: {e}"),
            );
            return false;
        }

        // Open input session when role == "attach". On a first `NoResponders`
        // while alive is still held, confirm once inline before sending `REPLY`
        // so `--remote-ops` lacking `input` replies with the true
        // `role: "watch"` while a teardown window accepts offline keeping
        // `role: "attach"`.
        let live_epoch = self.shared.alloc_live_epoch();
        let mut input: Option<Arc<MuxInput>> = None;
        let mut input_opened_meta: Option<(u64, u64, u64)> = None;
        if self.shared.want_role == "attach" {
            let mut input_strike: Option<RefusedStrike> = None;
            let mut input_inline_reopens: u8 = 0;
            loop {
                let viewport = self.shared.role.lock().unwrap().viewport;
                let (in_ctx, in_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
                self.shared.set_active_cancel(Some(in_cancel));
                let in_res = self.shared.target.open_input(
                    &bus,
                    &in_ctx,
                    &self.bridge.from,
                    &viewer_id,
                    viewport,
                );
                self.shared.set_active_cancel(None);

                if self.is_unsubscribed() {
                    finish_live_resources(
                        &self.bridge,
                        &bus,
                        &link.host,
                        Some(&opened.stream),
                        None,
                        true,
                        true,
                    );
                    if let Ok(inp) = in_res {
                        close_remote_sync(
                            &self.bridge,
                            &bus.client,
                            &link.host,
                            CloseTarget::Input(inp.session),
                        );
                    }
                    return false;
                }

                match in_res {
                    Ok(inp) => {
                        let meta = (inp.generation, inp.conn, inp.owner_seq);
                        match MuxInput::start(
                            self.shared.handle,
                            live_epoch,
                            Arc::clone(&self.bridge),
                            Arc::downgrade(&self.shared),
                            self.shared.target.clone(),
                            Arc::clone(&self.shared.conn_viewer),
                            self.bridge.from.clone(),
                            bus.clone(),
                            inp.session.clone(),
                            inp.watched,
                            inp.lease_recall,
                            false,
                            Arc::clone(&self.shared.role_write),
                            Arc::clone(&self.shared.role),
                            Arc::clone(&self.w),
                        ) {
                            Ok(m) => {
                                input = Some(m);
                                input_opened_meta = Some(meta);
                                break;
                            }
                            Err(e) => {
                                self.bridge.enqueue_close(
                                    bus.client.clone(),
                                    link.host.clone(),
                                    CloseTarget::Input(inp.session),
                                );
                                self.bridge.enqueue_close(
                                    bus.client,
                                    link.host,
                                    CloseTarget::Screen(opened.stream),
                                );
                                let _ = self.w.reply_err(
                                    req_id,
                                    "unavailable",
                                    &sanitize_one_line(&format!("{e:#}")),
                                );
                                return false;
                            }
                        }
                    }
                    Err(e) => {
                        let raw = format!("{e:#}");
                        let down_reason = self.shared.take_down_reason();
                        if down_reason.is_some()
                            || in_ctx.is_done()
                            || agent_bus::is_canceled(&e)
                            || self.shared.ctrl.lock().unwrap().host_down
                        {
                            self.record_pending_close(Some(opened.stream), None);
                            return self.accept_offline(
                                req_id,
                                down_reason.unwrap_or("host_offline"),
                                false,
                                initial_role,
                            );
                        }
                        if is_viewer_token_gone_error(&e) {
                            self.record_pending_close(Some(opened.stream), None);
                            self.shared.conn_viewer.drop_host(&link.host);
                            if self.host_is_offline(&bus, &link.host) {
                                return self.accept_offline(
                                    req_id,
                                    "host_offline",
                                    false,
                                    initial_role,
                                );
                            }
                            return self.accept_offline(
                                req_id,
                                "termd_restart",
                                true,
                                initial_role,
                            );
                        }
                        if agent_bus::is_no_bus(&e) || self.bridge.is_local_bus_down() {
                            self.record_pending_close(Some(opened.stream), None);
                            let torn_down = self.bridge.mark_local_bus_down(bus.session_id);
                            let newer_up = !torn_down
                                && self.bridge.bus_handle().is_some()
                                && self.bridge.is_host_up(&link.host);
                            return self.accept_offline(req_id, "bus_down", newer_up, initial_role);
                        }
                        if is_input_cap_error(&e) {
                            finish_live_resources(
                                &self.bridge,
                                &bus,
                                &link.host,
                                Some(&opened.stream),
                                None,
                                true,
                                true,
                            );
                            let _ = self.w.reply_err(
                                req_id,
                                "too_many",
                                &format!(
                                    "{} already serves {MAX_INPUT_SESSIONS} input sessions",
                                    link.host
                                ),
                            );
                            return false;
                        }
                        if is_not_found_error(&e) {
                            self.bridge.enqueue_close(
                                bus.client,
                                link.host,
                                CloseTarget::Screen(opened.stream),
                            );
                            let _ =
                                self.w
                                    .reply_err(req_id, "no_terminal", &sanitize_one_line(&raw));
                            return false;
                        }
                        if is_explicit_refused_error(&e) {
                            // Structured refusal for `input` on this host: downgrade to watch.
                            initial_role = "watch";
                            break;
                        } else if agent_bus::is_no_responders(&e) {
                            if self.host_is_offline(&bus, &link.host) {
                                self.record_pending_close(Some(opened.stream), None);
                                let reason = self.shared.take_down_reason().unwrap_or_else(|| {
                                    self.bridge.state.lock().unwrap().down_reason(&link.host)
                                });
                                return self.accept_offline(req_id, reason, false, initial_role);
                            }
                            if let Some(reason) = self.take_ctrl_down_reason(&link.host) {
                                self.record_pending_close(Some(opened.stream), None);
                                return self.accept_offline(req_id, reason, false, initial_role);
                            }
                            let cur = RefusedStrike {
                                alive_seq: self.bridge.alive_seq(&link.host),
                                session_id: bus.session_id,
                            };
                            if input_strike == Some(cur) {
                                // Confirmed second `NoResponders` on `input_open`
                                // at unchanged `alive_seq`/`session_id` while
                                // host stays alive: host serves `screen` without
                                // `input`, so reply with the true `role: "watch"`.
                                initial_role = "watch";
                                break;
                            }
                            if input_inline_reopens >= MAX_EVENT_FREE_REFUSED_REOPENS {
                                // Flapping bound reached without a matching
                                // second strike (seq/session moved without
                                // host_down): never downgrade to `watch` or
                                // park in `Reconnecting`; close the opened
                                // stream and reply `unavailable`.
                                finish_live_resources(
                                    &self.bridge,
                                    &bus,
                                    &link.host,
                                    Some(&opened.stream),
                                    None,
                                    true,
                                    true,
                                );
                                let _ = self.w.reply_err(
                                    req_id,
                                    "unavailable",
                                    &sanitize_one_line(&raw),
                                );
                                return false;
                            }
                            // First `NoResponders` on `input_open` while alive
                            // is still held (or `alive_seq` moved without a
                            // down event): confirm once inline before sending
                            // `REPLY`, keeping `opened.stream` open.
                            input_strike = Some(cur);
                            input_inline_reopens += 1;
                            #[cfg(test)]
                            fire_reopen_after_no_responders_hook();
                            let post_hook = {
                                let mut ctrl = self.shared.ctrl.lock().unwrap();
                                if ctrl.unsubscribed {
                                    Some(None)
                                } else if ctrl.host_down || ctrl.down_reason.is_some() {
                                    Some(Some(ctrl.down_reason.take()))
                                } else {
                                    None
                                }
                            };
                            match post_hook {
                                Some(None) => {
                                    finish_live_resources(
                                        &self.bridge,
                                        &bus,
                                        &link.host,
                                        Some(&opened.stream),
                                        None,
                                        true,
                                        true,
                                    );
                                    return false;
                                }
                                Some(Some(down_reason)) => {
                                    let reason = down_reason.unwrap_or_else(|| {
                                        self.bridge.state.lock().unwrap().down_reason(&link.host)
                                    });
                                    self.record_pending_close(Some(opened.stream), None);
                                    return self.accept_offline(
                                        req_id,
                                        reason,
                                        false,
                                        initial_role,
                                    );
                                }
                                None => {}
                            }
                            match self.bridge.bus_handle() {
                                Some(b) if b.session_id == bus.session_id => {}
                                Some(_) => {
                                    self.record_pending_close(Some(opened.stream), None);
                                    let newer_up = self.bridge.is_host_up(&link.host);
                                    return self.accept_offline(
                                        req_id,
                                        "bus_down",
                                        newer_up,
                                        initial_role,
                                    );
                                }
                                None => {
                                    self.record_pending_close(Some(opened.stream), None);
                                    return self.accept_offline(
                                        req_id,
                                        "bus_down",
                                        false,
                                        initial_role,
                                    );
                                }
                            }
                            continue;
                        } else if agent_bus::is_unanswered(&e) {
                            self.bridge.enqueue_close(
                                bus.client.clone(),
                                link.host.clone(),
                                CloseTarget::Screen(opened.stream),
                            );
                            if self.host_is_offline(&bus, &link.host) {
                                let reason =
                                    self.bridge.state.lock().unwrap().down_reason(&link.host);
                                return self.accept_offline(req_id, reason, false, initial_role);
                            }
                            return self.accept_offline(
                                req_id,
                                "termd_restart",
                                true,
                                initial_role,
                            );
                        } else if is_termd_restart_error(&e) {
                            self.bridge.enqueue_close(
                                bus.client,
                                link.host,
                                CloseTarget::Screen(opened.stream),
                            );
                            return self.accept_offline(
                                req_id,
                                "termd_restart",
                                true,
                                initial_role,
                            );
                        } else {
                            finish_live_resources(
                                &self.bridge,
                                &bus,
                                &link.host,
                                Some(&opened.stream),
                                None,
                                true,
                                true,
                            );
                            let _ =
                                self.w
                                    .reply_err(req_id, "unavailable", &sanitize_one_line(&raw));
                            return false;
                        }
                    }
                }
            }
        }

        if !opened.instance.is_empty() {
            self.prev_instance = Some(opened.instance.clone());
        }
        self.prev_remote_handle = Some(opened.handle);
        self.live_generation = opened.generation;
        self.live_instance = opened.instance.clone();
        self.ever_live = true;
        self.last_exit = None;

        // Clear any stale `need_reopen` from before going live, unless the host
        // already dropped while opening.
        {
            let mut ctrl = self.shared.ctrl.lock().unwrap();
            if ctrl.unsubscribed {
                drop(ctrl);
                finish_live_resources(
                    &self.bridge,
                    &bus,
                    &link.host,
                    Some(&opened.stream),
                    input,
                    true,
                    true,
                );
                return false;
            }
            if ctrl.host_down || ctrl.down_reason.is_some() {
                let reason = ctrl.down_reason.take().unwrap_or("host_offline");
                drop(ctrl);
                let input_sid = input.map(|m| m.join_and_take_session()).unwrap_or_default();
                self.record_pending_close(
                    Some(opened.stream),
                    (!input_sid.is_empty()).then_some(input_sid),
                );
                return self.accept_offline(req_id, reason, false, initial_role);
            }
            ctrl.down_reason = None;
            ctrl.need_reopen = false;
        }

        let effective_role = if input.is_some() {
            ClientRole::Attach
        } else {
            ClientRole::Watch
        };
        debug_assert_eq!(effective_role.as_str(), initial_role);

        // Strict wire order: 1) REPLY, 2) EVENT link {state:"live"}, 3) REPAINT (from run_live).
        let mut reply = serde_json::Map::new();
        reply.insert("req".into(), json!(req_id));
        reply.insert("ok".into(), json!(true));
        reply.insert("handle".into(), json!(self.shared.handle));
        reply.insert("role".into(), json!(effective_role.as_str()));
        reply.insert("seq".into(), json!(opened.seq));
        reply.insert("cols".into(), json!(opened.cols));
        reply.insert("rows".into(), json!(opened.rows));
        if !opened.instance.is_empty() {
            reply.insert("instance".into(), json!(opened.instance));
        }
        if opened.generation > 0 {
            reply.insert("generation".into(), json!(opened.generation));
        }
        let mut init_frames = frame::encode_json(ty::REPLY, 0, &Value::Object(reply));
        init_frames.extend_from_slice(&encode_link_live(
            self.shared.handle,
            &link,
            &opened.instance,
            opened.generation,
        ));

        // Serialize initial live publish + `REPLY subscribe` + `EVENT link live`
        // under `role_write` (dropping `live` and `role` before socket I/O).
        let (live_ctx, live_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        let write_res = {
            let _wg = self.shared.role_write.lock().unwrap();
            {
                let mut live_guard = self.shared.live.lock().unwrap();
                let mut r = self.shared.role.lock().unwrap();
                r.client_watch = effective_role == ClientRole::Watch;
                if let Some((in_gen, in_conn, in_seq)) = input_opened_meta {
                    let eff_gen = if in_gen > 0 {
                        in_gen
                    } else {
                        opened.generation
                    };
                    r.tracker.on_input_opened(eff_gen, in_conn, in_seq);
                } else {
                    r.tracker.clear_for_watch(opened.generation);
                }
                *live_guard = Some(LiveHandle {
                    epoch: live_epoch,
                    stream_id: opened.stream.clone(),
                    live_ctx,
                    live_cancel,
                    input: input.clone(),
                    bus: bus.clone(),
                });
            }
            self.w.write_frame(&init_frames)
        };
        if write_res.is_err() {
            self.shared.invalidate_live();
            self.shared.role.lock().unwrap().tracker.clear_live_conn();
            finish_live_resources(
                &self.bridge,
                &bus,
                &link.host,
                Some(&opened.stream),
                input,
                true,
                true,
            );
            return false;
        }

        self.enqueue_pending_closes(&bus, false);
        self.bridge
            .flush_one_host_pending_close(&link.host, &bus.client);
        self.state = ActorState::Live {
            bus,
            stream_id: opened.stream,
            remote_handle: opened.handle,
            input,
        };
        true
    }

    fn accept_offline(
        &mut self,
        req_id: u64,
        reason: &'static str,
        reopen_now: bool,
        reply_role: &'static str,
    ) -> bool {
        let mut init_frames = frame::encode_json(
            ty::REPLY,
            0,
            &json!({
                "req": req_id,
                "ok": true,
                "handle": self.shared.handle,
                "role": reply_role,
            }),
        );
        init_frames.extend_from_slice(&encode_link_reconnecting(
            self.shared.handle,
            &self.shared.target.link,
            reason,
        ));
        let write_res = {
            let _wg = self.shared.role_write.lock().unwrap();
            {
                let _live_guard = self.shared.live.lock().unwrap();
                self.shared.role.lock().unwrap().client_watch = reply_role == "watch";
            }
            self.w.write_frame(&init_frames)
        };
        if write_res.is_err() {
            return false;
        }
        if reopen_now {
            self.local_retry_attempted = true;
            self.state = ActorState::ReopenNow {
                deferred_reconnecting: false,
            };
        } else {
            self.state = ActorState::Reconnecting;
        }
        true
    }

    fn run_live(
        &mut self,
        bus: BusHandle,
        stream_id: String,
        remote_handle: u32,
        mut input: Option<Arc<MuxInput>>,
    ) {
        let link = self.shared.target.link.clone();
        let (pull_ctx, pull_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        self.shared.set_active_cancel(Some(pull_cancel));
        let mut busy_retry_attempted = false;
        // Hold one `ScreenOpGuard` across healthy pull-and-forward iterations
        // so `in_flight` does not flicker `1 -> 0 -> 1` while forwarding frames
        // between consecutive `screen_next` calls (which would falsely tell a
        // concurrent `repaint` hitting `busy` that nothing is in flight). It is
        // released immediately whenever the pull gets `busy`, errors, or exits.
        let mut pull_guard: Option<ScreenOpGuard> = None;

        loop {
            if self.is_unsubscribed() || self.bridge.shutting_down.load(Ordering::SeqCst) {
                drop(pull_guard);
                self.shared.set_active_cancel(None);
                self.shared.invalidate_live();
                self.shared.role.lock().unwrap().tracker.clear_live_conn();
                let up = self.bridge.is_host_up(&link.host);
                finish_live_resources(
                    &self.bridge,
                    &bus,
                    &link.host,
                    Some(&stream_id),
                    input.take(),
                    up,
                    true,
                );
                self.state = ActorState::Terminal;
                return;
            }
            if let Some(reason) = self.shared.take_down_reason() {
                drop(pull_guard);
                self.shared.set_active_cancel(None);
                self.shared.invalidate_live();
                self.shared.role.lock().unwrap().tracker.clear_live_conn();
                let input_sid = input
                    .take()
                    .map(|m| m.join_and_take_session())
                    .unwrap_or_default();
                self.record_pending_close(
                    Some(stream_id),
                    (!input_sid.is_empty()).then_some(input_sid),
                );
                let _ = self.w.write_frame(&encode_link_reconnecting(
                    self.shared.handle,
                    &link,
                    reason,
                ));
                self.state = ActorState::Reconnecting;
                return;
            }

            let guard = pull_guard.get_or_insert_with(|| self.bridge.begin_screen_op(&link.host));
            let got = bus.client.screen_next(&pull_ctx, &link.host, &stream_id, 0);
            let pull_busy_msg = got
                .as_ref()
                .err()
                .and_then(|e| is_structured_busy(e).then(|| format_busy_failed_msg(e)));
            let busy_ticket = if pull_busy_msg.is_some() {
                pull_guard.take().unwrap().finish_busy_and_try_park()
            } else if got.is_ok() {
                guard.notify_completed();
                None
            } else {
                pull_guard.take().unwrap().finish_result(&got);
                None
            };

            if self.is_unsubscribed() || self.bridge.shutting_down.load(Ordering::SeqCst) {
                drop(busy_ticket);
                drop(pull_guard);
                self.shared.set_active_cancel(None);
                self.shared.invalidate_live();
                self.shared.role.lock().unwrap().tracker.clear_live_conn();
                let up = self.bridge.is_host_up(&link.host);
                finish_live_resources(
                    &self.bridge,
                    &bus,
                    &link.host,
                    Some(&stream_id),
                    input.take(),
                    up,
                    true,
                );
                self.state = ActorState::Terminal;
                return;
            }
            if let Some(reason) = self.shared.take_down_reason() {
                drop(busy_ticket);
                drop(pull_guard);
                self.shared.set_active_cancel(None);
                self.shared.invalidate_live();
                self.shared.role.lock().unwrap().tracker.clear_live_conn();
                let input_sid = input
                    .take()
                    .map(|m| m.join_and_take_session())
                    .unwrap_or_default();
                self.record_pending_close(
                    Some(stream_id),
                    (!input_sid.is_empty()).then_some(input_sid),
                );
                let _ = self.w.write_frame(&encode_link_reconnecting(
                    self.shared.handle,
                    &link,
                    reason,
                ));
                self.state = ActorState::Reconnecting;
                return;
            }

            if let Some(busy_msg) = pull_busy_msg {
                // Serving host hit its `OP_SCREEN` in-flight cap (`busy`).
                // Park ONLY while this mux still has another `OP_SCREEN` op in
                // flight to `link.host` (checked atomically above). If nothing
                // of ours is in flight (other clients saturated the host), take
                // ONE immediate re-pull on the live stream; if that also hits
                // `busy` with nothing of ours in flight, fail visibly via
                // `EVENT link lost {reason:"failed"}` instead of freezing.
                let outcome = match busy_ticket {
                    Some(ticket) => self
                        .bridge
                        .wait_for_screen_ticket(&link.host, ticket, &pull_ctx),
                    None => WaitOutcome::HostIdle,
                };
                match outcome {
                    WaitOutcome::Canceled | WaitOutcome::Completed => continue,
                    WaitOutcome::HostIdle => {
                        if self.is_unsubscribed()
                            || self.bridge.shutting_down.load(Ordering::SeqCst)
                        {
                            continue;
                        }
                        if self.shared.ctrl.lock().unwrap().down_reason.is_some() {
                            continue;
                        }
                        if !busy_retry_attempted {
                            busy_retry_attempted = true;
                            continue;
                        }
                        self.shared.set_active_cancel(None);
                        self.shared.invalidate_live();
                        self.shared.role.lock().unwrap().tracker.clear_live_conn();
                        // Defer closing the remote stream (and input session)
                        // on the bridge's per-host pending list instead of
                        // sending `screen_close` into a still-saturated host,
                        // so the next handle going live on this host flushes
                        // it and watched streams never leak toward the cap.
                        let input_sid = input
                            .take()
                            .map(|m| m.join_and_take_session())
                            .unwrap_or_default();
                        self.bridge.record_host_pending_close(
                            &link.host,
                            Some(stream_id),
                            (!input_sid.is_empty()).then_some(input_sid),
                        );
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "failed",
                            Some(&busy_msg),
                        ));
                        self.state = ActorState::Terminal;
                        return;
                    }
                }
            }

            let got = match got {
                Ok(g) => {
                    busy_retry_attempted = false;
                    // Any answered `screen_next` pull (empty or not) proves the
                    // host serves `OP_SCREEN`, so clear the per-op strike slots.
                    // Keep `event_free_reopens` (and `local_retry_attempted`)
                    // until real frames are forwarded so an open -> empty pull
                    // -> `NoResponders` (or `termd_restart`) cycle stays bounded.
                    self.refused_strikes.clear_strikes();
                    g
                }
                Err(e) => {
                    drop(pull_guard);
                    self.shared.set_active_cancel(None);
                    self.handle_live_error(&bus, &stream_id, input.take(), e);
                    return;
                }
            };

            // The host's relay rode a termd engine restart in the same
            // namespace instance: announce the new generation (and any ended
            // lease role transition) before the frames, which start with the
            // new subscription's repaint.
            if let Some(mut ev) = generation_changed(
                self.shared.handle,
                &link,
                &self.live_instance,
                &mut self.live_generation,
                got.generation,
            ) {
                let write_res = {
                    let _wg = self.shared.role_write.lock().unwrap();
                    let role_ev = {
                        let mut r = self.shared.role.lock().unwrap();
                        let prev_gen = r.tracker.generation;
                        let em = r.tracker.on_generation_change(self.live_generation);
                        if self.live_generation > prev_gen {
                            r.saved_lease = None;
                        }
                        em.map(|e| {
                            encode_role_event(self.shared.handle, e.role_str(), e.reason.as_deref())
                        })
                    };
                    if let Some(re) = role_ev {
                        ev.extend_from_slice(&re);
                    }
                    self.w.write_frame(&ev)
                };
                if write_res.is_err() {
                    // `MuxWriter` has already shut down the connection socket.
                    self.shared.set_active_cancel(None);
                    self.shared.invalidate_live();
                    self.shared.role.lock().unwrap().tracker.clear_live_conn();
                    let up = self.bridge.is_host_up(&link.host);
                    finish_live_resources(
                        &self.bridge,
                        &bus,
                        &link.host,
                        Some(&stream_id),
                        input.take(),
                        up,
                        true,
                    );
                    self.state = ActorState::Terminal;
                    return;
                }
            }

            if !got.frames.is_empty() {
                match rewrite_mux_frames(
                    &got.frames,
                    remote_handle,
                    self.shared.handle,
                    self.live_generation,
                    &mut self.last_exit,
                ) {
                    Ok(RewrittenMuxFrames {
                        frames: out,
                        saw_closed,
                        owner_obs,
                    }) => {
                        if !out.is_empty() {
                            let write_res = if owner_obs.is_empty() {
                                self.w.write_frame(&out)
                            } else {
                                let _wg = self.shared.role_write.lock().unwrap();
                                let inserts = {
                                    let mut r = self.shared.role.lock().unwrap();
                                    let mut ins = Vec::new();
                                    for (offset, obs) in owner_obs {
                                        if let Some(em) = r.tracker.on_screen_owner(obs) {
                                            if !em.owner {
                                                r.saved_lease = None;
                                            }
                                            ins.push((
                                                offset,
                                                encode_role_event(
                                                    self.shared.handle,
                                                    em.role_str(),
                                                    em.reason.as_deref(),
                                                ),
                                            ));
                                        }
                                    }
                                    ins
                                };
                                let final_out = splice_role_events(out, inserts);
                                self.w.write_frame(&final_out)
                            };
                            if write_res.is_err() {
                                // `MuxWriter` has already shut down the connection socket.
                                self.shared.set_active_cancel(None);
                                self.shared.invalidate_live();
                                self.shared.role.lock().unwrap().tracker.clear_live_conn();
                                let up = self.bridge.is_host_up(&link.host);
                                finish_live_resources(
                                    &self.bridge,
                                    &bus,
                                    &link.host,
                                    Some(&stream_id),
                                    input.take(),
                                    up,
                                    true,
                                );
                                self.state = ActorState::Terminal;
                                return;
                            }
                            // Healthy frames forwarded: clear any prior local-retry state
                            // and drain this handle's own pending closes (fast atomic check).
                            // Do NOT flush bridge-wide `pending_host_closes` per frame:
                            // a saturated host flushes at most one deferred close per
                            // slot-freeing `ScreenOpHub` completion or live handle.
                            self.local_retry_attempted = false;
                            self.refused_strikes.clear();
                            if self.shared.has_pending_closes.load(Ordering::Relaxed) {
                                self.enqueue_pending_closes(&bus, false);
                            }
                        }
                        if saw_closed {
                            if let Some(g) = pull_guard.take() {
                                g.finish_done();
                            }
                            self.shared.set_active_cancel(None);
                            self.shared.invalidate_live();
                            self.shared.role.lock().unwrap().tracker.reset_instance();
                            finish_live_resources(
                                &self.bridge,
                                &bus,
                                &link.host,
                                None,
                                input.take(),
                                true,
                                false,
                            );
                            let _ = self.w.write_frame(&encode_link_ended(
                                self.shared.handle,
                                &link,
                                now_unix_ms(),
                                false,
                                self.last_exit.as_ref(),
                            ));
                            self.state = ActorState::Terminal;
                            return;
                        }
                    }
                    Err(e) => {
                        self.shared.set_active_cancel(None);
                        self.shared.invalidate_live();
                        self.shared.role.lock().unwrap().tracker.clear_live_conn();
                        finish_live_resources(
                            &self.bridge,
                            &bus,
                            &link.host,
                            Some(&stream_id),
                            input.take(),
                            true,
                            false,
                        );
                        let msg = sanitize_one_line(&format!("bad remote frame: {e}"));
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "failed",
                            Some(&msg),
                        ));
                        self.state = ActorState::Terminal;
                        return;
                    }
                }
            }

            if got.closed {
                self.shared.set_active_cancel(None);
                self.shared.invalidate_live();
                self.shared.role.lock().unwrap().tracker.reset_instance();
                finish_live_resources(
                    &self.bridge,
                    &bus,
                    &link.host,
                    None,
                    input.take(),
                    true,
                    false,
                );
                let _ = self.w.write_frame(&encode_link_ended(
                    self.shared.handle,
                    &link,
                    now_unix_ms(),
                    false,
                    self.last_exit.as_ref(),
                ));
                self.state = ActorState::Terminal;
                return;
            }
        }
    }

    fn handle_live_error(
        &mut self,
        bus: &BusHandle,
        stream_id: &str,
        input: Option<Arc<MuxInput>>,
        err: anyhow::Error,
    ) {
        let link = self.shared.target.link.clone();
        let raw = format!("{err:#}");
        let msg = sanitize_one_line(&raw);
        self.shared.invalidate_live();
        self.shared.role.lock().unwrap().tracker.clear_live_conn();

        if agent_bus::is_canceled(&err) {
            let input_sid = input.map(|m| m.join_and_take_session()).unwrap_or_default();
            self.record_pending_close(
                Some(stream_id.to_string()),
                (!input_sid.is_empty()).then_some(input_sid),
            );
            if !self.is_unsubscribed() && !self.bridge.shutting_down.load(Ordering::SeqCst) {
                let reason = self.bridge.state.lock().unwrap().down_reason(&link.host);
                let _ = self.w.write_frame(&encode_link_reconnecting(
                    self.shared.handle,
                    &link,
                    reason,
                ));
                self.state = ActorState::Reconnecting;
            } else {
                self.state = ActorState::Terminal;
            }
            return;
        }
        if agent_bus::is_no_bus(&err) || self.bridge.is_local_bus_down() {
            let input_sid = input.map(|m| m.join_and_take_session()).unwrap_or_default();
            self.record_pending_close(
                Some(stream_id.to_string()),
                (!input_sid.is_empty()).then_some(input_sid),
            );
            let torn_down = self.bridge.mark_local_bus_down(bus.session_id);
            let _ = self.w.write_frame(&encode_link_reconnecting(
                self.shared.handle,
                &link,
                "bus_down",
            ));
            if !torn_down
                && self.bridge.bus_handle().is_some()
                && self.bridge.is_host_up(&link.host)
                && !self.local_retry_attempted
            {
                // Stale error from an earlier bus session while a newer session
                // already has this host up: do NOT touch `ctrl` (avoid parking
                // the handle until a probe) — reopen on the newer session once.
                self.local_retry_attempted = true;
                self.state = ActorState::ReopenNow {
                    deferred_reconnecting: false,
                };
            } else {
                self.state = ActorState::Reconnecting;
            }
            return;
        }
        if is_namespace_reset_error(&err) {
            self.shared.role.lock().unwrap().tracker.reset_instance();
            finish_live_resources(
                &self.bridge,
                bus,
                &link.host,
                Some(stream_id),
                input,
                true,
                false,
            );
            let _ = self.w.write_frame(&encode_link_lost(
                self.shared.handle,
                &link,
                "namespace_reset",
                None,
            ));
            self.state = ActorState::Terminal;
            return;
        }
        if is_brain_failed_error(&err) {
            finish_live_resources(
                &self.bridge,
                bus,
                &link.host,
                Some(stream_id),
                input,
                true,
                false,
            );
            let _ = self.w.write_frame(&encode_link_lost(
                self.shared.handle,
                &link,
                "brain_failed",
                Some(&msg),
            ));
            self.state = ActorState::Terminal;
            return;
        }
        if is_explicit_refused_error(&err) {
            finish_live_resources(
                &self.bridge,
                bus,
                &link.host,
                Some(stream_id),
                input,
                true,
                false,
            );
            let _ = self.w.write_frame(&encode_link_lost(
                self.shared.handle,
                &link,
                "refused",
                Some(&msg),
            ));
            self.state = ActorState::Terminal;
            return;
        }
        if is_terminal_gone_error(&err) {
            self.shared.role.lock().unwrap().tracker.reset_instance();
            finish_live_resources(&self.bridge, bus, &link.host, None, input, true, false);
            let (lookup_ctx, lookup_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
            self.shared.set_active_cancel(Some(lookup_cancel));
            let reset = self
                .prev_instance
                .as_deref()
                .filter(|s| !s.is_empty())
                .is_some_and(|old_inst| {
                    check_instance_changed(
                        &self.bridge,
                        &raw,
                        old_inst,
                        &bus.client,
                        &lookup_ctx,
                        &link,
                    )
                });
            if reset {
                self.shared.set_active_cancel(None);
                if !self.is_unsubscribed() {
                    let _ = self.w.write_frame(&encode_link_lost(
                        self.shared.handle,
                        &link,
                        "namespace_reset",
                        None,
                    ));
                }
                self.state = ActorState::Terminal;
                return;
            }
            let (ended_at_ms, approx) =
                lookup_ended_time(&bus.client, &lookup_ctx, &self.shared.target);
            self.shared.set_active_cancel(None);
            if !self.is_unsubscribed() {
                let _ = self.w.write_frame(&encode_link_ended(
                    self.shared.handle,
                    &link,
                    ended_at_ms,
                    approx,
                    self.last_exit.as_ref(),
                ));
            }
            self.state = ActorState::Terminal;
            return;
        }

        // Check whether the host actually went offline, vs a stream-local error
        // (termd_restart, "no screen stream", relay stream closed, or timed-out
        // `next`) while the host remains up.
        let stream_local = agent_bus::is_unanswered(&err)
            || is_termd_restart_error(&err)
            || is_no_screen_stream_error(&err)
            || is_relay_stream_closed(&err);
        if stream_local || !self.bridge.is_host_up(&link.host) {
            let host_offline = self.host_is_offline(bus, &link.host);
            if host_offline {
                let input_sid = input.map(|m| m.join_and_take_session()).unwrap_or_default();
                self.record_pending_close(
                    Some(stream_id.to_string()),
                    (!input_sid.is_empty()).then_some(input_sid),
                );
                let reason = self.bridge.state.lock().unwrap().down_reason(&link.host);
                let _ = self.w.write_frame(&encode_link_reconnecting(
                    self.shared.handle,
                    &link,
                    reason,
                ));
                self.state = ActorState::Reconnecting;
                return;
            }
            if agent_bus::is_no_responders(&err) {
                // During a Zenoh transport teardown, `screen_next` can receive
                // `NoResponders` before `rmux/<host>/alive` DELETE arrives
                // (e.g. a 2-hop UndeclareQueryable -> UndeclareToken gap). Never
                // first-strike `lost refused` on `NoResponders`: confirm once
                // through `ReopenNow` with `reconnecting` deferred so teardown
                // emits the real `down_reason` and a live host that dropped
                // `screen` emits `lost refused` on the second `NoResponders`.
                //
                // Refused confirmation is tracked separately from
                // `local_retry_attempted` (so a `NoResponders` on the first
                // pull after a non-`NoResponders` reopen still confirms once,
                // while a second `NoResponders` on a deferred reopen's own
                // first pull with no alive/session event in between ends as
                // `lost refused`, and a flap between strikes goes
                // `reconnecting`).
                let input_sid = input.map(|m| m.join_and_take_session()).unwrap_or_default();
                self.record_pending_close(
                    Some(stream_id.to_string()),
                    (!input_sid.is_empty()).then_some(input_sid),
                );
                match self.on_live_no_responders(RefusedOp::Screen, bus, &link.host) {
                    RefusedAction::ConfirmRefused => {
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "refused",
                            Some(&msg),
                        ));
                        self.state = ActorState::Terminal;
                    }
                    RefusedAction::BoundExceeded => {
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "failed",
                            Some(&msg),
                        ));
                        self.state = ActorState::Terminal;
                    }
                    RefusedAction::EnterReconnecting => {
                        let down_reason = self.shared.take_down_reason();
                        self.enter_reconnecting(&link, true, down_reason);
                    }
                    RefusedAction::RetryNow => {
                        self.local_retry_attempted = true;
                        self.state = ActorState::ReopenNow {
                            deferred_reconnecting: true,
                        };
                    }
                }
                return;
            }
            finish_live_resources(
                &self.bridge,
                bus,
                &link.host,
                Some(stream_id),
                input,
                true,
                true,
            );
            // Host is still up: reopen at once, ONCE; a second failure of the
            // same kind transitions cleanly to `lost failed` instead of parking
            // in `reconnecting` forever.
            if !self.local_retry_attempted {
                self.local_retry_attempted = true;
                let _ = self.w.write_frame(&encode_link_reconnecting(
                    self.shared.handle,
                    &link,
                    "termd_restart",
                ));
                self.state = ActorState::ReopenNow {
                    deferred_reconnecting: false,
                };
            } else {
                let _ = self.w.write_frame(&encode_link_lost(
                    self.shared.handle,
                    &link,
                    "failed",
                    Some(&msg),
                ));
                self.state = ActorState::Terminal;
            }
            return;
        }

        finish_live_resources(
            &self.bridge,
            bus,
            &link.host,
            Some(stream_id),
            input,
            true,
            false,
        );
        let _ = self.w.write_frame(&encode_link_lost(
            self.shared.handle,
            &link,
            "failed",
            Some(&msg),
        ));
        self.state = ActorState::Terminal;
    }

    fn try_reopen(&mut self, immediate_retry: bool, deferred_reconnecting: bool) {
        let link = self.shared.target.link.clone();
        #[cfg(test)]
        if deferred_reconnecting || self.refused_strikes.any() {
            fire_reopen_after_no_responders_hook();
        }
        {
            let mut ctrl = self.shared.ctrl.lock().unwrap();
            if ctrl.unsubscribed {
                self.state = ActorState::Terminal;
                return;
            }
            if ctrl.host_down || ctrl.down_reason.is_some() {
                let down_reason = ctrl.down_reason.take();
                drop(ctrl);
                self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                return;
            }
        }
        let Some(bus) = self.bridge.bus_handle() else {
            self.enter_reconnecting(&link, deferred_reconnecting, Some("bus_down"));
            return;
        };
        let history = if self.ever_live {
            0
        } else {
            self.initial_history_rows
        };

        // Move any pending closes from an earlier drop/flap onto the background
        // closer so a slow close never blocks `open_screen` / `link live`.
        self.enqueue_pending_closes(&bus, true);

        let (open_ctx, open_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        self.shared.set_active_cancel(Some(open_cancel));
        let viewer_id = match self.shared.conn_viewer.viewer_id_for(&bus, &link.host) {
            Ok(id) => id,
            Err(e) => {
                self.shared.set_active_cancel(None);
                if self.is_unsubscribed() {
                    self.state = ActorState::Terminal;
                    return;
                }
                if agent_bus::is_no_bus(&e) || self.bridge.is_local_bus_down() {
                    let torn_down = self.bridge.mark_local_bus_down(bus.session_id);
                    if !torn_down
                        && self.bridge.bus_handle().is_some()
                        && self.bridge.is_host_up(&link.host)
                        && !immediate_retry
                        && !self.local_retry_attempted
                    {
                        self.local_retry_attempted = true;
                        self.state = ActorState::ReopenNow {
                            deferred_reconnecting,
                        };
                    } else {
                        self.enter_reconnecting(&link, deferred_reconnecting, Some("bus_down"));
                    }
                    return;
                }
                let msg = sanitize_one_line(&format!("{e:#}"));
                let _ = self.w.write_frame(&encode_link_lost(
                    self.shared.handle,
                    &link,
                    "failed",
                    Some(&msg),
                ));
                self.state = ActorState::Terminal;
                return;
            }
        };
        let op_guard = self.bridge.begin_screen_op(&link.host);
        let res = self
            .shared
            .target
            .open_screen(&bus, &open_ctx, history, &viewer_id);
        if res.is_ok() {
            // Defer flushing pending host closes until this handle goes live
            // below so one reopen triggers at most one close attempt.
            op_guard.finish_done_no_flush();
        } else {
            op_guard.finish_result(&res);
        }
        self.shared.set_active_cancel(None);

        if self.is_unsubscribed() {
            if let Ok(o) = res {
                finish_live_resources(
                    &self.bridge,
                    &bus,
                    &link.host,
                    Some(&o.stream),
                    None,
                    true,
                    true,
                );
            }
            self.state = ActorState::Terminal;
            return;
        }
        // A host flap during reopen (Alive down canceled `open_ctx`, then Alive
        // up may ALREADY have cleared `host_down` and set `need_reopen`) must go
        // back to `Reconnecting` and take the next up — NEVER `lost failed`.
        let down_reason = self.shared.take_down_reason();
        let flapped = open_ctx.is_done()
            || self.shared.ctrl.lock().unwrap().host_down
            || down_reason.is_some();
        if flapped {
            if let Ok(o) = res {
                self.record_pending_close(Some(o.stream), None);
            }
            self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
            return;
        }

        let opened = match res {
            Ok(o) => {
                self.refused_strikes.screen = None;
                o
            }
            Err(e) => {
                if agent_bus::is_canceled(&e) {
                    let down_reason = self.shared.take_down_reason();
                    self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                    return;
                }
                let raw = format!("{e:#}");
                let msg = sanitize_one_line(&raw);
                if agent_bus::is_no_bus(&e) || self.bridge.is_local_bus_down() {
                    let torn_down = self.bridge.mark_local_bus_down(bus.session_id);
                    if !torn_down
                        && self.bridge.bus_handle().is_some()
                        && self.bridge.is_host_up(&link.host)
                        && !immediate_retry
                        && !self.local_retry_attempted
                    {
                        self.local_retry_attempted = true;
                        self.state = ActorState::ReopenNow {
                            deferred_reconnecting,
                        };
                    } else {
                        self.enter_reconnecting(&link, deferred_reconnecting, Some("bus_down"));
                    }
                    return;
                }
                if is_viewer_token_gone_error(&e) {
                    // Rotate this connection's viewer token for `host`, then
                    // retry AT MOST ONCE while the host is up; a second failure
                    // goes `lost failed` (never spin).
                    self.shared.conn_viewer.drop_host(&link.host);
                    if self.host_is_offline(&bus, &link.host) {
                        let down_reason = self.shared.take_down_reason();
                        self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                    } else if !immediate_retry && !self.local_retry_attempted {
                        self.refused_strikes.clear();
                        self.local_retry_attempted = true;
                        self.state = ActorState::ReopenNow {
                            deferred_reconnecting,
                        };
                    } else {
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "failed",
                            Some(&msg),
                        ));
                        self.state = ActorState::Terminal;
                    }
                    return;
                }
                if is_explicit_refused_error(&e) {
                    let _ = self.w.write_frame(&encode_link_lost(
                        self.shared.handle,
                        &link,
                        "refused",
                        Some(&msg),
                    ));
                    self.state = ActorState::Terminal;
                    return;
                }
                if agent_bus::is_no_responders(&e) {
                    if self.host_is_offline(&bus, &link.host) {
                        let down_reason = self.shared.take_down_reason();
                        self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                    } else {
                        match self.on_live_no_responders(RefusedOp::Screen, &bus, &link.host) {
                            RefusedAction::ConfirmRefused => {
                                let _ = self.w.write_frame(&encode_link_lost(
                                    self.shared.handle,
                                    &link,
                                    "refused",
                                    Some(&msg),
                                ));
                                self.state = ActorState::Terminal;
                            }
                            RefusedAction::BoundExceeded => {
                                let _ = self.w.write_frame(&encode_link_lost(
                                    self.shared.handle,
                                    &link,
                                    "failed",
                                    Some(&msg),
                                ));
                                self.state = ActorState::Terminal;
                            }
                            RefusedAction::EnterReconnecting => {
                                let down_reason = self.shared.take_down_reason();
                                self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                            }
                            RefusedAction::RetryNow => {
                                self.local_retry_attempted = true;
                                self.state = ActorState::ReopenNow {
                                    deferred_reconnecting,
                                };
                            }
                        }
                    }
                    return;
                }
                if is_brain_failed_error(&e) {
                    let _ = self.w.write_frame(&encode_link_lost(
                        self.shared.handle,
                        &link,
                        "brain_failed",
                        Some(&msg),
                    ));
                    self.state = ActorState::Terminal;
                    return;
                }
                if is_not_found_error(&e) {
                    let (lookup_ctx, lookup_cancel) =
                        Context::with_cancel(&self.bridge.shutdown_ctx);
                    self.shared.set_active_cancel(Some(lookup_cancel));
                    // Distinguish namespace restarted with a new instance vs
                    // terminal exited within the same namespace instance.
                    let reset = self
                        .prev_instance
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .is_some_and(|old_inst| {
                            check_instance_changed(
                                &self.bridge,
                                &raw,
                                old_inst,
                                &bus.client,
                                &lookup_ctx,
                                &link,
                            )
                        });
                    if reset {
                        self.shared.set_active_cancel(None);
                        if !self.is_unsubscribed() {
                            let _ = self.w.write_frame(&encode_link_lost(
                                self.shared.handle,
                                &link,
                                "namespace_reset",
                                None,
                            ));
                        }
                        self.state = ActorState::Terminal;
                        return;
                    }
                    let (ended_at_ms, approx) =
                        lookup_ended_time(&bus.client, &lookup_ctx, &self.shared.target);
                    self.shared.set_active_cancel(None);
                    if self.is_unsubscribed() {
                        self.state = ActorState::Terminal;
                        return;
                    }
                    let down_reason = self.shared.take_down_reason();
                    if lookup_ctx.is_done()
                        || self.shared.ctrl.lock().unwrap().host_down
                        || down_reason.is_some()
                    {
                        self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                        return;
                    }
                    let _ = self.w.write_frame(&encode_link_ended(
                        self.shared.handle,
                        &link,
                        ended_at_ms,
                        approx,
                        None,
                    ));
                    self.state = ActorState::Terminal;
                    return;
                }
                if agent_bus::is_unanswered(&e) {
                    if self.host_is_offline(&bus, &link.host) {
                        let down_reason = self.shared.take_down_reason();
                        self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                    } else if !immediate_retry && !self.local_retry_attempted {
                        self.refused_strikes.clear();
                        self.local_retry_attempted = true;
                        self.state = ActorState::ReopenNow {
                            deferred_reconnecting,
                        };
                    } else {
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "failed",
                            Some(&msg),
                        ));
                        self.state = ActorState::Terminal;
                    }
                    return;
                }
                if is_termd_restart_error(&e) {
                    if !immediate_retry && !self.local_retry_attempted {
                        self.refused_strikes.clear();
                        self.local_retry_attempted = true;
                        self.state = ActorState::ReopenNow {
                            deferred_reconnecting,
                        };
                    } else {
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "failed",
                            Some(&msg),
                        ));
                        self.state = ActorState::Terminal;
                    }
                    return;
                }
                let _ = self.w.write_frame(&encode_link_lost(
                    self.shared.handle,
                    &link,
                    "failed",
                    Some(&msg),
                ));
                self.state = ActorState::Terminal;
                return;
            }
        };

        // Check whether the remote namespace restarted with a different instance.
        if let Some(old_inst) = &self.prev_instance
            && !old_inst.is_empty()
            && !opened.instance.is_empty()
            && opened.instance != *old_inst
        {
            self.shared.role.lock().unwrap().tracker.reset_instance();
            self.bridge.enqueue_close(
                bus.client,
                link.host.clone(),
                CloseTarget::Screen(opened.stream),
            );
            let _ = self.w.write_frame(&encode_link_lost(
                self.shared.handle,
                &link,
                "namespace_reset",
                None,
            ));
            self.state = ActorState::Terminal;
            return;
        }

        if let Err(e) = check_geometry(opened.handle, opened.cols, opened.rows) {
            self.bridge.enqueue_close(
                bus.client,
                link.host.clone(),
                CloseTarget::Screen(opened.stream),
            );
            let msg = sanitize_one_line(&format!("invalid remote terminal geometry: {e}"));
            let _ = self.w.write_frame(&encode_link_lost(
                self.shared.handle,
                &link,
                "failed",
                Some(&msg),
            ));
            self.state = ActorState::Terminal;
            return;
        }

        // If the terminal id exited and was recreated as a different remote
        // handle in the same namespace instance and generation, reset the
        // per-terminal-instance `(generation, owner_seq)` high-water mark so
        // the new terminal's `owner_seq = 1` is accepted, and never recall a
        // lease belonging to the exited terminal.
        if self
            .prev_remote_handle
            .is_some_and(|prev_h| prev_h != opened.handle)
        {
            let mut r = self.shared.role.lock().unwrap();
            r.tracker.reset_instance();
            r.saved_lease = None;
            r.pending_demote_reason = None;
        }

        let mut live_epoch = self.shared.alloc_live_epoch();
        let mut input: Option<Arc<MuxInput>> = None;
        let mut input_opened_meta: Option<(u64, u64, u64)> = None;
        let reopen_role: Option<(&'static str, Option<&'static str>)>;
        let mut pending_recall: Option<PendingRecall> = None;
        if self.shared.want_role == "attach" {
            let viewport = self.shared.role.lock().unwrap().viewport;
            let (in_ctx, in_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
            self.shared.set_active_cancel(Some(in_cancel));
            let in_res = self.shared.target.open_input(
                &bus,
                &in_ctx,
                &self.bridge.from,
                &viewer_id,
                viewport,
            );
            self.shared.set_active_cancel(None);

            if self.is_unsubscribed() {
                if let Ok(inp) = in_res {
                    finish_live_resources(
                        &self.bridge,
                        &bus,
                        &link.host,
                        Some(&opened.stream),
                        None,
                        true,
                        true,
                    );
                    close_remote_sync(
                        &self.bridge,
                        &bus.client,
                        &link.host,
                        CloseTarget::Input(inp.session),
                    );
                } else {
                    finish_live_resources(
                        &self.bridge,
                        &bus,
                        &link.host,
                        Some(&opened.stream),
                        None,
                        true,
                        true,
                    );
                }
                self.state = ActorState::Terminal;
                return;
            }

            let in_down_reason = self.shared.take_down_reason();
            let in_flapped = in_ctx.is_done()
                || self.shared.ctrl.lock().unwrap().host_down
                || in_down_reason.is_some();
            if in_flapped {
                self.record_pending_close(Some(opened.stream), in_res.ok().map(|inp| inp.session));
                self.enter_reconnecting(&link, deferred_reconnecting, in_down_reason);
                return;
            }

            match in_res {
                Ok(mut inp) => {
                    let mut inp_owner_seq = inp.owner_seq;
                    // Attempt same-generation transient lease recall before
                    // going live so `EVENT role` orders right after `EVENT link live`
                    // and before `REPAINT`.
                    let saved_lease = self.shared.role.lock().unwrap().saved_lease.clone();
                    if let Some(sl) = saved_lease {
                        let same_gen = opened.generation > 0
                            && opened.generation == sl.generation
                            && (inp.generation == 0 || inp.generation == sl.generation);
                        if inp.lease_recall && same_gen {
                            let (rc_ctx, rc_cancel) =
                                Context::with_cancel(&self.bridge.shutdown_ctx);
                            self.shared.set_active_cancel(Some(rc_cancel));
                            let rc_res = bus.client.input_take_with(
                                &rc_ctx,
                                &link.host,
                                &inp.session,
                                InputTake {
                                    cols: sl.cols,
                                    rows: sl.rows,
                                    if_vacant: true,
                                    transient: true,
                                    lease: Some(sl.lease.clone()),
                                    recall: true,
                                },
                            );
                            self.shared.set_active_cancel(None);

                            if self.is_unsubscribed() {
                                finish_live_resources(
                                    &self.bridge,
                                    &bus,
                                    &link.host,
                                    Some(&opened.stream),
                                    None,
                                    true,
                                    true,
                                );
                                close_remote_sync(
                                    &self.bridge,
                                    &bus.client,
                                    &link.host,
                                    CloseTarget::Input(inp.session),
                                );
                                self.state = ActorState::Terminal;
                                return;
                            }
                            let rc_down_reason = self.shared.take_down_reason();
                            let rc_flapped = rc_ctx.is_done()
                                || self.shared.ctrl.lock().unwrap().host_down
                                || rc_down_reason.is_some()
                                || rc_res.as_ref().is_err_and(|e| {
                                    agent_bus::is_canceled(e)
                                        || agent_bus::is_no_bus(e)
                                        || agent_bus::is_unanswered(e)
                                });
                            if rc_flapped {
                                // Keep `saved_lease` intact across transient flaps.
                                self.record_pending_close(Some(opened.stream), Some(inp.session));
                                let bus_down = rc_res.as_ref().is_err_and(agent_bus::is_no_bus)
                                    || self.bridge.is_local_bus_down();
                                if bus_down {
                                    let _ = self.bridge.mark_local_bus_down(bus.session_id);
                                }
                                let reason = if bus_down {
                                    Some("bus_down")
                                } else {
                                    rc_down_reason
                                };
                                self.enter_reconnecting(&link, deferred_reconnecting, reason);
                                return;
                            }
                            match rc_res {
                                Ok(sz) if sz.owned.is_none() => {
                                    // Defensive check: a recall must match the exact stored lease
                                    // token and generation. Anything else is treated as a refusal
                                    // and released immediately. If it matches, defer adoption
                                    // until the atomic `shared.live` + `shared.role` publish
                                    // below so a concurrent non-live `release` cannot race it.
                                    let exact_lease = !sz.lease.is_empty()
                                        && sz.lease == sl.lease
                                        && (sz.generation == 0 || sz.generation == sl.generation);
                                    if exact_lease {
                                        pending_recall = Some(PendingRecall {
                                            session: inp.session.clone(),
                                            saved: sl,
                                            sz,
                                            inp_gen: inp.generation,
                                            inp_conn: inp.conn,
                                            inp_owner_seq,
                                        });
                                    } else {
                                        let (rel_ctx, rel_cancel) = Context::with_timeout(
                                            &self.bridge.close_ctx,
                                            CLOSE_RPC_BOUND,
                                        );
                                        let rel_res = bus.client.input_release_with(
                                            &rel_ctx,
                                            &link.host,
                                            &inp.session,
                                            None,
                                        );
                                        rel_cancel.cancel();
                                        if let Ok(ref rel_sz) = rel_res
                                            && rel_sz.owner_seq > inp_owner_seq
                                        {
                                            inp_owner_seq = rel_sz.owner_seq;
                                        }
                                        let mut r = self.shared.role.lock().unwrap();
                                        let max_gen = opened.generation.max(sz.generation);
                                        if max_gen > r.tracker.generation {
                                            r.tracker.bump_generation(max_gen);
                                        }
                                        r.tracker.truth_owner = false;
                                        r.tracker.transient = false;
                                        r.saved_lease = None;
                                        let reason = (sz.generation > 0
                                            && sz.generation != sl.generation)
                                            .then_some("upgrade");
                                        if r.tracker.client_owner && reason.is_some() {
                                            r.pending_demote_reason = reason;
                                        }
                                        drop(r);
                                        if rel_res.is_err() {
                                            // Couldn't confirm release: close this session so
                                            // termd ends any transient lease on EOF/unsubscribe,
                                            // and open a fresh `attach` session.
                                            let old_sid = inp.session;
                                            let (c_ctx, c_cancel) = Context::with_timeout(
                                                &self.bridge.close_ctx,
                                                CLOSE_RPC_BOUND,
                                            );
                                            if let Err(ce) =
                                                bus.client.input_close(&c_ctx, &link.host, &old_sid)
                                            {
                                                eprintln!(
                                                    "agent bus: screen mux close of input session {old_sid} on {} failed: {}",
                                                    link.host,
                                                    sanitize_one_line(&format!("{ce:#}"))
                                                );
                                                if !self.bridge.enqueue_close(
                                                    bus.client.clone(),
                                                    link.host.clone(),
                                                    CloseTarget::Input(old_sid.clone()),
                                                ) {
                                                    self.record_pending_close(None, Some(old_sid));
                                                }
                                            }
                                            c_cancel.cancel();
                                            if self.is_unsubscribed() {
                                                finish_live_resources(
                                                    &self.bridge,
                                                    &bus,
                                                    &link.host,
                                                    Some(&opened.stream),
                                                    None,
                                                    true,
                                                    true,
                                                );
                                                self.state = ActorState::Terminal;
                                                return;
                                            }
                                            let (o_ctx, o_cancel) =
                                                Context::with_cancel(&self.bridge.shutdown_ctx);
                                            self.shared.set_active_cancel(Some(o_cancel));
                                            let fresh_res = self.shared.target.open_input(
                                                &bus,
                                                &o_ctx,
                                                &self.bridge.from,
                                                &viewer_id,
                                                viewport,
                                            );
                                            self.shared.set_active_cancel(None);
                                            if self.is_unsubscribed() {
                                                finish_live_resources(
                                                    &self.bridge,
                                                    &bus,
                                                    &link.host,
                                                    Some(&opened.stream),
                                                    None,
                                                    true,
                                                    true,
                                                );
                                                if let Ok(fresh) = fresh_res {
                                                    close_remote_sync(
                                                        &self.bridge,
                                                        &bus.client,
                                                        &link.host,
                                                        CloseTarget::Input(fresh.session),
                                                    );
                                                }
                                                self.state = ActorState::Terminal;
                                                return;
                                            }
                                            let fresh_down_reason = self.shared.take_down_reason();
                                            let fresh_flapped = o_ctx.is_done()
                                                || self.shared.ctrl.lock().unwrap().host_down
                                                || fresh_down_reason.is_some();
                                            match fresh_res {
                                                Ok(fresh) if !fresh_flapped => {
                                                    inp = fresh;
                                                    inp_owner_seq = inp.owner_seq;
                                                }
                                                other => {
                                                    let is_no_bus = other
                                                        .as_ref()
                                                        .is_err_and(agent_bus::is_no_bus);
                                                    self.record_pending_close(
                                                        Some(opened.stream),
                                                        other.ok().map(|f| f.session),
                                                    );
                                                    let bus_down = is_no_bus
                                                        || self.bridge.is_local_bus_down();
                                                    if bus_down {
                                                        let _ = self
                                                            .bridge
                                                            .mark_local_bus_down(bus.session_id);
                                                    }
                                                    let reason = if bus_down {
                                                        Some("bus_down")
                                                    } else {
                                                        fresh_down_reason
                                                    };
                                                    self.enter_reconnecting(
                                                        &link,
                                                        deferred_reconnecting,
                                                        reason,
                                                    );
                                                    return;
                                                }
                                            }
                                        }
                                    }
                                }
                                Ok(_) | Err(_) => {
                                    let mut r = self.shared.role.lock().unwrap();
                                    if opened.generation > r.tracker.generation {
                                        r.tracker.bump_generation(opened.generation);
                                    }
                                    r.tracker.truth_owner = false;
                                    r.tracker.transient = false;
                                    r.saved_lease = None;
                                }
                            }
                        } else {
                            let reason = (opened.generation > 0
                                && sl.generation > 0
                                && opened.generation != sl.generation)
                                .then_some("upgrade");
                            let mut r = self.shared.role.lock().unwrap();
                            if opened.generation > r.tracker.generation {
                                r.tracker.bump_generation(opened.generation);
                            }
                            r.tracker.truth_owner = false;
                            r.tracker.transient = false;
                            r.saved_lease = None;
                            if r.tracker.client_owner && reason.is_some() {
                                r.pending_demote_reason = reason;
                            }
                        }
                    } else if opened.generation > 0 {
                        let mut r = self.shared.role.lock().unwrap();
                        if opened.generation > r.tracker.generation {
                            r.tracker.bump_generation(opened.generation);
                        }
                    }

                    // Start paused until `EVENT link live` (+ optional `EVENT role`)
                    // is written so a queued wall op (e.g. `release`) cannot overtake
                    // them on the socket.
                    let meta = (inp.generation, inp.conn, inp_owner_seq);
                    match MuxInput::start(
                        self.shared.handle,
                        live_epoch,
                        Arc::clone(&self.bridge),
                        Arc::downgrade(&self.shared),
                        self.shared.target.clone(),
                        Arc::clone(&self.shared.conn_viewer),
                        self.bridge.from.clone(),
                        bus.clone(),
                        inp.session.clone(),
                        inp.watched,
                        inp.lease_recall,
                        true,
                        Arc::clone(&self.shared.role_write),
                        Arc::clone(&self.shared.role),
                        Arc::clone(&self.w),
                    ) {
                        Ok(m) => {
                            self.refused_strikes.input = None;
                            input = Some(m);
                            input_opened_meta = Some(meta);
                        }
                        Err(e) => {
                            self.bridge.enqueue_close(
                                bus.client.clone(),
                                link.host.clone(),
                                CloseTarget::Input(inp.session),
                            );
                            self.bridge.enqueue_close(
                                bus.client,
                                link.host.clone(),
                                CloseTarget::Screen(opened.stream),
                            );
                            let msg = sanitize_one_line(&format!("{e:#}"));
                            let _ = self.w.write_frame(&encode_link_lost(
                                self.shared.handle,
                                &link,
                                "failed",
                                Some(&msg),
                            ));
                            self.state = ActorState::Terminal;
                            return;
                        }
                    }
                }
                Err(e) => {
                    let raw = format!("{e:#}");
                    if agent_bus::is_canceled(&e) {
                        self.record_pending_close(Some(opened.stream), None);
                        let down_reason = self.shared.take_down_reason();
                        self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                        return;
                    }
                    if agent_bus::is_no_bus(&e) || self.bridge.is_local_bus_down() {
                        self.record_pending_close(Some(opened.stream), None);
                        let torn_down = self.bridge.mark_local_bus_down(bus.session_id);
                        if !torn_down
                            && self.bridge.bus_handle().is_some()
                            && self.bridge.is_host_up(&link.host)
                            && !immediate_retry
                            && !self.local_retry_attempted
                        {
                            self.local_retry_attempted = true;
                            self.state = ActorState::ReopenNow {
                                deferred_reconnecting,
                            };
                        } else {
                            self.enter_reconnecting(&link, deferred_reconnecting, Some("bus_down"));
                        }
                        return;
                    }
                    if is_viewer_token_gone_error(&e) {
                        self.record_pending_close(Some(opened.stream), None);
                        self.shared.conn_viewer.drop_host(&link.host);
                        if self.host_is_offline(&bus, &link.host) {
                            let down_reason = self.shared.take_down_reason();
                            self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                        } else if !immediate_retry && !self.local_retry_attempted {
                            self.refused_strikes.clear();
                            self.local_retry_attempted = true;
                            self.state = ActorState::ReopenNow {
                                deferred_reconnecting,
                            };
                        } else {
                            let msg = sanitize_one_line(&raw);
                            let _ = self.w.write_frame(&encode_link_lost(
                                self.shared.handle,
                                &link,
                                "failed",
                                Some(&msg),
                            ));
                            self.state = ActorState::Terminal;
                        }
                        return;
                    }
                    if is_explicit_refused_error(&e) {
                        // Structured refusal for `input`; keep watching (effective role
                        // becomes `watch` and is reconciled against `last_told_role` at
                        // publish under `role_write`).
                        self.refused_strikes.input = None;
                        let mut r = self.shared.role.lock().unwrap();
                        let upgraded = r.saved_lease.as_ref().is_some_and(|sl| {
                            opened.generation > 0
                                && sl.generation > 0
                                && opened.generation != sl.generation
                        });
                        if opened.generation > r.tracker.generation {
                            r.tracker.bump_generation(opened.generation);
                        }
                        r.tracker.truth_owner = false;
                        r.tracker.transient = false;
                        r.saved_lease = None;
                        // Only matters if this reopen flaps before publish and a
                        // later reopen restores `input` (`own -> attach`); a
                        // non-flapping `watch` publish consumes and discards it.
                        if r.tracker.client_owner && upgraded {
                            r.pending_demote_reason = Some("upgrade");
                        }
                    } else if agent_bus::is_no_responders(&e) {
                        if self.host_is_offline(&bus, &link.host) {
                            self.record_pending_close(Some(opened.stream), None);
                            let down_reason = self.shared.take_down_reason();
                            self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                            return;
                        }
                        if self.shared.role.lock().unwrap().last_told_role() == ClientRole::Watch {
                            // Client was already told `watch`: nothing is being
                            // downgraded, so treat the first strike as confirmed
                            // and go live as `watch` on this single screen open
                            // (no `RetryNow`, no extra screen open, no `EVENT role`).
                            if let Some(down_reason) = self.take_ctrl_down_reason(&link.host) {
                                self.record_pending_close(Some(opened.stream), None);
                                self.enter_reconnecting(
                                    &link,
                                    deferred_reconnecting,
                                    Some(down_reason),
                                );
                                return;
                            }
                            self.refused_strikes.input = None;
                            let mut r = self.shared.role.lock().unwrap();
                            if opened.generation > r.tracker.generation {
                                r.tracker.bump_generation(opened.generation);
                            }
                            r.tracker.truth_owner = false;
                            r.tracker.transient = false;
                            r.saved_lease = None;
                        } else {
                            match self.on_live_no_responders(RefusedOp::Input, &bus, &link.host) {
                                RefusedAction::ConfirmRefused => {
                                    // Confirmed second `NoResponders` on `input_open`
                                    // at unchanged `alive_seq`/`session_id` while
                                    // host stays alive with no down event: host
                                    // serves `screen` without `input`, so go live
                                    // as `watch` (reconciled against `last_told_role`
                                    // at publish under `role_write`) and keep
                                    // `opened.stream`.
                                    let mut r = self.shared.role.lock().unwrap();
                                    let upgraded = r.saved_lease.as_ref().is_some_and(|sl| {
                                        opened.generation > 0
                                            && sl.generation > 0
                                            && opened.generation != sl.generation
                                    });
                                    if opened.generation > r.tracker.generation {
                                        r.tracker.bump_generation(opened.generation);
                                    }
                                    r.tracker.truth_owner = false;
                                    r.tracker.transient = false;
                                    r.saved_lease = None;
                                    // Only matters if this reopen flaps before publish and
                                    // a later reopen restores `input` (`own -> attach`); a
                                    // non-flapping `watch` publish consumes and discards it.
                                    if r.tracker.client_owner && upgraded {
                                        r.pending_demote_reason = Some("upgrade");
                                    }
                                }
                                RefusedAction::BoundExceeded => {
                                    // Flapping bound reached without a confirmed
                                    // second strike: fail visibly instead of
                                    // downgrading `attach` to `watch`.
                                    self.bridge.enqueue_close(
                                        bus.client,
                                        link.host.clone(),
                                        CloseTarget::Screen(opened.stream),
                                    );
                                    let msg = sanitize_one_line(&raw);
                                    let _ = self.w.write_frame(&encode_link_lost(
                                        self.shared.handle,
                                        &link,
                                        "failed",
                                        Some(&msg),
                                    ));
                                    self.state = ActorState::Terminal;
                                    return;
                                }
                                RefusedAction::EnterReconnecting => {
                                    self.record_pending_close(Some(opened.stream), None);
                                    let down_reason = self.shared.take_down_reason();
                                    self.enter_reconnecting(
                                        &link,
                                        deferred_reconnecting,
                                        down_reason,
                                    );
                                    return;
                                }
                                RefusedAction::RetryNow => {
                                    // First `NoResponders` on `input_open` while
                                    // `alive_now` is still held (or `alive_seq` moved
                                    // without a down event): confirm once through
                                    // `ReopenNow` keeping `attach`.
                                    self.record_pending_close(Some(opened.stream), None);
                                    self.local_retry_attempted = true;
                                    self.state = ActorState::ReopenNow {
                                        deferred_reconnecting,
                                    };
                                    return;
                                }
                            }
                        }
                    } else if agent_bus::is_unanswered(&e) {
                        self.bridge.enqueue_close(
                            bus.client.clone(),
                            link.host.clone(),
                            CloseTarget::Screen(opened.stream),
                        );
                        if self.host_is_offline(&bus, &link.host) {
                            let down_reason = self.shared.take_down_reason();
                            self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                        } else if !immediate_retry && !self.local_retry_attempted {
                            self.refused_strikes.clear();
                            self.local_retry_attempted = true;
                            self.state = ActorState::ReopenNow {
                                deferred_reconnecting,
                            };
                        } else {
                            let msg = sanitize_one_line(&raw);
                            let _ = self.w.write_frame(&encode_link_lost(
                                self.shared.handle,
                                &link,
                                "failed",
                                Some(&msg),
                            ));
                            self.state = ActorState::Terminal;
                        }
                        return;
                    } else if is_input_cap_error(&e) {
                        self.bridge.enqueue_close(
                            bus.client,
                            link.host.clone(),
                            CloseTarget::Screen(opened.stream),
                        );
                        let msg = format!(
                            "{} already serves {MAX_INPUT_SESSIONS} input sessions",
                            link.host
                        );
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "failed",
                            Some(&msg),
                        ));
                        self.state = ActorState::Terminal;
                        return;
                    } else if is_not_found_error(&e) {
                        self.bridge.enqueue_close(
                            bus.client.clone(),
                            link.host.clone(),
                            CloseTarget::Screen(opened.stream),
                        );
                        let (lookup_ctx, lookup_cancel) =
                            Context::with_cancel(&self.bridge.shutdown_ctx);
                        self.shared.set_active_cancel(Some(lookup_cancel));
                        let (ended_at_ms, approx) =
                            lookup_ended_time(&bus.client, &lookup_ctx, &self.shared.target);
                        self.shared.set_active_cancel(None);
                        if self.is_unsubscribed() {
                            self.state = ActorState::Terminal;
                            return;
                        }
                        let down_reason = self.shared.take_down_reason();
                        if lookup_ctx.is_done()
                            || self.shared.ctrl.lock().unwrap().host_down
                            || down_reason.is_some()
                        {
                            self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                            return;
                        }
                        let _ = self.w.write_frame(&encode_link_ended(
                            self.shared.handle,
                            &link,
                            ended_at_ms,
                            approx,
                            None,
                        ));
                        self.state = ActorState::Terminal;
                        return;
                    } else {
                        // Unexpected non-refusal error opening input on an attach
                        // handle: never silently go live with `input = None`.
                        self.bridge.enqueue_close(
                            bus.client,
                            link.host.clone(),
                            CloseTarget::Screen(opened.stream),
                        );
                        let msg = sanitize_one_line(&raw);
                        let _ = self.w.write_frame(&encode_link_lost(
                            self.shared.handle,
                            &link,
                            "failed",
                            Some(&msg),
                        ));
                        self.state = ActorState::Terminal;
                        return;
                    }
                }
            }
        }

        #[cfg(test)]
        fire_reopen_pre_publish_ctrl_hook();
        {
            let mut ctrl = self.shared.ctrl.lock().unwrap();
            if ctrl.unsubscribed || ctrl.host_down || ctrl.down_reason.is_some() {
                let unsub = ctrl.unsubscribed;
                let down_reason = ctrl.down_reason.take();
                drop(ctrl);
                if unsub {
                    finish_live_resources(
                        &self.bridge,
                        &bus,
                        &link.host,
                        Some(&opened.stream),
                        input,
                        true,
                        true,
                    );
                    self.state = ActorState::Terminal;
                } else {
                    let input_sid = input.map(|m| m.join_and_take_session()).unwrap_or_default();
                    self.record_pending_close(
                        Some(opened.stream),
                        (!input_sid.is_empty()).then_some(input_sid),
                    );
                    self.enter_reconnecting(&link, deferred_reconnecting, down_reason);
                }
                return;
            }
            ctrl.down_reason = None;
            ctrl.need_reopen = false;
        }

        let was_ever_live = self.ever_live;
        if !opened.instance.is_empty() {
            self.prev_instance = Some(opened.instance.clone());
        }
        self.prev_remote_handle = Some(opened.handle);
        self.live_generation = opened.generation;
        self.live_instance = opened.instance.clone();
        self.ever_live = true;
        self.last_exit = None;

        let (live_ctx, live_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        let mut live_handle = Some(LiveHandle {
            epoch: live_epoch,
            stream_id: opened.stream.clone(),
            live_ctx,
            live_cancel,
            input: input.clone(),
            bus: bus.clone(),
        });

        // Serialize live publish + role state update + `[EVENT link live, optional EVENT role]`
        // under `role_write -> live -> role` (dropping `live` and `role` before socket I/O,
        // and dropping `role_write` before any bus RPC on a recall abort).
        let live_write_res = {
            let role_write = Arc::clone(&self.shared.role_write);
            let _wg = if let Some(pr) = pending_recall {
                #[cfg(test)]
                fire_reopen_publish_hook();
                let mut wg = Some(role_write.lock().unwrap());
                let adopted = {
                    let mut live_guard = self.shared.live.lock().unwrap();
                    let mut r = self.shared.role.lock().unwrap();
                    let still_wanted = r
                        .saved_lease
                        .as_ref()
                        .is_some_and(|cur| cur.lease == pr.saved.lease);
                    if still_wanted {
                        let g = if pr.sz.generation > 0 {
                            pr.sz.generation
                        } else if pr.inp_gen > 0 {
                            pr.inp_gen
                        } else {
                            opened.generation
                        };
                        let conn = if pr.sz.conn > 0 {
                            pr.sz.conn
                        } else {
                            pr.inp_conn
                        };
                        let seq = if pr.sz.owner_seq > 0 {
                            pr.sz.owner_seq
                        } else {
                            pr.inp_owner_seq
                        };
                        let is_transient = pr.sz.transient.unwrap_or(true);
                        r.tracker.adopt_reopen_recall(g, conn, seq, is_transient);
                        r.client_watch = false;
                        r.pending_demote_reason = None;
                        r.saved_lease = Some(SavedLease {
                            lease: pr.sz.lease,
                            generation: g,
                            cols: (pr.sz.cols > 0).then_some(pr.sz.cols).or(pr.saved.cols),
                            rows: (pr.sz.rows > 0).then_some(pr.sz.rows).or(pr.saved.rows),
                        });
                        *live_guard = live_handle.take();
                        true
                    } else {
                        r.saved_lease = None;
                        if opened.generation > r.tracker.generation {
                            r.tracker.bump_generation(opened.generation);
                        }
                        false
                    }
                };
                if adopted {
                    reopen_role = Some(("own", None));
                    wg.take().unwrap()
                } else {
                    drop(wg.take());
                    let (rel_ctx, rel_cancel) =
                        Context::with_timeout(&self.bridge.close_ctx, CLOSE_RPC_BOUND);
                    let rel_res =
                        bus.client
                            .input_release_with(&rel_ctx, &link.host, &pr.session, None);
                    rel_cancel.cancel();
                    if self.is_unsubscribed() {
                        finish_live_resources(
                            &self.bridge,
                            &bus,
                            &link.host,
                            Some(&opened.stream),
                            input,
                            true,
                            true,
                        );
                        self.state = ActorState::Terminal;
                        return;
                    }
                    if let Ok(ref rel_sz) = rel_res {
                        let eff_gen = if rel_sz.generation > 0 {
                            rel_sz.generation
                        } else {
                            pr.inp_gen
                        };
                        let eff_conn = if rel_sz.conn > 0 {
                            rel_sz.conn
                        } else {
                            pr.inp_conn
                        };
                        let eff_seq = pr.inp_owner_seq.max(rel_sz.owner_seq);
                        input_opened_meta = Some((eff_gen, eff_conn, eff_seq));
                    } else {
                        // Couldn't confirm the recalled lease was released: close
                        // that input session so termd 1.9 ends the transient lease
                        // on unsubscribe/EOF, then open a fresh `attach` session so
                        // the wall's `attach` state is genuinely true.
                        let old_sid = input
                            .take()
                            .map(|m| m.join_and_take_session())
                            .filter(|s| !s.is_empty())
                            .unwrap_or(pr.session);
                        let (c_ctx, c_cancel) =
                            Context::with_timeout(&self.bridge.close_ctx, CLOSE_RPC_BOUND);
                        if let Err(ce) = bus.client.input_close(&c_ctx, &link.host, &old_sid) {
                            eprintln!(
                                "agent bus: screen mux close of input session {old_sid} on {} failed: {}",
                                link.host,
                                sanitize_one_line(&format!("{ce:#}"))
                            );
                            if !self.bridge.enqueue_close(
                                bus.client.clone(),
                                link.host.clone(),
                                CloseTarget::Input(old_sid.clone()),
                            ) {
                                self.record_pending_close(None, Some(old_sid));
                            }
                        }
                        c_cancel.cancel();
                        if self.is_unsubscribed() {
                            finish_live_resources(
                                &self.bridge,
                                &bus,
                                &link.host,
                                Some(&opened.stream),
                                None,
                                true,
                                true,
                            );
                            self.state = ActorState::Terminal;
                            return;
                        }
                        let viewport = self.shared.role.lock().unwrap().viewport;
                        let (o_ctx, o_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
                        self.shared.set_active_cancel(Some(o_cancel));
                        let fresh_res = self.shared.target.open_input(
                            &bus,
                            &o_ctx,
                            &self.bridge.from,
                            &viewer_id,
                            viewport,
                        );
                        self.shared.set_active_cancel(None);
                        if self.is_unsubscribed() {
                            finish_live_resources(
                                &self.bridge,
                                &bus,
                                &link.host,
                                Some(&opened.stream),
                                None,
                                true,
                                true,
                            );
                            if let Ok(fresh) = fresh_res {
                                close_remote_sync(
                                    &self.bridge,
                                    &bus.client,
                                    &link.host,
                                    CloseTarget::Input(fresh.session),
                                );
                            }
                            self.state = ActorState::Terminal;
                            return;
                        }
                        let fresh_down_reason = self.shared.take_down_reason();
                        let fresh_flapped = o_ctx.is_done()
                            || self.shared.ctrl.lock().unwrap().host_down
                            || fresh_down_reason.is_some();
                        let fresh_inp = match fresh_res {
                            Ok(f) if !fresh_flapped => f,
                            other => {
                                let is_no_bus = other.as_ref().is_err_and(agent_bus::is_no_bus);
                                self.record_pending_close(
                                    Some(opened.stream),
                                    other.ok().map(|f| f.session),
                                );
                                let bus_down = is_no_bus || self.bridge.is_local_bus_down();
                                if bus_down {
                                    let _ = self.bridge.mark_local_bus_down(bus.session_id);
                                }
                                let reason = if bus_down {
                                    Some("bus_down")
                                } else {
                                    fresh_down_reason
                                };
                                self.enter_reconnecting(&link, deferred_reconnecting, reason);
                                return;
                            }
                        };
                        let fresh_meta =
                            (fresh_inp.generation, fresh_inp.conn, fresh_inp.owner_seq);
                        live_epoch = self.shared.alloc_live_epoch();
                        match MuxInput::start(
                            self.shared.handle,
                            live_epoch,
                            Arc::clone(&self.bridge),
                            Arc::downgrade(&self.shared),
                            self.shared.target.clone(),
                            Arc::clone(&self.shared.conn_viewer),
                            self.bridge.from.clone(),
                            bus.clone(),
                            fresh_inp.session.clone(),
                            fresh_inp.watched,
                            fresh_inp.lease_recall,
                            true,
                            Arc::clone(&self.shared.role_write),
                            Arc::clone(&self.shared.role),
                            Arc::clone(&self.w),
                        ) {
                            Ok(m) => {
                                input = Some(m);
                                input_opened_meta = Some(fresh_meta);
                                if let Some(lh) = live_handle.as_mut() {
                                    lh.epoch = live_epoch;
                                    lh.input = input.clone();
                                }
                            }
                            Err(e) => {
                                self.bridge.enqueue_close(
                                    bus.client.clone(),
                                    link.host.clone(),
                                    CloseTarget::Input(fresh_inp.session),
                                );
                                self.bridge.enqueue_close(
                                    bus.client,
                                    link.host.clone(),
                                    CloseTarget::Screen(opened.stream),
                                );
                                let msg = sanitize_one_line(&format!("{e:#}"));
                                let _ = self.w.write_frame(&encode_link_lost(
                                    self.shared.handle,
                                    &link,
                                    "failed",
                                    Some(&msg),
                                ));
                                self.state = ActorState::Terminal;
                                return;
                            }
                        }
                    }
                    let wg = self.shared.role_write.lock().unwrap();
                    {
                        let mut live_guard = self.shared.live.lock().unwrap();
                        let mut r = self.shared.role.lock().unwrap();
                        reopen_role = r.publish_reopen_non_owner(
                            ClientRole::Attach,
                            opened.generation,
                            input_opened_meta,
                        );
                        *live_guard = live_handle.take();
                    }
                    wg
                }
            } else {
                let effective_role = if input.is_some() {
                    ClientRole::Attach
                } else {
                    ClientRole::Watch
                };
                let wg = self.shared.role_write.lock().unwrap();
                {
                    let mut live_guard = self.shared.live.lock().unwrap();
                    let mut r = self.shared.role.lock().unwrap();
                    reopen_role = r.publish_reopen_non_owner(
                        effective_role,
                        opened.generation,
                        input_opened_meta,
                    );
                    *live_guard = live_handle.take();
                }
                wg
            };

            // Strict wire order on reopen: optional deferred `link reconnecting`
            // (only when this handle had already gone live before), `link live`,
            // optional `EVENT role`, then fresh `REPAINT` from `run_live`.
            let mut live_frames = if deferred_reconnecting && was_ever_live {
                let mut f = encode_link_reconnecting(self.shared.handle, &link, "termd_restart");
                f.extend_from_slice(&encode_link_live(
                    self.shared.handle,
                    &link,
                    &opened.instance,
                    opened.generation,
                ));
                f
            } else {
                encode_link_live(
                    self.shared.handle,
                    &link,
                    &opened.instance,
                    opened.generation,
                )
            };
            if let Some((role, reason)) = reopen_role {
                live_frames.extend_from_slice(&encode_role_event(self.shared.handle, role, reason));
            }
            #[cfg(test)]
            fire_reopen_before_live_write_hook();
            self.w.write_frame(&live_frames)
        };
        if live_write_res.is_err() {
            self.shared.invalidate_live();
            self.shared.role.lock().unwrap().tracker.clear_live_conn();
            let up = self.bridge.is_host_up(&link.host);
            finish_live_resources(
                &self.bridge,
                &bus,
                &link.host,
                Some(&opened.stream),
                input,
                up,
                true,
            );
            self.state = ActorState::Terminal;
            return;
        }
        if let Some(m) = &input {
            m.unpause();
        }
        // Flush at most one pending host close now that the handle is live
        // (event-driven, zero timer; non-busy close completion chains the rest).
        self.enqueue_pending_closes(&bus, false);
        self.bridge
            .flush_one_host_pending_close(&link.host, &bus.client);

        self.state = ActorState::Live {
            bus,
            stream_id: opened.stream,
            remote_handle: opened.handle,
            input,
        };
    }
}

// ---------------------------------------------------------------------------
// Frame validation & handle rewriting
// ---------------------------------------------------------------------------

/// Output of [`rewrite_mux_frames`].
pub(crate) struct RewrittenMuxFrames {
    pub frames: Vec<u8>,
    pub saw_closed: bool,
    pub owner_obs: Vec<(usize, ScreenOwnerObs)>,
}

/// Validates remote termd frames (matching `check_frames`), rewrites each
/// frame header's stream handle from `remote_handle` to `mux_handle` (keeping
/// header flags verbatim), records any `exit` event, strips `closed`
/// (returning `saw_closed = true` so the caller emits `EVENT link ended`),
/// and collects `(byte_offset, ScreenOwnerObs)` for `EVENT owner` frames that
/// carry a non-zero `owner_seq`.
pub(crate) fn rewrite_mux_frames(
    frames: &[u8],
    remote_handle: u32,
    mux_handle: u32,
    generation: u64,
    last_exit: &mut Option<LinkExit>,
) -> anyhow::Result<RewrittenMuxFrames> {
    let mut dec = FrameDecoder::new(frame::DEFAULT_MAX_FRAME);
    dec.feed(frames);
    let mut out = Vec::with_capacity(frames.len());
    let mut saw_closed = false;
    let mut owner_obs = Vec::new();

    while let Some(f) = dec.next_frame().map_err(|e| anyhow::anyhow!("{e}"))? {
        if f.stream != remote_handle {
            anyhow::bail!(
                "a frame for stream {}, not the terminal's {remote_handle}",
                f.stream
            );
        }
        let mut obs_for_frame = None;
        let payload = match f.ty {
            ty::OUTPUT if f.payload.len() >= frame::OUTPUT_PREFIX => {
                std::borrow::Cow::Borrowed(f.payload.as_slice())
            }
            ty::REPAINT => {
                let Some((head, _)) = frame::parse_repaint(&f.payload) else {
                    anyhow::bail!("a repaint shorter than its prefix");
                };
                check_geometry(remote_handle, head.cols, head.rows)
                    .map_err(|e| anyhow::anyhow!("a repaint: {e}"))?;
                std::borrow::Cow::Borrowed(f.payload.as_slice())
            }
            ty::EVENT => {
                let clean = check_event(&f.payload, remote_handle)?;
                if let Some(ex) = parse_exit_event(&clean) {
                    *last_exit = Some(ex);
                } else if is_closed_event(&clean) {
                    // Mux handles never carry `EVENT closed`: swap for `link ended`.
                    saw_closed = true;
                    continue;
                } else if let Some(obs) = parse_owner_event(&clean, generation) {
                    obs_for_frame = Some(obs);
                }
                clean
            }
            t => anyhow::bail!("a frame of type {t:#04x} isn't output, a repaint or an event"),
        };
        if let Some(obs) = obs_for_frame {
            owner_obs.push((out.len(), obs));
        }
        let mut encoded = frame::encode(f.ty, mux_handle, &payload);
        encoded[5] = f.flags;
        out.extend_from_slice(&encoded);
    }
    if dec.pending() > 0 {
        anyhow::bail!("{} bytes after the last whole frame", dec.pending());
    }
    Ok(RewrittenMuxFrames {
        frames: out,
        saw_closed,
        owner_obs,
    })
}

fn is_closed_event(payload: &[u8]) -> bool {
    matches!(
        serde_json::from_slice::<g3d_wire::Event>(payload),
        Ok(g3d_wire::Event::Closed)
    )
}

// ---------------------------------------------------------------------------
// Error classification & ended-time / instance-reset helpers
// ---------------------------------------------------------------------------

fn is_not_found_error(err: &anyhow::Error) -> bool {
    matches!(
        structured_remote_code(err, RemoteOpKind::Pull),
        Some("no_terminal" | "not_found" | "terminal_gone")
    )
}

fn is_input_cap_error(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("input_cap")
}

fn is_screen_cap_error(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("screen_cap")
}

fn is_terminal_gone_error(err: &anyhow::Error) -> bool {
    matches!(
        structured_remote_code(err, RemoteOpKind::Pull),
        Some("no_terminal" | "exiting" | "terminal_gone")
    )
}

fn is_namespace_reset_error(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("namespace_reset")
}

fn is_brain_failed_error(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("brain_failed")
}

fn is_termd_restart_error(err: &anyhow::Error) -> bool {
    matches!(
        structured_remote_code(err, RemoteOpKind::Pull),
        Some("restart" | "no_descriptors" | "termd_restart")
    )
}

fn is_relay_stream_closed(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("relay_stream_closed")
}

fn is_no_screen_stream_error(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("no_screen_stream")
}

fn is_no_input_session_error(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("no_input_session")
}

fn is_viewer_token_gone_error(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("viewer_token_gone")
}

/// Positive refusal explicitly returned by the serving host (e.g.
/// `--non-agent-namespaces off`), distinct from `NoRespondersError`.
fn is_explicit_refused_error(err: &anyhow::Error) -> bool {
    structured_remote_code(err, RemoteOpKind::Pull) == Some("refused")
}

/// Checks whether a `not found` error on reopen was actually caused by the
/// remote namespace restarting with a new `instance`: first inspects the
/// `(namespace instance <id>)` tag added by `agent-termd`, then falls back to
/// `screen_list` on older serving hosts.
fn check_instance_changed(
    bridge: &MuxBridge,
    err_msg: &str,
    old_instance: &str,
    client: &RpcClient,
    ctx: &Context,
    link: &LinkTarget,
) -> bool {
    if let Some(new_inst) = extract_error_instance(err_msg) {
        return new_inst != old_instance;
    }
    let op_guard = bridge.begin_screen_op(&link.host);
    let res = client.screen_list(ctx, &link.host, &link.ns);
    op_guard.finish_result(&res);
    if let Ok(list) = res {
        return list
            .terminals
            .iter()
            .any(|t| !t.instance.is_empty() && t.instance != old_instance);
    }
    false
}

fn extract_error_instance(msg: &str) -> Option<&str> {
    fn parse_not_found_instance(s: &str) -> Option<&str> {
        let rest = s.strip_prefix("terminal ")?;
        let rest = strip_quoted(rest)?;
        let rest = rest.strip_prefix(" not found (namespace instance ")?;
        let end = rest.find(')')?;
        let inst = rest[..end].trim();
        (!inst.is_empty()).then_some(inst)
    }
    if let Some(inst) = parse_not_found_instance(msg) {
        return Some(inst);
    }
    let rest = msg.strip_prefix("terminal ")?;
    let rest = strip_quoted(rest)?;
    let rest = rest.strip_prefix(" is gone: ")?;
    let (_, inner) = rest.split_once(" and no longer has it (")?;
    parse_not_found_instance(inner)
}

/// Resolves `(ended_at_ms, ended_at_approx)` for a terminal discovered gone on
/// reopen: queries `status` on the host for agents (exact when `reported_status`
/// is `"ended"` with a non-zero `reported_at`), else discovery time with
/// `approx: true`.
fn lookup_ended_time(client: &RpcClient, ctx: &Context, target: &MuxTarget) -> (u64, bool) {
    if let Some(agent_name) = &target.agent_name {
        let ref_ = AgentRef {
            name: agent_name.clone(),
            host: target.link.host.clone(),
        };
        if let Ok(st) = client.status(ctx, &ref_)
            && st.reported_status == "ended"
            && !st.reported_at.is_zero()
            && let Ok(ms) = u64::try_from(st.reported_at.0.timestamp_millis())
            && ms > 0
        {
            return (ms, false);
        }
    }
    (now_unix_ms(), true)
}

// ---------------------------------------------------------------------------
// Per-Handle Mux Input Pump (`MuxInput`)
// ---------------------------------------------------------------------------

enum MuxQueued {
    Bytes(Vec<u8>),
    Key {
        req: u64,
        key: InputKey,
    },
    Paste {
        req: u64,
        text: String,
        allow_unsafe: bool,
    },
    Mouse {
        req: u64,
        mouse: InputMouse,
    },
    Take {
        req: u64,
        opts: InputTake,
    },
    Resize {
        req: u64,
        cols: u16,
        rows: u16,
    },
    Release {
        req: u64,
        restore: Option<InputDims>,
    },
    Viewport {
        req: u64,
        cols: u16,
        rows: u16,
    },
}

impl MuxQueued {
    fn is_item(&self) -> bool {
        matches!(
            self,
            MuxQueued::Bytes(_)
                | MuxQueued::Key { .. }
                | MuxQueued::Paste { .. }
                | MuxQueued::Mouse { .. }
        )
    }

    fn req(&self) -> Option<u64> {
        match self {
            MuxQueued::Bytes(_) => None,
            MuxQueued::Key { req, .. }
            | MuxQueued::Paste { req, .. }
            | MuxQueued::Mouse { req, .. }
            | MuxQueued::Take { req, .. }
            | MuxQueued::Resize { req, .. }
            | MuxQueued::Release { req, .. }
            | MuxQueued::Viewport { req, .. } => Some(*req),
        }
    }

    fn size(&self) -> usize {
        match self {
            MuxQueued::Bytes(b) => b.len(),
            MuxQueued::Key { key, .. } => {
                key.code.len()
                    + key.key.len()
                    + key.text.len()
                    + key.mods.iter().map(String::len).sum::<usize>()
            }
            MuxQueued::Paste { text, .. } => text.len(),
            MuxQueued::Mouse { mouse, .. } => {
                16 + mouse.mods.iter().map(String::len).sum::<usize>()
            }
            MuxQueued::Take { .. }
            | MuxQueued::Resize { .. }
            | MuxQueued::Release { .. }
            | MuxQueued::Viewport { .. } => 0,
        }
    }

    fn to_item(&self) -> InputItem {
        match self {
            MuxQueued::Bytes(b) => InputItem::of_bytes(b),
            MuxQueued::Key { key, .. } => InputItem {
                key: Some(key.clone()),
                ..Default::default()
            },
            MuxQueued::Paste {
                text, allow_unsafe, ..
            } => InputItem {
                paste: Some(text.clone()),
                allow_unsafe: *allow_unsafe,
                ..Default::default()
            },
            MuxQueued::Mouse { mouse, .. } => InputItem {
                mouse: Some(mouse.clone()),
                ..Default::default()
            },
            MuxQueued::Take { .. }
            | MuxQueued::Resize { .. }
            | MuxQueued::Release { .. }
            | MuxQueued::Viewport { .. } => InputItem::default(),
        }
    }
}

struct PendingRecall {
    session: String,
    saved: SavedLease,
    sz: agent_bus::InputSize,
    inp_gen: u64,
    inp_conn: u64,
    inp_owner_seq: u64,
}

#[cfg(test)]
static REOPEN_AFTER_NO_RESPONDERS_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_reopen_after_no_responders_hook() {
    let hook = REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

#[cfg(test)]
static ALIVE_DOWN_HOLD_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_alive_down_hold_hook() {
    let hook = ALIVE_DOWN_HOLD_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

#[cfg(test)]
static REOPEN_PUBLISH_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_reopen_publish_hook() {
    let hook = REOPEN_PUBLISH_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

/// Fires in `HandleActor::try_reopen` right before the pre-publish `ctrl` check
/// (after `screen_open`, `open_input`, and any `!same_gen` or input-refusal
/// role state updates, before `live` is installed or `EVENT link live` is written).
#[cfg(test)]
static REOPEN_PRE_PUBLISH_CTRL_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_reopen_pre_publish_ctrl_hook() {
    let hook = REOPEN_PRE_PUBLISH_CTRL_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

#[cfg(test)]
static REOPEN_BEFORE_LIVE_WRITE_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_reopen_before_live_write_hook() {
    let hook = REOPEN_BEFORE_LIVE_WRITE_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

#[cfg(test)]
static WATCH_REPLY_WAIT_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_watch_reply_wait_hook() {
    let hook = WATCH_REPLY_WAIT_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

#[cfg(test)]
static PUMP_REOPEN_ADOPTED_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_pump_reopen_adopted_hook() {
    let hook = PUMP_REOPEN_ADOPTED_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

#[cfg(test)]
static PUMP_TAKE_OK_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_pump_take_ok_hook() {
    let hook = PUMP_TAKE_OK_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

#[cfg(test)]
static LIVE_INVALIDATED_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

#[cfg(test)]
fn fire_live_invalidated_hook() {
    let hook = LIVE_INVALIDATED_HOOK.lock().unwrap().take();
    if let Some(f) = hook {
        f();
    }
}

#[cfg(test)]
type LostCloseHook = Box<dyn Fn(&str) + Send + Sync>;

#[cfg(test)]
static LOST_PENDING_CLOSE_HOOK: Mutex<Option<LostCloseHook>> = Mutex::new(None);

fn log_lost_pending_close(host: &str, sid: &str) {
    let msg = format!(
        "agent bus: screen mux lost pending close of input session {sid} on {host}: handle gone and closer refused"
    );
    #[cfg(test)]
    if let Some(hook) = LOST_PENDING_CLOSE_HOOK.lock().unwrap().as_ref() {
        hook(&msg);
    }
    eprintln!("{msg}");
}

#[derive(Default)]
struct MuxInputQueue {
    items: VecDeque<MuxQueued>,
    bytes: usize,
    paused: bool,
    closed: bool,
}

impl MuxInputQueue {
    fn next(&mut self) -> (Vec<MuxQueued>, Option<MuxQueued>) {
        if self.items.front().is_some_and(|f| !f.is_item()) {
            return (Vec::new(), self.items.pop_front());
        }
        let mut batch = Vec::new();
        let mut bytes = 0;
        while let Some(f) = self.items.front() {
            if !f.is_item()
                || batch.len() >= MAX_INPUT_ITEMS
                || (!batch.is_empty() && bytes + f.size() > MAX_INPUT_BATCH)
            {
                break;
            }
            bytes += f.size();
            batch.push(self.items.pop_front().unwrap());
        }
        self.bytes = self.bytes.saturating_sub(bytes);
        (batch, None)
    }
}

struct MuxInput {
    handle: u32,
    epoch: u64,
    queue: Arc<(Mutex<MuxInputQueue>, Condvar)>,
    cancel: CancelFn,
    session_id: Arc<Mutex<String>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl MuxInput {
    #[allow(clippy::too_many_arguments)]
    fn start(
        handle: u32,
        epoch: u64,
        bridge: Arc<MuxBridge>,
        shared: std::sync::Weak<HandleShared>,
        target: MuxTarget,
        conn_viewer: Arc<ConnViewer>,
        from: String,
        bus: BusHandle,
        session: String,
        watched: bool,
        lease_recall: bool,
        paused: bool,
        role_write: Arc<Mutex<()>>,
        role: Arc<Mutex<HandleRole>>,
        w: ConnWriter,
    ) -> anyhow::Result<Arc<Self>> {
        let queue = Arc::new((
            Mutex::new(MuxInputQueue {
                paused,
                ..Default::default()
            }),
            Condvar::new(),
        ));
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let session_id = Arc::new(Mutex::new(session.clone()));

        let mut pump = MuxInputPump {
            handle,
            epoch,
            bridge,
            shared,
            target,
            conn_viewer,
            from,
            bus,
            session,
            session_id: Arc::clone(&session_id),
            watched,
            lease_recall,
            seq: 0,
            role_write,
            role,
            ctx,
            w,
            queue: Arc::clone(&queue),
        };
        let thread = std::thread::Builder::new()
            .name(format!("screen-mux-in-{handle}"))
            .spawn(move || pump.run())
            .map_err(|e| anyhow::anyhow!("spawning mux input thread: {e}"))?;

        Ok(Arc::new(Self {
            handle,
            epoch,
            queue,
            cancel,
            session_id,
            thread: Mutex::new(Some(thread)),
        }))
    }

    fn unpause(&self) {
        let (lock, cv) = &*self.queue;
        let mut q = lock.lock().unwrap();
        if q.paused {
            q.paused = false;
            cv.notify_all();
        }
    }

    fn push_bytes(&self, shared: &HandleShared, w: &ConnWriter, bytes: &[u8]) {
        for chunk in bytes.chunks(MAX_INPUT_BATCH) {
            self.push(shared, w, MuxQueued::Bytes(chunk.to_vec()));
        }
    }

    fn push(&self, shared: &HandleShared, w: &ConnWriter, q: MuxQueued) {
        let mut cur_input: Option<Arc<MuxInput>> = None;
        let mut pending = q;
        loop {
            let input: &MuxInput = cur_input.as_deref().unwrap_or(self);
            let (lock, cv) = &*input.queue;
            let mut queue = lock.lock().unwrap();
            if queue.closed {
                drop(queue);
                if let MuxQueued::Release { req, restore } = pending {
                    if let Some(newer) = handle_closed_release(
                        Some(shared),
                        &shared.role_write,
                        &shared.role,
                        input.epoch,
                        w,
                        req,
                    ) {
                        cur_input = Some(newer);
                        pending = MuxQueued::Release { req, restore };
                        continue;
                    }
                    return;
                }
                match pending.req() {
                    Some(req) => {
                        let _ = w.reply_err(req, "unavailable", "terminal handle is not live");
                    }
                    None => {
                        let _ = w.write_event_error(
                            input.handle,
                            "unavailable",
                            "terminal handle is not live",
                        );
                    }
                }
                return;
            }
            if queue.items.len() >= MAX_QUEUE_ITEMS
                || queue.bytes + pending.size() > MAX_QUEUE_BYTES
            {
                drop(queue);
                let msg = format!(
                    "input queue exceeded {MAX_QUEUE_BYTES} bytes or {MAX_QUEUE_ITEMS} items: dropped"
                );
                match pending.req() {
                    Some(req) => {
                        let _ = w.reply_err(req, "input_full", &msg);
                    }
                    None => {
                        let _ = w.write_event_error(input.handle, "input_full", &msg);
                    }
                }
                return;
            }
            queue.bytes += pending.size();
            queue.items.push_back(pending);
            cv.notify_one();
            return;
        }
    }

    /// Non-blocking signal to stop the pump (safe to call from the alive thread).
    fn signal_stop(&self) {
        self.cancel.cancel();
        let (lock, cv) = &*self.queue;
        lock.lock().unwrap().closed = true;
        cv.notify_all();
    }

    /// Signals stop, joins the pump thread (called only from the owning
    /// `HandleActor` thread), and returns the latest remote input session id.
    fn join_and_take_session(&self) -> String {
        self.signal_stop();
        let thread = self.thread.lock().unwrap().take();
        if let Some(t) = thread {
            let _ = t.join();
        }
        std::mem::take(&mut *self.session_id.lock().unwrap())
    }
}

/// Whether a `MuxInputPump`'s live epoch still owns `shared.role`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EpochStatus {
    /// Current live handle matches `self.epoch` and `!self.ctx.is_done()`.
    Current,
    /// Handle was invalidated (`live == None`) or `self.ctx` was canceled while
    /// still at `self.epoch` (no newer live epoch owns `shared.role` yet).
    StoppingOwnEpoch,
    /// `HandleShared` was dropped or a newer live epoch owns `shared.role`.
    Superseded,
}

struct MuxInputPump {
    handle: u32,
    epoch: u64,
    bridge: Arc<MuxBridge>,
    shared: std::sync::Weak<HandleShared>,
    target: MuxTarget,
    conn_viewer: Arc<ConnViewer>,
    from: String,
    bus: BusHandle,
    session: String,
    session_id: Arc<Mutex<String>>,
    watched: bool,
    lease_recall: bool,
    seq: u64,
    role_write: Arc<Mutex<()>>,
    role: Arc<Mutex<HandleRole>>,
    ctx: Context,
    w: ConnWriter,
    queue: Arc<(Mutex<MuxInputQueue>, Condvar)>,
}

fn pump_recall_is_transient_flap(
    ctx: &Context,
    bridge: &MuxBridge,
    host: &str,
    err: &anyhow::Error,
) -> bool {
    ctx.is_done()
        || agent_bus::is_canceled(err)
        || agent_bus::is_no_bus(err)
        || bridge.is_local_bus_down()
        || !bridge.is_host_up(host)
}

impl MuxInputPump {
    fn run(&mut self) {
        let queue = Arc::clone(&self.queue);
        let (lock, cv) = &*queue;
        let mut last = Instant::now();
        loop {
            let mut q = lock.lock().unwrap();
            while !q.closed && (q.paused || q.items.is_empty()) {
                if q.paused || self.watched {
                    // Wait until unpaused, and for watched sessions rely on the
                    // bridge's viewer liveliness token (never send 20 s keepalives).
                    q = cv.wait(q).unwrap();
                } else {
                    let left = UNWATCHED_KEEPALIVE.saturating_sub(last.elapsed());
                    if left.is_zero() {
                        break;
                    }
                    q = cv.wait_timeout(q, left).unwrap().0;
                }
            }
            if q.closed {
                let leftover: Vec<MuxQueued> = q.items.drain(..).collect();
                q.bytes = 0;
                drop(q);
                let mut rest = Vec::with_capacity(leftover.len());
                for item in leftover {
                    if let MuxQueued::Release { req, restore } = item {
                        let shared_up = self.shared.upgrade();
                        if let Some(newer) = handle_closed_release(
                            shared_up.as_deref(),
                            &self.role_write,
                            &self.role,
                            self.epoch,
                            &self.w,
                            req,
                        ) && let Some(shared) = shared_up
                        {
                            newer.push(&shared, &self.w, MuxQueued::Release { req, restore });
                        }
                    } else {
                        rest.push(item);
                    }
                }
                answer_unavailable(&self.w, self.handle, &rest, "terminal handle is not live");
                return;
            }
            let (batch, one) = q.next();
            drop(q);
            last = Instant::now();
            match one {
                Some(MuxQueued::Take { req, opts }) => self.do_take(req, opts),
                Some(MuxQueued::Resize { req, cols, rows }) => self.do_resize(req, cols, rows),
                Some(MuxQueued::Release { req, restore }) => self.do_release(req, restore),
                Some(MuxQueued::Viewport { req, cols, rows }) => self.do_viewport(req, cols, rows),
                _ => self.send_batch(&batch),
            }
            if let Some(shared) = self.shared.upgrade() {
                shared.flush_pending_closes(&self.bridge, &self.bus.client);
            }
        }
    }

    fn send_batch(&mut self, batch: &[MuxQueued]) {
        let items: Vec<InputItem> = batch.iter().map(MuxQueued::to_item).collect();
        let res = if self.session.is_empty() {
            match self.reopen() {
                Ok(()) => {
                    self.seq += 1;
                    self.send_once(self.seq, &items)
                }
                Err(e) => Err(e),
            }
        } else {
            self.seq += 1;
            let r = self.send_once(self.seq, &items);
            if let Err(e) = &r
                && !self.ctx.is_done()
                && !is_ambiguous(e)
                && is_no_input_session_error(e)
            {
                match self.reopen() {
                    Ok(()) => {
                        self.seq += 1;
                        self.send_once(self.seq, &items)
                    }
                    Err(e) => Err(e),
                }
            } else {
                r
            }
        };
        if let Ok(s) = &res {
            self.note_sent_role(s);
        }
        let why = match &res {
            Ok(s) => s
                .failed
                .as_ref()
                .map(|f| format!("item {} was refused: {}", f.item, f.code)),
            Err(e) => Some(sanitize_one_line(&format!("{e:#}"))),
        };
        // Drain queued items BEFORE replying to the failed batch (friction #85).
        let dropped = if why.is_some() {
            let mut q = self.queue.0.lock().unwrap();
            q.bytes = 0;
            q.items.drain(..).collect()
        } else {
            Vec::new()
        };
        if !batch.is_empty() {
            self.answer(batch, &res);
        }
        if let Some(why) = why {
            if self.ctx.is_done() {
                answer_unavailable(
                    &self.w,
                    self.handle,
                    &dropped,
                    "terminal handle is not live",
                );
            } else {
                answer_not_sent(&self.w, self.handle, &dropped, &why);
            }
        }
    }

    fn note_sent_role(&self, s: &InputSent) {
        let _wg = self.role_write.lock().unwrap();
        let emit = {
            let shared_up = self.shared.upgrade();
            let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
            if !matches!(self.epoch_status(live_guard.as_ref()), EpochStatus::Current) {
                return;
            }
            let mut r = self.role.lock().unwrap();
            let gen_changed =
                s.generation > 0 && r.tracker.generation > 0 && s.generation > r.tracker.generation;
            if gen_changed {
                r.saved_lease = None;
            }
            let em =
                r.tracker
                    .finish_send(s.generation, s.conn, s.owner_seq, s.owner, &s.role_reason);
            if em.as_ref().is_some_and(|e| !e.owner)
                || (!r.tracker.truth_owner && s.owner == Some(false))
            {
                r.saved_lease = None;
            }
            em
        };
        if let Some(em) = emit {
            let _ = self.w.write_frame(&encode_role_event(
                self.handle,
                em.role_str(),
                em.reason.as_deref(),
            ));
        }
    }

    fn do_take(&mut self, req: u64, opts: InputTake) {
        if opts.recall && !self.lease_recall {
            let _ = self.w.reply_err(
                req,
                "unsupported",
                "serving host or its termd lacks feature \"lease_recall\"",
            );
            return;
        }
        let rpc_guard = InFlightRpcGuard::begin(&self.role, InFlightRoleRpc::Take);
        let want_transient = opts.transient;
        let res = self.with_session(|bus, ctx, host, sid| {
            bus.client.input_take_with(ctx, host, sid, opts.clone())
        });
        match res {
            Ok(sz) if sz.owned.is_some() => {
                // `OwnerInfo` carries no `owner_seq`; never use it to set role.
                let owned = sz.owned.unwrap();
                let role_write = Arc::clone(&self.role_write);
                let wg = role_write.lock().unwrap();
                let follow_up = {
                    let shared_up = self.shared.upgrade();
                    let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                    let status = self.epoch_status(live_guard.as_ref());
                    let mut r = self.role.lock().unwrap();
                    match status {
                        EpochStatus::Current => {
                            rpc_guard.finish(&mut r);
                            let em = r.tracker.finish_take_err();
                            if em.as_ref().is_some_and(|e| !e.owner) {
                                r.saved_lease = None;
                            }
                            Some(em)
                        }
                        EpochStatus::StoppingOwnEpoch => {
                            rpc_guard.finish(&mut r);
                            r.tracker.reset_unreconciled_truth();
                            None
                        }
                        EpochStatus::Superseded => {
                            rpc_guard.disarm();
                            None
                        }
                    }
                };
                let Some(follow_up) = follow_up else {
                    drop(wg);
                    let _ = self
                        .w
                        .reply_err(req, "unavailable", "terminal handle is not live");
                    return;
                };
                let mut frames = frame::encode_json(
                    ty::REPLY,
                    0,
                    &owned_reply_json(req, &owned.message, owned.owner.as_ref()),
                );
                if let Some(em) = follow_up {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                let _ = self.w.write_frame(&frames);
                drop(wg);
            }
            Ok(sz) => {
                #[cfg(test)]
                fire_pump_take_ok_hook();
                let role_write = Arc::clone(&self.role_write);
                let wg = role_write.lock().unwrap();
                let adopted = {
                    let shared_up = self.shared.upgrade();
                    let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                    let status = self.epoch_status(live_guard.as_ref());
                    let mut r = self.role.lock().unwrap();
                    match status {
                        EpochStatus::Current => {
                            rpc_guard.finish(&mut r);
                            Ok(r.adopt_take_reply(&sz, want_transient))
                        }
                        EpochStatus::StoppingOwnEpoch => {
                            rpc_guard.finish(&mut r);
                            r.tracker.reset_unreconciled_truth();
                            Err(status)
                        }
                        EpochStatus::Superseded => {
                            rpc_guard.disarm();
                            Err(status)
                        }
                    }
                };
                let follow_up = match adopted {
                    Ok(follow_up) => follow_up,
                    Err(status) => {
                        // Handle was invalidated, superseded, or canceled while
                        // `take` was in flight: never adopt `saved_lease` or write
                        // `REPLY own`, leave the session for `HandleActor`'s
                        // `join_and_take_session` + `record_pending_close` when
                        // `StoppingOwnEpoch` (closing from the pump only when
                        // `Superseded`), and answer `unavailable`.
                        drop(wg);
                        self.maybe_close_stale_session(status);
                        let _ = self
                            .w
                            .reply_err(req, "unavailable", "terminal handle is not live");
                        return;
                    }
                };
                let mut frames = frame::encode_json(ty::REPLY, 0, &take_reply_json(req, &sz));
                if let Some(em) = follow_up {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                let _ = self.w.write_frame(&frames);
                drop(wg);
            }
            Err(e) => {
                let msg = sanitize_one_line(&format!("{e:#}"));
                let code = self.live_input_err_code(&e);
                let role_write = Arc::clone(&self.role_write);
                let wg = role_write.lock().unwrap();
                let follow_up = {
                    let shared_up = self.shared.upgrade();
                    let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                    let status = self.epoch_status(live_guard.as_ref());
                    let mut r = self.role.lock().unwrap();
                    match status {
                        EpochStatus::Current => {
                            rpc_guard.finish(&mut r);
                            let em = r.tracker.finish_take_err();
                            if em.as_ref().is_some_and(|e| !e.owner) {
                                r.saved_lease = None;
                            }
                            Some(em)
                        }
                        EpochStatus::StoppingOwnEpoch => {
                            rpc_guard.finish(&mut r);
                            r.tracker.reset_unreconciled_truth();
                            None
                        }
                        EpochStatus::Superseded => {
                            rpc_guard.disarm();
                            None
                        }
                    }
                };
                let Some(follow_up) = follow_up else {
                    drop(wg);
                    let _ = self
                        .w
                        .reply_err(req, "unavailable", "terminal handle is not live");
                    return;
                };
                let mut frames = if code == "owned" {
                    frame::encode_json(ty::REPLY, 0, &owned_reply_json(req, &msg, None))
                } else {
                    frame::encode_json(
                        ty::REPLY,
                        0,
                        &json!({"req": req, "ok": false, "error": {"code": code, "message": clip(&msg)}}),
                    )
                };
                if let Some(em) = follow_up {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                let _ = self.w.write_frame(&frames);
                drop(wg);
            }
        }
    }

    fn do_resize(&mut self, req: u64, cols: u16, rows: u16) {
        let (start_gen, start_seq) = {
            let r = self.role.lock().unwrap();
            (r.tracker.generation, r.tracker.owner_seq)
        };
        let res = self.with_session(|bus, ctx, host, sid| {
            bus.client.input_resize(ctx, host, sid, cols, rows)
        });
        match res {
            Ok(sz) => {
                let role_write = Arc::clone(&self.role_write);
                let wg = role_write.lock().unwrap();
                let emit = {
                    let shared_up = self.shared.upgrade();
                    let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                    if !matches!(self.epoch_status(live_guard.as_ref()), EpochStatus::Current) {
                        drop(live_guard);
                        drop(wg);
                        let _ = self
                            .w
                            .reply_err(req, "unavailable", "terminal handle is not live");
                        return;
                    }
                    let mut r = self.role.lock().unwrap();
                    let (applied, em) =
                        r.tracker
                            .finish_resize(sz.generation, sz.conn, sz.owner_seq);
                    if applied && let Some(sl) = r.saved_lease.as_mut() {
                        sl.cols = Some(sz.cols);
                        sl.rows = Some(sz.rows);
                    }
                    em
                };
                let mut frames = Vec::new();
                if let Some(em) = emit {
                    frames.extend_from_slice(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                frames.extend_from_slice(&frame::encode_json(
                    ty::REPLY,
                    0,
                    &json!({"req": req, "ok": true}),
                ));
                let _ = self.w.write_frame(&frames);
                drop(wg);
            }
            Err(e) => {
                if self.ctx.is_done() {
                    let _ = self
                        .w
                        .reply_err(req, "unavailable", "terminal handle is not live");
                    return;
                }
                let code = self.live_input_err_code(&e);
                let msg = sanitize_one_line(&format!("{e:#}"));
                if code == "not_owner" {
                    let role_write = Arc::clone(&self.role_write);
                    let wg = role_write.lock().unwrap();
                    {
                        let shared_up = self.shared.upgrade();
                        let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                        if !matches!(self.epoch_status(live_guard.as_ref()), EpochStatus::Current) {
                            drop(live_guard);
                            drop(wg);
                            let _ =
                                self.w
                                    .reply_err(req, "unavailable", "terminal handle is not live");
                            return;
                        }
                        let mut r = self.role.lock().unwrap();
                        r.tracker.finish_resize_not_owner(start_gen, start_seq);
                        if !r.tracker.truth_owner {
                            r.saved_lease = None;
                        }
                    }
                    let _ = self.w.reply_err(req, code, &msg);
                    drop(wg);
                } else {
                    let _ = self.w.reply_err(req, code, &msg);
                }
            }
        }
    }

    fn route_closed_release(&self, req: u64, restore: Option<InputDims>) {
        let shared_up = self.shared.upgrade();
        if let Some(newer) = handle_closed_release(
            shared_up.as_deref(),
            &self.role_write,
            &self.role,
            self.epoch,
            &self.w,
            req,
        ) && let Some(shared) = shared_up
        {
            newer.push(&shared, &self.w, MuxQueued::Release { req, restore });
        }
    }

    fn do_release(&mut self, req: u64, restore: Option<InputDims>) {
        if self.ctx.is_done() {
            self.route_closed_release(req, restore);
            return;
        }
        // The wall explicitly asked to release, so drop `saved_lease` up front
        // and never recall it (neither during an in-flight reopen nor after a
        // failed reply).
        let rpc_guard = InFlightRpcGuard::begin(&self.role, InFlightRoleRpc::Release);
        let was_owner = {
            let mut r = self.role.lock().unwrap();
            r.saved_lease = None;
            r.tracker.client_owner
        };
        let res = if self.session.is_empty() {
            let reopened = self.reopen_inner(was_owner);
            if was_owner {
                let role_write = Arc::clone(&self.role_write);
                let wg = role_write.lock().unwrap();
                let superseded = {
                    let shared_up = self.shared.upgrade();
                    let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                    let status = self.epoch_status(live_guard.as_ref());
                    let mut r = self.role.lock().unwrap();
                    match status {
                        EpochStatus::Current | EpochStatus::StoppingOwnEpoch => {
                            rpc_guard.finish(&mut r);
                            r.tracker.clear_for_release();
                            r.saved_lease = None;
                            r.pending_demote_reason = None;
                            false
                        }
                        EpochStatus::Superseded => {
                            rpc_guard.disarm();
                            true
                        }
                    }
                };
                if superseded {
                    drop(wg);
                    self.route_closed_release(req, restore);
                    return;
                }
                let _ = self.w.write_json(
                    ty::REPLY,
                    &json!({"req": req, "ok": true, "role": "attach"}),
                );
                drop(wg);
                return;
            }
            match reopened {
                Ok(()) => self.bus.client.input_release_with(
                    &self.ctx,
                    &self.target.link.host,
                    &self.session,
                    restore,
                ),
                Err(e) => Err(e),
            }
        } else {
            match self.bus.client.input_release_with(
                &self.ctx,
                &self.target.link.host,
                &self.session,
                restore,
            ) {
                Err(e) if !self.ctx.is_done() && is_no_input_session_error(&e) => {
                    // Reopen the attach session (with `saved_lease` already cleared
                    // so it never recalls). If we owned the terminal, termd already
                    // restored/released it when the old input session ended.
                    let reopened = self.reopen_inner(was_owner);
                    if was_owner {
                        let role_write = Arc::clone(&self.role_write);
                        let wg = role_write.lock().unwrap();
                        let superseded = {
                            let shared_up = self.shared.upgrade();
                            let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                            let status = self.epoch_status(live_guard.as_ref());
                            let mut r = self.role.lock().unwrap();
                            match status {
                                EpochStatus::Current | EpochStatus::StoppingOwnEpoch => {
                                    rpc_guard.finish(&mut r);
                                    r.tracker.clear_for_release();
                                    r.saved_lease = None;
                                    r.pending_demote_reason = None;
                                    false
                                }
                                EpochStatus::Superseded => {
                                    rpc_guard.disarm();
                                    true
                                }
                            }
                        };
                        if superseded {
                            drop(wg);
                            self.route_closed_release(req, restore);
                            return;
                        }
                        let _ = self.w.write_json(
                            ty::REPLY,
                            &json!({"req": req, "ok": true, "role": "attach"}),
                        );
                        drop(wg);
                        return;
                    }
                    match reopened {
                        Ok(()) => self.bus.client.input_release_with(
                            &self.ctx,
                            &self.target.link.host,
                            &self.session,
                            restore,
                        ),
                        Err(e) => Err(e),
                    }
                }
                r => r,
            }
        };
        match res {
            Ok(sz) => {
                let role_write = Arc::clone(&self.role_write);
                let wg = role_write.lock().unwrap();
                let superseded = {
                    let shared_up = self.shared.upgrade();
                    let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                    let status = self.epoch_status(live_guard.as_ref());
                    let mut r = self.role.lock().unwrap();
                    match status {
                        EpochStatus::Current | EpochStatus::StoppingOwnEpoch => {
                            rpc_guard.finish(&mut r);
                            r.tracker
                                .finish_release(sz.generation, sz.conn, sz.owner_seq);
                            r.saved_lease = None;
                            r.pending_demote_reason = None;
                            false
                        }
                        EpochStatus::Superseded => {
                            rpc_guard.disarm();
                            true
                        }
                    }
                };
                if superseded {
                    drop(wg);
                    self.route_closed_release(req, restore);
                    return;
                }
                let _ = self.w.write_json(
                    ty::REPLY,
                    &json!({
                        "req": req,
                        "ok": true,
                        "role": "attach",
                        "cols": sz.cols,
                        "rows": sz.rows,
                    }),
                );
                drop(wg);
            }
            Err(e) => {
                if self.ctx.is_done() {
                    {
                        let shared_up = self.shared.upgrade();
                        let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                        let status = self.epoch_status(live_guard.as_ref());
                        let mut r = self.role.lock().unwrap();
                        match status {
                            EpochStatus::Current | EpochStatus::StoppingOwnEpoch => {
                                rpc_guard.finish(&mut r);
                                r.tracker.reset_unreconciled_truth();
                            }
                            EpochStatus::Superseded => {
                                rpc_guard.disarm();
                            }
                        }
                    }
                    self.route_closed_release(req, restore);
                    return;
                }
                let code = self.live_input_err_code(&e);
                let err_msg = sanitize_one_line(&format!("{e:#}"));
                if code == "not_owner" {
                    let role_write = Arc::clone(&self.role_write);
                    let wg = role_write.lock().unwrap();
                    let follow_up = {
                        let shared_up = self.shared.upgrade();
                        let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                        let status = self.epoch_status(live_guard.as_ref());
                        let mut r = self.role.lock().unwrap();
                        match status {
                            EpochStatus::Current => {
                                rpc_guard.finish(&mut r);
                                let em = r.tracker.finish_release_err(false);
                                if !r.tracker.truth_owner {
                                    r.saved_lease = None;
                                }
                                Some(em)
                            }
                            EpochStatus::StoppingOwnEpoch => {
                                rpc_guard.finish(&mut r);
                                r.tracker.reset_unreconciled_truth();
                                None
                            }
                            EpochStatus::Superseded => {
                                rpc_guard.disarm();
                                None
                            }
                        }
                    };
                    let Some(follow_up) = follow_up else {
                        drop(wg);
                        self.route_closed_release(req, restore);
                        return;
                    };
                    let mut frames = frame::encode_json(
                        ty::REPLY,
                        0,
                        &json!({"req": req, "ok": false, "error": {"code": code, "message": clip(&err_msg)}}),
                    );
                    if let Some(em) = follow_up {
                        frames.extend_from_slice(&encode_role_event(
                            self.handle,
                            em.role_str(),
                            em.reason.as_deref(),
                        ));
                    }
                    let _ = self.w.write_frame(&frames);
                    drop(wg);
                } else {
                    // The client explicitly asked to release, so never leave
                    // the session potentially owning with no token: clear
                    // ownership, close the session so termd restores on
                    // unsubscribe/EOF, reopen a fresh `attach` session, emit
                    // `EVENT role attach` if the client thought it was `own`,
                    // and still return the error reply.
                    let viewport = {
                        let mut r = self.role.lock().unwrap();
                        r.saved_lease = None;
                        r.pending_demote_reason = None;
                        r.viewport
                    };
                    let fresh_res = self.close_and_reopen_attach(viewport);
                    let role_write = Arc::clone(&self.role_write);
                    let wg = role_write.lock().unwrap();
                    let follow_up = {
                        let shared_up = self.shared.upgrade();
                        let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                        let status = self.epoch_status(live_guard.as_ref());
                        let mut r = self.role.lock().unwrap();
                        match status {
                            EpochStatus::Current => {
                                rpc_guard.finish(&mut r);
                                match &fresh_res {
                                    Ok((g, c, s)) => r.tracker.on_input_opened(*g, *c, *s),
                                    Err(_) => r.tracker.clear_live_conn(),
                                }
                                r.saved_lease = None;
                                r.pending_demote_reason = None;
                                Ok(r.tracker.finish_release_err(true))
                            }
                            EpochStatus::StoppingOwnEpoch => {
                                rpc_guard.finish(&mut r);
                                r.tracker.reset_unreconciled_truth();
                                Err(status)
                            }
                            EpochStatus::Superseded => {
                                rpc_guard.disarm();
                                Err(status)
                            }
                        }
                    };
                    let follow_up = match follow_up {
                        Ok(follow_up) => follow_up,
                        Err(status) => {
                            drop(wg);
                            self.maybe_close_stale_session(status);
                            self.route_closed_release(req, restore);
                            return;
                        }
                    };
                    let mut frames = Vec::new();
                    if let Some(em) = follow_up {
                        frames.extend_from_slice(&encode_role_event(
                            self.handle,
                            em.role_str(),
                            em.reason.as_deref(),
                        ));
                    }
                    frames.extend_from_slice(&frame::encode_json(
                        ty::REPLY,
                        0,
                        &json!({"req": req, "ok": false, "error": {"code": code, "message": clip(&err_msg)}}),
                    ));
                    let _ = self.w.write_frame(&frames);
                    drop(wg);
                }
            }
        }
    }

    fn do_viewport(&mut self, req: u64, cols: u16, rows: u16) {
        self.role.lock().unwrap().viewport = Some(InputDims { cols, rows });
        let res = self.with_session(|bus, ctx, host, sid| {
            bus.client.input_viewport(ctx, host, sid, cols, rows)
        });
        match res {
            Ok(()) => {
                let _ = self
                    .w
                    .write_json(ty::REPLY, &json!({"req": req, "ok": true}));
            }
            Err(e) => {
                if self.ctx.is_done() {
                    let _ = self
                        .w
                        .reply_err(req, "unavailable", "terminal handle is not live");
                    return;
                }
                let _ = self.w.reply_err(
                    req,
                    self.live_input_err_code(&e),
                    &sanitize_one_line(&format!("{e:#}")),
                );
            }
        }
    }

    fn with_session<T>(
        &mut self,
        f: impl Fn(&BusHandle, &Context, &str, &str) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        if self.ctx.is_done() {
            anyhow::bail!("terminal handle is not live");
        }
        if self.session.is_empty() {
            self.reopen()?;
        }
        match f(&self.bus, &self.ctx, &self.target.link.host, &self.session) {
            Err(e) if !self.ctx.is_done() && is_no_input_session_error(&e) => {
                self.reopen()?;
                f(&self.bus, &self.ctx, &self.target.link.host, &self.session)
            }
            r => r,
        }
    }

    fn send_once(&self, seq: u64, items: &[InputItem]) -> anyhow::Result<InputSent> {
        let mut unanswered = None;
        for _ in 0..=INPUT_SEND_RETRIES {
            if self.ctx.is_done() {
                anyhow::bail!("terminal handle is not live");
            }
            match self.bus.client.input_send(
                &self.ctx,
                &self.target.link.host,
                &self.session,
                seq,
                items.to_vec(),
            ) {
                Ok(s) => return Ok(s),
                Err(e) if self.ctx.is_done() => return Err(e),
                Err(e) if agent_bus::is_unanswered(&e) => unanswered = Some(e),
                Err(e) if unanswered.is_some() => {
                    return Err(anyhow::Error::new(MuxAmbiguous(format!("{e:#}"))));
                }
                Err(e) => return Err(e),
            }
        }
        let e = unanswered.expect("a try went unanswered");
        Err(anyhow::Error::new(MuxAmbiguous(format!("{e:#}"))))
    }

    /// Closes `self.session` using `bridge.close_ctx` (bounded by
    /// `CLOSE_RPC_BOUND`), logging on failure and falling back to the
    /// background closer. Keeps `self.session` / `self.session_id` intact
    /// unless the close succeeded or was accepted by the closer, so teardown
    /// (`join_and_take_session`) can still close it if `open_input` fails.
    fn close_current_session(&mut self) {
        let old = self.session.clone();
        if old.is_empty() {
            return;
        }
        let (c_ctx, c_cancel) = Context::with_timeout(&self.bridge.close_ctx, CLOSE_RPC_BOUND);
        let close_handed_off =
            match self
                .bus
                .client
                .input_close(&c_ctx, &self.target.link.host, &old)
            {
                Ok(()) => true,
                Err(ce) => {
                    eprintln!(
                        "agent bus: screen mux close of input session {old} on {} failed: {}",
                        self.target.link.host,
                        sanitize_one_line(&format!("{ce:#}"))
                    );
                    self.bridge.enqueue_close(
                        self.bus.client.clone(),
                        self.target.link.host.clone(),
                        CloseTarget::Input(old),
                    )
                }
            };
        c_cancel.cancel();
        if close_handed_off {
            self.session.clear();
            *self.session_id.lock().unwrap() = String::new();
        }
    }

    fn close_and_reopen_attach(
        &mut self,
        viewport: Option<InputDims>,
    ) -> anyhow::Result<(u64, u64, u64)> {
        self.close_current_session();
        let unclosed = (!self.session.is_empty()).then(|| self.session.clone());
        let viewer_id = self
            .conn_viewer
            .viewer_id_for(&self.bus, &self.target.link.host)?;
        let fresh = self
            .target
            .open_input(&self.bus, &self.ctx, &self.from, &viewer_id, viewport)?;
        if let Some(old_sid) = unclosed {
            if let Some(shared) = self.shared.upgrade() {
                shared.record_pending_close(None, Some(old_sid));
                // Flush immediately while live (event-driven, zero timer) so
                // an unclosed session doesn't wait for a host flap or exit.
                shared.flush_pending_closes(&self.bridge, &self.bus.client);
            } else if !self.bridge.enqueue_close(
                self.bus.client.clone(),
                self.target.link.host.clone(),
                CloseTarget::Input(old_sid.clone()),
            ) {
                log_lost_pending_close(&self.target.link.host, &old_sid);
            }
        }
        self.session = fresh.session.clone();
        *self.session_id.lock().unwrap() = fresh.session;
        self.watched = fresh.watched;
        self.lease_recall = fresh.lease_recall;
        self.seq = 0;
        Ok((fresh.generation, fresh.conn, fresh.owner_seq))
    }

    /// Classifies whether this pump's live epoch still owns `shared.role`.
    /// Must be called while holding `shared.live`.
    fn epoch_status(
        &self,
        live_guard: Option<&std::sync::MutexGuard<'_, Option<LiveHandle>>>,
    ) -> EpochStatus {
        let Some(g) = live_guard else {
            return EpochStatus::Superseded;
        };
        match g.as_ref() {
            Some(l) if l.epoch == self.epoch && !self.ctx.is_done() => EpochStatus::Current,
            Some(l) if l.epoch == self.epoch => EpochStatus::StoppingOwnEpoch,
            None => EpochStatus::StoppingOwnEpoch,
            Some(_) => EpochStatus::Superseded,
        }
    }

    /// Closes `self.session` directly from the pump ONLY when the handle is
    /// gone or superseded (`EpochStatus::Superseded`). On `StoppingOwnEpoch`,
    /// `HandleActor` is still alive and owns teardown via `join_and_take_session`
    /// plus `record_pending_close` / `finish_live_resources`, so leaving
    /// `self.session_id` intact avoids blocking `join` for `CLOSE_RPC_BOUND`
    /// and prevents a failing background close from dropping the session id
    /// before it reaches `pending_closes`.
    fn maybe_close_stale_session(&mut self, status: EpochStatus) {
        if matches!(status, EpochStatus::Superseded) {
            self.close_current_session();
        }
    }

    fn finish_reopen_err(&self, rpc_guard: InFlightRpcGuard, suppress_emit: bool) {
        let role_write = Arc::clone(&self.role_write);
        let _wg = role_write.lock().unwrap();
        let emit = {
            let shared_up = self.shared.upgrade();
            let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
            let status = self.epoch_status(live_guard.as_ref());
            let mut r = self.role.lock().unwrap();
            match status {
                EpochStatus::Current => {
                    rpc_guard.finish(&mut r);
                    if r.tracker.rpc_in_flight.is_none() {
                        let em = r.tracker.reconcile_client();
                        if em.as_ref().is_some_and(|e| !e.owner) {
                            r.saved_lease = None;
                        }
                        em
                    } else {
                        None
                    }
                }
                EpochStatus::StoppingOwnEpoch => {
                    rpc_guard.finish(&mut r);
                    r.tracker.reset_unreconciled_truth();
                    None
                }
                EpochStatus::Superseded => {
                    rpc_guard.disarm();
                    None
                }
            }
        };
        if !suppress_emit && let Some(em) = emit {
            let _ = self.w.write_frame(&encode_role_event(
                self.handle,
                em.role_str(),
                em.reason.as_deref(),
            ));
        }
    }

    fn reopen(&mut self) -> anyhow::Result<()> {
        self.reopen_inner(false)
    }

    fn reopen_inner(&mut self, suppress_emit: bool) -> anyhow::Result<()> {
        let rpc_guard = InFlightRpcGuard::begin(&self.role, InFlightRoleRpc::Reopen);
        let (viewport, saved_lease) = {
            let r = self.role.lock().unwrap();
            (r.viewport, r.saved_lease.clone())
        };
        let viewer_id = match self
            .conn_viewer
            .viewer_id_for(&self.bus, &self.target.link.host)
        {
            Ok(id) => id,
            Err(e) => {
                self.finish_reopen_err(rpc_guard, suppress_emit);
                return Err(e);
            }
        };
        let opened = match self
            .target
            .open_input(&self.bus, &self.ctx, &self.from, &viewer_id, viewport)
        {
            Ok(o) => o,
            Err(e) => {
                self.finish_reopen_err(rpc_guard, suppress_emit);
                return Err(e);
            }
        };
        self.session = opened.session.clone();
        *self.session_id.lock().unwrap() = opened.session;
        self.watched = opened.watched;
        self.lease_recall = opened.lease_recall;
        self.seq = 0;

        if let Some(sl) = saved_lease {
            if opened.lease_recall && opened.generation > 0 && opened.generation == sl.generation {
                match self.bus.client.input_take_with(
                    &self.ctx,
                    &self.target.link.host,
                    &self.session,
                    InputTake {
                        cols: sl.cols,
                        rows: sl.rows,
                        if_vacant: true,
                        transient: true,
                        lease: Some(sl.lease.clone()),
                        recall: true,
                    },
                ) {
                    Ok(sz) if sz.owned.is_none() => {
                        let exact_lease = !sz.lease.is_empty()
                            && sz.lease == sl.lease
                            && (sz.generation == 0 || sz.generation == sl.generation);
                        // Adopt under `role_write -> shared.live -> shared.role`
                        // (same lock order as `try_reopen` and
                        // `clear_role_if_current`) so a concurrent same-epoch
                        // closed-queue `Release` or teardown cannot race
                        // adoption or invert `EVENT role own` with `REPLY attach`.
                        enum RecallAdopt {
                            Adopted(Option<RoleEmit>),
                            StaleEpoch(EpochStatus),
                            Rejected(Option<RoleEmit>),
                        }
                        let role_write = Arc::clone(&self.role_write);
                        let mut wg = Some(role_write.lock().unwrap());
                        let decision = {
                            let shared_up = self.shared.upgrade();
                            let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                            let status = self.epoch_status(live_guard.as_ref());
                            let mut r = self.role.lock().unwrap();
                            let still_wanted = r
                                .saved_lease
                                .as_ref()
                                .is_some_and(|cur| cur.lease == sl.lease);
                            match status {
                                EpochStatus::StoppingOwnEpoch => {
                                    // Handle was invalidated or stopping: reset unreconciled
                                    // truth without changing client_owner or saved_lease, and
                                    // leave the session for `HandleActor::join_and_take_session`.
                                    rpc_guard.finish(&mut r);
                                    r.tracker.reset_unreconciled_truth();
                                    RecallAdopt::StaleEpoch(status)
                                }
                                EpochStatus::Superseded => {
                                    // Handle gone or superseded by a newer live epoch: leave
                                    // `role` untouched and close this stale recalled session.
                                    rpc_guard.disarm();
                                    RecallAdopt::StaleEpoch(status)
                                }
                                EpochStatus::Current if exact_lease && still_wanted => {
                                    let g = if sz.generation > 0 {
                                        sz.generation
                                    } else {
                                        opened.generation
                                    };
                                    let conn = if sz.conn > 0 { sz.conn } else { opened.conn };
                                    let seq = if sz.owner_seq > 0 {
                                        sz.owner_seq
                                    } else {
                                        opened.owner_seq
                                    };
                                    let is_transient = sz.transient.unwrap_or(true);
                                    let (adopted, em) = r.tracker.finish_reopen(
                                        true,
                                        g,
                                        conn,
                                        seq,
                                        is_transient,
                                        None,
                                    );
                                    rpc_guard.finish(&mut r);
                                    if adopted {
                                        r.pending_demote_reason = None;
                                        r.saved_lease = Some(SavedLease {
                                            lease: sz.lease.clone(),
                                            generation: g,
                                            cols: (sz.cols > 0).then_some(sz.cols).or(sl.cols),
                                            rows: (sz.rows > 0).then_some(sz.rows).or(sl.rows),
                                        });
                                    } else {
                                        r.saved_lease = None;
                                    }
                                    RecallAdopt::Adopted(em)
                                }
                                EpochStatus::Current => {
                                    let max_gen = opened.generation.max(sz.generation);
                                    let max_seq = opened.owner_seq.max(sz.owner_seq);
                                    let reason = (sz.generation > 0
                                        && sz.generation != sl.generation)
                                        .then_some("upgrade");
                                    r.saved_lease = None;
                                    // Keep `input_conn` cleared (`conn = 0`) until
                                    // `input_release_with` / fresh attach confirms
                                    // this session is genuinely `attach`.
                                    let (_, em) = r
                                        .tracker
                                        .finish_reopen(false, max_gen, 0, max_seq, false, reason);
                                    rpc_guard.finish(&mut r);
                                    RecallAdopt::Rejected(em)
                                }
                            }
                        };
                        match decision {
                            RecallAdopt::Adopted(em) => {
                                #[cfg(test)]
                                fire_pump_reopen_adopted_hook();
                                if !suppress_emit && let Some(em) = em {
                                    let _ = self.w.write_frame(&encode_role_event(
                                        self.handle,
                                        em.role_str(),
                                        em.reason.as_deref(),
                                    ));
                                }
                                drop(wg);
                                return Ok(());
                            }
                            RecallAdopt::StaleEpoch(status) => {
                                drop(wg.take());
                                self.maybe_close_stale_session(status);
                                return Err(anyhow::anyhow!("terminal handle is not live"));
                            }
                            RecallAdopt::Rejected(em) => {
                                if !suppress_emit && let Some(em) = em {
                                    let _ = self.w.write_frame(&encode_role_event(
                                        self.handle,
                                        em.role_str(),
                                        em.reason.as_deref(),
                                    ));
                                }
                                // Drop `role_write` before any bus RPC.
                                drop(wg.take());
                                // Defensive check: returned lease doesn't match
                                // stored lease (or was released mid-flight);
                                // release immediately and, if release cannot be
                                // confirmed, close and reopen a fresh attach session.
                                match self.bus.client.input_release_with(
                                    &self.ctx,
                                    &self.target.link.host,
                                    &self.session,
                                    None,
                                ) {
                                    Ok(rel_sz) => {
                                        let g = if rel_sz.generation > 0 {
                                            rel_sz.generation
                                        } else {
                                            opened.generation
                                        };
                                        let c = if rel_sz.conn > 0 {
                                            rel_sz.conn
                                        } else {
                                            opened.conn
                                        };
                                        let s = opened.owner_seq.max(rel_sz.owner_seq);
                                        let shared_up = self.shared.upgrade();
                                        let live_guard =
                                            shared_up.as_ref().map(|s| s.live.lock().unwrap());
                                        if matches!(
                                            self.epoch_status(live_guard.as_ref()),
                                            EpochStatus::Current
                                        ) {
                                            self.role
                                                .lock()
                                                .unwrap()
                                                .tracker
                                                .on_input_opened(g, c, s);
                                        }
                                        return Ok(());
                                    }
                                    Err(_) => {
                                        let fresh_res = self.close_and_reopen_attach(viewport);
                                        let shared_up = self.shared.upgrade();
                                        let live_guard =
                                            shared_up.as_ref().map(|s| s.live.lock().unwrap());
                                        if matches!(
                                            self.epoch_status(live_guard.as_ref()),
                                            EpochStatus::Current
                                        ) {
                                            let mut r = self.role.lock().unwrap();
                                            match &fresh_res {
                                                Ok((g, c, s)) => {
                                                    r.tracker.on_input_opened(*g, *c, *s)
                                                }
                                                Err(_) => r.tracker.clear_live_conn(),
                                            }
                                        }
                                        return fresh_res.map(|_| ());
                                    }
                                }
                            }
                        }
                    }
                    Err(e)
                        if pump_recall_is_transient_flap(
                            &self.ctx,
                            &self.bridge,
                            &self.target.link.host,
                            &e,
                        ) =>
                    {
                        // Host or bus went away (possibly before `self.ctx` was
                        // canceled): clear unconfirmed live conn / truth owner,
                        // keep `saved_lease` so `HandleActor::try_reopen`
                        // decides on reconnect.
                        let mut r = self.role.lock().unwrap();
                        r.tracker.clear_live_conn();
                        r.tracker.transient = false;
                        rpc_guard.finish(&mut r);
                        drop(r);
                        if agent_bus::is_no_bus(&e) || self.bridge.is_local_bus_down() {
                            let _ = self.bridge.mark_local_bus_down(self.bus.session_id);
                        }
                        return Err(e);
                    }
                    Err(e) if agent_bus::is_unanswered(&e) => {
                        // Unanswered recall while the host and bus are still up:
                        // termd may have granted the lease before the reply was
                        // lost, so drop the token, close this session so termd
                        // ends any transient lease, reopen a fresh `attach`
                        // session, and emit `EVENT role attach`.
                        let stale = {
                            let role_write = Arc::clone(&self.role_write);
                            let _wg = role_write.lock().unwrap();
                            let em_res = {
                                let shared_up = self.shared.upgrade();
                                let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                                let status = self.epoch_status(live_guard.as_ref());
                                let mut r = self.role.lock().unwrap();
                                match status {
                                    EpochStatus::Current => {
                                        r.saved_lease = None;
                                        let (_, em) = r.tracker.finish_reopen(
                                            false,
                                            opened.generation,
                                            0,
                                            opened.owner_seq,
                                            false,
                                            None,
                                        );
                                        rpc_guard.finish(&mut r);
                                        Ok(em)
                                    }
                                    EpochStatus::StoppingOwnEpoch => {
                                        rpc_guard.finish(&mut r);
                                        r.tracker.reset_unreconciled_truth();
                                        Err(status)
                                    }
                                    EpochStatus::Superseded => {
                                        rpc_guard.disarm();
                                        Err(status)
                                    }
                                }
                            };
                            match em_res {
                                Ok(em) => {
                                    if !suppress_emit && let Some(em) = em {
                                        let _ = self.w.write_frame(&encode_role_event(
                                            self.handle,
                                            em.role_str(),
                                            em.reason.as_deref(),
                                        ));
                                    }
                                    None
                                }
                                Err(status) => Some(status),
                            }
                        };
                        if let Some(status) = stale {
                            self.maybe_close_stale_session(status);
                            return Err(anyhow::anyhow!("terminal handle is not live"));
                        }
                        let fresh_res = self.close_and_reopen_attach(viewport);
                        let shared_up = self.shared.upgrade();
                        let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                        if matches!(self.epoch_status(live_guard.as_ref()), EpochStatus::Current) {
                            let mut r = self.role.lock().unwrap();
                            match &fresh_res {
                                Ok((g, c, s)) => r.tracker.on_input_opened(*g, *c, *s),
                                Err(_) => r.tracker.clear_live_conn(),
                            }
                        }
                        return fresh_res.map(|_| ());
                    }
                    Ok(_) | Err(_) => {
                        // Answered refusal (`owned`, `no_lease`, `unsupported`,
                        // etc.): termd confirmed this session stays `attach`.
                        let role_write = Arc::clone(&self.role_write);
                        let wg = role_write.lock().unwrap();
                        let em_res = {
                            let shared_up = self.shared.upgrade();
                            let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                            let status = self.epoch_status(live_guard.as_ref());
                            let mut r = self.role.lock().unwrap();
                            match status {
                                EpochStatus::Current => {
                                    r.saved_lease = None;
                                    let (_, em) = r.tracker.finish_reopen(
                                        false,
                                        opened.generation,
                                        opened.conn,
                                        opened.owner_seq,
                                        false,
                                        None,
                                    );
                                    rpc_guard.finish(&mut r);
                                    Ok(em)
                                }
                                EpochStatus::StoppingOwnEpoch => {
                                    rpc_guard.finish(&mut r);
                                    r.tracker.reset_unreconciled_truth();
                                    Err(status)
                                }
                                EpochStatus::Superseded => {
                                    rpc_guard.disarm();
                                    Err(status)
                                }
                            }
                        };
                        let em = match em_res {
                            Ok(em) => em,
                            Err(status) => {
                                drop(wg);
                                self.maybe_close_stale_session(status);
                                return Err(anyhow::anyhow!("terminal handle is not live"));
                            }
                        };
                        if !suppress_emit && let Some(em) = em {
                            let _ = self.w.write_frame(&encode_role_event(
                                self.handle,
                                em.role_str(),
                                em.reason.as_deref(),
                            ));
                        }
                        drop(wg);
                        return Ok(());
                    }
                }
            } else {
                let reason = (opened.generation > 0
                    && sl.generation > 0
                    && opened.generation != sl.generation)
                    .then_some("upgrade");
                let role_write = Arc::clone(&self.role_write);
                let wg = role_write.lock().unwrap();
                let em_res = {
                    let shared_up = self.shared.upgrade();
                    let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                    let status = self.epoch_status(live_guard.as_ref());
                    let mut r = self.role.lock().unwrap();
                    match status {
                        EpochStatus::Current => {
                            r.saved_lease = None;
                            let (_, em) = r.tracker.finish_reopen(
                                false,
                                opened.generation,
                                opened.conn,
                                opened.owner_seq,
                                false,
                                reason,
                            );
                            rpc_guard.finish(&mut r);
                            Ok(em)
                        }
                        EpochStatus::StoppingOwnEpoch => {
                            rpc_guard.finish(&mut r);
                            r.tracker.reset_unreconciled_truth();
                            Err(status)
                        }
                        EpochStatus::Superseded => {
                            rpc_guard.disarm();
                            Err(status)
                        }
                    }
                };
                let em = match em_res {
                    Ok(em) => em,
                    Err(status) => {
                        drop(wg);
                        self.maybe_close_stale_session(status);
                        return Err(anyhow::anyhow!("terminal handle is not live"));
                    }
                };
                if !suppress_emit && let Some(em) = em {
                    let _ = self.w.write_frame(&encode_role_event(
                        self.handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                drop(wg);
                return Ok(());
            }
        }

        if suppress_emit {
            let shared_up = self.shared.upgrade();
            let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
            let status = self.epoch_status(live_guard.as_ref());
            let mut r = self.role.lock().unwrap();
            match status {
                EpochStatus::Current => {
                    r.tracker
                        .on_input_opened(opened.generation, opened.conn, opened.owner_seq);
                    rpc_guard.finish(&mut r);
                }
                EpochStatus::StoppingOwnEpoch => {
                    rpc_guard.finish(&mut r);
                    r.tracker.reset_unreconciled_truth();
                }
                EpochStatus::Superseded => {
                    rpc_guard.disarm();
                }
            }
        } else {
            let role_write = Arc::clone(&self.role_write);
            let wg = role_write.lock().unwrap();
            let em_res = {
                let shared_up = self.shared.upgrade();
                let live_guard = shared_up.as_ref().map(|s| s.live.lock().unwrap());
                let status = self.epoch_status(live_guard.as_ref());
                let mut r = self.role.lock().unwrap();
                match status {
                    EpochStatus::Current => {
                        let (_, em) = r.tracker.finish_reopen(
                            false,
                            opened.generation,
                            opened.conn,
                            opened.owner_seq,
                            false,
                            None,
                        );
                        rpc_guard.finish(&mut r);
                        Ok(em)
                    }
                    EpochStatus::StoppingOwnEpoch => {
                        rpc_guard.finish(&mut r);
                        r.tracker.reset_unreconciled_truth();
                        Err(status)
                    }
                    EpochStatus::Superseded => {
                        rpc_guard.disarm();
                        Err(status)
                    }
                }
            };
            let em = match em_res {
                Ok(em) => em,
                Err(status) => {
                    drop(wg);
                    self.maybe_close_stale_session(status);
                    return Err(anyhow::anyhow!("terminal handle is not live"));
                }
            };
            if let Some(em) = em {
                let _ = self.w.write_frame(&encode_role_event(
                    self.handle,
                    em.role_str(),
                    em.reason.as_deref(),
                ));
            }
            drop(wg);
        }
        Ok(())
    }

    fn handle_or_link_unavailable(&self, err: &anyhow::Error) -> bool {
        if self.ctx.is_done() {
            return true;
        }
        if agent_bus::is_no_bus(err) || self.bridge.is_local_bus_down() {
            self.bridge.mark_local_bus_down(self.bus.session_id);
            return true;
        }
        matches!(
            classify_unanswered(
                &self.bridge,
                &self.bus,
                &self.ctx,
                &self.target.link.host,
                err,
            ),
            UnansweredState::HostOffline
        )
    }

    fn live_input_err_code(&self, err: &anyhow::Error) -> &'static str {
        if let Some(code) = structured_remote_code(err, RemoteOpKind::Input) {
            return code;
        }
        if self.handle_or_link_unavailable(err) {
            "unavailable"
        } else {
            "failed"
        }
    }

    fn answer(&self, batch: &[MuxQueued], res: &anyhow::Result<InputSent>) {
        let sent = match res {
            Ok(s) => s,
            Err(e) => {
                let msg = sanitize_one_line(&format!("{e:#}"));
                let code = self.live_input_err_code(e);
                answer_batch_err(&self.w, self.handle, batch, code, &msg);
                return;
            }
        };
        let mut told = false;
        for (i, q) in batch.iter().enumerate() {
            let (code, msg) = match (&sent.failed, sent.written.get(i)) {
                (_, Some(n)) => {
                    if let Some(req) = q.req() {
                        let _ = self
                            .w
                            .write_json(ty::REPLY, &json!({"req": req, "ok": true, "written": n}));
                    }
                    continue;
                }
                (Some(f), None) if f.item == i => (f.code.clone(), f.message.clone()),
                (Some(f), None) => (
                    "not_sent".to_string(),
                    format!(
                        "not sent: item {} of its batch was refused ({})",
                        f.item, f.code
                    ),
                ),
                (None, None) => (
                    "not_sent".to_string(),
                    "not sent: host answered for fewer items".to_string(),
                ),
            };
            match q.req() {
                Some(req) => {
                    let _ = self.w.reply_err(req, &code, &msg);
                }
                None if !told => {
                    told = true;
                    let _ = self.w.write_event_error(self.handle, &code, &msg);
                }
                None => {}
            }
        }
    }
}

#[derive(Debug)]
struct MuxAmbiguous(String);

impl std::fmt::Display for MuxAmbiguous {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "it may have been typed: {}", self.0)
    }
}

impl std::error::Error for MuxAmbiguous {}

fn is_ambiguous(e: &anyhow::Error) -> bool {
    e.chain()
        .any(|c| c.downcast_ref::<MuxAmbiguous>().is_some())
}

fn answer_batch_err(w: &ConnWriter, handle: u32, items: &[MuxQueued], code: &str, msg: &str) {
    let mut told = false;
    for q in items {
        match q.req() {
            Some(req) => {
                let _ = w.reply_err(req, code, msg);
            }
            None if !told => {
                told = true;
                let _ = w.write_event_error(handle, code, msg);
            }
            None => {}
        }
    }
}

fn answer_unavailable(w: &ConnWriter, handle: u32, items: &[MuxQueued], msg: &str) {
    answer_batch_err(w, handle, items, "unavailable", msg);
}

fn answer_not_sent(w: &ConnWriter, handle: u32, items: &[MuxQueued], why: &str) {
    let msg = format!(
        "not sent: an earlier batch failed ({why}), and what was typed behind it was dropped"
    );
    let mut told = false;
    for q in items {
        match q.req() {
            Some(req) => {
                let _ = w.reply_err(req, "not_sent", &msg);
            }
            None if !told => {
                told = true;
                let _ = w.write_event_error(handle, "not_sent", &msg);
            }
            None => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_mux_id_forms_and_rejections() {
        let dir = Path::new("/nonexistent-bus-dir");
        let t = parse_mux_id("workstation/rs-wall/t1", dir, "laptop-2").unwrap();
        assert_eq!(t.link.host, "workstation");
        assert_eq!(t.link.ns, "rs-wall");
        assert_eq!(t.link.terminal, "t1");
        assert_eq!(t.agent_name, None);

        let a = parse_mux_id("builder@workstation", dir, "laptop-2").unwrap();
        assert_eq!(a.link.host, "workstation");
        assert_eq!(a.link.ns, "agents");
        assert_eq!(a.link.terminal, "agent-builder");
        assert_eq!(a.agent_name.as_deref(), Some("builder"));

        let a2 = parse_mux_id("workstation/agents/agent-builder", dir, "laptop-2").unwrap();
        assert_eq!(a2.agent_name.as_deref(), Some("builder"));

        // Case-insensitive own_host canonicalization.
        let own = parse_mux_id("LAPTOP-2/default/shell-1", dir, "laptop-2").unwrap();
        assert_eq!(own.link.host, "laptop-2");

        for bad in [
            "",
            "just-one",
            "host/ns",
            "host/ns/term/extra",
            "/ns/term",
            "host//term",
            "host/ns/",
            "bad host/ns/term",
            "host/bad ns/term",
            "host/ns/bad term",
            "@host",
            "name@",
            "a@b@c",
            &format!("host/{}/t1", "x".repeat(65)),
            &format!("host/ns/{}", "x".repeat(65)),
            &format!("{}@host", "x".repeat(60)), // "agent-" + 60 = 66 > 64
        ] {
            assert!(
                parse_mux_id(bad, dir, "laptop-2").is_err(),
                "expected invalid id: {bad:?}"
            );
        }
    }

    #[test]
    fn rewrite_mux_frames_rewrites_handle_preserves_flags_and_swaps_closed() {
        let mut out_frame = frame::encode_output(9, 10, b"hello");
        out_frame[5] = 0x01; // non-zero flags preserved verbatim
        let repaint = frame::encode_repaint(
            9,
            frame::RepaintHead {
                seq: 15,
                cols: 80,
                rows: 24,
                flags: 0,
            },
            b"\x1b[H",
        );
        let exit_ev = frame::encode_json(
            ty::EVENT,
            9,
            &json!({"ev": "exit", "code": 42, "signal": "TERM", "seq": 16}),
        );
        let closed_ev = frame::encode_json(ty::EVENT, 9, &json!({"ev": "closed"}));

        let mut raw = Vec::new();
        raw.extend_from_slice(&out_frame);
        raw.extend_from_slice(&repaint);
        raw.extend_from_slice(&exit_ev);
        raw.extend_from_slice(&closed_ev);

        let mut last_exit = None;
        let RewrittenMuxFrames {
            frames: rewritten,
            saw_closed,
            owner_obs,
        } = rewrite_mux_frames(&raw, 9, 77, 1, &mut last_exit).unwrap();
        assert!(saw_closed);
        assert!(owner_obs.is_empty());
        // Hostile exit carrying both code and signal keeps only code.
        assert_eq!(last_exit, Some(LinkExit::Code(42)));

        let mut dec = FrameDecoder::default();
        dec.feed(&rewritten);
        let mut got = Vec::new();
        while let Some(f) = dec.next_frame().unwrap() {
            got.push(f);
        }
        assert_eq!(dec.pending(), 0);
        // 3 frames: OUTPUT, REPAINT, EVENT exit (EVENT closed stripped!).
        assert_eq!(got.len(), 3);
        assert!(got.iter().all(|f| f.stream == 77));
        assert_eq!(got[0].ty, ty::OUTPUT);
        assert_eq!(got[0].flags, 0x01);
        assert_eq!(got[1].ty, ty::REPAINT);
        assert_eq!(got[2].ty, ty::EVENT);
        let ev: Value = serde_json::from_slice(&got[2].payload).unwrap();
        assert_eq!(ev["ev"], "exit");

        // Wrong stream handle is refused.
        let wrong = frame::encode_output(8, 0, b"x");
        assert!(rewrite_mux_frames(&wrong, 9, 77, 1, &mut None).is_err());
    }

    #[test]
    fn sanitize_one_line_strips_controls_and_clips_utf8() {
        let s = sanitize_one_line("first\x1b[31m\r\nsecond\t\u{202E}third\x07");
        assert!(!s.contains(['\x1b', '\r', '\n', '\t', '\x07', '\u{202E}']));
        assert_eq!(s, "first[31m second third");

        let long = "é".repeat(1000);
        let clipped = sanitize_one_line(&long);
        assert!(clipped.len() <= 1024);
        assert_eq!(clipped.len() % 2, 0);
    }

    #[test]
    fn extract_error_instance_parses_tag() {
        assert_eq!(
            extract_error_instance(
                "terminal \"t1\" not found (namespace instance 8c1f99aa): no_terminal: gone"
            ),
            Some("8c1f99aa")
        );
        assert_eq!(
            extract_error_instance(
                "terminal \"t1\" is gone: termd dropped this stream's connection (EOF) and no longer has it (terminal \"t1\" not found (namespace instance 9d2e00bb): no_terminal: gone)"
            ),
            Some("9d2e00bb")
        );
        // A terminal name containing `(namespace instance fake)` must never
        // spoof the real namespace instance tag.
        assert_eq!(
            extract_error_instance(
                "terminal \"foo (namespace instance fake)\" not found (namespace instance real1234): no_terminal: gone"
            ),
            Some("real1234")
        );
        assert_eq!(
            extract_error_instance(
                "terminal \"foo (namespace instance fake)\" not found: no_terminal: gone"
            ),
            None
        );
        assert_eq!(extract_error_instance("terminal \"t1\" not found"), None);
    }

    #[test]
    fn check_socket_path_len_rejects_overlong_paths() {
        let max = max_socket_path_len();
        assert!(max >= 103);
        let ok_path = PathBuf::from(format!("/{}", "a".repeat(max - 1)));
        assert!(check_socket_path_len(&ok_path).is_ok());
        let too_long = PathBuf::from(format!("/{}", "a".repeat(max)));
        let err = check_socket_path_len(&too_long).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("Unix socket limit"), "{msg}");
        assert!(msg.contains(&format!("{} bytes", max + 1)), "{msg}");
    }

    #[test]
    fn alloc_handle_exhausts_without_wrapping() {
        let counter = AtomicU64::new(u64::from(u32::MAX) - 1);
        assert_eq!(alloc_handle_from(&counter), Some(u32::MAX - 1));
        assert_eq!(alloc_handle_from(&counter), Some(u32::MAX));
        assert_eq!(alloc_handle_from(&counter), None);
        assert_eq!(alloc_handle_from(&counter), None);
        assert_eq!(alloc_handle_from(&counter), None);
    }

    #[test]
    fn write_all_bounded_enforces_single_timeout_and_closes_writer() {
        let (a, mut b) = UnixStream::pair().unwrap();
        let small: libc::c_int = 8192;
        // SAFETY: valid open Unix stream socket fds and c_int buffer size.
        unsafe {
            libc::setsockopt(
                a.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&raw const small).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            libc::setsockopt(
                b.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&raw const small).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
        // Fill the socket buffer, then drain 4 KiB so the first send writes
        // partially and the remaining bytes must time out within ONE timeout.
        let chunk = vec![b'x'; 1024];
        loop {
            // SAFETY: non-blocking probe write on owned socket.
            let n = unsafe {
                libc::send(
                    a.as_raw_fd(),
                    chunk.as_ptr().cast(),
                    chunk.len(),
                    SEND_FLAGS,
                )
            };
            if n <= 0 {
                break;
            }
        }
        let mut drain = [0u8; 4096];
        let _ = b.read(&mut drain);

        let timeout = Duration::from_millis(150);
        let w = MuxWriter::new(a, timeout);
        let big = vec![b'y'; 128 << 10];
        let err = w.write_frame(&big).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "err={err}");
        // Any subsequent write is refused immediately without appending bytes.
        let err2 = w.write_frame(b"after").unwrap_err();
        assert_eq!(err2.kind(), io::ErrorKind::BrokenPipe);
        // Peer reaches EOF once buffered bytes are drained (socket was shut down).
        let mut rest = Vec::new();
        b.read_to_end(&mut rest).unwrap();
        assert!(!rest.ends_with(b"after"));
    }

    fn no_bus_connector() -> BusConnector {
        Arc::new(|| Err(anyhow::Error::new(agent_bus::ErrNoBus)))
    }

    fn tmp_socket_dir(prefix: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!(
            "rmux-muxlock-{prefix}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        dir
    }

    #[test]
    fn mux_server_waits_for_mux_lock_then_binds() {
        let dir = tmp_socket_dir("handoff");
        let sock = mux_socket_path(&dir);
        let lock = mux_lock_path(&dir);

        // Simulate a previous `agent bus run` holding mux.lock during shutdown.
        let held = open_lock_file(&lock).unwrap();
        let held = match try_flock_nonblocking(held).unwrap() {
            LockAttempt::Acquired(f) => f,
            LockAttempt::Contended(_) => panic!("fresh lock file should not be contended"),
        };

        let cfg = MuxConfig {
            own_host: "local".into(),
            bus_dir: dir.clone(),
            connect: no_bus_connector(),
            from: "test@local".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        };
        let mut server = MuxServer::start_with_lock(&sock, Some(&lock), cfg).unwrap();
        assert!(
            !server.serving_flag().load(Ordering::SeqCst),
            "should wait while lock is held"
        );
        assert!(!sock.exists(), "must not bind mux.sock before lock drops");

        // Release the lock: the waiting MuxServer acquires it on the kernel
        // flock event and binds mux.sock without polling.
        drop(held);
        assert!(
            server.wait_serving(Duration::from_secs(5)),
            "MuxServer did not become serving after mux.lock was released"
        );

        use std::io::Write as _;
        let mut client = UnixStream::connect(&sock).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let hello = frame::encode_json(
            ty::HELLO,
            0,
            &json!({"proto": [1, 8], "client": "mux-lock-test/0.1"}),
        );
        client.write_all(&hello).unwrap();
        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 4096];
        let welcome = loop {
            if let Some(f) = dec.next_frame().unwrap() {
                break f;
            }
            let n = client.read(&mut buf).unwrap();
            assert!(n > 0, "unexpected EOF waiting for WELCOME");
            dec.feed(&buf[..n]);
        };
        assert_eq!(welcome.ty, ty::WELCOME);
        drop(client);

        server.stop();
        assert!(!sock.exists(), "mux.sock should be removed on stop");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mux_server_stop_while_lock_contended_does_not_block() {
        let dir = tmp_socket_dir("cancel");
        let sock = mux_socket_path(&dir);
        let lock = mux_lock_path(&dir);

        let held = open_lock_file(&lock).unwrap();
        let held = match try_flock_nonblocking(held).unwrap() {
            LockAttempt::Acquired(f) => f,
            LockAttempt::Contended(_) => panic!("fresh lock file should not be contended"),
        };

        let cfg = MuxConfig {
            own_host: "local".into(),
            bus_dir: dir.clone(),
            connect: no_bus_connector(),
            from: "test@local".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        };
        let mut server = MuxServer::start_with_lock(&sock, Some(&lock), cfg).unwrap();
        assert!(!server.serving_flag().load(Ordering::SeqCst));
        // Stop while `held` still owns the lock: must return without hanging.
        server.stop();
        assert!(!server.serving_flag().load(Ordering::SeqCst));
        assert!(!sock.exists());

        drop(held);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn test_tracker(generation: u64, owner: bool, transient: bool) -> RoleTracker {
        let mut t = RoleTracker::default();
        t.generation = generation;
        t.client_owner = owner;
        t.truth_owner = owner;
        t.transient = transient;
        t
    }

    #[test]
    fn late_take_reply_never_moves_generation_backwards_or_adopts_stale_lease() {
        let mut role = HandleRole {
            tracker: test_tracker(2, false, false),
            saved_lease: None,
            client_watch: false,
            pending_demote_reason: None,
            viewport: None,
        };
        let late = agent_bus::InputSize {
            cols: 95,
            rows: 25,
            transient: Some(true),
            generation: 1,
            lease: "old-gen-token".into(),
            owned: None,
            ..Default::default()
        };
        assert_eq!(
            role.adopt_take_reply(&late, true),
            Some(RoleEmit {
                owner: false,
                reason: Some("upgrade".into()),
            })
        );
        assert_eq!(role.tracker.generation, 2);
        assert!(!role.tracker.client_owner);
        assert!(role.saved_lease.is_none());

        // Current-generation reply is adopted cleanly.
        let current = agent_bus::InputSize {
            cols: 95,
            rows: 25,
            transient: Some(true),
            generation: 2,
            lease: "gen2-token".into(),
            owned: None,
            ..Default::default()
        };
        assert_eq!(role.adopt_take_reply(&current, true), None);
        assert_eq!(role.tracker.generation, 2);
        assert!(role.tracker.client_owner);
        assert_eq!(
            role.saved_lease
                .as_ref()
                .map(|s| (s.lease.as_str(), s.generation)),
            Some(("gen2-token", 2))
        );
    }

    struct MiniMuxClient {
        sock: UnixStream,
        dec: FrameDecoder,
        next_req: u64,
        buf: Vec<g3d_wire::frame::Frame>,
    }

    impl MiniMuxClient {
        fn connect(sock: &Path) -> Self {
            let s = UnixStream::connect(sock).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            Self {
                sock: s,
                dec: FrameDecoder::default(),
                next_req: 1,
                buf: Vec::new(),
            }
        }

        fn send_req(&mut self, mut body: Value) -> u64 {
            use std::io::Write as _;
            let req = self.next_req;
            self.next_req += 1;
            body.as_object_mut()
                .unwrap()
                .insert("req".into(), json!(req));
            self.sock
                .write_all(&frame::encode_json(ty::REQUEST, 0, &body))
                .unwrap();
            req
        }

        fn read_socket_frame(&mut self, what: &str) -> g3d_wire::frame::Frame {
            let mut tmp = [0u8; 64 << 10];
            loop {
                if let Some(f) = self.dec.next_frame().unwrap() {
                    return f;
                }
                match self.sock.read(&mut tmp) {
                    Ok(0) => panic!("unexpected EOF on mux socket while waiting for {what}"),
                    Ok(n) => self.dec.feed(&tmp[..n]),
                    Err(e) => panic!(
                        "mux socket read failed while waiting for {what}: {e} (buffered {} frames)",
                        self.buf.len()
                    ),
                }
            }
        }

        fn pop_frame(&mut self, what: &str) -> g3d_wire::frame::Frame {
            if !self.buf.is_empty() {
                return self.buf.remove(0);
            }
            self.read_socket_frame(what)
        }

        fn expect_frame(
            &mut self,
            what: &str,
            pred: impl Fn(&g3d_wire::frame::Frame) -> bool,
        ) -> g3d_wire::frame::Frame {
            if let Some(i) = self.buf.iter().position(&pred) {
                return self.buf.remove(i);
            }
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for {what} (buffered {} frames)",
                    self.buf.len()
                );
                let f = self.read_socket_frame(what);
                if pred(&f) {
                    return f;
                }
                self.buf.push(f);
            }
        }

        fn hello(&mut self) {
            use std::io::Write as _;
            self.sock
                .write_all(&frame::encode_json(
                    ty::HELLO,
                    0,
                    &json!({"proto": [1, 9], "client": "mini-mux-test/0.1"}),
                ))
                .unwrap();
            let f = self.expect_frame("WELCOME", |f| f.ty == ty::WELCOME);
            assert_eq!(f.ty, ty::WELCOME);
        }

        fn expect_reply(&mut self, req: u64) -> Value {
            let f = self.expect_frame(&format!("REPLY req={req}"), |f| {
                f.ty == ty::REPLY
                    && serde_json::from_slice::<Value>(&f.payload)
                        .is_ok_and(|v| v["req"].as_u64() == Some(req))
            });
            serde_json::from_slice(&f.payload).unwrap()
        }

        fn expect_link(&mut self, handle: u32, state: &str) -> Value {
            let f = self.expect_frame(&format!("EVENT link {state} h={handle}"), |f| {
                f.ty == ty::EVENT
                    && f.stream == handle
                    && serde_json::from_slice::<Value>(&f.payload)
                        .is_ok_and(|v| v["ev"] == "link" && v["state"] == state)
            });
            serde_json::from_slice(&f.payload).unwrap()
        }

        fn expect_repaint(&mut self, handle: u32) {
            let _ = self.expect_frame(&format!("REPAINT h={handle}"), |f| {
                f.ty == ty::REPAINT && f.stream == handle
            });
        }

        fn expect_role(&mut self, handle: u32, role: &str) -> Value {
            let f = self.expect_frame(&format!("EVENT role {role} h={handle}"), |f| {
                f.ty == ty::EVENT
                    && f.stream == handle
                    && serde_json::from_slice::<Value>(&f.payload)
                        .is_ok_and(|v| v["ev"] == "role" && v["role"] == role)
            });
            serde_json::from_slice(&f.payload).unwrap()
        }
    }

    struct MockScreenHandler {
        next_gate: Arc<(Mutex<bool>, Condvar)>,
        sent_first: Mutex<HashSet<String>>,
        next_stream: AtomicU64,
        input_state: Option<Arc<Mutex<MockInputState>>>,
    }

    /// Opens `MockScreenHandler::next_gate` on drop (including panic unwind)
    /// when declared after `rpc_screen`, so `RpcServer::stop` cannot hang on
    /// a parked `screen_next` handler.
    struct UnlockGate(Arc<(Mutex<bool>, Condvar)>);
    impl Drop for UnlockGate {
        fn drop(&mut self) {
            let (lock, cv) = &*self.0;
            *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
            cv.notify_all();
        }
    }

    /// Guards process-wide test hooks (`REOPEN_AFTER_NO_RESPONDERS_HOOK`,
    /// `ALIVE_DOWN_HOLD_HOOK`, `REOPEN_PUBLISH_HOOK`,
    /// `REOPEN_PRE_PUBLISH_CTRL_HOOK`, `REOPEN_BEFORE_LIVE_WRITE_HOOK`,
    /// `WATCH_REPLY_WAIT_HOOK`, `PUMP_TAKE_OK_HOOK`, `LIVE_INVALIDATED_HOOK`,
    /// `PUMP_REOPEN_ADOPTED_HOOK`, `LOST_PENDING_CLOSE_HOOK`).
    /// Tests that arm any hook take `.write()`; every other lib test that runs
    /// `HandleActor`, `MuxInputPump`, or `HandleShared::invalidate_live` takes
    /// `.read()` so parallel `cargo test --lib` runs never collide on static hooks.
    static REOPEN_HOOK_TEST_LOCK: std::sync::RwLock<()> = std::sync::RwLock::new(());

    #[derive(Default)]
    struct MockInputState {
        next_sid: u64,
        owned_session: Option<String>,
        recalls: Vec<String>,
        releases: Vec<String>,
        closes: Vec<String>,
        fail_release: bool,
        mismatch_next_recall: bool,
        fail_open_on_call: Option<(u64, std::sync::mpsc::Sender<()>)>,
    }

    impl agent_bus::Handler for MockScreenHandler {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("unused")
        }
        fn status(
            &self,
            _: &Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn cleanup(
            &self,
            _: &Context,
            _: agent_bus::CleanupRequest,
        ) -> anyhow::Result<agent_bus::CleanupResponse> {
            anyhow::bail!("unused")
        }
        fn state(
            &self,
            _: &Context,
            _: agent_bus::StateRequest,
        ) -> anyhow::Result<agent_bus::StateResponse> {
            anyhow::bail!("unused")
        }
        fn stage(
            &self,
            _: &Context,
            _: agent_bus::StageRequest,
        ) -> anyhow::Result<agent_bus::StageResponse> {
            anyhow::bail!("unused")
        }
        fn template(
            &self,
            _: &Context,
            _: agent_bus::TemplateRequest,
        ) -> anyhow::Result<agent_bus::TemplateResponse> {
            anyhow::bail!("unused")
        }
        fn fleet(
            &self,
            _: &Context,
            _: agent_bus::FleetRequest,
        ) -> anyhow::Result<agent_bus::FleetHost> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn screen_open(
            &self,
            _: &Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            let n = self.next_stream.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(agent_bus::ScreenOpened {
                stream: format!("s-{n}"),
                handle: 1,
                cols: 80,
                rows: 24,
                seq: 1,
                instance: "inst-mock".into(),
                generation: 2,
                watched: true,
            })
        }
        fn screen_next(
            &self,
            ctx: &Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            if self.sent_first.lock().unwrap().insert(req.stream) {
                return Ok(agent_bus::ScreenFrames {
                    frames: frame::encode_repaint(
                        1,
                        frame::RepaintHead {
                            seq: 1,
                            cols: 80,
                            rows: 24,
                            flags: 0,
                        },
                        b"\x1b[H",
                    ),
                    generation: 2,
                    ..Default::default()
                });
            }
            let (lock, cv) = &*self.next_gate;
            let mut g = lock.lock().unwrap();
            while !*g {
                g = cv.wait(g).unwrap();
            }
            let _ = ctx;
            Ok(agent_bus::ScreenFrames {
                generation: 2,
                ..Default::default()
            })
        }
        fn screen_close(&self, _: &Context, _: agent_bus::ScreenRequest) -> anyhow::Result<()> {
            Ok(())
        }
        fn input_open(
            &self,
            _: &Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            let st = self.input_state.as_ref().expect("input_state");
            let mut g = st.lock().unwrap();
            g.next_sid += 1;
            if let Some((target_call, _)) = g.fail_open_on_call
                && g.next_sid == target_call
            {
                let (_, tx) = g.fail_open_on_call.take().unwrap();
                drop(g);
                let _ = tx.send(());
                anyhow::bail!("simulated fresh open_input flap on call {target_call}");
            }
            Ok(agent_bus::InputOpened {
                session: format!("in-{}", g.next_sid),
                handle: 1,
                cols: 80,
                rows: 24,
                instance: "inst-mock".into(),
                generation: 2,
                watched: true,
                lease_recall: true,
                ..Default::default()
            })
        }
        fn input_take(
            &self,
            _: &Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            let st = self.input_state.as_ref().expect("input_state");
            let mut g = st.lock().unwrap();
            let mut lease = "tok-race".to_string();
            if req.recall {
                g.recalls.push(req.session.clone());
                if g.mismatch_next_recall {
                    g.mismatch_next_recall = false;
                    lease = "tok-fresh-wrong".to_string();
                }
            }
            g.owned_session = Some(req.session);
            Ok(agent_bus::InputSize {
                cols: req.cols.max(95),
                rows: req.rows.max(25),
                transient: Some(true),
                generation: 2,
                lease,
                owned: None,
                ..Default::default()
            })
        }
        fn input_resize(
            &self,
            _: &Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            let st = self.input_state.as_ref().expect("input_state");
            let g = st.lock().unwrap();
            if g.owned_session.as_deref() == Some(req.session.as_str()) {
                Ok(agent_bus::InputSize {
                    cols: req.cols,
                    rows: req.rows,
                    generation: 2,
                    ..Default::default()
                })
            } else {
                anyhow::bail!("this session isn't the owner of terminal \"t1\": take it first")
            }
        }
        fn input_release(
            &self,
            _: &Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSize> {
            let st = self.input_state.as_ref().expect("input_state");
            let mut g = st.lock().unwrap();
            g.releases.push(req.session.clone());
            if g.fail_release {
                anyhow::bail!("simulated release failure on {}", req.session);
            }
            if g.owned_session.as_deref() == Some(req.session.as_str()) {
                g.owned_session = None;
            }
            Ok(agent_bus::InputSize {
                cols: 80,
                rows: 24,
                generation: 2,
                ..Default::default()
            })
        }
        fn input_close(&self, _: &Context, req: agent_bus::InputRequest) -> anyhow::Result<()> {
            if let Some(st) = &self.input_state {
                let mut g = st.lock().unwrap();
                g.closes.push(req.session.clone());
                if g.owned_session.as_deref() == Some(req.session.as_str()) {
                    // On 1.9, closing an input session ends its transient lease.
                    g.owned_session = None;
                }
            }
            Ok(())
        }
    }

    /// Review round 2 item 2: a non-live wall `release` landing right before
    /// `try_reopen` publishes `shared.live` and adopts a recalled lease must
    /// cause the actor to release the recalled lease at once and omit
    /// `EVENT role own`.
    #[test]
    fn review2_release_racing_recall_adoption_releases_and_omits_role_own() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_PUBLISH_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let input_state = Arc::new(Mutex::new(MockInputState::default()));
        let handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: Some(Arc::clone(&input_state)),
        });
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("r2-race");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(req_sub);
        assert_eq!(rep_sub["ok"], true, "{rep_sub}");
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        let rep_tk = c.expect_reply(req_tk);
        assert_eq!(rep_tk["ok"], true, "{rep_tk}");
        assert_eq!(rep_tk["lease"], "tok-race");

        // Drop host liveness -> handle goes reconnecting.
        drop(alive);
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "reconnecting");

        // Arm the deterministic hook right before the atomic `live` + `role`
        // publish (after `input_take` with `recall: true` has already succeeded).
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_PUBLISH_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = resume_rx.recv_timeout(Duration::from_secs(10));
        }));

        // Bring host back up -> actor recalls on termd and pauses at the hook.
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("actor should pause at reopen publish hook");
        {
            let st = input_state.lock().unwrap();
            assert_eq!(st.recalls, vec!["in-2"]);
            assert_eq!(st.owned_session.as_deref(), Some("in-2"));
        }

        // Wall sends `release` while the handle is still non-live in the race window!
        c.buf.clear();
        let req_rel = c.send_req(json!({"op": "release", "handle": h}));
        let rep_rel = c.expect_reply(req_rel);
        assert_eq!(rep_rel["ok"], true, "{rep_rel}");
        assert_eq!(rep_rel["role"], "attach", "{rep_rel}");

        // Resume actor: it must release the recalled lease at once and go live
        // WITHOUT emitting `EVENT role own`.
        resume_tx.send(()).unwrap();
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // Verify no `EVENT role own` was buffered around `link live` / `REPAINT`.
        for f in &c.buf {
            if f.ty == ty::EVENT
                && f.stream == h
                && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
                && v["ev"] == "role"
            {
                assert_ne!(
                    v["role"], "own",
                    "must not emit EVENT role own after release won the race: {v}"
                );
            }
        }
        {
            let st = input_state.lock().unwrap();
            assert_eq!(
                st.releases,
                vec!["in-2"],
                "actor must release the recalled lease at once"
            );
            assert_eq!(st.owned_session, None);
        }
        let req_rsz = c.send_req(json!({"op": "resize", "handle": h, "cols": 80, "rows": 24}));
        let rep_rsz = c.expect_reply(req_rsz);
        assert_eq!(rep_rsz["error"]["code"], "not_owner", "{rep_rsz}");

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive2);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Review round 2 item 3: an unanswered `MuxInputPump::reopen` recall on a
    /// live handle must NOT leave `owner = true` unconfirmed — it drops the
    /// token, clears `owner`, and emits `EVENT role attach`.
    #[test]
    fn review2_unanswered_pump_recall_demotes_and_emits_role_attach() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let screen_handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: None,
        });
        let rpc_screen = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&screen_handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _unlock_gate = UnlockGate(Arc::clone(&next_gate));

        #[derive(Default)]
        struct PumpInputState {
            next_sid: u64,
            owned_session: Option<String>,
            fail_next_resize_no_session: bool,
            drop_next_recall: bool,
            recall_attempts: usize,
            closes: Vec<String>,
        }
        let pstate = Arc::new(Mutex::new(PumpInputState::default()));
        let pstate_cb = Arc::clone(&pstate);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let mut g = pstate_cb.lock().unwrap();
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        g.next_sid += 1;
                        let opened = agent_bus::InputOpened {
                            session: format!("in-{}", g.next_sid),
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-mock".into(),
                            generation: 2,
                            watched: true,
                            lease_recall: true,
                            ..Default::default()
                        };
                        json!({"data": opened})
                    }
                    agent_bus::INPUT_TAKE => {
                        if req.recall {
                            g.recall_attempts += 1;
                            if g.drop_next_recall {
                                g.drop_next_recall = false;
                                // Simulate termd actually granting the lease
                                // right before the bus reply is lost: only
                                // closing this session will release it!
                                g.owned_session = Some(req.session);
                                drop(g);
                                drop(msg);
                                return;
                            }
                        }
                        g.owned_session = Some(req.session);
                        let sz = agent_bus::InputSize {
                            cols: req.cols.max(95),
                            rows: req.rows.max(25),
                            transient: Some(true),
                            generation: 2,
                            lease: "tok-pump".into(),
                            owned: None,
                            ..Default::default()
                        };
                        json!({"data": sz})
                    }
                    agent_bus::INPUT_RESIZE => {
                        if g.fail_next_resize_no_session {
                            g.fail_next_resize_no_session = false;
                            json!({"error": "no input session in-1: closed"})
                        } else if g.owned_session.as_deref() == Some(req.session.as_str()) {
                            json!({"data": agent_bus::InputSize {
                                cols: req.cols,
                                rows: req.rows,
                                generation: 2,
                                ..Default::default()
                            }})
                        } else {
                            json!({"error": "this session isn't the owner of terminal \"t1\": take it first"})
                        }
                    }
                    agent_bus::INPUT_CLOSE => {
                        g.closes.push(req.session.clone());
                        if g.owned_session.as_deref() == Some(req.session.as_str()) {
                            g.owned_session = None;
                        }
                        json!({})
                    }
                    other => json!({"error": format!("unexpected action {other}")}),
                };
                drop(g);
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("r2-pump");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(req_sub);
        assert_eq!(rep_sub["ok"], true, "{rep_sub}");
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(req_tk)["ok"], true);

        // Next `resize` triggers `"no input session"` -> `MuxInputPump::reopen`,
        // whose `recall: true` RPC goes unanswered while the handle stays live.
        {
            let mut g = pstate.lock().unwrap();
            g.fail_next_resize_no_session = true;
            g.drop_next_recall = true;
        }
        let req_rsz = c.send_req(json!({"op": "resize", "handle": h, "cols": 90, "rows": 24}));
        let role_att = c.expect_role(h, "attach");
        assert_eq!(role_att["role"], "attach", "{role_att}");
        let rep_rsz = c.expect_reply(req_rsz);
        assert_eq!(rep_rsz["error"]["code"], "not_owner", "{rep_rsz}");
        {
            let g = pstate.lock().unwrap();
            assert_eq!(g.recall_attempts, 1);
            assert!(
                g.closes.iter().any(|s| s == "in-2"),
                "unanswered recall must close potentially leased session in-2: {:?}",
                g.closes
            );
            assert_eq!(
                g.owned_session, None,
                "closing in-2 must release ownership before reopening fresh attach session"
            );
            assert_eq!(g.next_sid, 3, "must reopen fresh attach session in-3");
        }

        // A later host reconnect must NOT attempt to recall the dropped token.
        drop(alive);
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "reconnecting");
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);
        assert_eq!(
            pstate.lock().unwrap().recall_attempts,
            1,
            "dropped token must not be recalled on a later reconnect"
        );

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive2);
        drop(input_sub);
        drop(rpc_screen);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Review round 3 item 3: when `input_release_with` fails after a non-live
    /// wall `release` won the race against recall adoption, `try_reopen` must
    /// close that input session (so termd ends the transient lease on EOF) and
    /// open a fresh `attach` session before going live.
    #[test]
    fn review3_failed_release_after_lost_race_closes_session_and_reopens_attach() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_PUBLISH_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let input_state = Arc::new(Mutex::new(MockInputState {
            fail_release: true,
            ..Default::default()
        }));
        let handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: Some(Arc::clone(&input_state)),
        });
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("r3-failrel");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(req_sub);
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(req_tk)["ok"], true);

        drop(alive);
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "reconnecting");

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_PUBLISH_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = resume_rx.recv_timeout(Duration::from_secs(10));
        }));

        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("actor should pause at reopen publish hook");

        // Wall sends `release` in the race window while handle is non-live.
        c.buf.clear();
        let req_rel = c.send_req(json!({"op": "release", "handle": h}));
        let rep_rel = c.expect_reply(req_rel);
        assert_eq!(rep_rel["ok"], true, "{rep_rel}");
        assert_eq!(rep_rel["role"], "attach", "{rep_rel}");

        // Resume actor: `input_release_with("in-2")` FAILS, so actor must close
        // `"in-2"` and open fresh attach session `"in-3"` before going live.
        resume_tx.send(()).unwrap();
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);
        for f in &c.buf {
            if f.ty == ty::EVENT
                && f.stream == h
                && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
                && v["ev"] == "role"
            {
                assert_ne!(v["role"], "own", "must not emit role own: {v}");
            }
        }
        {
            let st = input_state.lock().unwrap();
            assert_eq!(st.releases, vec!["in-2"]);
            assert!(
                st.closes.iter().any(|s| s == "in-2"),
                "failed release must close in-2 to end transient lease: {:?}",
                st.closes
            );
            assert_eq!(st.owned_session, None);
            assert_eq!(st.next_sid, 3, "must open fresh attach session in-3");
        }
        let req_rsz = c.send_req(json!({"op": "resize", "handle": h, "cols": 80, "rows": 24}));
        let rep_rsz = c.expect_reply(req_rsz);
        assert_eq!(rep_rsz["error"]["code"], "not_owner", "{rep_rsz}");

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive2);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Review round 3 item 4: `push` on a closed stale `MuxInput` must lock
    /// `shared.live` -> `shared.role` and NEVER clear a newer live handle's
    /// role (instead forwarding `Release` to the newer `MuxInput`).
    #[test]
    fn review3_stale_mux_input_push_never_clears_newer_role() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = Arc::new(MuxWriter::new(sock_w, Duration::from_secs(2)));
        let bus_dir = bus.dir.path().to_path_buf();
        let target = parse_mux_id("host-a/rs-wall/t1", &bus_dir, "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let shared = Arc::new(HandleShared {
            handle: 7,
            target,
            want_role: "attach",
            conn_viewer,
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole {
                tracker: test_tracker(2, true, true),
                saved_lease: Some(SavedLease {
                    lease: "tok-live".into(),
                    generation: 2,
                    cols: Some(95),
                    rows: Some(25),
                }),
                client_watch: false,
                pending_demote_reason: None,
                viewport: None,
            })),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(2),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });

        let (_, cancel1) = Context::with_cancel(&Context::background());
        let stale_input = Arc::new(MuxInput {
            handle: 7,
            epoch: 1,
            queue: Arc::new((
                Mutex::new(MuxInputQueue {
                    closed: true,
                    ..Default::default()
                }),
                Condvar::new(),
            )),
            cancel: cancel1,
            session_id: Arc::new(Mutex::new("in-1".into())),
            thread: Mutex::new(None),
        });

        let (_, cancel2) = Context::with_cancel(&Context::background());
        let newer_queue = Arc::new((
            Mutex::new(MuxInputQueue {
                paused: true,
                closed: false,
                ..Default::default()
            }),
            Condvar::new(),
        ));
        let newer_input = Arc::new(MuxInput {
            handle: 7,
            epoch: 2,
            queue: Arc::clone(&newer_queue),
            cancel: cancel2,
            session_id: Arc::new(Mutex::new("in-2".into())),
            thread: Mutex::new(None),
        });

        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 2,
            stream_id: "s-2".into(),
            live_ctx,
            live_cancel,
            input: Some(Arc::clone(&newer_input)),
            bus: bus_handle,
        });

        // Push `Release` onto the closed stale `MuxInput` (epoch 1) while
        // epoch 2 is live: must NOT clear `shared.role` and must forward to epoch 2!
        stale_input.push(
            &shared,
            &w,
            MuxQueued::Release {
                req: 42,
                restore: None,
            },
        );
        {
            let r = shared.role.lock().unwrap();
            assert!(
                r.tracker.client_owner,
                "stale push must not clobber newer live owner"
            );
            assert_eq!(
                r.saved_lease.as_ref().map(|s| s.lease.as_str()),
                Some("tok-live"),
                "stale push must not drop newer live saved_lease"
            );
        }
        {
            let q = newer_queue.0.lock().unwrap();
            assert_eq!(q.items.len(), 1);
            assert_eq!(q.items[0].req(), Some(42));
        }

        // Now clear `shared.live` (non-live handle): `stale_input.push` clears
        // `shared.role` under `shared.live` -> `shared.role` and replies ok.
        *shared.live.lock().unwrap() = None;
        stale_input.push(
            &shared,
            &w,
            MuxQueued::Release {
                req: 43,
                restore: None,
            },
        );
        {
            let r = shared.role.lock().unwrap();
            assert!(!r.tracker.client_owner);
            assert!(r.saved_lease.is_none());
        }
        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 4096];
        let f = loop {
            if let Some(f) = dec.next_frame().unwrap() {
                break f;
            }
            let n = sock_r.read(&mut buf).unwrap();
            assert!(n > 0);
            dec.feed(&buf[..n]);
        };
        let v: Value = serde_json::from_slice(&f.payload).unwrap();
        assert_eq!(v, json!({"req": 43, "ok": true, "role": "attach"}));
    }

    /// Review round 3 item 5: a host/bus flap seen by `MuxInputPump::reopen`
    /// before `self.ctx` is canceled (`canceled`, `no_bus`, or local bus down)
    /// must clear unconfirmed `owner` while preserving `saved_lease` so
    /// `HandleActor::try_reopen` recalls it when the link comes back.
    #[test]
    fn review3_pump_recall_flap_preserves_saved_lease_for_actor_reconnect() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        // Part A: classifier directly checks `ErrNoBus` and `ContextError::Canceled`
        // with `!ctx.is_done()`, host up, and bus up vs unanswered while up.
        {
            let dir = bus.dir.path().to_path_buf();
            let host = bus.host.clone();
            let bridge = MuxBridge::start(MuxConfig {
                own_host: host.clone(),
                bus_dir: dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(2),
            })
            .unwrap();
            bridge.state.lock().unwrap().record_alive("host-a", true);
            let ctx = Context::background();
            assert!(!ctx.is_done());
            assert!(pump_recall_is_transient_flap(
                &ctx,
                &bridge,
                "host-a",
                &anyhow::Error::new(agent_bus::ErrNoBus),
            ));
            assert!(pump_recall_is_transient_flap(
                &ctx,
                &bridge,
                "host-a",
                &anyhow::Error::new(agent_bus::ContextError::Canceled),
            ));
            assert!(!pump_recall_is_transient_flap(
                &ctx,
                &bridge,
                "host-a",
                &anyhow::anyhow!("termd refused take: no_lease: none"),
            ));
            bridge.shutdown();
        }

        // Part B: end-to-end `MuxServer` where the local bus socket goes away
        // while `MuxInputPump::reopen` is in `input_take(recall: true)` BEFORE
        // `self.ctx` is canceled; `saved_lease` is preserved and recalled by
        // `HandleActor::try_reopen` as soon as the bus socket reappears.
        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let screen_handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: None,
        });
        let rpc_screen = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&screen_handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _unlock_gate = UnlockGate(Arc::clone(&next_gate));

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = Mutex::new(Some(entered_tx));
        let resume_rx = Mutex::new(Some(resume_rx));

        #[derive(Default)]
        struct FlapInputState {
            next_sid: u64,
            fail_next_resize_no_session: bool,
            hold_first_recall: bool,
            recall_tokens: Vec<String>,
        }
        let fstate = Arc::new(Mutex::new(FlapInputState::default()));
        let fstate_cb = Arc::clone(&fstate);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let mut g = fstate_cb.lock().unwrap();
                match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        g.next_sid += 1;
                        let opened = agent_bus::InputOpened {
                            session: format!("in-{}", g.next_sid),
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-mock".into(),
                            generation: 2,
                            watched: true,
                            lease_recall: true,
                            ..Default::default()
                        };
                        drop(g);
                        let _ = msg.respond(serde_json::to_vec(&json!({"data": opened})).unwrap());
                    }
                    agent_bus::INPUT_TAKE => {
                        if req.recall {
                            g.recall_tokens.push(req.lease.clone());
                            if g.hold_first_recall {
                                g.hold_first_recall = false;
                                drop(g);
                                if let Some(tx) = entered_tx.lock().unwrap().take() {
                                    let _ = tx.send(());
                                }
                                if let Some(rx) = resume_rx.lock().unwrap().take() {
                                    let _ = rx.recv_timeout(Duration::from_secs(10));
                                }
                                // Drop unanswered right after local bus socket went away.
                                drop(msg);
                                return;
                            }
                        }
                        let sz = agent_bus::InputSize {
                            cols: req.cols.max(95),
                            rows: req.rows.max(25),
                            transient: Some(true),
                            generation: 2,
                            lease: "tok-flap".into(),
                            owned: None,
                            ..Default::default()
                        };
                        drop(g);
                        let _ = msg.respond(serde_json::to_vec(&json!({"data": sz})).unwrap());
                    }
                    agent_bus::INPUT_RESIZE => {
                        let resp = if g.fail_next_resize_no_session {
                            g.fail_next_resize_no_session = false;
                            json!({"error": "no input session in-1: closed"})
                        } else {
                            json!({"data": agent_bus::InputSize {
                                cols: req.cols,
                                rows: req.rows,
                                generation: 2,
                                ..Default::default()
                            }})
                        };
                        drop(g);
                        let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
                    }
                    agent_bus::INPUT_CLOSE => {
                        drop(g);
                        let _ = msg.respond(serde_json::to_vec(&json!({})).unwrap());
                    }
                    other => {
                        drop(g);
                        let _ = msg.respond(
                            serde_json::to_vec(&json!({"error": format!("unexpected {other}")}))
                                .unwrap(),
                        );
                    }
                }
            })
            .unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("r3-flap");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(req_sub);
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(req_tk)["ok"], true);

        {
            let mut g = fstate.lock().unwrap();
            g.fail_next_resize_no_session = true;
            g.hold_first_recall = true;
        }
        let _req_rsz = c.send_req(json!({"op": "resize", "handle": h, "cols": 90, "rows": 24}));
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("pump reopen should reach recall RPC");

        // Move `bus.sock` aside BEFORE `self.ctx` is canceled so the pump
        // observes the local bus flap first, then release the held recall RPC.
        let bus_sock = agent_bus::zconfig::local_socket(bus.dir.path());
        let bus_sock_away = bus.dir.path().join("bus.sock.away");
        std::fs::rename(&bus_sock, &bus_sock_away).unwrap();
        resume_tx.send(()).unwrap();

        // Pump detects the local bus flap, preserves `saved_lease`, and marks
        // the local bus down -> handle enters `reconnecting` (`bus_down`).
        let recon = c.expect_link(h, "reconnecting");
        assert_eq!(recon["reason"], "bus_down", "{recon}");

        // Restore `bus.sock` -> `inotify` wakes the bridge -> `HandleActor`
        // reconnects and recalls the preserved `"tok-flap"` lease -> `EVENT role own`!
        std::fs::rename(&bus_sock_away, &bus_sock).unwrap();
        let _ = c.expect_link(h, "live");
        let role_own = c.expect_role(h, "own");
        assert_eq!(role_own["role"], "own", "{role_own}");
        assert_eq!(
            fstate.lock().unwrap().recall_tokens,
            vec!["tok-flap", "tok-flap"],
            "preserved token must be recalled by actor after flap"
        );

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive);
        drop(input_sub);
        drop(rpc_screen);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Review round 4 item 1: after a recall mismatch whose release fails and
    /// whose fresh `open_input` then flaps (`Reconnecting` before writing
    /// `link live`), the owed `EVENT role attach` must NOT be lost — the next
    /// successful `try_reopen` emits `EVENT role attach` alongside `link live`.
    #[test]
    fn review4_mismatch_then_open_flap_still_emits_role_attach_on_next_reopen() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let input_state = Arc::new(Mutex::new(MockInputState::default()));
        let handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: Some(Arc::clone(&input_state)),
        });
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("r4-owed");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(req_sub);
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        let rep_tk = c.expect_reply(req_tk);
        assert_eq!(rep_tk["ok"], true, "{rep_tk}");
        assert_eq!(rep_tk["lease"], "tok-race");

        // Drop host -> handle enters `reconnecting` while client is at `own`.
        drop(alive);
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "reconnecting");

        // On reconnect #1: recall returns a mismatched token, release fails,
        // `in-2` is closed, and fresh `open_input` (call #3) fails -> actor
        // returns `Reconnecting` without emitting `link live` or `EVENT role`.
        let (open3_tx, open3_rx) = std::sync::mpsc::channel::<()>();
        {
            let mut st = input_state.lock().unwrap();
            st.mismatch_next_recall = true;
            st.fail_release = true;
            st.fail_open_on_call = Some((3, open3_tx));
        }
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        open3_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("fresh open_input after mismatch+release-fail should run and fail");

        // Trigger reconnect #2 via `probe` (host is up, actor is in
        // `Reconnecting`). Now `open_input` (call #4) succeeds and must emit
        // the owed `EVENT role attach` alongside `EVENT link live`.
        input_state.lock().unwrap().fail_release = false;
        let req_probe = c.send_req(json!({"op": "probe"}));
        assert_eq!(c.expect_reply(req_probe)["ok"], true);

        let _ = c.expect_link(h, "live");
        let role_att = c.expect_role(h, "attach");
        assert_eq!(role_att["role"], "attach", "{role_att}");
        c.expect_repaint(h);

        {
            let st = input_state.lock().unwrap();
            assert_eq!(st.recalls, vec!["in-2"]);
            assert_eq!(st.releases, vec!["in-2"]);
            assert!(
                st.closes.iter().any(|s| s == "in-2"),
                "mismatched session in-2 must be closed after failed release: {:?}",
                st.closes
            );
            assert_eq!(st.owned_session, None);
        }
        let req_rsz = c.send_req(json!({"op": "resize", "handle": h, "cols": 80, "rows": 24}));
        let rep_rsz = c.expect_reply(req_rsz);
        assert_eq!(rep_rsz["error"]["code"], "not_owner", "{rep_rsz}");

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive2);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Review round 4 item 2: when a client `release` RPC fails with a
    /// non-`not_owner` error while the handle is live, `do_release` must close
    /// the input session (ending the transient lease on EOF/unsubscribe),
    /// reopen a fresh `attach` session, send `EVENT role attach`, and still
    /// return the error reply to the client.
    #[test]
    fn review4_failed_client_release_closes_session_reopens_attach_and_emits_role() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let input_state = Arc::new(Mutex::new(MockInputState {
            fail_release: true,
            ..Default::default()
        }));
        let handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: Some(Arc::clone(&input_state)),
        });
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("r4-clirel");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(req_sub);
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(req_tk)["ok"], true);
        assert_eq!(
            input_state.lock().unwrap().owned_session.as_deref(),
            Some("in-1")
        );

        // Client asks to release, and the remote `input_release` RPC fails.
        let req_rel = c.send_req(json!({"op": "release", "handle": h}));
        let role_att = c.expect_role(h, "attach");
        assert_eq!(role_att["role"], "attach", "{role_att}");
        let rep_rel = c.expect_reply(req_rel);
        assert_eq!(rep_rel["ok"], false, "{rep_rel}");
        assert!(
            rep_rel["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("simulated release failure"),
            "{rep_rel}"
        );
        {
            let st = input_state.lock().unwrap();
            assert_eq!(st.releases, vec!["in-1"]);
            assert!(
                st.closes.iter().any(|s| s == "in-1"),
                "failed client release must close in-1: {:?}",
                st.closes
            );
            assert_eq!(st.owned_session, None);
            assert_eq!(st.next_sid, 2, "must reopen fresh attach session in-2");
        }

        // Handle must no longer own the terminal.
        let req_rsz = c.send_req(json!({"op": "resize", "handle": h, "cols": 80, "rows": 24}));
        let rep_rsz = c.expect_reply(req_rsz);
        assert_eq!(rep_rsz["error"]["code"], "not_owner", "{rep_rsz}");

        // A later host reconnect must NOT recall the dropped lease.
        drop(alive);
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "reconnecting");
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);
        assert!(
            input_state.lock().unwrap().recalls.is_empty(),
            "dropped lease must not be recalled on later reconnect"
        );

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive2);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Review round 4 item 4: `enqueue_close` reports false when the closer is
    /// stopped or full, and `MuxInputPump::close_and_reopen_attach` keeps
    /// `session` / `session_id` intact until the close succeeds or is accepted
    /// by the background closer.
    #[test]
    fn review4_enqueue_close_full_and_pump_preserves_session_id_until_handed_off() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_CLOSE => json!({"error": "simulated close failure"}),
                    agent_bus::INPUT_OPEN => json!({"error": "simulated open failure"}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        // Replace `close_tx` with a bounded channel of capacity 1 (no consumer)
        // so we can deterministically exercise full vs accepted handoff.
        let (cap1_tx, cap1_rx) = std::sync::mpsc::sync_channel::<CloseJob>(1);
        let orig_tx = bridge.close_tx.lock().unwrap().replace(cap1_tx);
        let client = RpcClient::new(bus.conn.clone(), Duration::ZERO);
        assert!(bridge.enqueue_close(
            client.clone(),
            "host-a".into(),
            CloseTarget::Input("fill-1".into()),
        ));
        assert!(
            !bridge.enqueue_close(
                client.clone(),
                "host-a".into(),
                CloseTarget::Input("dropped-full".into()),
            ),
            "full close queue must return false"
        );

        let (sock_w, _sock_r) = UnixStream::pair().unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let session_id = Arc::new(Mutex::new("in-stuck".to_string()));
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: client.clone(),
        };
        let mut pump = MuxInputPump {
            handle: 1,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: std::sync::Weak::new(),
            target,
            conn_viewer: ConnViewer::new(),
            from: "wall@host-a".into(),
            bus: bus_handle,
            session: "in-stuck".into(),
            session_id: Arc::clone(&session_id),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole::default())),
            ctx: Context::background(),
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        // Close fails AND queue is full -> `session` / `session_id` stay intact!
        assert!(pump.close_and_reopen_attach(None).is_err());
        assert_eq!(pump.session, "in-stuck");
        assert_eq!(session_id.lock().unwrap().as_str(), "in-stuck");

        // Drain the 1 slot so `enqueue_close` now accepts the handoff ->
        // `session` / `session_id` are cleared even though `open_input` fails.
        let _ = cap1_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(pump.close_and_reopen_attach(None).is_err());
        assert!(pump.session.is_empty());
        assert!(session_id.lock().unwrap().is_empty());
        let job = cap1_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(job.host, "host-a");
        assert!(matches!(job.target, CloseTarget::Input(ref s) if s == "in-stuck"));

        // Restore original closer sender before bridge shutdown; stopped closer
        // returns false.
        *bridge.close_tx.lock().unwrap() = orig_tx;
        bridge.shutdown();
        assert!(
            !bridge.enqueue_close(
                client,
                "host-a".into(),
                CloseTarget::Input("after-stop".into()),
            ),
            "stopped closer must return false"
        );
        drop(input_sub);
    }

    /// Review round 4 item 5: `MuxInputPump::reopen` adopts a recalled lease
    /// under the `shared.live` -> `shared.role` lock order; if the handle was
    /// invalidated or superseded by a newer live epoch while recall was in
    /// flight, it must leave `shared.role` untouched and close the stale
    /// recalled session without emitting `EVENT role`.
    #[test]
    fn review4_pump_adoption_skips_superseded_epoch_under_live_lock() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = Mutex::new(Some(entered_tx));
        let resume_rx = Mutex::new(Some(resume_rx));

        #[derive(Default)]
        struct StaleAdoptState {
            owned_session: Option<String>,
            closes: Vec<String>,
            opens: usize,
        }
        let st = Arc::new(Mutex::new(StaleAdoptState::default()));
        let st_cb = Arc::clone(&st);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        let mut g = st_cb.lock().unwrap();
                        g.opens += 1;
                        let sid = format!("in-{}", g.opens + 1);
                        drop(g);
                        let opened = agent_bus::InputOpened {
                            session: sid,
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-mock".into(),
                            generation: 2,
                            watched: true,
                            lease_recall: true,
                            ..Default::default()
                        };
                        let _ = msg.respond(serde_json::to_vec(&json!({"data": opened})).unwrap());
                    }
                    agent_bus::INPUT_TAKE => {
                        if let Some(tx) = entered_tx.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        if let Some(rx) = resume_rx.lock().unwrap().take() {
                            let _ = rx.recv_timeout(Duration::from_secs(10));
                        }
                        st_cb.lock().unwrap().owned_session = Some(req.session);
                        let sz = agent_bus::InputSize {
                            cols: 95,
                            rows: 25,
                            transient: Some(true),
                            generation: 2,
                            lease: "tok-e1".into(),
                            owned: None,
                            ..Default::default()
                        };
                        let _ = msg.respond(serde_json::to_vec(&json!({"data": sz})).unwrap());
                    }
                    agent_bus::INPUT_CLOSE => {
                        let mut g = st_cb.lock().unwrap();
                        g.closes.push(req.session.clone());
                        if g.owned_session.as_deref() == Some(req.session.as_str()) {
                            g.owned_session = None;
                        }
                        drop(g);
                        let _ = msg.respond(serde_json::to_vec(&json!({})).unwrap());
                    }
                    other => {
                        let _ = msg.respond(
                            serde_json::to_vec(&json!({"error": format!("unexpected {other}")}))
                                .unwrap(),
                        );
                    }
                }
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let shared = Arc::new(HandleShared {
            handle: 9,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole {
                tracker: test_tracker(2, false, false),
                saved_lease: Some(SavedLease {
                    lease: "tok-e1".into(),
                    generation: 2,
                    cols: Some(95),
                    rows: Some(25),
                }),
                client_watch: false,
                pending_demote_reason: None,
                viewport: None,
            })),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });
        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 1,
            stream_id: "s-1".into(),
            live_ctx: live_ctx.clone(),
            live_cancel,
            input: None,
            bus: bus_handle.clone(),
        });

        let mut pump = MuxInputPump {
            handle: 9,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: bus_handle,
            session: "in-1".into(),
            session_id: Arc::new(Mutex::new("in-1".into())),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: live_ctx,
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        let handle = std::thread::spawn(move || pump.reopen());
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("pump reopen should reach recall RPC");

        // Supersede `shared.live` with epoch 2 BEFORE releasing the recall reply
        // (note: `live_ctx` is NOT canceled yet), so the pump sees `Superseded`
        // and closes the orphaned recalled session `in-2` directly without
        // touching `shared.role`.
        let (live_ctx2, live_cancel2) = Context::with_cancel(&Context::background());
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 2,
            stream_id: "s-2".into(),
            live_ctx: live_ctx2,
            live_cancel: live_cancel2,
            input: None,
            bus: BusHandle {
                session_id: 2,
                conn: bus.conn.clone(),
                client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
            },
        });
        resume_tx.send(()).unwrap();

        let res = handle.join().unwrap();
        assert!(res.is_err(), "stale epoch reopen must fail: {res:?}");
        {
            let r = shared.role.lock().unwrap();
            assert!(
                !r.tracker.client_owner,
                "stale epoch must not set owner=true"
            );
            assert_eq!(
                r.saved_lease.as_ref().map(|s| s.lease.as_str()),
                Some("tok-e1"),
                "stale epoch must leave shared.role untouched"
            );
        }
        {
            let g = st.lock().unwrap();
            assert_eq!(g.opens, 1, "must not open a wasted fresh attach session");
            assert_eq!(
                g.closes,
                vec!["in-2"],
                "must close stale recalled session in-2"
            );
            assert_eq!(g.owned_session, None);
        }
        // No `EVENT role` frame should have been emitted (`pump` dropped `w`,
        // so the peer sees clean EOF with zero bytes).
        let mut buf = [0u8; 64];
        let n = sock_r.read(&mut buf).unwrap();
        assert_eq!(n, 0, "stale epoch must not emit any EVENT role frame");

        bridge.shutdown();
        drop(input_sub);
    }

    /// Verifies `role_write` serializes concurrent role changes + socket writes
    /// without stalling `shared.live` / `signal_down` (the global `alive_thread`
    /// and `probe` path).
    #[test]
    fn role_write_serializes_concurrent_role_change_without_stalling_live_or_signal_down() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let shared = Arc::new(HandleShared {
            handle: 11,
            target,
            want_role: "attach",
            conn_viewer: ConnViewer::new(),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole {
                tracker: test_tracker(2, true, true),
                saved_lease: Some(SavedLease {
                    lease: "tok-race".into(),
                    generation: 2,
                    cols: Some(95),
                    rows: Some(25),
                }),
                client_watch: false,
                pending_demote_reason: None,
                viewport: None,
            })),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });

        let (_, cancel1) = Context::with_cancel(&Context::background());
        let closed_input = Arc::new(MuxInput {
            handle: 11,
            epoch: 1,
            queue: Arc::new((
                Mutex::new(MuxInputQueue {
                    closed: true,
                    ..Default::default()
                }),
                Condvar::new(),
            )),
            cancel: cancel1,
            session_id: Arc::new(Mutex::new("in-1".into())),
            thread: Mutex::new(None),
        });
        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 1,
            stream_id: "s-1".into(),
            live_ctx,
            live_cancel,
            input: Some(Arc::clone(&closed_input)),
            bus: BusHandle {
                session_id: 1,
                conn: bus.conn.clone(),
                client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
            },
        });

        // Hold `role_write` as if a slow client socket write is in progress.
        let wg = shared.role_write.lock().unwrap();

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let shared_t = Arc::clone(&shared);
        let w_t = Arc::clone(&w);
        let input_t = Arc::clone(&closed_input);
        let worker = std::thread::spawn(move || {
            let _ = entered_tx.send(());
            // Closed-queue `Release` acquires `role_write -> live -> role` and writes `REPLY attach`.
            input_t.push(
                &shared_t,
                &w_t,
                MuxQueued::Release {
                    req: 99,
                    restore: None,
                },
            );
            let _ = done_tx.send(());
        });
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("worker started");

        // While `role_write` is held, `signal_down` (`ctrl` + `invalidate_live`)
        // MUST complete immediately without touching `role_write`.
        shared.signal_down("host_offline");
        assert!(shared.live.lock().unwrap().is_none());
        assert!(shared.ctrl.lock().unwrap().host_down);

        // First writer finishes emitting its frame while still holding `role_write`.
        w.write_frame(&encode_role_event(11, "own", None)).unwrap();
        assert!(
            done_rx.try_recv().is_err(),
            "racing release must stay blocked behind held role_write"
        );

        // Release `role_write`: the racing release proceeds, clears role, and
        // writes `REPLY attach` strictly AFTER `EVENT role own`.
        drop(wg);
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("racing release should finish once role_write is released");
        worker.join().unwrap();

        {
            let r = shared.role.lock().unwrap();
            assert!(!r.tracker.client_owner);
            assert!(r.saved_lease.is_none());
        }

        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 4096];
        let mut frames = Vec::new();
        while frames.len() < 2 {
            while let Some(f) = dec.next_frame().unwrap() {
                frames.push(f);
            }
            if frames.len() >= 2 {
                break;
            }
            let n = sock_r.read(&mut buf).unwrap();
            assert!(n > 0);
            dec.feed(&buf[..n]);
        }
        assert_eq!(frames[0].ty, ty::EVENT);
        assert_eq!(frames[0].stream, 11);
        let v0: Value = serde_json::from_slice(&frames[0].payload).unwrap();
        assert_eq!(v0, json!({"ev": "role", "role": "own"}));

        assert_eq!(frames[1].ty, ty::REPLY);
        let v1: Value = serde_json::from_slice(&frames[1].payload).unwrap();
        assert_eq!(v1, json!({"req": 99, "ok": true, "role": "attach"}));
    }

    /// Follow-up #1: when `close_current_session` fails AND the closer queue is
    /// full, a subsequent successful `open_input` inside `close_and_reopen_attach`
    /// must hand the surviving old session id to `shared.pending_closes` instead
    /// of silently overwriting and losing it.
    #[test]
    fn t128_followup1_close_and_reopen_attach_records_unclosed_session() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_CLOSE => json!({"error": "simulated close failure"}),
                    agent_bus::INPUT_OPEN => json!({"data": agent_bus::InputOpened {
                        session: "in-fresh".into(),
                        handle: 1,
                        cols: 80,
                        rows: 24,
                        instance: "inst-f1".into(),
                        generation: 2,
                        watched: true,
                        lease_recall: true,
                        conn: 12,
                        owner_seq: 1,
                    }}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        // Fill a bounded capacity-1 closer channel so `enqueue_close` refuses the handoff.
        let (cap1_tx, _cap1_rx) = std::sync::mpsc::sync_channel::<CloseJob>(1);
        let orig_tx = bridge.close_tx.lock().unwrap().replace(cap1_tx);
        let client = RpcClient::new(bus.conn.clone(), Duration::ZERO);
        assert!(bridge.enqueue_close(
            client.clone(),
            "host-a".into(),
            CloseTarget::Input("fill-1".into()),
        ));

        let (sock_w, _sock_r) = UnixStream::pair().unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let shared = Arc::new(HandleShared {
            handle: 1,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole::default())),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });
        let session_id = Arc::new(Mutex::new("in-unclosed".to_string()));
        let mut pump = MuxInputPump {
            handle: 1,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: BusHandle {
                session_id: 1,
                conn: bus.conn.clone(),
                client,
            },
            session: "in-unclosed".into(),
            session_id: Arc::clone(&session_id),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: Context::background(),
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        let meta = pump.close_and_reopen_attach(None).unwrap();
        assert_eq!(meta, (2, 12, 1));
        assert_eq!(pump.session, "in-fresh");
        assert_eq!(session_id.lock().unwrap().as_str(), "in-fresh");
        assert_eq!(
            *shared.pending_closes.lock().unwrap(),
            vec![CloseTarget::Input("in-unclosed".into())],
            "unclosed old session id must be handed to shared.pending_closes instead of dropped"
        );

        *bridge.close_tx.lock().unwrap() = orig_tx;
        bridge.shutdown();
        drop(input_sub);
    }

    /// Follow-up #2: when a client that is already `attach` sends `release` and
    /// the remote `input_release` RPC fails with a non-`not_owner` error, the
    /// mux must close+reopen the attach session and return the error reply
    /// WITHOUT emitting a redundant `EVENT role attach`.
    #[test]
    fn t128_followup2_failed_release_while_already_attach_omits_role_event() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let input_state = Arc::new(Mutex::new(MockInputState {
            fail_release: true,
            ..Default::default()
        }));
        let handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: Some(Arc::clone(&input_state)),
        });
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("f2-attrel");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(req_sub);
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // Client is ALREADY `attach` (never called `take`). Send `release` while
        // remote `input_release` returns a simulated transport/generic failure.
        c.buf.clear();
        let req_rel = c.send_req(json!({"op": "release", "handle": h}));
        let rep_rel = c.expect_reply(req_rel);
        assert_eq!(rep_rel["ok"], false, "{rep_rel}");
        assert!(
            rep_rel["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("simulated release failure"),
            "{rep_rel}"
        );
        for f in &c.buf {
            if f.ty == ty::EVENT
                && f.stream == h
                && let Ok(v) = serde_json::from_slice::<Value>(&f.payload)
            {
                assert_ne!(
                    v["ev"], "role",
                    "already-attach client must not receive EVENT role attach on failed release: {v}"
                );
            }
        }
        {
            let st = input_state.lock().unwrap();
            assert_eq!(st.releases, vec!["in-1"]);
            assert!(st.closes.iter().any(|s| s == "in-1"), "{:?}", st.closes);
            assert_eq!(st.next_sid, 2, "must reopen fresh attach session in-2");
        }

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Follow-up #3: a pending close recorded mid-reopen (e.g. when `input_close`
    /// fails and the closer is temporarily full) must flush onto the background
    /// closer as soon as the handle goes `Live`, without waiting for another
    /// link flap or disconnect.
    #[test]
    fn t128_followup3_pending_close_flushes_when_handle_goes_live() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_PUBLISH_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let screen_handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: None,
        });
        let rpc_screen = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&screen_handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _unlock_gate = UnlockGate(Arc::clone(&next_gate));

        let (open3_entered_tx, open3_entered_rx) = std::sync::mpsc::channel::<()>();
        let open3_entered_tx = Mutex::new(Some(open3_entered_tx));
        let (allow_open3_tx, allow_open3_rx) = std::sync::mpsc::channel::<()>();
        let allow_open3_rx = Mutex::new(Some(allow_open3_rx));
        let (flushed_in2_tx, flushed_in2_rx) = std::sync::mpsc::channel::<String>();

        #[derive(Default)]
        struct F3InputState {
            next_sid: u64,
            failed_in2_close_once: bool,
        }
        let st = Arc::new(Mutex::new(F3InputState::default()));
        let st_cb = Arc::clone(&st);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        let sid_num = {
                            let mut g = st_cb.lock().unwrap();
                            g.next_sid += 1;
                            g.next_sid
                        };
                        if sid_num == 3 {
                            if let Some(tx) = open3_entered_tx.lock().unwrap().take() {
                                let _ = tx.send(());
                            }
                            if let Some(rx) = allow_open3_rx.lock().unwrap().take() {
                                let _ = rx.recv_timeout(Duration::from_secs(10));
                            }
                        }
                        json!({"data": agent_bus::InputOpened {
                            session: format!("in-{sid_num}"),
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-mock".into(),
                            generation: 2,
                            watched: true,
                            lease_recall: true,
                            conn: sid_num + 10,
                            owner_seq: 1,
                        }})
                    }
                    agent_bus::INPUT_TAKE => json!({"data": agent_bus::InputSize {
                        cols: req.cols.max(95),
                        rows: req.rows.max(25),
                        transient: Some(true),
                        generation: 2,
                        lease: "tok-f3".into(),
                        owned: None,
                        conn: 11,
                        owner_seq: 2,
                    }}),
                    agent_bus::INPUT_RELEASE => json!({"error": "simulated release failure"}),
                    agent_bus::INPUT_CLOSE => {
                        let mut g = st_cb.lock().unwrap();
                        if req.session == "in-2" && !g.failed_in2_close_once {
                            g.failed_in2_close_once = true;
                            drop(g);
                            json!({"error": "simulated first close failure for in-2"})
                        } else {
                            let sid = req.session.clone();
                            drop(g);
                            if sid == "in-2" {
                                let _ = flushed_in2_tx.send(sid);
                            }
                            json!({})
                        }
                    }
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("f3-liveflush");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let h = c.expect_reply(req_sub)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // Take transient lease on in-1, then drop host so actor enters try_reopen on return.
        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(req_tk)["ok"], true);

        drop(alive);
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "reconnecting");

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_PUBLISH_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = resume_rx.recv_timeout(Duration::from_secs(10));
        }));

        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("actor reached reopen publish hook");

        // Send non-live release so actor takes `!still_wanted` -> failed release ->
        // failed close("in-2") -> closer full -> `record_pending_close(None, Some("in-2"))`.
        let req_rel = c.send_req(json!({"op": "release", "handle": h}));
        assert_eq!(c.expect_reply(req_rel)["role"], "attach");

        // Temporarily make `bridge.close_tx` full so `enqueue_close("in-2")` returns false.
        let bridge = server.bridge.as_ref().unwrap();
        let (cap1_tx, _cap1_rx) = std::sync::mpsc::sync_channel::<CloseJob>(1);
        let orig_tx = bridge.close_tx.lock().unwrap().replace(cap1_tx);
        let filler_client = RpcClient::new(bus.conn.clone(), Duration::ZERO);
        assert!(bridge.enqueue_close(
            filler_client,
            "host-a".into(),
            CloseTarget::Input("fill-1".into()),
        ));

        resume_tx.send(()).unwrap();
        open3_entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("actor should record pending close for in-2 before opening in-3");

        // Restore the real closer before `open_input("in-3")` returns so when
        // the handle transitions to `Live`, `enqueue_pending_closes` flushes `"in-2"`.
        *bridge.close_tx.lock().unwrap() = orig_tx;
        allow_open3_tx.send(()).unwrap();

        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // Without any further flap or disconnect, `"in-2"` must be closed immediately!
        let closed_sid = flushed_in2_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("pending close for in-2 must flush when handle goes live");
        assert_eq!(closed_sid, "in-2");

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive2);
        drop(rpc_screen);
        drop(input_sub);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Follow-up #4: if `do_release` fails, closes the old session (clearing
    /// `self.session`), and `open_input` fails, subsequent `take` (`with_session`)
    /// and `key` (`send_batch`) ops must reopen a fresh session instead of
    /// sending an empty session id (which `agent-bus` rejects permanently with
    /// `"input <action> request names no session"`).
    #[test]
    fn t128_followup4_empty_session_after_failed_release_reopen_recovers_on_next_op() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let next_gate = Arc::new((Mutex::new(false), Condvar::new()));
        let screen_handler = Arc::new(MockScreenHandler {
            next_gate: Arc::clone(&next_gate),
            sent_first: Mutex::new(HashSet::new()),
            next_stream: AtomicU64::new(0),
            input_state: None,
        });
        let rpc_screen = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&screen_handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _unlock_gate = UnlockGate(Arc::clone(&next_gate));

        #[derive(Default)]
        struct F4State {
            next_sid: u64,
            fail_next_open: bool,
            saw_empty_session: bool,
            sent_sessions: Vec<String>,
            take_sessions: Vec<String>,
        }
        let st = Arc::new(Mutex::new(F4State::default()));
        let st_cb = Arc::clone(&st);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let mut g = st_cb.lock().unwrap();
                if req.action != agent_bus::INPUT_OPEN && req.session.is_empty() {
                    g.saw_empty_session = true;
                }
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        if g.fail_next_open {
                            g.fail_next_open = false;
                            json!({"error": "simulated transient open failure"})
                        } else {
                            g.next_sid += 1;
                            let sid = format!("in-{}", g.next_sid);
                            json!({"data": agent_bus::InputOpened {
                                session: sid,
                                handle: 1,
                                cols: 80,
                                rows: 24,
                                instance: "inst-f4".into(),
                                generation: 2,
                                watched: true,
                                lease_recall: true,
                                conn: g.next_sid + 20,
                                owner_seq: 1,
                            }})
                        }
                    }
                    agent_bus::INPUT_TAKE => {
                        g.take_sessions.push(req.session.clone());
                        json!({"data": agent_bus::InputSize {
                            cols: req.cols.max(95),
                            rows: req.rows.max(25),
                            transient: Some(true),
                            generation: 2,
                            lease: "tok-f4".into(),
                            owned: None,
                            conn: g.next_sid + 20,
                            owner_seq: 2,
                        }})
                    }
                    agent_bus::INPUT_RELEASE => json!({"error": "simulated release failure"}),
                    agent_bus::INPUT_CLOSE => json!({}),
                    agent_bus::INPUT_SEND => {
                        g.sent_sessions.push(req.session.clone());
                        json!({"data": agent_bus::InputSent {
                            written: vec![req.items.len() as u64],
                            generation: 2,
                            conn: g.next_sid + 20,
                            owner_seq: 2,
                            ..Default::default()
                        }})
                    }
                    other => json!({"error": format!("unexpected {other}")}),
                };
                drop(g);
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("f4-emptysid");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let h = c.expect_reply(req_sub)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // 1. Take on in-1, then fail `release` + succeed `close(in-1)` + fail `open_input`
        //    -> leaves `pump.session == ""`.
        let req_tk1 = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(req_tk1)["ok"], true);
        st.lock().unwrap().fail_next_open = true;
        let req_rel1 = c.send_req(json!({"op": "release", "handle": h}));
        let _ = c.expect_role(h, "attach");
        assert_eq!(c.expect_reply(req_rel1)["ok"], false);

        // Next `take` (`with_session`) must automatically reopen `in-2` and succeed!
        let req_tk2 = c.send_req(json!({
            "op": "take", "handle": h, "cols": 96, "rows": 26,
            "if_vacant": true, "transient": true
        }));
        let rep_tk2 = c.expect_reply(req_tk2);
        assert_eq!(
            rep_tk2["ok"], true,
            "take after empty session must reopen: {rep_tk2}"
        );

        // 2. Fail `release` + succeed `close(in-2)` + fail `open_input` again
        //    -> leaves `pump.session == ""` again; next `key` (`send_batch`) must reopen `in-3`!
        st.lock().unwrap().fail_next_open = true;
        let req_rel2 = c.send_req(json!({"op": "release", "handle": h}));
        let _ = c.expect_role(h, "attach");
        assert_eq!(c.expect_reply(req_rel2)["ok"], false);

        let req_key = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyA", "key": "a", "text": "a", "mods": []
        }));
        let rep_key = c.expect_reply(req_key);
        assert_eq!(
            rep_key["ok"], true,
            "key after empty session must reopen: {rep_key}"
        );

        {
            let g = st.lock().unwrap();
            assert!(!g.saw_empty_session, "must never send an empty session id");
            assert_eq!(g.take_sessions, vec!["in-1", "in-2"]);
            assert_eq!(g.sent_sessions, vec!["in-3"]);
        }

        drop(c);
        {
            let (lock, cv) = &*next_gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        server.stop();
        drop(alive);
        drop(rpc_screen);
        drop(input_sub);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Follow-up #5: a closed-queue `release` racing `MuxInputPump::reopen`
    /// right between adopting the recalled lease and writing `EVENT role own`
    /// must serialize behind `role_write` so the client never observes
    /// `REPLY { ok: true, role: "attach" }` followed by a stale `EVENT role own`.
    #[test]
    fn t128_followup5_reopen_role_own_cannot_invert_with_closed_queue_release() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *PUMP_REOPEN_ADOPTED_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => json!({"data": agent_bus::InputOpened {
                        session: "in-2".into(),
                        handle: 1,
                        cols: 80,
                        rows: 24,
                        instance: "inst-f5".into(),
                        generation: 2,
                        watched: true,
                        lease_recall: true,
                        conn: 15,
                        owner_seq: 1,
                    }}),
                    agent_bus::INPUT_TAKE => json!({"data": agent_bus::InputSize {
                        cols: 95,
                        rows: 25,
                        transient: Some(true),
                        generation: 2,
                        lease: "tok-f5".into(),
                        owned: None,
                        conn: 15,
                        owner_seq: 2,
                    }}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let shared = Arc::new(HandleShared {
            handle: 12,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole {
                tracker: test_tracker(2, false, false),
                saved_lease: Some(SavedLease {
                    lease: "tok-f5".into(),
                    generation: 2,
                    cols: Some(95),
                    rows: Some(25),
                }),
                client_watch: false,
                pending_demote_reason: None,
                viewport: None,
            })),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });

        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        let (_, cancel_in) = Context::with_cancel(&Context::background());
        let closed_input = Arc::new(MuxInput {
            handle: 12,
            epoch: 1,
            queue: Arc::new((
                Mutex::new(MuxInputQueue {
                    closed: true,
                    ..Default::default()
                }),
                Condvar::new(),
            )),
            cancel: cancel_in,
            session_id: Arc::new(Mutex::new("in-1".into())),
            thread: Mutex::new(None),
        });
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 1,
            stream_id: "s-1".into(),
            live_ctx: live_ctx.clone(),
            live_cancel,
            input: Some(Arc::clone(&closed_input)),
            bus: bus_handle.clone(),
        });

        let mut pump = MuxInputPump {
            handle: 12,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: bus_handle,
            session: "in-1".into(),
            session_id: Arc::new(Mutex::new("in-1".into())),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: live_ctx,
            w: Arc::clone(&w),
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        let (adopted_tx, adopted_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        *PUMP_REOPEN_ADOPTED_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = adopted_tx.send(());
            let _ = resume_rx.recv_timeout(Duration::from_secs(10));
        }));

        let reopen_thread = std::thread::spawn(move || pump.reopen());
        adopted_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("pump should pause right after adoption under role_write");
        assert!(
            shared.role_write.try_lock().is_err(),
            "role_write must be held across the adoption-to-write window"
        );

        // Race a closed-queue `release` right in the adoption-to-write window!
        let (rel_started_tx, rel_started_rx) = std::sync::mpsc::channel::<()>();
        let (rel_done_tx, rel_done_rx) = std::sync::mpsc::channel::<()>();
        let shared_r = Arc::clone(&shared);
        let w_r = Arc::clone(&w);
        let input_r = Arc::clone(&closed_input);
        let rel_thread = std::thread::spawn(move || {
            let _ = rel_started_tx.send(());
            input_r.push(
                &shared_r,
                &w_r,
                MuxQueued::Release {
                    req: 51,
                    restore: None,
                },
            );
            let _ = rel_done_tx.send(());
        });
        rel_started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("release thread started");
        assert!(
            rel_done_rx.try_recv().is_err(),
            "closed-queue release must wait behind role_write until EVENT role own is written"
        );

        resume_tx.send(()).unwrap();
        reopen_thread.join().unwrap().unwrap();
        rel_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("release thread should complete once role_write drops");
        rel_thread.join().unwrap();

        // Final role must be `attach` (release won last) and wire order must be
        // strictly `[EVENT role own, REPLY { req: 51, ok: true, role: "attach" }]`!
        assert!(!shared.role.lock().unwrap().tracker.client_owner);
        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 4096];
        let mut frames = Vec::new();
        while frames.len() < 2 {
            while let Some(f) = dec.next_frame().unwrap() {
                frames.push(f);
            }
            if frames.len() >= 2 {
                break;
            }
            let n = sock_r.read(&mut buf).unwrap();
            assert!(n > 0);
            dec.feed(&buf[..n]);
        }
        assert_eq!(frames[0].ty, ty::EVENT);
        assert_eq!(frames[0].stream, 12);
        let v0: Value = serde_json::from_slice(&frames[0].payload).unwrap();
        assert_eq!(v0, json!({"ev": "role", "role": "own"}));

        assert_eq!(frames[1].ty, ty::REPLY);
        let v1: Value = serde_json::from_slice(&frames[1].payload).unwrap();
        assert_eq!(v1, json!({"req": 51, "ok": true, "role": "attach"}));

        bridge.shutdown();
        drop(input_sub);
    }

    struct ChannelScreenState {
        active_stream: String,
        closed: bool,
        queue: std::collections::VecDeque<(u64, Vec<u8>)>,
    }

    /// Minimal `agent_bus::Handler` serving `OP_SCREEN` from a queue of
    /// `(generation, encoded_frames)` batches so tests can deterministically
    /// inject `EVENT owner` / `REPAINT` / `OUTPUT` frames with zero sleeps.
    struct ChannelScreenHandler {
        instance: String,
        open_gen: u64,
        next_stream: AtomicU64,
        state: (Mutex<ChannelScreenState>, Condvar),
    }

    impl ChannelScreenHandler {
        fn new(instance: &str, open_gen: u64) -> Arc<Self> {
            Arc::new(Self {
                instance: instance.into(),
                open_gen,
                next_stream: AtomicU64::new(0),
                state: (
                    Mutex::new(ChannelScreenState {
                        active_stream: String::new(),
                        closed: false,
                        queue: std::collections::VecDeque::new(),
                    }),
                    Condvar::new(),
                ),
            })
        }

        fn push(&self, generation: u64, frames: Vec<u8>) {
            let (lock, cv) = &self.state;
            lock.lock().unwrap().queue.push_back((generation, frames));
            cv.notify_all();
        }

        fn close(&self) {
            let (lock, cv) = &self.state;
            lock.lock().unwrap().closed = true;
            cv.notify_all();
        }
    }

    struct CloseChannelScreen(Arc<ChannelScreenHandler>);
    impl Drop for CloseChannelScreen {
        fn drop(&mut self) {
            self.0.close();
        }
    }

    impl agent_bus::Handler for ChannelScreenHandler {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("unused")
        }
        fn status(
            &self,
            _: &Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn screen_open(
            &self,
            _: &Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            let n = self.next_stream.fetch_add(1, Ordering::SeqCst) + 1;
            let stream = format!("s-{n}");
            let (lock, cv) = &self.state;
            lock.lock().unwrap().active_stream = stream.clone();
            cv.notify_all();
            Ok(agent_bus::ScreenOpened {
                stream,
                handle: 1,
                cols: 80,
                rows: 24,
                seq: 1,
                instance: self.instance.clone(),
                generation: self.open_gen,
                watched: true,
            })
        }
        fn screen_next(
            &self,
            ctx: &Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            let (lock, cv) = &self.state;
            let mut st = lock.lock().unwrap();
            loop {
                if ctx.is_done() {
                    anyhow::bail!("canceled");
                }
                if st.active_stream != req.stream {
                    anyhow::bail!("stream superseded");
                }
                if let Some((generation, frames)) = st.queue.pop_front() {
                    return Ok(agent_bus::ScreenFrames {
                        frames,
                        seq: 2,
                        lagged: false,
                        closed: false,
                        generation,
                    });
                }
                if st.closed {
                    return Ok(agent_bus::ScreenFrames {
                        frames: Vec::new(),
                        seq: 2,
                        lagged: false,
                        closed: false,
                        generation: self.open_gen,
                    });
                }
                // Event-driven wait: woken by `push`, `screen_open` (new active_stream),
                // `screen_close`, or `close()`.
                st = cv.wait(st).unwrap();
            }
        }
        fn screen_close(&self, _: &Context, req: agent_bus::ScreenRequest) -> anyhow::Result<()> {
            let (lock, cv) = &self.state;
            let mut st = lock.lock().unwrap();
            if st.active_stream == req.stream {
                st.active_stream.clear();
            }
            cv.notify_all();
            Ok(())
        }
    }

    /// Review item 1: stale `truth_owner` after an interrupted in-flight `take`.
    /// 1. `take` is in flight and `EVENT owner(us, n)` is suppressed (`truth_owner = true`).
    /// 2. Link drops (`host_offline`) -> `take` answers `unavailable`.
    /// 3. `try_reopen` publishes with a new conn.
    /// 4. Next `take if_vacant` is refused `owned` by our own orphan -> must NOT
    ///    emit a bogus `EVENT role own`!
    #[test]
    fn review_item1_stale_truth_owner_after_interrupted_take_does_not_emit_bogus_own() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let screen_handler = ChannelScreenHandler::new("inst-r1", 1);
        let rpc_screen = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&screen_handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_screen = CloseChannelScreen(Arc::clone(&screen_handler));

        let (take1_entered_tx, take1_entered_rx) = std::sync::mpsc::channel::<()>();
        let (take1_release_tx, take1_release_rx) = std::sync::mpsc::channel::<()>();
        let take1_entered_tx = Mutex::new(Some(take1_entered_tx));
        let take1_release_rx = Mutex::new(take1_release_rx);
        let in_open_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let in_open_count_h = Arc::clone(&in_open_count);
        let take_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let take_count_h = Arc::clone(&take_count);

        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        let n = in_open_count_h.fetch_add(1, Ordering::SeqCst) + 1;
                        let (conn, seq) = if n == 1 { (5, 1) } else { (9, 2) };
                        json!({"data": agent_bus::InputOpened {
                            session: format!("in-{n}"),
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-r1".into(),
                            generation: 1,
                            watched: true,
                            lease_recall: true,
                            conn,
                            owner_seq: seq,
                        }})
                    }
                    agent_bus::INPUT_TAKE => {
                        let n = take_count_h.fetch_add(1, Ordering::SeqCst) + 1;
                        if n == 1 {
                            if let Some(tx) = take1_entered_tx.lock().unwrap().take() {
                                let _ = tx.send(());
                            }
                            let _ = take1_release_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(Duration::from_secs(5));
                            json!({"error": "host dropped mid-take"})
                        } else {
                            // Refused `owned` by our own orphan conn 5!
                            json!({"data": agent_bus::InputSize {
                                owned: Some(agent_bus::InputOwned {
                                    message: "owned by orphan".into(),
                                    owner: Some(agent_bus::InputOwner {
                                        conn: 5,
                                        client: "rmuxai-input/workstation".into(),
                                        transient: true,
                                    }),
                                }),
                                ..Default::default()
                            }})
                        }
                    }
                    agent_bus::INPUT_CLOSE => json!({}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        // Queue initial gen=1 REPAINT so subscribe completes.
        screen_handler.push(
            1,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 1,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );

        let sock_dir = tmp_socket_dir("r1-stale-truth");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let h = c.expect_reply(req_sub)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // 1. Start `take` (in-flight). While parked, deliver `EVENT owner(conn=5, seq=2)`
        //    plus an output sentinel so we know the actor processed and suppressed it!
        let req_tk1 = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        take1_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("first take should enter handler");
        let mut owner_ev = frame::encode_json(
            ty::EVENT,
            1,
            &json!({"ev": "owner", "owner": {"conn": 5, "client": "us", "transient": true}, "owner_seq": 2}),
        );
        owner_ev.extend_from_slice(&frame::encode_output(1, 2, b"SUPPRESSED"));
        screen_handler.push(1, owner_ev);
        // Wait for our output sentinel on the client socket (zero sleep!).
        loop {
            let f = c.pop_frame("SUPPRESSED OUTPUT");
            if f.stream == h && f.ty == ty::OUTPUT {
                break;
            }
            if f.stream == h && f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                assert_ne!(
                    v["ev"], "role",
                    "take in flight must suppress EVENT role: {v}"
                );
            }
        }

        // 2. Drop `alive` (link drops) -> `signal_down` cancels `live_ctx` while
        //    `take` is in flight -> `do_take` hits `ctx.is_done()`, answers
        //    `unavailable`, and link transitions to `reconnecting`.
        drop(alive);
        let rep_tk1 = c.expect_reply(req_tk1);
        assert_eq!(rep_tk1["ok"], false, "{rep_tk1}");
        assert_eq!(rep_tk1["error"]["code"], "unavailable", "{rep_tk1}");
        let _ = c.expect_link(h, "reconnecting");
        let _ = take1_release_tx.send(());

        // 3. Reconnect (`try_reopen` publishes with new conn=9, seq=2).
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "live");
        screen_handler.push(
            1,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 3,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );
        c.expect_repaint(h);

        // 4. Next `take if_vacant` refused `owned` by our own orphan conn 5 ->
        //    must return `owned` and emit ZERO bogus `EVENT role own`!
        let req_tk2 = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        let rep_tk2 = c.expect_reply(req_tk2);
        assert_eq!(rep_tk2["ok"], false, "{rep_tk2}");
        assert_eq!(rep_tk2["error"]["code"], "owned", "{rep_tk2}");

        // Send a trailing screen OUTPUT sentinel to flush any frame written after REPLY.
        screen_handler.push(1, frame::encode_output(1, 4, b"AFTER"));
        loop {
            let f = c.pop_frame("AFTER OUTPUT");
            if f.stream == h && f.ty == ty::OUTPUT {
                break;
            }
            if f.stream == h && f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                assert_ne!(
                    v["ev"], "role",
                    "owned refusal after interrupted take must NEVER emit bogus EVENT role own: {v}"
                );
            }
        }

        drop(c);
        screen_handler.close();
        server.stop();
        drop(alive2);
        drop(rpc_screen);
        drop(input_sub);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Review item 1 (by-construction guard): dropping an armed outermost
    /// `InFlightRpcGuard` marks `needs_reconcile = true`, and the next role
    /// writer reconciles `client_owner` to `truth_owner`.
    #[test]
    fn review_item1_inflight_guard_drop_reconciles_on_next_role_point() {
        let role = Arc::new(Mutex::new(HandleRole::default()));
        {
            let mut r = role.lock().unwrap();
            r.tracker.on_input_opened(1, 5, 1);
            assert_eq!(r.tracker.finish_take(1, 5, 2, false), (true, None));
        }
        {
            let _guard = InFlightRpcGuard::begin(&role, InFlightRoleRpc::Reopen);
            let mut r = role.lock().unwrap();
            assert_eq!(
                r.tracker.on_screen_owner(ScreenOwnerObs {
                    generation: 1,
                    owner_seq: 3,
                    conn: Some(9),
                    transient: false,
                    reason: None,
                }),
                None
            );
            // `_guard` drops armed without explicit `finish`.
        }
        let mut r = role.lock().unwrap();
        assert!(r.tracker.needs_reconcile);
        assert_eq!(
            r.tracker.finish_send(1, 5, 2, None, ""),
            Some(RoleEmit {
                owner: false,
                reason: None,
            })
        );
        assert!(!r.tracker.needs_reconcile && !r.tracker.client_owner);
    }

    /// Review item 2: when `MuxInputPump::reopen()` fails mid-flight (non-flap
    /// error on `open_input`), any `EVENT owner` suppressed while `Reopen` was
    /// in flight must be reconciled immediately under `role_write` so an idle
    /// client never stays stuck `own`.
    #[test]
    fn review_item2_reopen_failure_mid_flight_reconciles_suppressed_event() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let mut tracker = RoleTracker::default();
        tracker.on_input_opened(2, 5, 1);
        assert_eq!(tracker.finish_take(2, 5, 2, true), (true, None));
        let shared = Arc::new(HandleShared {
            handle: 15,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole {
                tracker,
                saved_lease: Some(SavedLease {
                    lease: "tok-r2".into(),
                    generation: 2,
                    cols: Some(95),
                    rows: Some(25),
                }),
                client_watch: false,
                pending_demote_reason: None,
                viewport: None,
            })),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });
        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 1,
            stream_id: "s-1".into(),
            live_ctx: live_ctx.clone(),
            live_cancel,
            input: None,
            bus: bus_handle.clone(),
        });

        // Serve `INPUT_OPEN`: while `Reopen` is in flight, deliver foreign takeover
        // `EVENT owner(conn=99, seq=3)` (suppressed!), then fail `open_input` with
        // a non-flap error.
        let shared_h = Arc::clone(&shared);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        let mut r = shared_h.role.lock().unwrap();
                        assert_eq!(r.tracker.rpc_in_flight, Some(InFlightRoleRpc::Reopen));
                        assert_eq!(
                            r.tracker.on_screen_owner(ScreenOwnerObs {
                                generation: 2,
                                owner_seq: 3,
                                conn: Some(99),
                                transient: false,
                                reason: None,
                            }),
                            None
                        );
                        json!({"error": "termd busy: cannot open"})
                    }
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let mut pump = MuxInputPump {
            handle: 15,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: bus_handle,
            session: "in-1".into(),
            session_id: Arc::new(Mutex::new("in-1".into())),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: live_ctx,
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        assert!(pump.reopen().is_err());
        {
            let r = shared.role.lock().unwrap();
            assert!(!r.tracker.client_owner, "must reconcile suppressed attach");
            assert!(
                r.saved_lease.is_none(),
                "saved_lease must clear when reconciled to attach"
            );
        }

        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 1024];
        let n = sock_r.read(&mut buf).unwrap();
        dec.feed(&buf[..n]);
        let f = dec
            .next_frame()
            .unwrap()
            .expect("expected EVENT role attach after reopen error");
        assert_eq!(f.ty, ty::EVENT);
        assert_eq!(f.stream, 15);
        let v: Value = serde_json::from_slice(&f.payload).unwrap();
        assert_eq!(v, json!({"ev": "role", "role": "attach"}));

        bridge.shutdown();
        drop(input_sub);
    }

    /// Review item 5: rollout step 1 (old serving `rmuxai` returning `conn = 0,
    /// owner_seq = 0` on input replies, combined with new `g3d-termd` whose
    /// `EVENT owner` frames carry `owner_seq > 0` forwarded verbatim).
    /// Must behave identically to pre-push code: ignore screen `owner_seq`,
    /// clear ownership + `saved_lease` on `resize` `not_owner`, emit no bogus
    /// `EVENT role attach` on subsequent `send`, and emit no `EVENT role own`
    /// ahead of reinstated `resize` `REPLY ok`.
    #[test]
    fn review_item5_rollout_step1_old_serving_host_new_termd_legacy_behavior() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let screen_handler = ChannelScreenHandler::new("inst-r5", 1);
        let rpc_screen = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&screen_handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_screen = CloseChannelScreen(Arc::clone(&screen_handler));

        let resize_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let resize_count_h = Arc::clone(&resize_count);
        let saw_recall = Arc::new(AtomicBool::new(false));
        let saw_recall_h = Arc::clone(&saw_recall);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => json!({"data": agent_bus::InputOpened {
                        session: "in-1".into(),
                        handle: 1,
                        cols: 80,
                        rows: 24,
                        instance: "inst-r5".into(),
                        generation: 1,
                        watched: true,
                        lease_recall: true,
                        conn: 0,
                        owner_seq: 0,
                    }}),
                    agent_bus::INPUT_TAKE => {
                        if req.recall {
                            saw_recall_h.store(true, Ordering::SeqCst);
                        }
                        json!({"data": agent_bus::InputSize {
                            cols: 95,
                            rows: 25,
                            transient: Some(true),
                            generation: 1,
                            lease: "tok-r5".into(),
                            owned: None,
                            conn: 0,
                            owner_seq: 0,
                        }})
                    }
                    agent_bus::INPUT_RESIZE => {
                        let n = resize_count_h.fetch_add(1, Ordering::SeqCst) + 1;
                        if n == 1 {
                            json!({"error": agent_termd::input::NOT_OWNER})
                        } else {
                            // Reinstated durable resize succeeding with legacy 0 fields.
                            json!({"data": agent_bus::InputSize {
                                cols: 100,
                                rows: 30,
                                transient: Some(false),
                                generation: 1,
                                lease: String::new(),
                                owned: None,
                                conn: 0,
                                owner_seq: 0,
                            }})
                        }
                    }
                    agent_bus::INPUT_SEND => json!({"data": agent_bus::InputSent {
                        written: vec![req.items.len() as u64],
                        owner: Some(false),
                        generation: 1,
                        conn: 0,
                        owner_seq: 0,
                        ..Default::default()
                    }}),
                    agent_bus::INPUT_CLOSE => json!({}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        screen_handler.push(
            1,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 1,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );

        let sock_dir = tmp_socket_dir("r5-rollout1");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let h = c.expect_reply(req_sub)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // 1. Take transiently (`saved_lease` recorded; `host_role_push == false`).
        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(req_tk)["ok"], true);

        // 2. New termd sends `EVENT owner` WITH `owner_seq = 5` (forwarded verbatim).
        //    Must NOT emit `EVENT role` or advance `owner_seq`!
        let mut ev_frames = frame::encode_json(
            ty::EVENT,
            1,
            &json!({"ev": "owner", "owner": {"conn": 99, "client": "peer", "transient": false}, "owner_seq": 5}),
        );
        ev_frames.extend_from_slice(&frame::encode_output(1, 2, b"MARK1"));
        screen_handler.push(1, ev_frames);
        loop {
            let f = c.pop_frame("MARK1 OUTPUT");
            if f.stream == h && f.ty == ty::OUTPUT {
                break;
            }
            if f.stream == h && f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                assert_ne!(
                    v["ev"], "role",
                    "rollout step 1 must ignore EVENT owner: {v}"
                );
            }
        }

        // 3. `resize` returns `not_owner` -> must clear ownership & `saved_lease`.
        let req_rs1 = c.send_req(json!({"op": "resize", "handle": h, "cols": 90, "rows": 24}));
        let rep_rs1 = c.expect_reply(req_rs1);
        assert_eq!(rep_rs1["error"]["code"], "not_owner", "{rep_rs1}");

        // 4. Subsequent `key` with `InputSent { owner: Some(false) }` must NOT
        //    emit a bogus `EVENT role attach` (ownership was already cleared!).
        let req_k = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyA", "key": "a", "text": "a", "mods": []
        }));
        loop {
            let f = c.pop_frame("REPLY key");
            if f.ty == ty::REPLY {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v["req"] == req_k {
                    assert_eq!(v["ok"], true, "{v}");
                    break;
                }
            }
            if f.stream == h && f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                assert_ne!(
                    v["ev"], "role",
                    "rollout step 1 key after resize not_owner must not emit EVENT role attach: {v}"
                );
            }
        }

        // 5. Reinstated `resize` succeeding while `attach` on old host must NOT
        //    emit `EVENT role own` ahead of `REPLY ok`.
        let req_rs2 = c.send_req(json!({"op": "resize", "handle": h, "cols": 100, "rows": 30}));
        loop {
            let f = c.pop_frame("REPLY resize2");
            if f.ty == ty::REPLY {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                if v["req"] == req_rs2 {
                    assert_eq!(v["ok"], true, "{v}");
                    break;
                }
            }
            if f.stream == h && f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                assert_ne!(
                    v["ev"], "role",
                    "rollout step 1 resize ok must not emit EVENT role own: {v}"
                );
            }
        }

        // 6. Drop & reconnect -> verify `saved_lease` was cleared (zero recall!).
        drop(alive);
        let _ = c.expect_link(h, "reconnecting");
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "live");
        screen_handler.push(
            1,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 3,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );
        assert!(
            !saw_recall.load(Ordering::SeqCst),
            "resize not_owner on rollout step 1 host must clear saved_lease"
        );

        drop(c);
        screen_handler.close();
        server.stop();
        drop(alive2);
        drop(rpc_screen);
        drop(input_sub);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// Review item 3a: when `do_take` returns `Ok` just before the handle is
    /// invalidated and a closed-queue `release` replies `ok attach`, `do_take`
    /// MUST re-check the live epoch under `role_write -> live -> role`, refuse
    /// to adopt `saved_lease` or write `REPLY own`, close the stale session,
    /// and reply `unavailable`.
    #[test]
    fn review_item3_do_take_ok_stale_epoch_does_not_adopt_or_write_own() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        struct ClearHooks;
        impl Drop for ClearHooks {
            fn drop(&mut self) {
                *PUMP_TAKE_OK_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHooks;

        let closed_sids = Arc::new(Mutex::new(Vec::<String>::new()));
        let closed_sids_h = Arc::clone(&closed_sids);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_TAKE => json!({"data": agent_bus::InputSize {
                        cols: 95,
                        rows: 25,
                        transient: Some(true),
                        generation: 2,
                        lease: "tok-stale-take".into(),
                        owned: None,
                        conn: 15,
                        owner_seq: 2,
                    }}),
                    agent_bus::INPUT_CLOSE => {
                        closed_sids_h.lock().unwrap().push(req.session);
                        json!({})
                    }
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let mut tracker = RoleTracker::default();
        tracker.on_input_opened(2, 15, 1);
        let shared = Arc::new(HandleShared {
            handle: 21,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole {
                tracker,
                saved_lease: None,
                client_watch: false,
                pending_demote_reason: None,
                viewport: None,
            })),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });

        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        let (_, cancel_in) = Context::with_cancel(&Context::background());
        let closed_input = Arc::new(MuxInput {
            handle: 21,
            epoch: 1,
            queue: Arc::new((
                Mutex::new(MuxInputQueue {
                    closed: true,
                    ..Default::default()
                }),
                Condvar::new(),
            )),
            cancel: cancel_in,
            session_id: Arc::new(Mutex::new("in-stale".into())),
            thread: Mutex::new(None),
        });
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 1,
            stream_id: "s-1".into(),
            live_ctx: live_ctx.clone(),
            live_cancel,
            input: Some(Arc::clone(&closed_input)),
            bus: bus_handle.clone(),
        });

        let pump_session_id = Arc::new(Mutex::new("in-stale".to_string()));
        let mut pump = MuxInputPump {
            handle: 21,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: bus_handle,
            session: "in-stale".into(),
            session_id: Arc::clone(&pump_session_id),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: live_ctx,
            w: Arc::clone(&w),
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        let (ok_tx, ok_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        *PUMP_TAKE_OK_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = ok_tx.send(());
            let _ = resume_rx.recv_timeout(Duration::from_secs(10));
        }));

        let take_thread = std::thread::spawn(move || {
            pump.do_take(
                42,
                InputTake {
                    cols: Some(95),
                    rows: Some(25),
                    if_vacant: true,
                    transient: true,
                    lease: None,
                    recall: false,
                },
            );
        });

        // 1. Wait until `input_take_with` returned Ok and parked right before adoption.
        ok_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("do_take should park right after Ok");

        // 2. Host drops (`invalidate_live`) and client's `release` hits closed queue -> `ok attach`.
        shared.invalidate_live();
        closed_input.push(
            &shared,
            &w,
            MuxQueued::Release {
                req: 43,
                restore: None,
            },
        );

        // 3. Resume `do_take`.
        resume_tx.send(()).unwrap();
        take_thread.join().unwrap();

        // Must NOT adopt `saved_lease` or set `client_owner = true`. On
        // `StoppingOwnEpoch` (handle still alive), the pump MUST leave
        // `"in-stale"` in `session_id` for `HandleActor::join_and_take_session`
        // + `record_pending_close` instead of calling `close_current_session()`.
        {
            let r = shared.role.lock().unwrap();
            assert!(
                r.saved_lease.is_none(),
                "stale do_take Ok must NEVER set saved_lease after release: {:?}",
                r.saved_lease
            );
            assert!(
                !r.tracker.client_owner && !r.tracker.truth_owner,
                "stale do_take Ok must leave role attach"
            );
        }
        assert!(
            closed_sids.lock().unwrap().is_empty(),
            "StoppingOwnEpoch must leave closing to HandleActor instead of calling input_close from pump"
        );
        assert_eq!(
            pump_session_id.lock().unwrap().as_str(),
            "in-stale",
            "StoppingOwnEpoch must preserve session_id for actor join_and_take_session"
        );

        // Wire frames must be strictly `[REPLY 43 ok attach, REPLY 42 unavailable]`.
        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 4096];
        let mut frames = Vec::new();
        while frames.len() < 2 {
            let n = sock_r.read(&mut buf).unwrap();
            assert!(n > 0);
            dec.feed(&buf[..n]);
            while let Some(f) = dec.next_frame().unwrap() {
                frames.push(f);
            }
        }
        let v0: Value = serde_json::from_slice(&frames[0].payload).unwrap();
        assert_eq!(v0, json!({"req": 43, "ok": true, "role": "attach"}));
        let v1: Value = serde_json::from_slice(&frames[1].payload).unwrap();
        assert_eq!(v1["req"], 42);
        assert_eq!(v1["ok"], false);
        assert_eq!(v1["error"]["code"], "unavailable");

        bridge.shutdown();
        drop(input_sub);
    }

    /// Review item 3b: `note_sent_role` and `do_resize` Ok must also re-check
    /// the live epoch under `role_write -> live -> role` and skip mutating
    /// `role` or emitting `EVENT role own` once invalidated/superseded.
    #[test]
    fn review_item3_note_sent_role_and_do_resize_ok_ignore_stale_epoch() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_RESIZE => json!({"data": agent_bus::InputSize {
                        cols: 100,
                        rows: 30,
                        transient: Some(false),
                        generation: 2,
                        lease: String::new(),
                        owned: None,
                        conn: 15,
                        owner_seq: 3,
                    }}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let mut tracker = RoleTracker::default();
        tracker.on_input_opened(2, 15, 1);
        let shared = Arc::new(HandleShared {
            handle: 22,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole {
                tracker,
                saved_lease: None,
                client_watch: false,
                pending_demote_reason: None,
                viewport: None,
            })),
            live: Mutex::new(None), // already invalidated!
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });

        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        let mut pump = MuxInputPump {
            handle: 22,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: bus_handle,
            session: "in-1".into(),
            session_id: Arc::new(Mutex::new("in-1".into())),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: Context::background(),
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        // 1. Stale `note_sent_role` claiming `owner: Some(true)` must be ignored.
        pump.note_sent_role(&InputSent {
            written: vec![1],
            owner: Some(true),
            generation: 2,
            conn: 15,
            owner_seq: 3,
            ..Default::default()
        });
        assert!(!shared.role.lock().unwrap().tracker.client_owner);

        // 2. Stale `do_resize` returning Ok must NOT emit `EVENT role own` or
        //    reply `ok: true`; it must reply `unavailable`.
        pump.do_resize(77, 100, 30);
        assert!(!shared.role.lock().unwrap().tracker.client_owner);

        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 2048];
        let n = sock_r.read(&mut buf).unwrap();
        dec.feed(&buf[..n]);
        let f = dec
            .next_frame()
            .unwrap()
            .expect("expected single REPLY unavailable");
        assert_eq!(f.ty, ty::REPLY);
        let v: Value = serde_json::from_slice(&f.payload).unwrap();
        assert_eq!(v["req"], 77);
        assert_eq!(v["ok"], false);
        assert_eq!(v["error"]["code"], "unavailable");
        assert!(
            dec.next_frame().unwrap().is_none(),
            "stale note_sent_role / do_resize must emit zero extra frames"
        );

        bridge.shutdown();
        drop(input_sub);
    }

    /// Review item 6a: when `close_and_reopen_attach` records an unclosed old
    /// session into `shared.pending_closes` because the closer was full during
    /// `close_current_session`, it must immediately flush `shared.pending_closes`
    /// right after `open_input` succeeds while the handle stays live (no flap!).
    #[test]
    fn review_item6_pump_flushes_pending_close_while_live_after_close_and_reopen_attach() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        // Replace closer with a capacity-1 channel pre-filled with 1 dummy job
        // so `close_current_session`'s `enqueue_close` fails.
        let (cap1_tx, cap1_rx) = std::sync::mpsc::sync_channel::<CloseJob>(1);
        let orig_tx = bridge.close_tx.lock().unwrap().replace(cap1_tx);
        let client = RpcClient::new(bus.conn.clone(), Duration::ZERO);
        assert!(bridge.enqueue_close(
            client.clone(),
            "host-a".into(),
            CloseTarget::Input("dummy".into()),
        ));
        let cap1_rx = Arc::new(Mutex::new(cap1_rx));
        let cap1_rx_h = Arc::clone(&cap1_rx);

        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_CLOSE => json!({"error": "simulated close failure"}),
                    agent_bus::INPUT_OPEN => {
                        // Closer frees its slot while `open_input` is in flight!
                        let dummy = cap1_rx_h
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(2))
                            .expect("drain dummy job");
                        assert!(matches!(dummy.target, CloseTarget::Input(ref s) if s == "dummy"));
                        json!({"data": agent_bus::InputOpened {
                            session: "in-fresh".into(),
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-r6".into(),
                            generation: 2,
                            watched: true,
                            lease_recall: true,
                            conn: 22,
                            owner_seq: 1,
                        }})
                    }
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let (sock_w, _sock_r) = UnixStream::pair().unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let shared = Arc::new(HandleShared {
            handle: 31,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole::default())),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });
        let session_id = Arc::new(Mutex::new("in-unclosed".to_string()));
        let mut pump = MuxInputPump {
            handle: 31,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: BusHandle {
                session_id: 1,
                conn: bus.conn.clone(),
                client,
            },
            session: "in-unclosed".into(),
            session_id,
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: Context::background(),
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        let meta = pump.close_and_reopen_attach(None).unwrap();
        assert_eq!(meta, (2, 22, 1));
        assert!(
            shared.pending_closes.lock().unwrap().is_empty(),
            "pump must flush pending_closes immediately while live after reopen succeeds"
        );
        assert!(!shared.has_pending_closes.load(Ordering::Acquire));
        let flushed = cap1_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .expect("unclosed old session must be enqueued on closer immediately");
        assert_eq!(flushed.host, "host-a");
        assert!(matches!(flushed.target, CloseTarget::Input(ref s) if s == "in-unclosed"));

        *bridge.close_tx.lock().unwrap() = orig_tx;
        bridge.shutdown();
        drop(input_sub);
    }

    /// Review item 6b: in `close_and_reopen_attach`'s shared-gone branch, if
    /// the retried `enqueue_close` returns `false`, log what's lost naming
    /// both the host and the input session id.
    #[test]
    fn review_item6_shared_gone_logs_lost_pending_close_with_host_and_session() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        struct ClearLogHook;
        impl Drop for ClearLogHook {
            fn drop(&mut self) {
                *LOST_PENDING_CLOSE_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearLogHook;

        let logged = Arc::new(Mutex::new(Vec::<String>::new()));
        let logged_h = Arc::clone(&logged);
        *LOST_PENDING_CLOSE_HOOK.lock().unwrap() = Some(Box::new(move |msg: &str| {
            logged_h.lock().unwrap().push(msg.to_string());
        }));

        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_CLOSE => json!({"error": "simulated close failure"}),
                    agent_bus::INPUT_OPEN => json!({"data": agent_bus::InputOpened {
                        session: "in-fresh".into(),
                        handle: 1,
                        cols: 80,
                        rows: 24,
                        instance: "inst-r6b".into(),
                        generation: 2,
                        watched: true,
                        lease_recall: true,
                        conn: 23,
                        owner_seq: 1,
                    }}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        let (cap1_tx, _cap1_rx) = std::sync::mpsc::sync_channel::<CloseJob>(1);
        let orig_tx = bridge.close_tx.lock().unwrap().replace(cap1_tx);
        let client = RpcClient::new(bus.conn.clone(), Duration::ZERO);
        assert!(bridge.enqueue_close(
            client.clone(),
            "host-a".into(),
            CloseTarget::Input("fill".into()),
        ));

        let (sock_w, _sock_r) = UnixStream::pair().unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let mut pump = MuxInputPump {
            handle: 32,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: std::sync::Weak::new(), // HandleShared already gone!
            target,
            conn_viewer: ConnViewer::new(),
            from: "wall@host-a".into(),
            bus: BusHandle {
                session_id: 1,
                conn: bus.conn.clone(),
                client,
            },
            session: "in-lost".into(),
            session_id: Arc::new(Mutex::new("in-lost".into())),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole::default())),
            ctx: Context::background(),
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        let meta = pump.close_and_reopen_attach(None).unwrap();
        assert_eq!(meta, (2, 23, 1));
        let msgs = logged.lock().unwrap();
        assert_eq!(msgs.len(), 1, "expected lost pending close log: {msgs:?}");
        assert!(
            msgs[0].contains("host-a") && msgs[0].contains("in-lost"),
            "lost pending close log must name host and session: {}",
            msgs[0]
        );

        *bridge.close_tx.lock().unwrap() = orig_tx;
        bridge.shutdown();
        drop(input_sub);
    }

    /// Review item 10: `do_release` when `self.session.is_empty()` must reopen
    /// a fresh session and never send an empty session id over the bus, in both
    /// `was_owner == false` (reopens then sends `input_release_with` on the new
    /// session) and `was_owner == true` (reopens with `suppress_emit` and
    /// replies `{ ok: true, role: "attach" }` without a duplicate role event).
    #[test]
    fn t128_followup4_do_release_with_empty_session() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        #[derive(Default)]
        struct RelState {
            next_sid: u64,
            saw_empty_session: bool,
            release_sessions: Vec<String>,
        }
        let st = Arc::new(Mutex::new(RelState::default()));
        let st_h = Arc::clone(&st);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let mut g = st_h.lock().unwrap();
                if req.action != agent_bus::INPUT_OPEN && req.session.is_empty() {
                    g.saw_empty_session = true;
                }
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        g.next_sid += 1;
                        let sid = format!("in-reopen-{}", g.next_sid);
                        json!({"data": agent_bus::InputOpened {
                            session: sid,
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-r10".into(),
                            generation: 2,
                            watched: true,
                            lease_recall: true,
                            conn: 30 + g.next_sid,
                            owner_seq: 1,
                        }})
                    }
                    agent_bus::INPUT_RELEASE => {
                        g.release_sessions.push(req.session.clone());
                        json!({"error": agent_termd::input::NOT_OWNER})
                    }
                    other => json!({"error": format!("unexpected {other}")}),
                };
                drop(g);
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let shared = Arc::new(HandleShared {
            handle: 41,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole::default())),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });
        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 1,
            stream_id: "s-1".into(),
            live_ctx: live_ctx.clone(),
            live_cancel,
            input: None,
            bus: bus_handle.clone(),
        });

        let session_id = Arc::new(Mutex::new(String::new()));
        let mut pump = MuxInputPump {
            handle: 41,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: bus_handle,
            session: String::new(),
            session_id: Arc::clone(&session_id),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: live_ctx,
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };

        // Case 1: `was_owner == false` with empty session -> reopens `in-reopen-1`
        // and sends `INPUT_RELEASE` on `in-reopen-1` (never `""`).
        pump.do_release(61, None);
        assert_eq!(pump.session, "in-reopen-1");
        assert_eq!(session_id.lock().unwrap().as_str(), "in-reopen-1");

        // Case 2: `was_owner == true` with empty session -> reopens `in-reopen-2`
        // silently (`suppress_emit = true`) and replies `{ ok: true, role: "attach" }`.
        {
            let mut r = shared.role.lock().unwrap();
            r.tracker.on_input_opened(2, 31, 1);
            assert_eq!(r.tracker.finish_take(2, 31, 2, true), (true, None));
        }
        pump.session.clear();
        session_id.lock().unwrap().clear();
        pump.do_release(62, None);
        assert_eq!(pump.session, "in-reopen-2");
        assert_eq!(session_id.lock().unwrap().as_str(), "in-reopen-2");
        assert!(!shared.role.lock().unwrap().tracker.client_owner);

        // Verify wire frames: exactly `[REPLY 61 not_owner, REPLY 62 ok attach]`
        // (zero duplicate `EVENT role attach`).
        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 4096];
        let mut frames = Vec::new();
        while frames.len() < 2 {
            let n = sock_r.read(&mut buf).unwrap();
            assert!(n > 0);
            dec.feed(&buf[..n]);
            while let Some(f) = dec.next_frame().unwrap() {
                frames.push(f);
            }
        }
        let v0: Value = serde_json::from_slice(&frames[0].payload).unwrap();
        assert_eq!(v0["req"], 61);
        assert_eq!(v0["ok"], false);
        assert_eq!(v0["error"]["code"], "not_owner");
        let v1: Value = serde_json::from_slice(&frames[1].payload).unwrap();
        assert_eq!(v1, json!({"req": 62, "ok": true, "role": "attach"}));
        assert!(
            dec.next_frame().unwrap().is_none(),
            "was_owner empty-session release must not emit duplicate EVENT role"
        );

        {
            let g = st.lock().unwrap();
            assert!(!g.saw_empty_session, "must never send an empty session id");
            assert_eq!(g.release_sessions, vec!["in-reopen-1"]);
        }

        bridge.shutdown();
        drop(input_sub);
    }

    /// Review round 2 item (A): on `StoppingOwnEpoch` (host drop right after
    /// `do_take` returns `Ok`), the pump MUST leave `self.session_id` intact
    /// for `HandleActor::join_and_take_session` -> `record_pending_close`
    /// instead of calling `close_current_session()` (which would fail on the
    /// offline host, clear `session_id` once `enqueue_close` accepts, and lose
    /// the close if `run_closer` also fails). On reconnect, `try_reopen` then
    /// flushes `pending_closes` and closes the old session cleanly. When the
    /// handle IS gone (`shared: Weak::new()`, `Superseded`), the pump closes
    /// directly.
    #[test]
    fn review_round2_stopping_own_epoch_leaves_session_for_actor_pending_closes() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        struct ClearHooks;
        impl Drop for ClearHooks {
            fn drop(&mut self) {
                *PUMP_TAKE_OK_HOOK.lock().unwrap() = None;
                *LIVE_INVALIDATED_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHooks;

        let screen_handler = ChannelScreenHandler::new("inst-r2a", 1);
        let rpc_screen = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&screen_handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_screen = CloseChannelScreen(Arc::clone(&screen_handler));

        #[derive(Default)]
        struct DropTakeState {
            next_sid: u64,
            host_offline: bool,
            offline_closes: Vec<String>,
            online_closes: Vec<String>,
        }
        let st = Arc::new(Mutex::new(DropTakeState::default()));
        let st_h = Arc::clone(&st);
        let (closed_on_reconnect_tx, closed_on_reconnect_rx) = std::sync::mpsc::channel::<String>();
        let closed_tx = Mutex::new(Some(closed_on_reconnect_tx));
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub = bus
            .conn
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let mut g = st_h.lock().unwrap();
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        g.next_sid += 1;
                        json!({"data": agent_bus::InputOpened {
                            session: format!("in-{}", g.next_sid),
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-r2a".into(),
                            generation: 1,
                            watched: true,
                            lease_recall: true,
                            conn: 10 + g.next_sid,
                            owner_seq: 1,
                        }})
                    }
                    agent_bus::INPUT_TAKE => json!({"data": agent_bus::InputSize {
                        cols: 95,
                        rows: 25,
                        transient: Some(true),
                        generation: 1,
                        lease: "tok-drop".into(),
                        owned: None,
                        conn: 11,
                        owner_seq: 2,
                    }}),
                    agent_bus::INPUT_CLOSE => {
                        if g.host_offline {
                            g.offline_closes.push(req.session.clone());
                            json!({"error": "host offline: close failed"})
                        } else {
                            g.online_closes.push(req.session.clone());
                            if req.session == "in-1"
                                && let Some(tx) = closed_tx.lock().unwrap().take()
                            {
                                let _ = tx.send(req.session.clone());
                            }
                            json!({})
                        }
                    }
                    other => json!({"error": format!("unexpected {other}")}),
                };
                drop(g);
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        bus.conn.flush().unwrap();
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        screen_handler.push(
            1,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 1,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );

        let sock_dir = tmp_socket_dir("r2a-stopclose");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let cfg = MuxConfig {
            own_host: host.clone(),
            bus_dir: bus_dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(5),
        };
        let mut server = MuxServer::start(&sock, cfg).unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let req_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let h = c.expect_reply(req_sub)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // 1. Park `do_take` right after `INPUT_TAKE` returned Ok on `in-1`.
        let (ok_tx, ok_rx) = std::sync::mpsc::channel::<()>();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
        *PUMP_TAKE_OK_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = ok_tx.send(());
            let _ = resume_rx.recv_timeout(Duration::from_secs(10));
        }));

        let req_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        ok_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("do_take should park right after Ok");

        // 2. Host drops while `do_take` is parked -> wait deterministically for
        //    `signal_down` -> `invalidate_live()` to run before sending `release`.
        //    Mark host offline in mock handler so any premature close would fail!
        let (inv_tx, inv_rx) = std::sync::mpsc::channel::<()>();
        *LIVE_INVALIDATED_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = inv_tx.send(());
        }));
        st.lock().unwrap().host_offline = true;
        drop(alive);
        bus.conn.flush().unwrap();
        inv_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("signal_down should invalidate live handle on host drop");

        // Now `shared.live` is `None` and the pump queue is closed, so `release`
        // answers synchronously on the closed queue (`ok attach`).
        let req_rel = c.send_req(json!({"op": "release", "handle": h}));
        let rep_rel = c.expect_reply(req_rel);
        assert_eq!(rep_rel["ok"], true, "{rep_rel}");
        assert_eq!(rep_rel["role"], "attach", "{rep_rel}");

        // 3. Resume `do_take` in `StoppingOwnEpoch` -> answers `unavailable`,
        //    leaves `in-1` for `HandleActor::join_and_take_session` ->
        //    `record_pending_close`, and transitions to `reconnecting`.
        resume_tx.send(()).unwrap();
        let rep_tk = c.expect_reply(req_tk);
        assert_eq!(rep_tk["ok"], false, "{rep_tk}");
        assert_eq!(rep_tk["error"]["code"], "unavailable", "{rep_tk}");
        let _ = c.expect_link(h, "reconnecting");

        assert!(
            st.lock().unwrap().offline_closes.is_empty(),
            "StoppingOwnEpoch must NOT call input_close from the pump while offline: {:?}",
            st.lock().unwrap().offline_closes
        );

        // 4. Host comes back up -> `try_reopen` flushes `pending_closes` and
        //    closes `in-1` cleanly on the recovered host!
        st.lock().unwrap().host_offline = false;
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let _ = c.expect_link(h, "live");
        screen_handler.push(
            1,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 2,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );
        c.expect_repaint(h);

        let closed_sid = closed_on_reconnect_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("in-1 must be recorded in pending_closes and closed on reconnect");
        assert_eq!(closed_sid, "in-1");

        drop(c);
        screen_handler.close();
        server.stop();
        drop(alive2);
        drop(rpc_screen);

        // Part 2: when the handle IS gone (`shared: Weak::new()`, `Superseded`),
        // `do_take` Ok DOES close `in-gone` directly from the pump.
        let dir = bus.dir.path().to_path_buf();
        let host2 = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host2.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host2)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();
        let (sock_w, _sock_r) = UnixStream::pair().unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let mut pump = MuxInputPump {
            handle: 44,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: std::sync::Weak::new(), // handle is gone -> Superseded
            target,
            conn_viewer: ConnViewer::new(),
            from: "wall@host-a".into(),
            bus: BusHandle {
                session_id: 1,
                conn: bus.conn.clone(),
                client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
            },
            session: "in-gone".into(),
            session_id: Arc::new(Mutex::new("in-gone".into())),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole::default())),
            ctx: Context::background(),
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };
        pump.do_take(
            88,
            InputTake {
                cols: Some(95),
                rows: Some(25),
                if_vacant: true,
                transient: true,
                lease: None,
                recall: false,
            },
        );
        assert!(
            st.lock()
                .unwrap()
                .online_closes
                .iter()
                .any(|s| s == "in-gone"),
            "when handle is gone, pump must close orphaned session directly: {:?}",
            st.lock().unwrap().online_closes
        );

        bridge.shutdown();
        drop(input_sub);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    #[test]
    fn structured_error_classification_ignores_host_and_terminal_names() {
        let remote = |op: &str, msg: &str| -> anyhow::Error {
            RemoteError {
                host: "h1".into(),
                op: op.into(),
                msg: msg.into(),
            }
            .into()
        };

        // Direct WireError downcast works without string parsing.
        let wire_alt: anyhow::Error =
            g3d_wire::WireError::new("alt_screen", "cannot scroll").into();
        assert_eq!(
            structured_remote_code(&wire_alt, RemoteOpKind::View),
            Some("alt_screen")
        );
        let wire_unsup: anyhow::Error = g3d_wire::WireError::new("unsupported", "needs raw").into();
        assert_eq!(
            structured_remote_code(&wire_unsup, RemoteOpKind::Repaint),
            Some("unsupported")
        );

        // Repaint: older hosts / unsupported / bad_request / busy / refused.
        assert_eq!(
            structured_remote_code(
                &remote(
                    "screen",
                    "unknown screen action \"repaint\" (want open, next, close, list, view)"
                ),
                RemoteOpKind::Repaint,
            ),
            Some("unsupported")
        );
        assert_eq!(
            structured_remote_code(
                &remote(
                    "screen",
                    "termd refused repaint: unsupported: repaint needs mode \"raw\""
                ),
                RemoteOpKind::Repaint,
            ),
            Some("unsupported")
        );
        assert_eq!(
            structured_remote_code(
                &remote("screen", "termd refused repaint: bad_request: invalid"),
                RemoteOpKind::Repaint,
            ),
            Some("bad_request")
        );
        assert_eq!(
            structured_remote_code(
                &remote("screen", "busy: 64 screen requests already in flight"),
                RemoteOpKind::Repaint,
            ),
            Some("busy")
        );

        // Stream-broken and transient messages return None so live control ops
        // reply `failed` and never alter link state (the pull owns EVENT link).
        for plain in [
            "no screen stream \"s1\": it closed",
            "screen stream \"s1\" closed",
            "termd dropped connection during repaint (broken pipe)",
            "termd restarted during repaint: restart: engine upgrading",
            "termd stream connection is reconnecting",
            "termd repaint failed: protocol error",
            "terminal \"t1\" closed",
            "termd refused repaint: no_terminal: gone",
            "termd refused repaint: internal: transient error",
        ] {
            assert_eq!(
                structured_remote_code(&remote("screen", plain), RemoteOpKind::Repaint),
                None,
                "repaint should not classify as structured code: {plain}"
            );
            assert_eq!(
                structured_remote_code(&remote("screen", plain), RemoteOpKind::View),
                None,
                "view should not classify as structured code: {plain}"
            );
        }

        // View keeps alt_screen, unsupported, bad_request, busy, refused.
        assert_eq!(
            structured_remote_code(
                &remote("screen", "termd refused view: alt_screen: cannot scroll"),
                RemoteOpKind::View,
            ),
            Some("alt_screen")
        );
        assert_eq!(
            structured_remote_code(
                &remote("screen", "termd refused view: bad_request: invalid delta"),
                RemoteOpKind::View,
            ),
            Some("bad_request")
        );
        assert_eq!(
            structured_remote_code(
                &remote("screen", "unknown screen action \"view\""),
                RemoteOpKind::View,
            ),
            Some("unsupported")
        );
        assert_eq!(
            structured_remote_code(
                &remote("screen", "busy: 64 screen requests already in flight"),
                RemoteOpKind::View,
            ),
            Some("busy")
        );

        // List maps unsupported, bad_request, busy, refused; others fall back to failed.
        assert_eq!(
            structured_remote_code(
                &remote("screen", "unknown screen action \"list\""),
                RemoteOpKind::List,
            ),
            Some("unsupported")
        );
        assert_eq!(
            structured_remote_code(
                &remote("screen", "termd refused list: bad_request: invalid ns"),
                RemoteOpKind::List,
            ),
            Some("bad_request")
        );
        assert_eq!(
            structured_remote_code(
                &remote("screen", "busy: 64 screen requests already in flight"),
                RemoteOpKind::List,
            ),
            Some("busy")
        );
        assert_eq!(
            structured_remote_code(
                &remote(
                    "screen",
                    "refused: this host doesn't serve non-agent namespace \"rs-wall\" over the bus"
                ),
                RemoteOpKind::List,
            ),
            Some("refused")
        );

        // Input ops keep structured termd codes.
        assert_eq!(
            structured_remote_code(
                &remote(
                    "input",
                    &format!("termd refused: {}", agent_termd::input::OWNED)
                ),
                RemoteOpKind::Input,
            ),
            Some("owned")
        );
        assert_eq!(
            structured_remote_code(
                &remote(
                    "input",
                    "terminal \"not_owner\" already has an owner: take it with force"
                ),
                RemoteOpKind::Input,
            ),
            Some("owned")
        );
        assert_eq!(
            structured_remote_code(
                &remote(
                    "input",
                    "this session isn't the owner of terminal \"bad_request\": take it first"
                ),
                RemoteOpKind::Input,
            ),
            Some("not_owner")
        );
        assert_eq!(
            structured_remote_code(
                &remote(
                    "input",
                    &format!("termd refused take: {}: none", agent_termd::input::NO_LEASE)
                ),
                RemoteOpKind::Input,
            ),
            Some("no_lease")
        );
        assert_eq!(
            structured_remote_code(
                &remote("input", "unknown input action \"viewport\""),
                RemoteOpKind::Input,
            ),
            Some("unsupported")
        );
        assert_eq!(
            structured_remote_code(
                &remote("input", "termd refused send: too_large: batch too big"),
                RemoteOpKind::Input,
            ),
            Some("too_large")
        );
        assert_eq!(
            structured_remote_code(
                &remote("input", "busy: 48 input requests already in flight"),
                RemoteOpKind::Input,
            ),
            Some("busy")
        );
        assert_eq!(
            structured_remote_code(
                &remote("input", "bad_request: lease requires transient: true"),
                RemoteOpKind::Input,
            ),
            Some("bad_request")
        );

        // Adversarial host, terminal, and stream names containing keywords
        // (`restart`, `exiting`, `closed`, `unsupported`, `bad_request`,
        // `alt_screen`, `busy`, `not_owner`) MUST leave the classification
        // unchanged.
        for adversarial in [
            "terminal \"restart\" failed",
            "terminal \"exiting\" failed",
            "terminal \"closed\" failed",
            "terminal \"unsupported\" failed",
            "terminal \"bad_request\" failed",
            "terminal \"alt_screen\" failed",
            "terminal \"busy\" failed",
            "no screen stream \"unsupported\": it closed",
            "termd refused repaint: internal: host \"bad_request\" terminal \"unsupported\" busy",
            "termd refused view: internal: terminal \"alt_screen\" on host \"restart-box\"",
            "termd input failed on terminal \"not_owner\" on host \"bad_request\"",
        ] {
            for op in [
                RemoteOpKind::Repaint,
                RemoteOpKind::View,
                RemoteOpKind::List,
                RemoteOpKind::ScreenNext,
                RemoteOpKind::Input,
            ] {
                assert_eq!(
                    structured_remote_code(&remote("screen", adversarial), op),
                    None,
                    "adversarial name spoofed {op:?}: {adversarial}"
                );
            }
        }
        assert_eq!(
            structured_remote_code(
                &remote("screen", "busy: 64 screen requests already in flight"),
                RemoteOpKind::ScreenNext,
            ),
            Some("busy")
        );
        for host in [
            "restart-box",
            "exiting",
            "closed",
            "unsupported",
            "bad_request",
            "busy",
        ] {
            let timeout_err: anyhow::Error = agent_bus::TimeoutError {
                host: host.into(),
                op: "screen".into(),
                timeout: Duration::from_secs(5),
            }
            .into();
            let no_resp_err: anyhow::Error = agent_bus::NoRespondersError {
                host: host.into(),
                op: "input".into(),
            }
            .into();
            let malformed_err =
                anyhow::anyhow!("malformed screen reply from host \"{host}\": invalid json");
            for err in [&timeout_err, &no_resp_err, &malformed_err] {
                for op in [
                    RemoteOpKind::Repaint,
                    RemoteOpKind::View,
                    RemoteOpKind::List,
                    RemoteOpKind::ScreenNext,
                    RemoteOpKind::Input,
                    RemoteOpKind::Pull,
                ] {
                    assert_eq!(
                        structured_remote_code(err, op),
                        None,
                        "non-remote error with host {host:?} spoofed {op:?}: {err:#}"
                    );
                }
            }
        }
    }

    #[test]
    fn pull_path_error_classifiers_use_structured_codes_not_substrings() {
        let remote = |host: &str, op: &str, msg: &str| -> anyhow::Error {
            RemoteError {
                host: host.into(),
                op: op.into(),
                msg: msg.into(),
            }
            .into()
        };

        let assert_none = |err: &anyhow::Error, label: &str| {
            assert!(!is_termd_restart_error(err), "termd_restart: {label}");
            assert!(!is_terminal_gone_error(err), "terminal_gone: {label}");
            assert!(!is_not_found_error(err), "not_found: {label}");
            assert!(!is_brain_failed_error(err), "brain_failed: {label}");
            assert!(!is_namespace_reset_error(err), "namespace_reset: {label}");
            assert!(!is_relay_stream_closed(err), "relay_stream_closed: {label}");
            assert!(!is_no_screen_stream_error(err), "no_screen_stream: {label}");
            assert!(!is_no_input_session_error(err), "no_input_session: {label}");
            assert!(!is_screen_cap_error(err), "screen_cap: {label}");
            assert!(!is_input_cap_error(err), "input_cap: {label}");
            assert!(
                !is_viewer_token_gone_error(err),
                "viewer_token_gone: {label}"
            );
            assert!(!is_explicit_refused_error(err), "explicit_refused: {label}");
        };

        // Direct WireError downcasts work without string parsing, even when
        // wrapped in context mentioning adversarial terminal/host names.
        let wire_restart: anyhow::Error = anyhow::Error::new(g3d_wire::WireError::new(
            g3d_wire::code::RESTART,
            "upgrading",
        ))
        .context("subscribing to terminal \"exiting\" on host \"brain_failed\"");
        assert!(is_termd_restart_error(&wire_restart));
        assert!(!is_terminal_gone_error(&wire_restart));
        assert!(!is_brain_failed_error(&wire_restart));

        let wire_no_fd: anyhow::Error = anyhow::Error::new(g3d_wire::WireError::new(
            g3d_wire::code::NO_DESCRIPTORS,
            "fd limit",
        ));
        assert!(is_termd_restart_error(&wire_no_fd));

        let wire_exiting: anyhow::Error = anyhow::Error::new(g3d_wire::WireError::new(
            g3d_wire::code::EXITING,
            "shutting down",
        ))
        .context("subscribing to terminal \"restart\"");
        assert!(is_terminal_gone_error(&wire_exiting));
        assert!(!is_termd_restart_error(&wire_exiting));
        assert!(!is_not_found_error(&wire_exiting));

        let wire_no_term: anyhow::Error = anyhow::Error::new(g3d_wire::WireError::new(
            g3d_wire::code::NO_TERMINAL,
            "missing",
        ));
        assert!(is_terminal_gone_error(&wire_no_term));
        assert!(is_not_found_error(&wire_no_term));
        assert!(!is_termd_restart_error(&wire_no_term));

        let wire_brain: anyhow::Error = anyhow::Error::new(g3d_wire::WireError::new(
            g3d_wire::code::BRAIN_FAILED,
            "engine died",
        ))
        .context("subscribing to terminal \"restart\"");
        assert!(is_brain_failed_error(&wire_brain));
        assert!(!is_termd_restart_error(&wire_brain));

        let wire_refused: anyhow::Error =
            anyhow::Error::new(g3d_wire::WireError::new("refused", "policy"));
        assert!(is_explicit_refused_error(&wire_refused));

        let wire_internal: anyhow::Error = anyhow::Error::new(g3d_wire::WireError::new(
            "internal",
            "host restart-box terminal exiting brain_failed refused:",
        ));
        assert_none(
            &wire_internal,
            "WireError internal with keywords in message",
        );

        // Positive remote shapes for every pull-path classifier.
        assert!(is_termd_restart_error(&remote(
            "host-a",
            "screen",
            "termd dropped this stream's connection (Connection reset by peer (os error 104)), and subscribing to terminal \"exiting\" again kept failing: dial unix /tmp/termd-brain_failed.sock: connect: connection refused"
        )));
        assert!(!is_terminal_gone_error(&remote(
            "host-a",
            "screen",
            "termd dropped this stream's connection (Connection reset by peer (os error 104)), and subscribing to terminal \"exiting\" again kept failing: dial unix /tmp/termd-brain_failed.sock: connect: connection refused"
        )));
        assert!(!is_brain_failed_error(&remote(
            "host-a",
            "screen",
            "termd dropped this stream's connection (Connection reset by peer (os error 104)), and subscribing to terminal \"exiting\" again kept failing: dial unix /tmp/termd-brain_failed.sock: connect: connection refused"
        )));
        assert!(is_termd_restart_error(&remote(
            "host-a",
            "screen",
            "termd restarted: engine unavailable"
        )));
        assert!(is_termd_restart_error(&remote(
            "host-a",
            "screen",
            "subscribing to terminal \"exiting\": restart: engine upgrading"
        )));
        assert!(is_termd_restart_error(&remote(
            "host-a",
            "screen",
            "termd at /tmp/termd-exiting.sock refused us: no_descriptors: fd cap"
        )));

        // Nested wire codes inside resubscribe wrappers classify by inner wire
        // code, not the outer `termd dropped...` wrapper.
        let nested_brain = remote(
            "restart-box",
            "screen",
            "termd dropped this stream's connection (EOF), and subscribing to terminal \"restart\" again kept failing: termd at /tmp/termd-restart.sock refused us: brain_failed: engine dead",
        );
        assert!(is_brain_failed_error(&nested_brain));
        assert!(!is_termd_restart_error(&nested_brain));

        let nested_exiting = remote(
            "restart-box",
            "screen",
            "termd dropped this stream's connection (EOF), and subscribing to terminal \"brain_failed\" again failed: subscribing to terminal \"brain_failed\": exiting: shutting down",
        );
        assert!(is_terminal_gone_error(&nested_exiting));
        assert!(!is_brain_failed_error(&nested_exiting));
        assert!(!is_termd_restart_error(&nested_exiting));

        // Pre-464346f `screen.rs` resubscribe timeout wrapper (`again failed for Ns:`).
        let legacy_nested_brain = remote(
            "restart-box",
            "screen",
            "termd dropped this stream's connection (EOF), and subscribing to terminal \"restart\" again failed for 8s: termd at /tmp/termd-restart.sock refused us: brain_failed: engine dead",
        );
        assert!(is_brain_failed_error(&legacy_nested_brain));
        assert!(!is_termd_restart_error(&legacy_nested_brain));

        let term_gone = remote(
            "restart-box",
            "screen",
            "terminal \"restart\" is gone: termd dropped this stream's connection (termd: restart: upgrading) and no longer has it (terminal \"restart\" not found: no_terminal: missing)",
        );
        assert!(is_terminal_gone_error(&term_gone));
        assert!(is_not_found_error(&term_gone));
        assert!(!is_termd_restart_error(&term_gone));

        let not_found_no_termd = remote(
            "restart-box",
            "screen",
            "terminal \"exiting\" not found: no termd runs in namespace \"brain_failed\": termd is not running at /tmp/termd-brain_failed.sock",
        );
        assert!(is_not_found_error(&not_found_no_termd));
        assert!(!is_terminal_gone_error(&not_found_no_termd));
        assert!(!is_brain_failed_error(&not_found_no_termd));
        assert!(!is_termd_restart_error(&not_found_no_termd));

        assert!(is_not_found_error(&remote(
            "restart-box",
            "screen",
            "agent \"exiting\" not found on host restart-box (it has no agents; agent spawn starts one)"
        )));
        assert!(is_not_found_error(&remote(
            "restart-box",
            "screen",
            "agent restart-box's session agent-exiting is gone (its CLI exited or the session was killed)"
        )));
        assert!(is_not_found_error(&remote(
            "restart-box",
            "screen",
            "session \"exiting\" not found"
        )));

        assert!(is_namespace_reset_error(&remote(
            "restart-box",
            "screen",
            "termd's namespace \"exiting\" started over as a new one (EOF): terminal \"restart\" isn't the one this stream showed"
        )));
        assert!(is_namespace_reset_error(&remote(
            "restart-box",
            "screen",
            "terminal \"exiting\" came back as handle 2, not 1 (EOF)"
        )));

        assert!(is_relay_stream_closed(&remote(
            "restart-box",
            "screen",
            "screen stream \"exiting\" closed"
        )));
        assert!(is_no_screen_stream_error(&remote(
            "restart-box",
            "screen",
            "no screen stream \"exiting\": it closed, or nobody pulled it for 60s"
        )));
        assert!(is_no_input_session_error(&remote(
            "restart-box",
            "input",
            "no input session \"exiting\": it closed, or nothing used it for 60s"
        )));
        assert!(is_no_input_session_error(&remote(
            "restart-box",
            "input",
            "no input session in-1: closed"
        )));

        assert!(is_screen_cap_error(&remote(
            "restart-box",
            "screen",
            "this host already serves 64 screen streams, its most: close one, or wait for one nobody pulls to close after 60s"
        )));
        assert!(is_input_cap_error(&remote(
            "restart-box",
            "input",
            "this host already serves 48 input sessions, its most: close one, or wait for an unused one to close after 60s"
        )));
        assert!(is_viewer_token_gone_error(&remote(
            "restart-box",
            "screen",
            "viewer token rmux/restart-box/view/v1 is no longer live"
        )));
        // Pre-02c94a6 `rpc.rs` viewer token wording.
        assert!(is_viewer_token_gone_error(&remote(
            "restart-box",
            "screen",
            "viewer token rmux/restart-box/view/v1 is not live"
        )));
        assert!(is_explicit_refused_error(&remote(
            "restart-box",
            "screen",
            "refused: this host doesn't serve non-agent namespace \"exiting\" over the bus"
        )));
        assert!(is_explicit_refused_error(&remote(
            "restart-box",
            "screen",
            "this host doesn't serve non-agent namespace \"exiting\" over the bus"
        )));

        // Adversarial host names in non-remote errors must NEVER trigger any
        // pull-path classifier.
        for host in [
            "restart-box",
            "exiting",
            "no_terminal",
            "brain_failed",
            "no_descriptors",
            "refused",
            "not-found",
            "closed",
        ] {
            let timeout_err: anyhow::Error = agent_bus::TimeoutError {
                host: host.into(),
                op: "screen".into(),
                timeout: Duration::from_secs(5),
            }
            .into();
            let no_resp_err: anyhow::Error = agent_bus::NoRespondersError {
                host: host.into(),
                op: "screen".into(),
            }
            .into();
            let local_err = anyhow::anyhow!(
                "malformed screen reply from host \"{host}\": refused: exiting brain_failed no_terminal restart"
            );
            assert_none(&timeout_err, &format!("TimeoutError({host})"));
            assert_none(&no_resp_err, &format!("NoRespondersError({host})"));
            assert_none(&local_err, &format!("local error({host})"));
        }

        // Adversarial terminal, namespace, stream, and free-text names inside
        // RemoteError must NEVER spoof any pull-path classifier.
        for adversarial in [
            "subscribing to terminal \"restart\": internal: failed",
            "subscribing to terminal \"exiting\": internal: failed",
            "subscribing to terminal \"no_terminal\": internal: failed",
            "subscribing to terminal \"no_descriptors\": internal: failed",
            "subscribing to terminal \"brain_failed\": internal: failed",
            "subscribing to terminal \"refused:\": internal: failed",
            "subscribing to terminal \"exiting\\\" is gone: \": internal: failed",
            "subscribing to terminal \"not found\": internal: failed",
            "subscribing to terminal \"started over as a new one\": internal: failed",
            "subscribing to terminal \"came back as handle\": internal: failed",
            "subscribing to terminal \"already serves 48 input sessions\": internal: failed",
            "subscribing to terminal \"already serves 64 screen streams\": internal: failed",
            "termd at /tmp/termd-restart-box.sock refused us: internal: terminal \"exiting\" failed",
            "termd ended this stream's connection: internal: terminal \"brain_failed\" on \"restart-box\"",
            "screen stream \"closed\" already has a pull waiting",
            "dial unix /tmp/termd-refused.sock: connect: connection refused: ECONNREFUSED",
            "terminal \"not found\" failed",
            "terminal \"is gone:\" failed",
            "agent \"not found\" failed on host restart-box",
            "this host's bus doesn't serve input",
            "a termd frame for terminal \"exiting\" on host \"restart-box\" was too big: viewer token foo is no longer live",
        ] {
            assert_none(&remote("restart-box", "screen", adversarial), adversarial);
        }
    }

    #[test]
    fn live_input_err_code_maps_structured_codes_before_bus_or_host_state() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        let (sock_w, _sock_r) = UnixStream::pair().unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let conn_viewer = ConnViewer::new();
        let shared = Arc::new(HandleShared {
            handle: 42,
            target: target.clone(),
            want_role: "attach",
            conn_viewer: Arc::clone(&conn_viewer),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole::default())),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(1),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });
        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        let pump = MuxInputPump {
            handle: 42,
            epoch: 1,
            bridge: Arc::clone(&bridge),
            shared: Arc::downgrade(&shared),
            target,
            conn_viewer,
            from: "wall@host-a".into(),
            bus: bus_handle,
            session: "in-1".into(),
            session_id: Arc::new(Mutex::new("in-1".into())),
            watched: true,
            lease_recall: true,
            seq: 0,
            role_write: Arc::clone(&shared.role_write),
            role: Arc::clone(&shared.role),
            ctx: live_ctx,
            w,
            queue: Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new())),
        };
        let remote = |msg: &str| -> anyhow::Error {
            RemoteError {
                host: "host-a".into(),
                op: "input".into(),
                msg: msg.into(),
            }
            .into()
        };

        // Even while `bus.sock` is missing (local bus down) and host is not
        // marked up, structured remote codes map FIRST without consulting bus
        // or host state so a real `not_owner` keeps its role handling.
        let bus_sock = agent_bus::zconfig::local_socket(bus.dir.path());
        let bus_sock_away = bus.dir.path().join("bus.sock.away");
        std::fs::rename(&bus_sock, &bus_sock_away).unwrap();
        assert_eq!(
            pump.live_input_err_code(&remote(
                "this session isn't the owner of terminal \"t1\": take it first"
            )),
            "not_owner"
        );
        assert_eq!(
            pump.live_input_err_code(&remote("busy: 48 input requests already in flight")),
            "busy"
        );
        assert_eq!(
            pump.live_input_err_code(&remote("termd refused take: owned: busy")),
            "owned"
        );
        // Unclassified fallback consults local bus state -> `unavailable`.
        assert_eq!(
            pump.live_input_err_code(&remote("termd input failed: internal error")),
            "unavailable"
        );

        // Restore `bus.sock` and declare host alive -> unclassified / timeout
        // errors while live and up reply `failed`; canceling `live_ctx` makes
        // them `unavailable` immediately (and cancels any alive check via `self.ctx`).
        std::fs::rename(&bus_sock_away, &bus_sock).unwrap();
        let _alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        bridge.state.lock().unwrap().record_alive("host-a", true);
        assert_eq!(
            pump.live_input_err_code(&remote("termd input failed: internal error")),
            "failed"
        );
        let timeout_err: anyhow::Error = agent_bus::TimeoutError {
            host: "host-a".into(),
            op: "input".into(),
            timeout: Duration::from_secs(5),
        }
        .into();
        assert_eq!(pump.live_input_err_code(&timeout_err), "failed");
        live_cancel.cancel();
        assert_eq!(pump.live_input_err_code(&timeout_err), "unavailable");
        // N2: canceled ctx during/before `classify_unanswered` yields `HostOffline`
        // (`unavailable`), not `Transient` (`failed`).
        assert_eq!(
            classify_unanswered(&bridge, &pump.bus, &pump.ctx, "host-a", &timeout_err),
            UnansweredState::HostOffline
        );

        bridge.shutdown();
    }

    /// F4 + F5 + R1 regression test:
    /// - `ScreenOpHub::hosts` stays empty after arbitrary host `OP_SCREEN` ops
    ///   complete (no unbounded growth from `list` queries).
    /// - `finish_busy_and_try_park` returns `None` and prunes when `in_flight`
    ///   reaches `0`, and atomically registers a parked ticket when another op
    ///   is still in flight so a completion or `in_flight -> 0` drop landing
    ///   between the busy reply and `wait_for_ticket` is never missed.
    /// - `PendingRepaint.reqs` is capped at `MAX_ASYNC_REQS`, replying
    ///   `bad_request` past the cap instead of `busy`.
    /// - A busy `repaint` with `in_flight == 0` does not park and replies
    ///   `failed` with a message naming `busy` (never `busy`), exactly once.
    #[test]
    fn screen_op_hub_bounds_and_repaint_reqs_cap() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let hub = ScreenOpHub::new();
        for i in 0..50 {
            let g = hub.begin_op(&format!("arbitrary-host-{i}"));
            g.finish_done();
        }
        assert!(
            hub.state.lock().unwrap().hosts.is_empty(),
            "arbitrary completed host ops must not stay in ScreenOpHub::hosts"
        );

        // Sole in-flight op hitting `busy` (`in_flight` 1 -> 0): must NOT park,
        // and must prune `hosts`.
        let sole = hub.begin_op("host-a");
        assert!(sole.finish_busy_and_try_park().is_none());
        assert!(hub.state.lock().unwrap().hosts.is_empty());

        // Busy while another op is in flight -> returns ticket (`Waiting`); a
        // completion landing BEFORE `wait_for_ticket` is observed immediately.
        let other = hub.begin_op("host-a");
        let busy_pull = hub.begin_op("host-a");
        let ticket = busy_pull
            .finish_busy_and_try_park()
            .expect("must park while other op is in flight");
        assert_eq!(hub.check_ticket("host-a", &ticket), TicketStatus::Waiting);
        let unrelated = hub.begin_op("other-host");
        unrelated.finish_done();
        assert_eq!(hub.check_ticket("host-a", &ticket), TicketStatus::Waiting);
        other.finish_done();
        assert_eq!(hub.check_ticket("host-a", &ticket), TicketStatus::Completed);
        assert_eq!(
            hub.wait_for_ticket("host-a", ticket, &Context::background()),
            WaitOutcome::Completed
        );
        assert!(
            hub.state.lock().unwrap().hosts.is_empty(),
            "hosts must prune once in_flight == 0 and parked == 0"
        );

        // Busy while another op is in flight, then that other op ALSO hits busy
        // (`in_flight` -> 0): ticket immediately becomes `HostIdle` and
        // `wait_for_ticket` returns `HostIdle` without blocking.
        let other2 = hub.begin_op("host-a");
        let busy_pull2 = hub.begin_op("host-a");
        let ticket2 = busy_pull2
            .finish_busy_and_try_park()
            .expect("must park while other2 is in flight");
        other2.finish_busy_no_park();
        assert_eq!(hub.check_ticket("host-a", &ticket2), TicketStatus::HostIdle);
        assert_eq!(
            hub.wait_for_ticket("host-a", ticket2, &Context::background()),
            WaitOutcome::HostIdle
        );
        assert!(hub.state.lock().unwrap().hosts.is_empty());

        // Verify `PendingRepaint.reqs` cap (`MAX_ASYNC_REQS`) replies `bad_request`,
        // and that a busy `repaint` with `in_flight == 0` replies `failed`
        // (naming `busy`) directly without parking.
        let busy_screen_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_SCREEN, "host-a");
        let repaint_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let repaint_hits_cb = Arc::clone(&repaint_hits);
        let screen_sub = bus
            .conn
            .serve(&busy_screen_key, move |msg| {
                let req: agent_bus::ScreenRequest =
                    serde_json::from_slice(&msg.data).expect("decode ScreenRequest");
                let resp = match req.action.as_str() {
                    agent_bus::SCREEN_REPAINT => {
                        repaint_hits_cb.fetch_add(1, Ordering::SeqCst);
                        json!({"error": "busy: 64 screen requests already in flight"})
                    }
                    agent_bus::SCREEN_LIST => {
                        json!({"data": agent_bus::ScreenList { terminals: Vec::new() }})
                    }
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        let _alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || agent_bus::connect_local(&dir, &host)),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();
        let (sock_w, sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let worker = ConnAsyncWorker::start(Arc::clone(&bridge), w.clone()).unwrap();

        let (live_ctx, _live_cancel) = Context::with_cancel(&Context::background());
        let bus_handle = BusHandle {
            session_id: 1,
            conn: bus.conn.clone(),
            client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
        };
        let keep_in_flight = bridge.begin_screen_op("host-a");
        let seed_busy = bridge.begin_screen_op("host-a");
        let ticket = seed_busy
            .finish_busy_and_try_park()
            .expect("seed ticket while keep_in_flight is active");
        {
            let mut q = worker.queue.0.lock().unwrap();
            q.repaints.insert(
                7,
                PendingRepaint {
                    handle: 7,
                    reqs: (1..=(MAX_ASYNC_REQS as u64)).collect(),
                    host: "host-a".into(),
                    stream: "s-1".into(),
                    history_rows: 0,
                    live_ctx: live_ctx.clone(),
                    bus: bus_handle.clone(),
                    epoch: 1,
                    canceled: Arc::new(AtomicBool::new(false)),
                    parked: Some(ParkedRepaint {
                        ticket,
                        busy_msg: "busy: 64 screen requests already in flight".into(),
                    }),
                    _wake_on_done: None,
                },
            );
            q.repaint_order.push_back(7);
        }
        worker.push_repaint(
            &w,
            999,
            7,
            "host-a".into(),
            "s-1".into(),
            0,
            live_ctx.clone(),
            bus_handle.clone(),
            1,
        );
        let mut r = ViewReader::new(sock_r, MAX_VIEW_FRAME);
        let f = r.next().unwrap().expect("expected bad_request reply");
        assert_eq!(f.ty, ty::REPLY);
        let v: Value = serde_json::from_slice(&f.payload).unwrap();
        assert_eq!(v["req"], 999);
        assert_eq!(v["ok"], false);
        assert_eq!(v["error"]["code"], "bad_request", "{v}");
        assert!(
            v["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("too many repaints pending on this handle"),
            "{v}"
        );

        // Remove the seeded parked entry and release `keep_in_flight` so
        // `in_flight["host-a"] == 0`. A fresh `repaint` hitting `busy` must
        // immediately reply `failed` naming `busy` (never `busy`, never park).
        let removed = {
            let mut q = worker.queue.0.lock().unwrap();
            q.repaint_order.clear();
            q.repaints.remove(&7)
        };
        drop(removed);
        keep_in_flight.finish_done();
        assert!(bridge.screen_op_hub.state.lock().unwrap().hosts.is_empty());

        worker.push_repaint(
            &w,
            1001,
            8,
            "host-a".into(),
            "s-2".into(),
            0,
            live_ctx,
            bus_handle,
            1,
        );
        worker.push(
            &w,
            1002,
            AsyncReq::List {
                req: 1002,
                host: "host-a".into(),
                ns: "rs-wall".into(),
            },
        );
        let mut saw_rp = None;
        let mut saw_list = false;
        while !saw_list || saw_rp.is_none() {
            let f = r.next().unwrap().expect("expected async reply");
            assert_eq!(f.ty, ty::REPLY);
            let v: Value = serde_json::from_slice(&f.payload).unwrap();
            match v["req"].as_u64() {
                Some(1001) => {
                    assert!(saw_rp.is_none(), "duplicate reply for repaint 1001: {v}");
                    saw_rp = Some(v);
                }
                Some(1002) => {
                    assert_eq!(v["ok"], true, "{v}");
                    saw_list = true;
                }
                other => panic!("unexpected req {other:?}: {v}"),
            }
        }
        let rp = saw_rp.unwrap();
        assert_eq!(rp["ok"], false, "{rp}");
        assert_eq!(rp["error"]["code"], "failed", "{rp}");
        assert!(
            rp["error"]["message"]
                .as_str()
                .unwrap_or("")
                .to_ascii_lowercase()
                .contains("busy"),
            "busy repaint failure must name busy: {rp}"
        );
        assert_eq!(repaint_hits.load(Ordering::SeqCst), 1);

        drop(worker);
        bridge.shutdown();
        drop(screen_sub);
    }

    /// Regression test for the lost-inotify race in `run_alive_loop`: a
    /// `bus.sock` rename occurring AFTER `BusDirWatcher::open` (e.g. during a
    /// failed `open_bus_session`) and BEFORE `wait_or_wake` must still wake
    /// `wait_or_wake` immediately instead of parking forever in `poll(-1)`.
    #[cfg(target_os = "linux")]
    #[test]
    fn bus_dir_watcher_catches_rename_before_wait() {
        let dir = tmp_socket_dir("bus-watch");
        let away = dir.join("bus.sock.away");
        let live = dir.join("bus.sock");
        std::fs::write(&away, "").unwrap();

        let (wake_rd, _wake_wr) = nonblocking_pipe().unwrap();
        let stop = AtomicBool::new(false);
        let mut watcher = BusDirWatcher::open(&dir);

        // Simulate `bus.sock` reappearing during a failed `open_bus_session`
        // before `wait_or_wake` enters `poll()`.
        std::fs::rename(&away, &live).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            watcher.wait_or_wake(wake_rd.as_raw_fd(), &stop);
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("persistent BusDirWatcher must wake immediately on prior rename");
        handle.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// R3 regression test: deleting and recreating `bus_dir` invalidates the
    /// kernel inotify watch (`IN_DELETE_SELF` / `IN_IGNORED`). Even when the
    /// recreated directory reuses the exact same `(dev, ino)`, `refresh()`
    /// must re-arm the watch so a subsequent `bus.sock` creation still fires.
    #[cfg(target_os = "linux")]
    #[test]
    fn bus_dir_watcher_rearms_after_dir_recreate() {
        let root = tmp_socket_dir("bus-recreate");
        let bus_dir = root.join("bus");
        std::fs::create_dir(&bus_dir).unwrap();

        let (wake_rd, _wake_wr) = nonblocking_pipe().unwrap();
        let stop = AtomicBool::new(false);
        let mut watcher = BusDirWatcher::open(&bus_dir);
        assert!(!watcher.watch_dead);

        // Delete and recreate `bus_dir`, then drain the queued `IN_DELETE_SELF`
        // + `IN_IGNORED` events via `wait_or_wake`.
        std::fs::remove_dir_all(&bus_dir).unwrap();
        std::fs::create_dir(&bus_dir).unwrap();
        watcher.wait_or_wake(wake_rd.as_raw_fd(), &stop);
        assert!(
            watcher.watch_dead,
            "draining IN_DELETE_SELF / IN_IGNORED must mark watch_dead"
        );

        // Simulate exact inode reuse deterministically: even though `watch_ino`
        // equals the recreated directory's `(dev, ino)`, `refresh()` must still
        // re-open the watch because `watch_dead` is set.
        watcher.watch_ino = BusDirWatcher::dir_ino(&bus_dir);
        watcher.refresh(&bus_dir);
        assert!(!watcher.watch_dead, "refresh must re-open dead watch");

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let wake_raw = wake_rd.as_raw_fd();
        let handle = std::thread::spawn(move || {
            watcher.wait_or_wake(wake_raw, &stop);
            let _ = done_tx.send(());
        });
        std::fs::write(bus_dir.join("bus.sock"), "").unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("re-armed BusDirWatcher must fire on bus.sock creation after dir recreate");
        handle.join().unwrap();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Exercises the full `MuxBridge::run_alive_loop` ordering: `BusDirWatcher`
    /// is armed BEFORE `open_bus_session`, `bus.sock` appears DURING a failed
    /// connect attempt, `wait_or_wake` wakes immediately on the queued event,
    /// and the next iteration reconnects cleanly.
    #[cfg(target_os = "linux")]
    #[test]
    fn run_alive_loop_reconnects_when_bus_sock_appears_during_failed_connect() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let live_sock = agent_bus::zconfig::local_socket(&dir);
        let away_sock = dir.join("bus.sock.away");
        std::fs::rename(&live_sock, &away_sock).unwrap();

        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (reconnected_tx, reconnected_rx) = std::sync::mpsc::channel();
        let reconnected_tx = Arc::new(Mutex::new(Some(reconnected_tx)));
        let attempts_cb = Arc::clone(&attempts);
        let dir_cb = dir.clone();
        let host_cb = host.clone();
        let away_cb = away_sock.clone();
        let live_cb = live_sock.clone();
        let bridge = MuxBridge::start(MuxConfig {
            own_host: host.clone(),
            bus_dir: dir.clone(),
            connect: Arc::new(move || {
                let n = attempts_cb.fetch_add(1, Ordering::SeqCst) + 1;
                match n {
                    // Attempt 1: initial synchronous connect in `MuxBridge::start`.
                    1 => anyhow::bail!("initial connect while bus.sock missing"),
                    // Attempt 2: first `open_bus_session` inside `run_alive_loop`
                    // AFTER `BusDirWatcher::open`: restore `bus.sock` mid-connect
                    // and fail so `run_alive_loop` enters `wait_or_wake` with the
                    // rename event already queued.
                    2 => {
                        std::fs::rename(&away_cb, &live_cb)?;
                        anyhow::bail!("simulated connect failure right after bus.sock rename")
                    }
                    // Attempt 3+: connect for real and notify test.
                    _ => {
                        let conn = agent_bus::connect_local(&dir_cb, &host_cb)?;
                        if let Some(tx) = reconnected_tx.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        Ok(conn)
                    }
                }
            }),
            from: "wall@host-a".into(),
            read_only: false,
            write_timeout: Duration::from_secs(2),
        })
        .unwrap();

        reconnected_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("run_alive_loop must wake on queued rename and reconnect");
        assert!(attempts.load(Ordering::SeqCst) >= 3);
        bridge.shutdown();
    }

    struct BusyTestStreamState {
        streams: HashMap<String, VecDeque<anyhow::Result<Vec<u8>>>>,
        in_next: HashSet<String>,
        next_entries: HashMap<String, u64>,
        closed_streams: Vec<String>,
        close_attempts: Vec<String>,
        fail_all_next_busy: bool,
        fail_close_busy: bool,
        hold_initial_repaint: bool,
        closed: bool,
    }

    struct BusyTestScreenHandler {
        state: Arc<(Mutex<BusyTestStreamState>, Condvar)>,
        next_stream: AtomicU64,
        next_input: AtomicU64,
    }

    impl BusyTestScreenHandler {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                state: Arc::new((
                    Mutex::new(BusyTestStreamState {
                        streams: HashMap::new(),
                        in_next: HashSet::new(),
                        next_entries: HashMap::new(),
                        closed_streams: Vec::new(),
                        close_attempts: Vec::new(),
                        fail_all_next_busy: false,
                        fail_close_busy: false,
                        hold_initial_repaint: false,
                        closed: false,
                    }),
                    Condvar::new(),
                )),
                next_stream: AtomicU64::new(0),
                next_input: AtomicU64::new(0),
            })
        }

        fn push_err(&self, stream: &str, msg: &str) {
            let (lock, cv) = &*self.state;
            lock.lock()
                .unwrap()
                .streams
                .entry(stream.to_string())
                .or_default()
                .push_back(Err(anyhow::anyhow!("{msg}")));
            cv.notify_all();
        }

        fn set_hold_initial_repaint(&self, yes: bool) {
            let (lock, cv) = &*self.state;
            lock.lock().unwrap().hold_initial_repaint = yes;
            cv.notify_all();
        }

        fn push_ok(&self, stream: &str, frames: Vec<u8>) {
            let (lock, cv) = &*self.state;
            lock.lock()
                .unwrap()
                .streams
                .entry(stream.to_string())
                .or_default()
                .push_back(Ok(frames));
            cv.notify_all();
        }

        fn push_busy(&self, stream: &str) {
            let (lock, cv) = &*self.state;
            lock.lock()
                .unwrap()
                .streams
                .entry(stream.to_string())
                .or_default()
                .push_back(Err(anyhow::anyhow!(
                    "busy: 64 screen requests already in flight"
                )));
            cv.notify_all();
        }

        fn set_fail_all_next_busy(&self, yes: bool) {
            let (lock, cv) = &*self.state;
            lock.lock().unwrap().fail_all_next_busy = yes;
            cv.notify_all();
        }

        fn set_fail_close_busy(&self, yes: bool) {
            let (lock, cv) = &*self.state;
            lock.lock().unwrap().fail_close_busy = yes;
            cv.notify_all();
        }

        fn wait_close_attempts(&self, min: usize, timeout: Duration) -> Vec<String> {
            let (lock, cv) = &*self.state;
            let deadline = Instant::now() + timeout;
            let mut st = lock.lock().unwrap();
            while st.close_attempts.len() < min {
                let rem = deadline
                    .checked_duration_since(Instant::now())
                    .unwrap_or_else(|| {
                        panic!(
                            "timed out waiting for {min} screen_close attempts; saw {:?}",
                            st.close_attempts
                        )
                    });
                let (next, res) = cv.wait_timeout(st, rem).unwrap();
                st = next;
                if res.timed_out() {
                    assert!(
                        st.close_attempts.len() >= min,
                        "timed out waiting for {min} screen_close attempts; saw {:?}",
                        st.close_attempts
                    );
                }
            }
            st.close_attempts.clone()
        }

        fn wait_in_next(&self, stream: &str, timeout: Duration) {
            let (lock, cv) = &*self.state;
            let deadline = Instant::now() + timeout;
            let mut st = lock.lock().unwrap();
            while !st.in_next.contains(stream) {
                let rem = deadline
                    .checked_duration_since(Instant::now())
                    .expect("timed out waiting for stream to enter screen_next");
                let (next, res) = cv.wait_timeout(st, rem).unwrap();
                st = next;
                assert!(
                    !res.timed_out(),
                    "timed out waiting for {stream} to enter screen_next"
                );
            }
        }

        fn wait_next_entries(&self, stream: &str, min: u64, timeout: Duration) {
            let (lock, cv) = &*self.state;
            let deadline = Instant::now() + timeout;
            let mut st = lock.lock().unwrap();
            while st.next_entries.get(stream).copied().unwrap_or(0) < min {
                let rem = deadline
                    .checked_duration_since(Instant::now())
                    .expect("timed out waiting for screen_next entry count");
                let (next, res) = cv.wait_timeout(st, rem).unwrap();
                st = next;
                if res.timed_out() {
                    let cur = st.next_entries.get(stream).copied().unwrap_or(0);
                    assert!(
                        cur >= min,
                        "timed out waiting for {stream} next_entries >= {min}; got {cur}"
                    );
                }
            }
        }

        fn wait_closed_stream(&self, stream: &str, timeout: Duration) {
            let (lock, cv) = &*self.state;
            let deadline = Instant::now() + timeout;
            let mut st = lock.lock().unwrap();
            while !st.closed_streams.iter().any(|s| s == stream) {
                let rem = deadline
                    .checked_duration_since(Instant::now())
                    .expect("timed out waiting for screen_close");
                let (next, res) = cv.wait_timeout(st, rem).unwrap();
                st = next;
                assert!(
                    !res.timed_out(),
                    "timed out waiting for screen_close of {stream}; saw {:?}",
                    st.closed_streams
                );
            }
        }

        fn close(&self) {
            let (lock, cv) = &*self.state;
            lock.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
            cv.notify_all();
        }
    }

    struct CloseBusyHandler(Arc<BusyTestScreenHandler>);
    impl Drop for CloseBusyHandler {
        fn drop(&mut self) {
            self.0.close();
        }
    }

    impl agent_bus::Handler for BusyTestScreenHandler {
        fn list(
            &self,
            _: &Context,
            _: agent_bus::ListRequest,
        ) -> anyhow::Result<agent_bus::ListResponse> {
            anyhow::bail!("unused")
        }
        fn status(
            &self,
            _: &Context,
            _: agent_bus::StatusRequest,
        ) -> anyhow::Result<agent_bus::StatusResponse> {
            anyhow::bail!("unused")
        }
        fn capture(
            &self,
            _: &Context,
            _: agent_bus::CaptureRequest,
        ) -> anyhow::Result<agent_bus::CaptureResponse> {
            anyhow::bail!("unused")
        }
        fn send(
            &self,
            _: &Context,
            _: agent_bus::SendRequest,
        ) -> anyhow::Result<Option<agent_bus::SendResponse>> {
            anyhow::bail!("unused")
        }
        fn respond(&self, _: &Context, _: agent_bus::RespondRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn deliver(
            &self,
            _: &Context,
            _: agent_bus::RespondRequest,
        ) -> anyhow::Result<agent_bus::DeliverResponse> {
            anyhow::bail!("unused")
        }
        fn keys(&self, _: &Context, _: agent_bus::KeysRequest) -> anyhow::Result<()> {
            anyhow::bail!("unused")
        }
        fn spawn(
            &self,
            _: &Context,
            _: agent_bus::SpawnRequest,
        ) -> anyhow::Result<agent_bus::SpawnResponse> {
            anyhow::bail!("unused")
        }
        fn logs(
            &self,
            _: &Context,
            _: agent_bus::LogsRequest,
        ) -> anyhow::Result<agent_bus::LogsResponse> {
            anyhow::bail!("unused")
        }
        fn resume(
            &self,
            _: &Context,
            _: agent_bus::ResumeRequest,
        ) -> anyhow::Result<agent_bus::ResumeResponse> {
            anyhow::bail!("unused")
        }
        fn friction(
            &self,
            _: &Context,
            _: agent_bus::FrictionRequest,
        ) -> anyhow::Result<agent_bus::FrictionResponse> {
            anyhow::bail!("unused")
        }
        fn screen_open(
            &self,
            _: &Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenOpened> {
            let n = self.next_stream.fetch_add(1, Ordering::SeqCst) + 1;
            let stream = format!("s-{n}");
            if !self.state.0.lock().unwrap().hold_initial_repaint {
                let repaint = frame::encode_repaint(
                    n as u32,
                    frame::RepaintHead {
                        seq: 1,
                        cols: 80,
                        rows: 24,
                        flags: 0,
                    },
                    b"init",
                );
                self.push_ok(&stream, repaint);
            }
            Ok(agent_bus::ScreenOpened {
                stream,
                handle: n as u32,
                cols: 80,
                rows: 24,
                seq: 1,
                instance: "inst-busy".into(),
                generation: 1,
                watched: true,
            })
        }
        fn screen_next(
            &self,
            ctx: &Context,
            req: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenFrames> {
            let (lock, cv) = &*self.state;
            let mut st = lock.lock().unwrap();
            loop {
                if ctx.is_done() {
                    st.in_next.remove(&req.stream);
                    anyhow::bail!("canceled");
                }
                if let Some(item) = st
                    .streams
                    .get_mut(&req.stream)
                    .and_then(VecDeque::pop_front)
                {
                    st.in_next.remove(&req.stream);
                    return item.map(|frames| agent_bus::ScreenFrames {
                        frames,
                        seq: 2,
                        lagged: false,
                        closed: false,
                        generation: 1,
                    });
                }
                if st.fail_all_next_busy {
                    st.in_next.remove(&req.stream);
                    anyhow::bail!("busy: 64 screen requests already in flight");
                }
                if st.closed {
                    st.in_next.remove(&req.stream);
                    anyhow::bail!("closed");
                }
                if st.in_next.insert(req.stream.clone()) {
                    *st.next_entries.entry(req.stream.clone()).or_insert(0) += 1;
                }
                cv.notify_all();
                st = cv.wait(st).unwrap();
            }
        }
        fn screen_list(
            &self,
            _: &Context,
            _: agent_bus::ScreenRequest,
        ) -> anyhow::Result<agent_bus::ScreenList> {
            Ok(agent_bus::ScreenList::default())
        }
        fn screen_close(&self, _: &Context, req: agent_bus::ScreenRequest) -> anyhow::Result<()> {
            let (lock, cv) = &*self.state;
            let mut st = lock.lock().unwrap();
            st.close_attempts.push(req.stream.clone());
            if st.fail_close_busy {
                cv.notify_all();
                anyhow::bail!("busy: 64 screen requests already in flight");
            }
            st.closed_streams.push(req.stream);
            cv.notify_all();
            Ok(())
        }
        fn input_open(
            &self,
            _: &Context,
            _: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputOpened> {
            let n = self.next_input.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(agent_bus::InputOpened {
                session: format!("in-{n}"),
                handle: 1,
                cols: 80,
                rows: 24,
                instance: "inst-busy".into(),
                generation: 1,
                watched: true,
                lease_recall: false,
                conn: n,
                owner_seq: 1,
            })
        }
        fn input_send(
            &self,
            _: &Context,
            req: agent_bus::InputRequest,
        ) -> anyhow::Result<agent_bus::InputSent> {
            Ok(agent_bus::InputSent {
                seq: req.seq,
                written: vec![1; req.items.len()],
                ..Default::default()
            })
        }
        fn input_close(&self, _: &Context, _: agent_bus::InputRequest) -> anyhow::Result<()> {
            Ok(())
        }
    }

    /// R2 + F1 deterministic regression test: when `h1`'s `screen_next` hits
    /// the serving host's real `RpcServer` `OP_SCREEN` cap (`busy`) while `h2`
    /// is still in flight on the same host, `h1` stays live (zero `EVENT link`
    /// change), parks in `ScreenOpHub`, and resumes delivering frames as soon
    /// as `h2`'s pull completes — verified deterministically via the
    /// `#[cfg(test)]` `wait_screen_parked` seam (no race against 20s `SCREEN_POLL`).
    #[test]
    fn mux_pull_busy_keeps_handle_live_and_resumes_frames() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let handler = BusyTestScreenHandler::new();
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_handler = CloseBusyHandler(Arc::clone(&handler));
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("mpb-det");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);

        let r2 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t2",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h2 = c.expect_reply(r2)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h2, "live");
        c.expect_repaint(h2);

        // Wait until BOTH handles hold active `screen_next` pulls on `host-a`.
        handler.wait_in_next("s-1", Duration::from_secs(10));
        handler.wait_in_next("s-2", Duration::from_secs(10));

        // Lower the real `RpcServer` cap to 1 so `h1`'s next pull hits `busy`
        // while `h2` remains in flight (`screen_in_flight == 1 >= 1`).
        rpc.set_screen_in_flight_cap(1);
        handler.push_ok("s-1", frame::encode_output(1, 2, b"hit-busy-ok"));
        let _ = c.expect_frame("h1 hit-busy-ok", |f| {
            f.stream == h1
                && f.ty == ty::OUTPUT
                && frame::parse_output(&f.payload).is_some_and(|(_, data)| data == b"hit-busy-ok")
        });
        assert!(
            rpc.wait_screen_busy(1, Duration::from_secs(10)) >= 1,
            "h1's re-pull must hit the serving host's real busy cap"
        );
        // Wait deterministically until `h1` has actually parked inside
        // `ScreenOpHub` before restoring the cap and completing `h2`.
        assert!(
            bridge.wait_screen_parked("host-a", 1, Duration::from_secs(10)) >= 1,
            "h1 must park in ScreenOpHub while h2 is in flight"
        );

        rpc.set_screen_in_flight_cap(agent_bus::MAX_SCREEN_IN_FLIGHT);
        handler.push_ok("s-1", frame::encode_output(1, 3, b"after-busy-ok"));
        handler.push_ok("s-2", frame::encode_output(2, 2, b"wake-h2-ok"));

        let _ = c.expect_frame("h2 wake-h2-ok", |f| {
            f.stream == h2
                && f.ty == ty::OUTPUT
                && frame::parse_output(&f.payload).is_some_and(|(_, data)| data == b"wake-h2-ok")
        });
        let _ = c.expect_frame("h1 after-busy-ok", |f| {
            f.stream == h1
                && f.ty == ty::OUTPUT
                && frame::parse_output(&f.payload).is_some_and(|(_, data)| data == b"after-busy-ok")
        });
        assert!(
            !c.buf.iter().any(|f| {
                (f.stream == h1 || f.stream == h2)
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "link")
            }),
            "busy pull must keep handle live with zero EVENT link transitions"
        );

        drop(c);
        handler.close();
        server.stop();
        drop(alive);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// R1 deterministic cascade regression test: `h1` gets `busy` and parks
    /// while `h2` is still in flight on `host-a`; then `h2` ALSO gets `busy`,
    /// dropping `in_flight` to `0`. `h1` must wake via `HostIdle` (never hang)
    /// and BOTH handles must transition visibly to `EVENT link lost failed`
    /// naming `busy`.
    #[test]
    fn mux_pull_busy_cascade_two_handles_wakes_parked_handle() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let handler = BusyTestScreenHandler::new();
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_handler = CloseBusyHandler(Arc::clone(&handler));
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("mpb-casc");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);

        let r2 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t2",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h2 = c.expect_reply(r2)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h2, "live");
        c.expect_repaint(h2);

        handler.wait_in_next("s-1", Duration::from_secs(10));
        handler.wait_in_next("s-2", Duration::from_secs(10));

        // Force `s-1` to return `busy` while `s-2` stays held in `screen_next`:
        // `h1` MUST park waiting on `h2`.
        handler.push_busy("s-1");
        assert!(
            bridge.wait_screen_parked("host-a", 1, Duration::from_secs(10)) >= 1,
            "h1 must park while h2 is still in flight"
        );

        // Now fail `s-2` and all subsequent pulls with `busy`: `in_flight` hits
        // `0`, waking parked `h1` (`HostIdle`), and both handles fail visibly
        // after their single immediate re-pull with `EVENT link lost failed`.
        handler.set_fail_all_next_busy(true);
        let lost1 = c.expect_link(h1, "lost");
        let lost2 = c.expect_link(h2, "lost");
        for lost in [lost1, lost2] {
            assert_eq!(lost["reason"], "failed", "{lost}");
            assert!(
                lost["message"]
                    .as_str()
                    .unwrap_or("")
                    .to_ascii_lowercase()
                    .contains("busy"),
                "lost failed message must name busy: {lost}"
            );
        }

        drop(c);
        handler.close();
        server.stop();
        drop(alive);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// T1 regression test: when a handle transitions to `EVENT link lost failed`
    /// due to serving-host `busy`, its remote stream close is deferred in
    /// `MuxBridge::pending_host_closes` (not fired immediately into the
    /// saturated host, and retained across unsubscribing the lost handle) and
    /// flushed to the serving host when a later handle on that host goes live.
    #[test]
    fn mux_busy_lost_failed_defers_close_and_flushes_on_later_live_handle() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let handler = BusyTestScreenHandler::new();
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_handler = CloseBusyHandler(Arc::clone(&handler));
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("mpb-defer");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler.wait_in_next("s-1", Duration::from_secs(10));

        // Saturate `host-a` -> `h1` hits `busy` twice and goes `lost failed`.
        handler.set_fail_all_next_busy(true);
        let lost = c.expect_link(h1, "lost");
        assert_eq!(lost["reason"], "failed", "{lost}");

        // Stream `"s-1"` must be deferred on the bridge (not closed while
        // saturated) and survive unsubscribing the terminal handle `h1`.
        assert!(
            handler.state.0.lock().unwrap().closed_streams.is_empty(),
            "busy lost failed must not fire screen_close while host is saturated"
        );
        assert_eq!(
            bridge
                .pending_host_closes
                .by_host
                .lock()
                .unwrap()
                .get("host-a")
                .cloned(),
            Some(vec![CloseTarget::Screen("s-1".into())])
        );
        let r_unsub = c.send_req(json!({"op": "unsubscribe", "handle": h1}));
        assert_eq!(c.expect_reply(r_unsub)["ok"], true);
        assert!(
            handler.state.0.lock().unwrap().closed_streams.is_empty(),
            "unsubscribing a busy-lost handle must keep s-1 deferred"
        );
        assert!(bridge.pending_host_closes.has_any.load(Ordering::Acquire));

        // Saturation clears; a later handle `h2` on `host-a` goes live and
        // flushes the deferred `screen_close("s-1")` to the serving host.
        handler.set_fail_all_next_busy(false);
        let r2 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t2",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h2 = c.expect_reply(r2)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h2, "live");
        c.expect_repaint(h2);

        handler.wait_closed_stream("s-1", Duration::from_secs(5));
        assert!(
            bridge
                .pending_host_closes
                .by_host
                .lock()
                .unwrap()
                .is_empty(),
            "pending_host_closes must drain once flushed"
        );

        drop(c);
        handler.close();
        server.stop();
        drop(alive);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// #110 deterministic teardown ordering test: when an in-flight live
    /// `screen_next` receives `NoRespondersError` (from Zenoh's `Face::send_close`
    /// -> `finalize_pending_queries`) BEFORE `rmux/<host>/alive` DELETE arrives,
    /// the handle must NOT terminate as `lost (refused)`. Instead it defers
    /// `reconnecting`, checks once via `ReopenNow`, emits `EVENT link reconnecting`
    /// with the real `down_reason` once `alive` drops, and recovers cleanly when
    /// the host returns.
    #[test]
    fn live_no_responders_before_alive_delete_emits_reconnecting_and_recovers() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
                *ALIVE_DOWN_HOLD_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("nr-td");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        // L2: verify `BusSession.conn` and `BusSession.alive_conn` are two
        // distinct local Zenoh sessions (merging them back fails every time).
        let (conn_zid, alive_zid) = {
            let st = bridge.state.lock().unwrap();
            let sess = st.bus.as_ref().expect("active bus session");
            (sess.conn.zid(), sess.alive_conn.zid())
        };
        assert_ne!(
            conn_zid, alive_zid,
            "conn and alive_conn must remain separate Zenoh sessions"
        );

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler1.wait_in_next("s-1", Duration::from_secs(10));

        // Arm the seam at the deferred-reconnecting `ReopenNow` boundary AND
        // hold `run_alive_loop` right before `on_host_down` (L2) so `try_reopen`
        // cannot short-circuit via `ctrl.host_down` / `alive_hosts` and must
        // rely on `conn.alive_now_ctx` (the `conn_zid != alive_zid` assertion
        // above verifies `conn` stays separate from `alive_conn`'s liveliness
        // subscriber).
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));
        let (alive_down_tx, alive_down_rx) = std::sync::mpsc::channel::<()>();
        let (alive_down_release_tx, alive_down_release_rx) = std::sync::mpsc::channel::<()>();
        *ALIVE_DOWN_HOLD_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = alive_down_tx.send(());
            let _ = alive_down_release_rx.recv();
        }));

        // Close ONLY the serving RPC session while `alive1` stays held on
        // `bus.conn`: Zenoh runs `Face::send_close()` -> `finalize_pending_queries`
        // -> `screen_next` receives `NoRespondersError` while `rmux/host-a/alive`
        // is still live on the router.
        serve_conn1.close();

        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("handle must enter deferred ReopenNow instead of first-strike lost refused");

        // Now complete the teardown on the router while holding `run_alive_loop`
        // before `on_host_down`: `BridgeState::alive_hosts` still says `host-a`
        // is up, so `try_reopen` must run `open_screen` -> `NoResponders` ->
        // `conn.alive_now_ctx` to discover the host is offline.
        let seq_before_down = bridge.alive_seq("host-a");
        bridge.state.lock().unwrap().active_probe_down_reason = Some("waking");
        drop(alive1);
        bus.conn.flush().unwrap();
        alive_down_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("run_alive_loop must hold on alive DELETE before on_host_down");
        assert!(
            bridge.is_host_up("host-a"),
            "alive_hosts must still show host-a up while run_alive_loop is held"
        );
        let _ = release_tx.send(());

        let re_ev = c.expect_link(h1, "reconnecting");
        assert_eq!(
            re_ev["reason"], "waking",
            "expected real down_reason (waking), not termd_restart or lost refused: {re_ev}"
        );
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h1
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload)
                        .is_ok_and(|v| v["ev"] == "link" && v["state"] == "lost")
            }),
            "handle must never emit link lost during teardown race"
        );

        // Release `run_alive_loop` so `on_host_down` completes before host returns.
        let _ = alive_down_release_tx.send(());
        bridge.wait_alive_seq("host-a", seq_before_down + 1, Duration::from_secs(5));

        // Host comes back with a fresh serving session and `alive` token:
        // the handle must recover cleanly to `live` + `REPAINT`.
        bridge.state.lock().unwrap().active_probe_down_reason = None;
        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);

        drop(c);
        handler1.close();
        handler2.close();
        server.stop();
        drop(alive2);
        drop(rpc2);
        drop(rpc1);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// #110 bounded-retry refusal test: if a serving host genuinely stops
    /// serving `screen` while keeping `rmux/<host>/alive` held, a live handle
    /// performs strictly one `ReopenNow` confirmation attempt and then emits
    /// `EVENT link lost {reason:"refused"}` with no spurious `reconnecting`.
    #[test]
    fn live_no_responders_while_alive_stays_held_retries_once_then_lost_refused() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler = BusyTestScreenHandler::new();
        let rpc = agent_bus::serve_rpc(
            &serve_conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h = CloseBusyHandler(Arc::clone(&handler));
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("nr-ref");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler.wait_in_next("s-1", Duration::from_secs(10));

        let hook_hits = Arc::new(AtomicU64::new(0));
        let hits_cb = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits_cb.fetch_add(1, Ordering::SeqCst);
        }));

        // Drop `screen` queryables while keeping `rmux/host-a/alive` held.
        serve_conn.close();

        let lost = c.expect_link(h1, "lost");
        assert_eq!(lost["reason"], "refused", "{lost}");
        assert_eq!(
            hook_hits.load(Ordering::SeqCst),
            1,
            "expected strictly one ReopenNow confirmation attempt before lost refused"
        );
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h1
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload)
                        .is_ok_and(|v| v["ev"] == "link" && v["state"] == "reconnecting")
            }),
            "must not emit a spurious reconnecting frame before lost refused: {:?}",
            c.buf
        );

        drop(c);
        handler.close();
        server.stop();
        drop(alive);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// #114 regression test: while a serving host stays saturated at its
    /// `OP_SCREEN` cap, deferred closes are NOT re-sent once per forwarded
    /// frame on live handles. Instead the bridge flushes at most one deferred
    /// close per freed slot (`ScreenOpHub` non-busy completion of one of our
    /// own discrete requests, or a handle going live on that host), and once
    /// saturation clears, non-busy close completions chain to drain the rest.
    #[test]
    fn mux_saturated_host_flushes_at_most_one_busy_close_per_freed_slot() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let handler = BusyTestScreenHandler::new();
        let rpc = agent_bus::serve_rpc(
            &bus.conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_handler = CloseBusyHandler(Arc::clone(&handler));
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("mpb-114");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        // 1. Open `h1` (`s-1`) and saturate `host-a` so `h1` goes `lost failed`
        //    and defers `"s-1"` into `bridge.pending_host_closes`.
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler.wait_in_next("s-1", Duration::from_secs(10));

        handler.set_fail_all_next_busy(true);
        let lost = c.expect_link(h1, "lost");
        assert_eq!(lost["reason"], "failed", "{lost}");
        let r_unsub1 = c.send_req(json!({"op": "unsubscribe", "handle": h1}));
        assert_eq!(c.expect_reply(r_unsub1)["ok"], true);

        // Queue two additional deferred closes on `host-a` (3 total) while
        // `screen_close` stays saturated (`busy`).
        bridge.record_host_pending_close("host-a", Some("s-old-2".into()), None);
        bridge.record_host_pending_close("host-a", Some("s-old-3".into()), None);
        bridge
            .pending_host_closes
            .wait_host_len("host-a", 3, Duration::from_secs(5));

        handler.set_fail_all_next_busy(false);
        handler.set_fail_close_busy(true);

        // 2. Open `h2` (`s-2`) going live on `host-a`: triggers AT MOST ONE
        //    close attempt (`s-1`), which gets `busy` and is put back at the
        //    tail without re-flushing `s-old-2` or `s-old-3`.
        let r2 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t2",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h2 = c.expect_reply(r2)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h2, "live");
        c.expect_repaint(h2);
        handler.wait_in_next("s-2", Duration::from_secs(10));

        let attempts = handler.wait_close_attempts(1, Duration::from_secs(5));
        bridge
            .pending_host_closes
            .wait_host_len("host-a", 3, Duration::from_secs(5));
        assert_eq!(
            attempts,
            vec!["s-1".to_string()],
            "going live on a saturated host must make at most 1 close attempt"
        );

        // 3. Forward 10 OUTPUT frames on `h2` (`s-2`): ZERO additional close
        //    attempts must be fired while `host-a` stays saturated!
        for seq in 2u64..12 {
            let payload = format!("frame-{seq}");
            handler.push_ok("s-2", frame::encode_output(2, seq, payload.as_bytes()));
            let _ = c.expect_frame(&payload, |f| {
                f.stream == h2
                    && f.ty == ty::OUTPUT
                    && frame::parse_output(&f.payload)
                        .is_some_and(|(_, data)| data == payload.as_bytes())
            });
            handler.wait_in_next("s-2", Duration::from_secs(10));
        }
        let cur_attempts = handler.state.0.lock().unwrap().close_attempts.clone();
        assert_eq!(
            cur_attempts,
            vec!["s-1".to_string()],
            "forwarded frames on a saturated host must NOT re-send busy closes"
        );

        // 4. Complete 1 discrete `OP_SCREEN` request (`list`) -> frees 1 slot
        //    in `ScreenOpHub` -> triggers AT MOST 1 close attempt (`s-old-2`).
        let r_list1 = c.send_req(json!({"op": "list", "host": "host-a", "ns": "rs-wall"}));
        assert_eq!(c.expect_reply(r_list1)["ok"], true);
        let attempts2 = handler.wait_close_attempts(2, Duration::from_secs(5));
        bridge
            .pending_host_closes
            .wait_host_len("host-a", 3, Duration::from_secs(5));
        assert_eq!(
            attempts2,
            vec!["s-1".to_string(), "s-old-2".to_string()],
            "1 freed slot must trigger at most 1 close attempt"
        );

        // Forward 5 more frames -> still ZERO extra close attempts.
        for seq in 12u64..17 {
            let payload = format!("frame-{seq}");
            handler.push_ok("s-2", frame::encode_output(2, seq, payload.as_bytes()));
            let _ = c.expect_frame(&payload, |f| {
                f.stream == h2
                    && f.ty == ty::OUTPUT
                    && frame::parse_output(&f.payload)
                        .is_some_and(|(_, data)| data == payload.as_bytes())
            });
            handler.wait_in_next("s-2", Duration::from_secs(10));
        }
        let cur_attempts2 = handler.state.0.lock().unwrap().close_attempts.clone();
        assert_eq!(
            cur_attempts2,
            vec!["s-1".to_string(), "s-old-2".to_string()],
            "subsequent forwarded frames must still not re-send busy closes"
        );

        // 5. A 2nd freed slot (`list`) gets 1 more close attempt (`s-old-3`).
        let r_list2 = c.send_req(json!({"op": "list", "host": "host-a", "ns": "rs-wall"}));
        assert_eq!(c.expect_reply(r_list2)["ok"], true);
        let attempts3 = handler.wait_close_attempts(3, Duration::from_secs(5));
        bridge
            .pending_host_closes
            .wait_host_len("host-a", 3, Duration::from_secs(5));
        assert_eq!(
            attempts3,
            vec![
                "s-1".to_string(),
                "s-old-2".to_string(),
                "s-old-3".to_string()
            ],
            "2nd freed slot must trigger at most 1 close attempt"
        );

        // 6. Saturation clears: 1 freed slot (`list`) flushes `"s-1"`, whose
        //    non-busy completion chains `"s-old-2"` and `"s-old-3"` until
        //    `pending_host_closes` is completely empty.
        handler.set_fail_close_busy(false);
        let r_list3 = c.send_req(json!({"op": "list", "host": "host-a", "ns": "rs-wall"}));
        assert_eq!(c.expect_reply(r_list3)["ok"], true);
        handler.wait_closed_stream("s-1", Duration::from_secs(5));
        handler.wait_closed_stream("s-old-2", Duration::from_secs(5));
        handler.wait_closed_stream("s-old-3", Duration::from_secs(5));
        bridge
            .pending_host_closes
            .wait_host_len("host-a", 0, Duration::from_secs(5));
        // Wait until `run_closer` has finished `op_guard.finish_result` for
        // `"s-old-3"` so only `h2`'s live `screen_next` remains in flight (`1`).
        assert_eq!(
            bridge
                .screen_op_hub
                .wait_in_flight_le("host-a", 1, Duration::from_secs(5)),
            1,
            "expected only h2's live pull in flight after step 6 drain"
        );

        // 7. Real `RpcServer` cap (`cap = 1`): while `h2` holds the 1 in-flight
        //    slot and forwards 5 frames, a deferred close `"s-cap-1"` is NEVER
        //    attempted (0 real busy rejections), then drains cleanly once the
        //    cap is restored and `h2` unsubscribes (freeing its slot).
        bridge.record_host_pending_close("host-a", Some("s-cap-1".into()), None);
        rpc.set_screen_in_flight_cap(1);
        let attempts_before_cap = handler.state.0.lock().unwrap().close_attempts.len();
        for seq in 17u64..22 {
            let payload = format!("cap-frame-{seq}");
            handler.push_ok("s-2", frame::encode_output(2, seq, payload.as_bytes()));
            let _ = c.expect_frame(&payload, |f| {
                f.stream == h2
                    && f.ty == ty::OUTPUT
                    && frame::parse_output(&f.payload)
                        .is_some_and(|(_, data)| data == payload.as_bytes())
            });
            handler.wait_in_next("s-2", Duration::from_secs(10));
        }
        let attempts_after_cap = handler.state.0.lock().unwrap().close_attempts.len();
        assert_eq!(
            attempts_after_cap, attempts_before_cap,
            "real cap=1 forwarding frames must trigger 0 close attempts"
        );
        rpc.set_screen_in_flight_cap(agent_bus::MAX_SCREEN_IN_FLIGHT);
        let r_unsub2 = c.send_req(json!({"op": "unsubscribe", "handle": h2}));
        assert_eq!(c.expect_reply(r_unsub2)["ok"], true);
        handler.wait_closed_stream("s-cap-1", Duration::from_secs(5));
        bridge
            .pending_host_closes
            .wait_host_len("host-a", 0, Duration::from_secs(5));

        drop(c);
        handler.close();
        server.stop();
        drop(alive);
        drop(rpc);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// M1/N1 test: a `subscribe` arriving in the transport-teardown window
    /// (`OP_SCREEN` already undeclared while `rmux/<host>/alive` is still held)
    /// confirms inline BEFORE sending `REPLY`: when `alive` drops during the
    /// confirm, `subscribe` answers `REPLY ok`, emits `EVENT link reconnecting`
    /// with the real `down_reason`, and goes `live` when the host returns.
    #[test]
    fn initial_subscribe_no_responders_in_teardown_window_does_not_reply_refused() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        // Hold `alive1` WITHOUT serving `OP_SCREEN` (simulating teardown after
        // `UndeclareQueryable` and before `UndeclareToken`).
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("m1-sub");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));
        let seq_up = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));

        // Confirm happens INLINE before `REPLY` is sent.
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("subscribe must confirm inline before replying");

        // Complete teardown (`alive1` drops) and release inline confirmation.
        bridge.state.lock().unwrap().active_probe_down_reason = Some("waking");
        drop(alive1);
        bus.conn.flush().unwrap();
        bridge.wait_alive_seq("host-a", seq_up + 1, Duration::from_secs(5));
        let _ = release_tx.send(());

        let rep = c.expect_reply(r1);
        assert_eq!(
            rep["ok"], true,
            "subscribe in teardown window must accept offline instead of REPLY refused: {rep}"
        );
        let h1 = rep["handle"].as_u64().unwrap() as u32;
        let re_ev = c.expect_link(h1, "reconnecting");
        assert_eq!(re_ev["reason"], "waking", "{re_ev}");

        // Host comes back serving `OP_SCREEN`: handle recovers cleanly to live.
        bridge.state.lock().unwrap().active_probe_down_reason = None;
        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);

        drop(c);
        handler2.close();
        server.stop();
        drop(alive2);
        drop(rpc2);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// M1/N1 test: a teardown between `screen_open` succeeding and `input_open`
    /// (`NoResponders` on `input_open` while `alive` is momentarily held) must
    /// NOT downgrade the handle's `attach` role to `"watch"` — on `initial_subscribe` it
    /// confirms inline before `REPLY` (answering `ok, role: "attach"` +
    /// `reconnecting` when `alive` drops), and on `try_reopen` it confirms via
    /// `ReopenNow`; in both cases the handle keeps `role == "attach"` with
    /// working input after recovery.
    #[test]
    fn teardown_between_screen_open_and_input_open_keeps_attach_role() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        // Part A: `screen_open` succeeds on `serve_conn1` while `OP_INPUT` has
        // already been torn down (`NoResponders` on `input_open` while `alive1`
        // stays held).
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("m1-inp");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));

        // Inline `input_open` confirm runs BEFORE `REPLY` is sent.
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("input_open NoResponders must confirm inline before replying");

        // Finish teardown (`serve_conn1` + `alive1` drop) before releasing hook.
        serve_conn1.close();
        drop(alive1);
        bus.conn.flush().unwrap();
        let seq_down1 = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = release_tx.send(());

        let rep = c.expect_reply(r1);
        assert_eq!(rep["ok"], true, "{rep}");
        assert_eq!(
            rep["role"], "attach",
            "teardown during inline input_open confirm must keep requested attach role: {rep}"
        );
        let h1 = rep["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "reconnecting");

        // Host comes back serving BOTH `OP_SCREEN` and `OP_INPUT`: handle must
        // recover as `attach` (verified by a succeeding `key` request!).
        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        let r_key = c.send_req(json!({
            "op": "key", "handle": h1, "code": "KeyA", "key": "a", "text": "a"
        }));
        let rep_key = c.expect_reply(r_key);
        assert_eq!(
            rep_key["ok"], true,
            "attach handle must retain working input after teardown recovery: {rep_key}"
        );

        // Part B: teardown during `try_reopen` between `screen_open` and
        // `input_open` must ALSO preserve `attach` role!
        let seq_up2 = bridge.wait_alive_seq("host-a", seq_down1 + 1, Duration::from_secs(5));
        serve_conn2.close();
        drop(alive2);
        bus.conn.flush().unwrap();
        let seq_down2 = bridge.wait_alive_seq("host-a", seq_up2 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h1, "reconnecting");

        // Host comes up briefly with ONLY `OP_SCREEN` (simulating teardown
        // hitting `input_open` during `try_reopen`).
        let (entered2_tx, entered2_rx) = std::sync::mpsc::channel::<()>();
        let (release2_tx, release2_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered2_tx.send(());
            let _ = release2_rx.recv();
        }));
        let serve_conn3 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler3 = BusyTestScreenHandler::new();
        let rpc3 = agent_bus::serve_rpc(
            &serve_conn3,
            "host-a",
            Arc::clone(&handler3) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h3 = CloseBusyHandler(Arc::clone(&handler3));
        let alive3 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        entered2_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("try_reopen input_open NoResponders must confirm via ReopenNow");
        let seq_up3 = bridge.wait_alive_seq("host-a", seq_down2 + 1, Duration::from_secs(5));
        serve_conn3.close();
        drop(alive3);
        bus.conn.flush().unwrap();
        bridge.wait_alive_seq("host-a", seq_up3 + 1, Duration::from_secs(5));
        let _ = release2_tx.send(());

        // Host comes back with both `OP_SCREEN` and `OP_INPUT`: input still works!
        let serve_conn4 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler4 = BusyTestScreenHandler::new();
        let rpc4 = agent_bus::serve_rpc(
            &serve_conn4,
            "host-a",
            Arc::clone(&handler4) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let _close_h4 = CloseBusyHandler(Arc::clone(&handler4));
        let alive4 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        let r_key2 = c.send_req(json!({
            "op": "key", "handle": h1, "code": "KeyB", "key": "b", "text": "b"
        }));
        let rep_key2 = c.expect_reply(r_key2);
        assert_eq!(
            rep_key2["ok"], true,
            "attach handle must retain working input after try_reopen teardown: {rep_key2}"
        );

        drop(c);
        handler1.close();
        handler2.close();
        handler3.close();
        handler4.close();
        server.stop();
        drop(alive4);
        drop(rpc4);
        drop(rpc3);
        drop(rpc2);
        drop(rpc1);
        serve_conn4.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// M2(a) + N2 regression test: if ONLY `alive_seq` moved between strike 1
    /// and strike 2 (with `host_down == false`, `down_reason == None`, and
    /// `need_reopen == false`), the handle must NOT emit `lost refused` AND
    /// must NOT park in `Reconnecting` with nothing to wake it: it records a
    /// fresh strike at the new `alive_seq` and enters `ReopenNow` once more.
    #[test]
    fn no_responders_second_strike_after_alive_flap_reconnects_not_refused() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("m2a-flap");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler1.wait_in_next("s-1", Duration::from_secs(10));

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));

        // Strike 1: `screen_next` gets `NoResponders` while `alive1` is held.
        let seq_strike1 = bridge.alive_seq("host-a");
        serve_conn1.close();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("expected first strike to enter ReopenNow");

        // Advance `alive_seq` while paused before strike 2 and clear both
        // `down_reason` and `need_reopen` on `ctrl` so the handle observes an
        // `alive_seq`-only move with `host_down == false`, `down_reason == None`,
        // `need_reopen == false` (N2: entering `Reconnecting` here would park
        // with nothing to wake it!).
        drop(alive1);
        bus.conn.flush().unwrap();
        let seq_down = bridge.wait_alive_seq("host-a", seq_strike1 + 1, Duration::from_secs(5));
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up2 = bridge.wait_alive_seq("host-a", seq_down + 1, Duration::from_secs(5));
        assert!(seq_up2 > seq_strike1);
        {
            let st = bridge.state.lock().unwrap();
            for h in st.by_host.get("host-a").into_iter().flatten() {
                let mut ctrl = h.ctrl.lock().unwrap();
                ctrl.down_reason = None;
                ctrl.need_reopen = false;
            }
        }
        // Arm Hook #2 BEFORE releasing Hook #1: Strike 2 sees `NoResponders`
        // while `alive2` is held at `seq_up2 != seq_strike1` with no down event,
        // refreshes the strike at `seq_up2`, and enters `ReopenNow` directly
        // (Hook #2) without parking in `Reconnecting` and without emitting
        // `lost refused`.
        let (entered2_tx, entered2_rx) = std::sync::mpsc::channel::<()>();
        let (release2_tx, release2_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered2_tx.send(());
            let _ = release2_rx.recv();
        }));
        let _ = release_tx.send(());

        entered2_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("alive_seq-only move must refresh strike and enter ReopenNow without parking");

        // Now `serve_conn2` registers `OP_SCREEN` before releasing Hook #2:
        // the handle recovers cleanly with deferred `reconnecting` -> `live` + `REPAINT`.
        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        serve_conn2.flush().unwrap();
        let _ = release2_tx.send(());

        let re_ev = c.expect_link(h1, "reconnecting");
        assert_eq!(re_ev["reason"], "termd_restart", "{re_ev}");
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h1
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload)
                        .is_ok_and(|v| v["ev"] == "link" && v["state"] == "lost")
            }),
            "alive_seq-only move must never emit lost refused: buf={:?}",
            c.buf
        );

        drop(c);
        handler1.close();
        handler2.close();
        server.stop();
        drop(alive2);
        drop(rpc2);
        drop(rpc1);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// M2(b) regression test: after a non-`NoResponders` reopen (`termd_restart`)
    /// succeeds, `local_retry_attempted` stays true until the first forwarded
    /// frame, so a `NoResponders` on the very first pull before any frame must
    /// NOT count as a second refused strike — it still confirms once via
    /// `ReopenNow` and transitions to `reconnecting` on teardown.
    #[test]
    fn no_responders_on_first_pull_after_termd_restart_reopen_confirms_once() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("m2b-pull");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler1.wait_in_next("s-1", Duration::from_secs(10));

        // Trigger a non-`NoResponders` reopen (`termd_restart`) and hold `s-2`'s
        // initial repaint so `local_retry_attempted` stays `true` on `s-2`'s
        // first `screen_next` pull.
        handler1.set_hold_initial_repaint(true);
        handler1.push_err("s-1", "termd restarted: engine unavailable");
        let re1 = c.expect_link(h1, "reconnecting");
        assert_eq!(re1["reason"], "termd_restart", "{re1}");
        let _ = c.expect_link(h1, "live");
        handler1.wait_in_next("s-2", Duration::from_secs(10));

        // Now close `serve_conn1` while `alive1` stays held -> `s-2`'s very
        // first pull gets `NoResponders` while `local_retry_attempted == true`
        // (and `refused_strikes.screen == None`). It must NOT first-strike `lost refused`!
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));
        let seq_up1 = bridge.alive_seq("host-a");
        serve_conn1.close();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("first NoResponders after termd_restart reopen must confirm via ReopenNow");

        drop(alive1);
        bus.conn.flush().unwrap();
        bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = release_tx.send(());

        let re2 = c.expect_link(h1, "reconnecting");
        assert_eq!(re2["reason"], "host_offline", "{re2}");
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h1
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload)
                        .is_ok_and(|v| v["ev"] == "link" && v["state"] == "lost")
            }),
            "must never emit lost refused on first NoResponders after termd_restart reopen"
        );

        drop(c);
        handler1.close();
        server.stop();
        drop(rpc1);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// N1 test 1: a host serving ONLY `OP_SCREEN` (`--remote-ops` lacking
    /// `input`) with `alive` held must confirm `input_open` inline before
    /// sending `REPLY`, replying `ok: true, role: "watch"` (never lying with
    /// `role: "attach"`).
    #[test]
    fn initial_subscribe_attach_without_input_op_replies_role_watch() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler = BusyTestScreenHandler::new();
        let rpc = agent_bus::serve_rpc(
            &serve_conn,
            "host-a",
            Arc::clone(&handler) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h = CloseBusyHandler(Arc::clone(&handler));
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("n1-no-in");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();

        let hook_hits = Arc::new(AtomicU64::new(0));
        let hits_cb = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits_cb.fetch_add(1, Ordering::SeqCst);
        }));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep = c.expect_reply(r1);
        assert_eq!(rep["ok"], true, "{rep}");
        assert_eq!(
            rep["role"], "watch",
            "attach subscribe to host without OP_INPUT must reply role: watch: {rep}"
        );
        assert_eq!(
            hook_hits.load(Ordering::SeqCst),
            1,
            "expected strictly one inline confirm attempt for input_open"
        );
        let h1 = rep["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h1
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| {
                        v["ev"] == "link" && (v["state"] == "reconnecting" || v["state"] == "lost")
                    })
            }),
            "must not emit spurious reconnecting/lost when downgrading inline: {:?}",
            c.buf
        );

        drop(c);
        handler.close();
        server.stop();
        drop(alive);
        drop(rpc);
        serve_conn.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// N1 test 2: a host with `alive` held that does NOT serve `OP_SCREEN` must
    /// confirm `screen_open` inline once and reply `REPLY refused` directly
    /// (matching main's wire contract, never `ok` + `lost refused`).
    #[test]
    fn initial_subscribe_without_screen_op_replies_refused() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("n1-no-sc");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));
        bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let hook_hits = Arc::new(AtomicU64::new(0));
        let hits_cb = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits_cb.fetch_add(1, Ordering::SeqCst);
        }));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let rep = c.expect_reply(r1);
        assert_eq!(rep["ok"], false, "{rep}");
        assert_eq!(
            rep["error"]["code"], "refused",
            "subscribe to host without OP_SCREEN must reply refused directly: {rep}"
        );
        assert_eq!(
            hook_hits.load(Ordering::SeqCst),
            1,
            "expected strictly one inline confirm attempt before REPLY refused"
        );

        drop(c);
        server.stop();
        drop(alive);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// N3 regression test: alternating `Screen` and `Input` `NoResponders`
    /// strikes with no answered pull or host-down cycle in between must NOT
    /// overwrite each other and reopen without end — separate per-op strike
    /// slots and `MAX_EVENT_FREE_REFUSED_REOPENS` (2) structurally bound
    /// consecutive event-free reopens.
    #[test]
    fn alternating_screen_and_input_no_responders_bounded_by_max_reopens() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("n3-alt");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep = c.expect_reply(r1);
        assert_eq!(rep["ok"], true, "{rep}");
        assert_eq!(rep["role"], "attach", "{rep}");
        let h1 = rep["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler1.wait_in_next("s-1", Duration::from_secs(10));

        // Hook #1: triggered by `Screen` strike 1 (event_free_reopens = 1).
        let hook_hits = Arc::new(AtomicU64::new(0));
        let (entered1_tx, entered1_rx) = std::sync::mpsc::channel::<()>();
        let (release1_tx, release1_rx) = std::sync::mpsc::channel::<()>();
        let hits1 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits1.fetch_add(1, Ordering::SeqCst);
            let _ = entered1_tx.send(());
            let _ = release1_rx.recv();
        }));
        serve_conn1.close();
        entered1_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("expected Screen strike 1 to enter ReopenNow #1");

        // Before releasing Hook #1, serve ONLY `OP_SCREEN` (no `OP_INPUT`) and
        // arm Hook #2: `ReopenNow` #1 opens `screen`, fails `input_open` with
        // `NoResponders` (`Input` strike 1, `event_free_reopens = 2`, keeping
        // the `Screen` strike!), and enters Hook #2.
        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        serve_conn2.flush().unwrap();

        let (entered2_tx, entered2_rx) = std::sync::mpsc::channel::<()>();
        let (release2_tx, release2_rx) = std::sync::mpsc::channel::<()>();
        let hits2 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits2.fetch_add(1, Ordering::SeqCst);
            let _ = entered2_tx.send(());
            let _ = release2_rx.recv();
        }));
        let _ = release1_tx.send(());
        entered2_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("expected Input strike 1 to enter ReopenNow #2");

        // Now close `serve_conn2` (back to `Screen` `NoResponders`!) and switch
        // hook to non-blocking counter before releasing Hook #2: `open_screen`
        // succeeded on `ReopenNow` #1 (clearing `refused_strikes.screen`), so
        // this is flapping rather than two consecutive `Screen` refusals, and
        // `event_free_reopens == MAX_EVENT_FREE_REFUSED_REOPENS` stops the
        // alternating loop with `BoundExceeded` -> `lost failed` (never a 3rd
        // reopen, and never misclassified as `lost refused`).
        let hits3 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits3.fetch_add(1, Ordering::SeqCst);
        }));
        serve_conn2.close();
        let _ = release2_tx.send(());

        let lost = c.expect_link(h1, "lost");
        assert_eq!(lost["reason"], "failed", "{lost}");
        assert!(
            lost["message"].as_str().is_some_and(|m| !m.is_empty()),
            "BoundExceeded must include a failure message: {lost}"
        );
        assert_eq!(
            hook_hits.load(Ordering::SeqCst),
            u64::from(MAX_EVENT_FREE_REFUSED_REOPENS),
            "alternating Screen/Input strikes must stop at MAX_EVENT_FREE_REFUSED_REOPENS"
        );

        drop(c);
        handler1.close();
        handler2.close();
        server.stop();
        drop(alive);
        drop(rpc2);
        drop(rpc1);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// L1 regression test: two consecutive `alive_seq`-only moves (PUTs with
    /// `host_down == false`, `down_reason == None`, `need_reopen == false`)
    /// reach the `event_free_reopens >= MAX_EVENT_FREE_REFUSED_REOPENS` counter
    /// branch with a non-matching strike slot and terminate via
    /// `RefusedAction::BoundExceeded` -> `EVENT link lost {reason:"failed"}`
    /// with a message (never `lost refused` and never parking).
    #[test]
    fn no_responders_two_seq_only_moves_exceeds_bound_and_emits_lost_failed() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("l1-seq2");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler1.wait_in_next("s-1", Duration::from_secs(10));

        // Strike 1 (`event_free_reopens = 1`) enters Hook #1.
        let hook_hits = Arc::new(AtomicU64::new(0));
        let (entered1_tx, entered1_rx) = std::sync::mpsc::channel::<()>();
        let (release1_tx, release1_rx) = std::sync::mpsc::channel::<()>();
        let hits1 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits1.fetch_add(1, Ordering::SeqCst);
            let _ = entered1_tx.send(());
            let _ = release1_rx.recv();
        }));
        let seq1 = bridge.alive_seq("host-a");
        serve_conn1.close();
        entered1_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("expected Strike 1 to enter ReopenNow #1");

        // Seq-only move #1 (no `host_down`, no `down_reason`, no `need_reopen`):
        // Strike 2 refreshes the strike at `seq2` (`event_free_reopens = 2`)
        // and enters Hook #2.
        drop(alive1);
        bus.conn.flush().unwrap();
        let seq_d1 = bridge.wait_alive_seq("host-a", seq1 + 1, Duration::from_secs(5));
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq2 = bridge.wait_alive_seq("host-a", seq_d1 + 1, Duration::from_secs(5));
        {
            let st = bridge.state.lock().unwrap();
            for h in st.by_host.get("host-a").into_iter().flatten() {
                let mut ctrl = h.ctrl.lock().unwrap();
                ctrl.down_reason = None;
                ctrl.need_reopen = false;
            }
        }
        let (entered2_tx, entered2_rx) = std::sync::mpsc::channel::<()>();
        let (release2_tx, release2_rx) = std::sync::mpsc::channel::<()>();
        let hits2 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits2.fetch_add(1, Ordering::SeqCst);
            let _ = entered2_tx.send(());
            let _ = release2_rx.recv();
        }));
        let _ = release1_tx.send(());
        entered2_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("expected seq-only move #1 to enter ReopenNow #2");

        // Seq-only move #2 (still no `host_down`, no `down_reason`, no
        // `need_reopen`): Strike 3 sees `seq3 != seq2` AND
        // `event_free_reopens == MAX_EVENT_FREE_REFUSED_REOPENS` (2) ->
        // `RefusedAction::BoundExceeded` -> `EVENT link lost {reason:"failed"}`.
        drop(alive2);
        bus.conn.flush().unwrap();
        let seq_d2 = bridge.wait_alive_seq("host-a", seq2 + 1, Duration::from_secs(5));
        let alive3 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq3 = bridge.wait_alive_seq("host-a", seq_d2 + 1, Duration::from_secs(5));
        assert!(seq3 > seq2 && seq2 > seq1);
        {
            let st = bridge.state.lock().unwrap();
            for h in st.by_host.get("host-a").into_iter().flatten() {
                let mut ctrl = h.ctrl.lock().unwrap();
                ctrl.down_reason = None;
                ctrl.need_reopen = false;
            }
        }
        let hits3 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits3.fetch_add(1, Ordering::SeqCst);
        }));
        let _ = release2_tx.send(());

        let lost = c.expect_link(h1, "lost");
        assert_eq!(
            lost["reason"], "failed",
            "exhausted seq-only flapping must emit lost failed, not refused: {lost}"
        );
        assert!(
            lost["message"].as_str().is_some_and(|m| !m.is_empty()),
            "lost failed must carry a message: {lost}"
        );
        assert_eq!(
            hook_hits.load(Ordering::SeqCst),
            u64::from(MAX_EVENT_FREE_REFUSED_REOPENS),
            "must stop at MAX_EVENT_FREE_REFUSED_REOPENS without a 3rd reopen"
        );

        drop(c);
        handler1.close();
        server.stop();
        drop(alive3);
        drop(rpc1);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// N4 + L3 + L4 regression test: an answered empty `Ok` `screen_next` pull
    /// (and reopen `open_screen` success) clears the per-op strike slot so a
    /// subsequent `NoResponders` confirms via `ReopenNow` rather than emitting
    /// `lost refused`, while keeping `event_free_reopens` intact until real
    /// frames are forwarded so an `open -> empty pull -> NoResponders` cycle
    /// remains bounded by `MAX_EVENT_FREE_REFUSED_REOPENS` (`lost failed`).
    #[test]
    fn empty_ok_pull_clears_refused_strikes() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        let alive = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("n4-empty");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "watch", "flow": "lossy", "history_rows": 0
        }));
        let h1 = c.expect_reply(r1)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "live");
        c.expect_repaint(h1);
        handler1.wait_in_next("s-1", Duration::from_secs(10));

        // 1. First `NoResponders` strike (`event_free_reopens = 1`) enters Hook #1.
        let hook_hits = Arc::new(AtomicU64::new(0));
        let (entered1_tx, entered1_rx) = std::sync::mpsc::channel::<()>();
        let (release1_tx, release1_rx) = std::sync::mpsc::channel::<()>();
        let hits1 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits1.fetch_add(1, Ordering::SeqCst);
            let _ = entered1_tx.send(());
            let _ = release1_rx.recv();
        }));
        serve_conn1.close();
        entered1_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("expected first strike to enter ReopenNow");

        // 2. Reopen onto `serve_conn2` holding initial repaint (no real frames):
        //    `refused_strikes.screen` is cleared, `event_free_reopens` stays 1.
        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        handler2.set_hold_initial_repaint(true);
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        serve_conn2.flush().unwrap();
        let _ = release1_tx.send(());

        let _ = c.expect_link(h1, "reconnecting");
        let _ = c.expect_link(h1, "live");
        handler2.wait_next_entries("s-1", 1, Duration::from_secs(10));

        // 3. Deliver an EMPTY `Ok` pull (`frames: vec![]`) and wait for entry #2:
        //    clears per-op strike slots while keeping `event_free_reopens == 1`.
        handler2.push_ok("s-1", Vec::new());
        handler2.wait_next_entries("s-1", 2, Duration::from_secs(10));

        // 4. Close `serve_conn2` while `alive` stays held: confirms via Hook #2
        //    (`event_free_reopens = 2`), NOT immediate `lost refused`.
        let (entered2_tx, entered2_rx) = std::sync::mpsc::channel::<()>();
        let (release2_tx, release2_rx) = std::sync::mpsc::channel::<()>();
        let hits2 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits2.fetch_add(1, Ordering::SeqCst);
            let _ = entered2_tx.send(());
            let _ = release2_rx.recv();
        }));
        serve_conn2.close();
        entered2_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("cleared strike after open + empty Ok pull must confirm via ReopenNow #2");

        // 5. Repeat open -> empty `Ok` pull -> `NoResponders` on `serve_conn3`
        //    (still zero forwarded frames!): because `event_free_reopens` was
        //    NOT reset by empty pulls, this reaches `BoundExceeded` ->
        //    `EVENT link lost {reason:"failed"}` without a 3rd reopen.
        let serve_conn3 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler3 = BusyTestScreenHandler::new();
        handler3.set_hold_initial_repaint(true);
        let rpc3 = agent_bus::serve_rpc(
            &serve_conn3,
            "host-a",
            Arc::clone(&handler3) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h3 = CloseBusyHandler(Arc::clone(&handler3));
        serve_conn3.flush().unwrap();
        let hits3 = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits3.fetch_add(1, Ordering::SeqCst);
        }));
        let _ = release2_tx.send(());

        let _ = c.expect_link(h1, "reconnecting");
        let _ = c.expect_link(h1, "live");
        handler3.wait_next_entries("s-1", 1, Duration::from_secs(10));
        handler3.push_ok("s-1", Vec::new());
        handler3.wait_next_entries("s-1", 2, Duration::from_secs(10));

        serve_conn3.close();
        let lost = c.expect_link(h1, "lost");
        assert_eq!(
            lost["reason"], "failed",
            "repeated open -> empty pull -> NoResponders must hit BoundExceeded (lost failed): {lost}"
        );
        assert!(
            lost["message"].as_str().is_some_and(|m| !m.is_empty()),
            "lost failed must carry a message: {lost}"
        );
        assert_eq!(
            hook_hits.load(Ordering::SeqCst),
            u64::from(MAX_EVENT_FREE_REFUSED_REOPENS),
            "open -> empty pull -> NoResponders cycle must stop at MAX_EVENT_FREE_REFUSED_REOPENS"
        );

        drop(c);
        handler1.close();
        handler2.close();
        handler3.close();
        server.stop();
        drop(alive);
        drop(rpc3);
        drop(rpc2);
        drop(rpc1);
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145 (friction #116): an `attach` subscribe accepted offline (host down)
    /// replies `role: "attach"` + `reconnecting`; when the host comes up
    /// lacking `OP_INPUT`, `try_reopen` downgrades to `watch` and emits
    /// `[EVENT link live, EVENT role watch]` atomically in one frame write so a
    /// `key` sent immediately on seeing `link live` answers `read_only`. Also
    /// verifies: offline `release` while downgraded `watch` replies `not_owner`,
    /// a reconnect still lacking `OP_INPUT` emits zero duplicate `EVENT role`,
    /// a later reopen when `OP_INPUT` is served upgrades back with `EVENT role
    /// attach` (and `key` succeeds), and a subsequent `attach` reconnect emits
    /// zero extra `EVENT role`.
    #[test]
    fn t145_offline_attach_downgrades_to_watch_and_upgrades_when_input_returns() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        // Host `host-a` is known (own_host) but NOT alive at subscribe time.
        let sock_dir = tmp_socket_dir("t145-off");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        // 1. Subscribe `attach` while host-a is offline -> REPLY `attach` + `reconnecting`.
        let r_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(r_sub);
        assert_eq!(rep_sub["ok"], true, "{rep_sub}");
        assert_eq!(rep_sub["role"], "attach", "{rep_sub}");
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let re1 = c.expect_link(h, "reconnecting");
        assert_eq!(re1["reason"], "host_offline", "{re1}");

        // 2. Host comes up serving ONLY `OP_SCREEN` (no `OP_INPUT`).
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        serve_conn1.flush().unwrap();
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        // First frame must be `EVENT link live`. Immediately send `key` upon
        // seeing `link live` (before reading the next frame) to verify the
        // atomic publish + single-write ordering under `role_write`.
        let f_live1 = c.pop_frame("EVENT link live #1");
        assert_eq!(f_live1.stream, h);
        assert_eq!(f_live1.ty, ty::EVENT);
        let v_live1: Value = serde_json::from_slice(&f_live1.payload).unwrap();
        assert_eq!(v_live1["ev"], "link", "{v_live1}");
        assert_eq!(v_live1["state"], "live", "{v_live1}");

        let r_key1 = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyA", "key": "a", "text": "a"
        }));

        // Very next frame on the wire MUST be `EVENT role {role: "watch"}`.
        let f_role1 = c.pop_frame("EVENT role watch #1");
        assert_eq!(f_role1.stream, h);
        assert_eq!(f_role1.ty, ty::EVENT);
        let v_role1: Value = serde_json::from_slice(&f_role1.payload).unwrap();
        assert_eq!(v_role1, json!({"ev": "role", "role": "watch"}));

        let rep_key1 = c.expect_reply(r_key1);
        assert_eq!(
            rep_key1["error"]["code"], "read_only",
            "key sent right after link live on downgraded watch must answer read_only: {rep_key1}"
        );
        c.expect_repaint(h);

        let r_take1 = c.send_req(json!({"op": "take", "handle": h}));
        assert_eq!(c.expect_reply(r_take1)["error"]["code"], "read_only");
        let r_rel1 = c.send_req(json!({"op": "release", "handle": h}));
        assert_eq!(c.expect_reply(r_rel1)["error"]["code"], "not_owner");

        // 3. Host goes down while handle is downgraded `watch`: offline
        //    `release` must still answer `not_owner`, not `ok role: attach`.
        drop(alive1);
        bus.conn.flush().unwrap();
        let seq_down1 = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        serve_conn1.close();

        let r_rel_off = c.send_req(json!({"op": "release", "handle": h}));
        let rep_rel_off = c.expect_reply(r_rel_off);
        assert_eq!(
            rep_rel_off["error"]["code"], "not_owner",
            "non-live release on downgraded watch must reply not_owner: {rep_rel_off}"
        );

        // 4. Host comes back STILL lacking `OP_INPUT`: stays `watch` with ZERO
        //    extra `EVENT role`.
        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        serve_conn2.flush().unwrap();
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up2 = bridge.wait_alive_seq("host-a", seq_down1 + 1, Duration::from_secs(5));

        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);
        let r_key2 = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyB", "key": "b", "text": "b"
        }));
        assert_eq!(c.expect_reply(r_key2)["error"]["code"], "read_only");
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "role")
            }),
            "watch -> watch reopen must emit zero extra EVENT role: {:?}",
            c.buf
        );

        // 5. Host restarts NOW serving BOTH `OP_SCREEN` and `OP_INPUT`: handle
        //    upgrades back to `attach` and emits `[EVENT link live, EVENT role attach]`.
        drop(alive2);
        bus.conn.flush().unwrap();
        let seq_down2 = bridge.wait_alive_seq("host-a", seq_up2 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        serve_conn2.close();

        let serve_conn3 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler3 = BusyTestScreenHandler::new();
        let rpc3 = agent_bus::serve_rpc(
            &serve_conn3,
            "host-a",
            Arc::clone(&handler3) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let _close_h3 = CloseBusyHandler(Arc::clone(&handler3));
        serve_conn3.flush().unwrap();
        let alive3 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up3 = bridge.wait_alive_seq("host-a", seq_down2 + 1, Duration::from_secs(5));

        let f_live3 = c.pop_frame("EVENT link live #3");
        assert_eq!(f_live3.stream, h);
        assert_eq!(f_live3.ty, ty::EVENT);
        let v_live3: Value = serde_json::from_slice(&f_live3.payload).unwrap();
        assert_eq!(v_live3["ev"], "link", "{v_live3}");
        assert_eq!(v_live3["state"], "live", "{v_live3}");

        // Send `key` right after seeing `link live`: must succeed under upgraded `attach`.
        let r_key3 = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyC", "key": "c", "text": "c"
        }));

        let f_role3 = c.pop_frame("EVENT role attach #3");
        assert_eq!(f_role3.stream, h);
        assert_eq!(f_role3.ty, ty::EVENT);
        let v_role3: Value = serde_json::from_slice(&f_role3.payload).unwrap();
        assert_eq!(v_role3, json!({"ev": "role", "role": "attach"}));

        let rep_key3 = c.expect_reply(r_key3);
        assert_eq!(
            rep_key3["ok"], true,
            "upgraded attach handle must accept key right after link live: {rep_key3}"
        );
        c.expect_repaint(h);

        // 6. Another host restart STILL serving both `OP_SCREEN` and `OP_INPUT`:
        //    `attach -> attach` must emit ZERO extra `EVENT role`.
        drop(alive3);
        bus.conn.flush().unwrap();
        let seq_down3 = bridge.wait_alive_seq("host-a", seq_up3 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        serve_conn3.close();

        let serve_conn4 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler4 = BusyTestScreenHandler::new();
        let rpc4 = agent_bus::serve_rpc(
            &serve_conn4,
            "host-a",
            Arc::clone(&handler4) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let _close_h4 = CloseBusyHandler(Arc::clone(&handler4));
        serve_conn4.flush().unwrap();
        let alive4 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_down3 + 1, Duration::from_secs(5));

        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);
        let r_key4 = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyD", "key": "d", "text": "d"
        }));
        assert_eq!(c.expect_reply(r_key4)["ok"], true);
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "role")
            }),
            "attach -> attach reopen must emit zero extra EVENT role: {:?}",
            c.buf
        );

        drop(c);
        handler1.close();
        handler2.close();
        handler3.close();
        handler4.close();
        server.stop();
        drop(alive4);
        drop(rpc4);
        drop(rpc3);
        drop(rpc2);
        drop(rpc1);
        serve_conn4.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145 (friction #116): an `attach` subscribe that flaps during the inline
    /// `input_open` confirm in `initial_subscribe` replies `role: "attach"` +
    /// `reconnecting`; when the host comes back STILL lacking `OP_INPUT`,
    /// `try_reopen` downgrades to `watch` and emits `[EVENT link live, EVENT
    /// role watch]` atomically in one write, and a `key` sent right after
    /// `link live` answers `read_only`.
    #[test]
    fn t145_inline_confirm_flap_then_reopen_without_input_emits_role_watch() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHook;
        impl Drop for ClearHook {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHook;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        serve_conn1.flush().unwrap();
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("t145-flap");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        // Pause inside inline `input_open` confirm before `REPLY`.
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();
        let r_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));

        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("input_open NoResponders must confirm inline before replying");

        // Flap the host during the inline confirm.
        serve_conn1.close();
        drop(alive1);
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = release_tx.send(());

        let rep_sub = c.expect_reply(r_sub);
        assert_eq!(rep_sub["ok"], true, "{rep_sub}");
        assert_eq!(rep_sub["role"], "attach", "{rep_sub}");
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "reconnecting");

        // Host comes back STILL lacking `OP_INPUT`.
        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        serve_conn2.flush().unwrap();
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let f_live = c.pop_frame("EVENT link live after inline-confirm flap");
        assert_eq!(f_live.stream, h);
        assert_eq!(f_live.ty, ty::EVENT);
        let v_live: Value = serde_json::from_slice(&f_live.payload).unwrap();
        assert_eq!(v_live["ev"], "link", "{v_live}");
        assert_eq!(v_live["state"], "live", "{v_live}");

        // Immediately send `key` right after reading `link live`.
        let r_key = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyX", "key": "x", "text": "x"
        }));

        // Very next frame MUST be `EVENT role {role: "watch"}`.
        let f_role = c.pop_frame("EVENT role watch after inline-confirm flap");
        assert_eq!(f_role.stream, h);
        assert_eq!(f_role.ty, ty::EVENT);
        let v_role: Value = serde_json::from_slice(&f_role.payload).unwrap();
        assert_eq!(v_role, json!({"ev": "role", "role": "watch"}));

        let rep_key = c.expect_reply(r_key);
        assert_eq!(
            rep_key["error"]["code"], "read_only",
            "key right after link live on downgraded watch must answer read_only: {rep_key}"
        );
        c.expect_repaint(h);

        drop(c);
        handler1.close();
        handler2.close();
        server.stop();
        drop(alive2);
        drop(rpc2);
        drop(rpc1);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145: covers previously-live `own` -> `watch` downgrade (must emit
    /// `watch`, NEVER `attach`, and stay silent on subsequent `EVENT owner`),
    /// previously-live `attach` -> `watch` downgrade, and offline `attach` ->
    /// `attach` with zero extra `EVENT role` when role didn't change.
    #[test]
    fn t145_live_own_and_attach_downgrade_to_watch_and_offline_attach_unchanged_is_quiet() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let sock_dir = tmp_socket_dir("t145-live-down");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        // Part A: subscribe `attach` while host-a is offline; then host-a comes
        // up serving BOTH `OP_SCREEN` and `OP_INPUT` -> role stays `attach` with
        // ZERO extra `EVENT role`.
        let r_sub_a = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub_a = c.expect_reply(r_sub_a);
        assert_eq!(rep_sub_a["ok"], true, "{rep_sub_a}");
        assert_eq!(rep_sub_a["role"], "attach", "{rep_sub_a}");
        let h_attach = rep_sub_a["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h_attach, "reconnecting");

        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let screen1 = BusyTestScreenHandler::new();
        let rpc_sc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&screen1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_sc1 = CloseBusyHandler(Arc::clone(&screen1));

        let in_open_n = Arc::new(AtomicU64::new(0));
        let in_open_n_cb = Arc::clone(&in_open_n);
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub1 = serve_conn1
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        let n = in_open_n_cb.fetch_add(1, Ordering::SeqCst) + 1;
                        json!({"data": agent_bus::InputOpened {
                            session: format!("in-{n}"),
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-busy".into(),
                            generation: 1,
                            watched: true,
                            lease_recall: true,
                            conn: 10 + n,
                            owner_seq: 1,
                        }})
                    }
                    agent_bus::INPUT_TAKE => json!({"data": agent_bus::InputSize {
                        cols: 95,
                        rows: 25,
                        transient: Some(true),
                        generation: 1,
                        lease: "tok-own-down".into(),
                        owned: None,
                        conn: 12,
                        owner_seq: 2,
                    }}),
                    agent_bus::INPUT_SEND => json!({"data": agent_bus::InputSent {
                        seq: req.seq,
                        written: vec![1; req.items.len()],
                        ..Default::default()
                    }}),
                    agent_bus::INPUT_CLOSE => json!({}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        serve_conn1.flush().unwrap();
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let _ = c.expect_link(h_attach, "live");
        c.expect_repaint(h_attach);
        let r_key = c.send_req(json!({
            "op": "key", "handle": h_attach, "code": "KeyA", "key": "a", "text": "a"
        }));
        assert_eq!(c.expect_reply(r_key)["ok"], true);
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h_attach
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "role")
            }),
            "offline attach -> live attach must emit zero extra EVENT role: {:?}",
            c.buf
        );

        // Part B: open a second handle (`h_own`) and take transient ownership.
        let r_sub_b = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t2",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub_b = c.expect_reply(r_sub_b);
        assert_eq!(rep_sub_b["role"], "attach", "{rep_sub_b}");
        let h_own = rep_sub_b["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h_own, "live");
        c.expect_repaint(h_own);

        let r_take = c.send_req(json!({
            "op": "take", "handle": h_own, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        let rep_take = c.expect_reply(r_take);
        assert_eq!(rep_take["ok"], true, "{rep_take}");
        assert_eq!(rep_take["role"], "own", "{rep_take}");

        // Host restarts serving ONLY `OP_SCREEN` (no `OP_INPUT`): BOTH `h_attach`
        // (previously live `attach`) and `h_own` (previously live `own` with
        // `host_role_push = true`) must emit `EVENT role {role: "watch"}` (NEVER
        // `attach`) and stay quiet on subsequent `EVENT owner` frames.
        drop(alive1);
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h_attach, "reconnecting");
        let _ = c.expect_link(h_own, "reconnecting");
        screen1.close();
        drop(input_sub1);
        drop(rpc_sc1);
        serve_conn1.close();

        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let screen2 = BusyTestScreenHandler::new();
        let rpc_sc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&screen2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_sc2 = CloseBusyHandler(Arc::clone(&screen2));
        serve_conn2.flush().unwrap();
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        // Both handles go live and receive `EVENT role {role: "watch"}`.
        let _ = c.expect_link(h_attach, "live");
        let role_a = c.expect_role(h_attach, "watch");
        assert_eq!(role_a, json!({"ev": "role", "role": "watch"}));
        c.expect_repaint(h_attach);

        let _ = c.expect_link(h_own, "live");
        let role_b = c.expect_role(h_own, "watch");
        assert_eq!(role_b, json!({"ev": "role", "role": "watch"}));
        c.expect_repaint(h_own);

        // Wait deterministically until both live watch streams are parked in
        // `screen_next`, then push an `EVENT owner` carrying the old conn id
        // (12) + higher `owner_seq` and an `OUTPUT` sentinel on each stream to
        // verify `clear_for_watch` disabled `host_role_push`.
        let active_streams: Vec<String> = {
            let (lock, cv) = &*screen2.state;
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut st = lock.lock().unwrap();
            while st.in_next.len() < 2 {
                let rem = deadline
                    .checked_duration_since(Instant::now())
                    .expect("timed out waiting for both watch streams in screen_next");
                let (next, res) = cv.wait_timeout(st, rem).unwrap();
                st = next;
                assert!(
                    !res.timed_out() || st.in_next.len() >= 2,
                    "timed out waiting for both watch streams in screen_next: {:?}",
                    st.in_next
                );
            }
            st.in_next.iter().cloned().collect()
        };
        for s in &active_streams {
            // Re-encode with the stream's own remote handle (`s-N` -> handle N).
            let rem_h: u32 = s.strip_prefix("s-").unwrap().parse().unwrap();
            let mut batch = frame::encode_json(
                ty::EVENT,
                rem_h,
                &json!({"ev": "owner", "owner": {"conn": 12, "client": "old", "transient": true}, "owner_seq": 9}),
            );
            batch.extend_from_slice(&frame::encode_output(rem_h, 9, b"WATCH-SENTINEL"));
            screen2.push_ok(s, batch);
        }
        // Wait for both `OUTPUT` sentinels on the client socket.
        let _ = c.expect_frame("WATCH-SENTINEL h_attach", |f| {
            f.stream == h_attach && f.ty == ty::OUTPUT
        });
        let _ = c.expect_frame("WATCH-SENTINEL h_own", |f| {
            f.stream == h_own && f.ty == ty::OUTPUT
        });
        // Flush both handles via `key` -> `read_only` and `release` -> `not_owner`.
        for h in [h_attach, h_own] {
            let rk = c.send_req(json!({
                "op": "key", "handle": h, "code": "KeyZ", "key": "z", "text": "z"
            }));
            assert_eq!(c.expect_reply(rk)["error"]["code"], "read_only");
            let rr = c.send_req(json!({"op": "release", "handle": h}));
            assert_eq!(c.expect_reply(rr)["error"]["code"], "not_owner");
        }
        // Ensure NO extra `EVENT role` (neither `attach` nor `own` nor duplicate
        // `watch`) was buffered for either handle.
        assert!(
            !c.buf.iter().any(|f| {
                (f.stream == h_attach || f.stream == h_own)
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "role")
            }),
            "downgraded watch handles must emit no extra/spurious EVENT role: {:?}",
            c.buf
        );

        drop(c);
        screen1.close();
        screen2.close();
        server.stop();
        drop(alive2);
        drop(rpc_sc2);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145: an `attach` subscribe that replied `role: "watch"` inline (host
    /// lacked `OP_INPUT`) upgrades to `attach` with `EVENT role {role: "attach"}`
    /// when a later reopen finds `OP_INPUT` served, and subsequent 1.9
    /// `EVENT owner` pushes do NOT emit a duplicate `EVENT role attach`.
    #[test]
    fn t145_inline_watch_upgrades_to_attach_on_reopen_without_duplicate_role_push() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let screen1 = ChannelScreenHandler::new("inst-upg", 1);
        let rpc_sc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&screen1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_sc1 = CloseChannelScreen(Arc::clone(&screen1));
        serve_conn1.flush().unwrap();
        screen1.push(
            1,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 1,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("t145-upg");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        // 1. Initial subscribe gets inline `REPLY {role: "watch"}` + `link live` + `REPAINT`.
        let r_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(r_sub);
        assert_eq!(rep_sub["ok"], true, "{rep_sub}");
        assert_eq!(rep_sub["role"], "watch", "{rep_sub}");
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // 2. Host restarts serving BOTH `OP_SCREEN` and 1.9 `OP_INPUT`
        //    (`conn: 7, owner_seq: 2`), and immediately delivers `REPAINT`,
        //    `EVENT owner(null, seq=2)`, `EVENT owner(foreign=99, seq=3)`, and
        //    an `OUTPUT` sentinel.
        drop(alive1);
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        screen1.close();
        drop(rpc_sc1);
        serve_conn1.close();

        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let screen2 = ChannelScreenHandler::new("inst-upg", 1);
        let rpc_sc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&screen2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_sc2 = CloseChannelScreen(Arc::clone(&screen2));
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub2 = serve_conn2
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => json!({"data": agent_bus::InputOpened {
                        session: "in-upg".into(),
                        handle: 1,
                        cols: 80,
                        rows: 24,
                        instance: "inst-upg".into(),
                        generation: 1,
                        watched: true,
                        lease_recall: true,
                        conn: 7,
                        owner_seq: 2,
                    }}),
                    agent_bus::INPUT_SEND => json!({"data": agent_bus::InputSent {
                        seq: req.seq,
                        written: vec![1; req.items.len()],
                        ..Default::default()
                    }}),
                    agent_bus::INPUT_CLOSE => json!({}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        serve_conn2.flush().unwrap();

        let mut batch = frame::encode_repaint(
            1,
            frame::RepaintHead {
                seq: 2,
                cols: 80,
                rows: 24,
                flags: 0,
            },
            b"\x1b[H",
        );
        batch.extend_from_slice(&frame::encode_json(
            ty::EVENT,
            1,
            &json!({"ev": "owner", "owner": null, "owner_seq": 2}),
        ));
        batch.extend_from_slice(&frame::encode_json(
            ty::EVENT,
            1,
            &json!({"ev": "owner", "owner": {"conn": 99, "client": "peer", "transient": false}, "owner_seq": 3}),
        ));
        batch.extend_from_slice(&frame::encode_output(1, 3, b"UPG-DONE"));
        screen2.push(1, batch);

        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        // Must receive `[EVENT link live, EVENT role attach]` in exact order,
        // then `REPAINT`, `EVENT owner` x2, `OUTPUT` sentinel, with ZERO
        // duplicate `EVENT role`.
        let f_live = c.pop_frame("EVENT link live on upgrade");
        assert_eq!(f_live.stream, h);
        assert_eq!(f_live.ty, ty::EVENT);
        let v_live: Value = serde_json::from_slice(&f_live.payload).unwrap();
        assert_eq!(v_live["ev"], "link", "{v_live}");
        assert_eq!(v_live["state"], "live", "{v_live}");

        let f_role = c.pop_frame("EVENT role attach on upgrade");
        assert_eq!(f_role.stream, h);
        assert_eq!(f_role.ty, ty::EVENT);
        let v_role: Value = serde_json::from_slice(&f_role.payload).unwrap();
        assert_eq!(v_role, json!({"ev": "role", "role": "attach"}));

        let mut saw_repaint = false;
        let mut owner_events = 0usize;
        loop {
            let f = c.pop_frame("UPG-DONE sentinel");
            if f.stream == h && f.ty == ty::REPAINT {
                saw_repaint = true;
            } else if f.stream == h && f.ty == ty::EVENT {
                let v: Value = serde_json::from_slice(&f.payload).unwrap();
                assert_ne!(
                    v["ev"], "role",
                    "EVENT owner after watch -> attach upgrade must not emit duplicate EVENT role: {v}"
                );
                if v["ev"] == "owner" {
                    owner_events += 1;
                }
            } else if f.stream == h && f.ty == ty::OUTPUT {
                break;
            }
        }
        assert!(saw_repaint);
        assert_eq!(owner_events, 2);

        let r_key = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyK", "key": "k", "text": "k"
        }));
        assert_eq!(c.expect_reply(r_key)["ok"], true);

        drop(c);
        screen1.close();
        screen2.close();
        server.stop();
        drop(alive2);
        drop(input_sub2);
        drop(rpc_sc2);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145 review M1: a handle already told `watch` skips the two-strike
    /// `input_open` confirm on reopen when `host-a` lacks `OP_INPUT` — one
    /// single `screen_open`, zero `RetryNow` / confirm hook hits, zero extra
    /// `EVENT role` — and still upgrades back to `attach` on a later reopen
    /// once `OP_INPUT` is served.
    #[test]
    fn t145_m1_watch_told_handle_skips_two_strike_input_confirm_and_still_upgrades() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHooks;
        impl Drop for ClearHooks {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHooks;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        serve_conn1.flush().unwrap();
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("t145-m1");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        // 1. Initial subscribe gets inline `REPLY {role: "watch"}`.
        let r_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(r_sub);
        assert_eq!(rep_sub["ok"], true, "{rep_sub}");
        assert_eq!(rep_sub["role"], "watch", "{rep_sub}");
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        // 2. Host restarts STILL lacking `OP_INPUT`: because client was already
        //    told `watch`, `try_reopen` must go live on the FIRST `screen_open`
        //    with ZERO two-strike retries (`REOPEN_AFTER_NO_RESPONDERS_HOOK` never
        //    fires) and ZERO extra `EVENT role`.
        drop(alive1);
        bus.conn.flush().unwrap();
        let seq_down1 = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        handler1.close();
        drop(rpc1);
        serve_conn1.close();

        let hook_hits = Arc::new(AtomicU64::new(0));
        let hits_cb = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits_cb.fetch_add(1, Ordering::SeqCst);
        }));

        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        serve_conn2.flush().unwrap();
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up2 = bridge.wait_alive_seq("host-a", seq_down1 + 1, Duration::from_secs(5));

        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);
        let r_key1 = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyA", "key": "a", "text": "a"
        }));
        assert_eq!(c.expect_reply(r_key1)["error"]["code"], "read_only");
        assert_eq!(
            handler2.next_stream.load(Ordering::SeqCst),
            1,
            "watch-told handle must reopen with strictly ONE screen_open"
        );
        assert_eq!(
            hook_hits.load(Ordering::SeqCst),
            0,
            "watch-told handle must NOT enter two-strike RetryNow confirm"
        );
        assert!(
            !c.buf.iter().any(|f| {
                f.stream == h
                    && f.ty == ty::EVENT
                    && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v["ev"] == "role")
            }),
            "watch -> watch reopen must emit zero extra EVENT role: {:?}",
            c.buf
        );

        // 3. Later host restart WITH `OP_INPUT` served still upgrades back to `attach`.
        drop(alive2);
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_up2 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        handler2.close();
        drop(rpc2);
        serve_conn2.close();

        let serve_conn3 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler3 = BusyTestScreenHandler::new();
        let rpc3 = agent_bus::serve_rpc(
            &serve_conn3,
            "host-a",
            Arc::clone(&handler3) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let _close_h3 = CloseBusyHandler(Arc::clone(&handler3));
        serve_conn3.flush().unwrap();
        let alive3 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let f_live = c.pop_frame("EVENT link live on upgrade");
        assert_eq!(f_live.stream, h);
        assert_eq!(f_live.ty, ty::EVENT);
        let v_live: Value = serde_json::from_slice(&f_live.payload).unwrap();
        assert_eq!(v_live["ev"], "link", "{v_live}");
        assert_eq!(v_live["state"], "live", "{v_live}");

        let f_role = c.pop_frame("EVENT role attach on upgrade");
        assert_eq!(f_role.stream, h);
        assert_eq!(f_role.ty, ty::EVENT);
        let v_role: Value = serde_json::from_slice(&f_role.payload).unwrap();
        assert_eq!(v_role, json!({"ev": "role", "role": "attach"}));
        c.expect_repaint(h);

        let r_key2 = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyB", "key": "b", "text": "b"
        }));
        assert_eq!(c.expect_reply(r_key2)["ok"], true);

        drop(c);
        handler3.close();
        server.stop();
        drop(alive3);
        drop(rpc3);
        serve_conn3.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145 review L1: holding `try_reopen` between installing `live` (`input: None`)
    /// and writing `[EVENT link live, EVENT role watch]` while `role_write` is held
    /// must serialize both `key` (`REPLY read_only`) and `INPUT` (`EVENT error read_only`)
    /// behind `role_write` so neither precedes `[EVENT link live, EVENT role watch]`.
    #[test]
    fn t145_l1_watch_read_only_reply_never_precedes_link_live_and_role_watch() {
        use std::io::Write as _;

        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHooks;
        impl Drop for ClearHooks {
            fn drop(&mut self) {
                *REOPEN_BEFORE_LIVE_WRITE_HOOK.lock().unwrap() = None;
                *WATCH_REPLY_WAIT_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHooks;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let sock_dir = tmp_socket_dir("t145-l1");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        // Part A (`key` -> `REPLY read_only`): accept `attach` offline.
        let r_sub1 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub1 = c.expect_reply(r_sub1);
        assert_eq!(rep_sub1["role"], "attach", "{rep_sub1}");
        let h1 = rep_sub1["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h1, "reconnecting");

        let (pub_entered_tx, pub_entered_rx) = std::sync::mpsc::channel::<()>();
        let (pub_release_tx, pub_release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_BEFORE_LIVE_WRITE_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = pub_entered_tx.send(());
            let _ = pub_release_rx.recv();
        }));

        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        serve_conn1.flush().unwrap();
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        // Wait until `try_reopen` has installed `live` (`input: None`) and paused
        // while holding `role_write`, right before writing `[link live, role watch]`.
        pub_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("try_reopen must reach REOPEN_BEFORE_LIVE_WRITE_HOOK");

        // Send `key` while `try_reopen` is paused mid-publish; wait deterministically
        // until the connection reader hits `wait_role_write_for_watch`, then release.
        let (key_wait_tx, key_wait_rx) = std::sync::mpsc::channel::<()>();
        *WATCH_REPLY_WAIT_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = key_wait_tx.send(());
        }));
        let r_key = c.send_req(json!({
            "op": "key", "handle": h1, "code": "KeyA", "key": "a", "text": "a"
        }));
        key_wait_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("key handler must hit wait_role_write_for_watch");
        let _ = pub_release_tx.send(());

        // Wire order MUST be strictly `[EVENT link live, EVENT role watch]`
        // BEFORE `REPLY {req: r_key, error: {code: "read_only"}}`.
        let f0 = c.pop_frame("L1 key: frame 0");
        assert_eq!(f0.stream, h1);
        assert_eq!(f0.ty, ty::EVENT);
        let v0: Value = serde_json::from_slice(&f0.payload).unwrap();
        assert_eq!(v0["ev"], "link", "{v0}");
        assert_eq!(v0["state"], "live", "{v0}");

        let f1 = c.pop_frame("L1 key: frame 1");
        assert_eq!(f1.stream, h1);
        assert_eq!(f1.ty, ty::EVENT);
        let v1: Value = serde_json::from_slice(&f1.payload).unwrap();
        assert_eq!(v1, json!({"ev": "role", "role": "watch"}));

        let rep_key = c.expect_reply(r_key);
        assert_eq!(rep_key["error"]["code"], "read_only", "{rep_key}");
        c.expect_repaint(h1);

        // Part B (`INPUT` frame -> `EVENT error read_only`): unsubscribe `h1`,
        // drop host, accept `h2` offline, repeat with `ty::INPUT`.
        let r_unsub = c.send_req(json!({"op": "unsubscribe", "handle": h1}));
        assert_eq!(c.expect_reply(r_unsub)["ok"], true);
        drop(alive1);
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        handler1.close();
        drop(rpc1);
        serve_conn1.close();

        let r_sub2 = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t2",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub2 = c.expect_reply(r_sub2);
        assert_eq!(rep_sub2["role"], "attach", "{rep_sub2}");
        let h2 = rep_sub2["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h2, "reconnecting");

        let (pub2_entered_tx, pub2_entered_rx) = std::sync::mpsc::channel::<()>();
        let (pub2_release_tx, pub2_release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_BEFORE_LIVE_WRITE_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = pub2_entered_tx.send(());
            let _ = pub2_release_rx.recv();
        }));

        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        serve_conn2.flush().unwrap();
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        pub2_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("try_reopen #2 must reach REOPEN_BEFORE_LIVE_WRITE_HOOK");

        let (in_wait_tx, in_wait_rx) = std::sync::mpsc::channel::<()>();
        *WATCH_REPLY_WAIT_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = in_wait_tx.send(());
        }));
        c.sock
            .write_all(&frame::encode(ty::INPUT, h2, b"x"))
            .unwrap();
        in_wait_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("INPUT handler must hit wait_role_write_for_watch");
        let _ = pub2_release_tx.send(());

        let f0 = c.pop_frame("L1 INPUT: frame 0");
        assert_eq!(f0.stream, h2);
        assert_eq!(f0.ty, ty::EVENT);
        let v0: Value = serde_json::from_slice(&f0.payload).unwrap();
        assert_eq!(v0["ev"], "link", "{v0}");
        assert_eq!(v0["state"], "live", "{v0}");

        let f1 = c.pop_frame("L1 INPUT: frame 1");
        assert_eq!(f1.stream, h2);
        assert_eq!(f1.ty, ty::EVENT);
        let v1: Value = serde_json::from_slice(&f1.payload).unwrap();
        assert_eq!(v1, json!({"ev": "role", "role": "watch"}));

        let err_ev = c.expect_frame("L1 INPUT: EVENT error read_only", |f| {
            f.stream == h2
                && f.ty == ty::EVENT
                && serde_json::from_slice::<Value>(&f.payload)
                    .is_ok_and(|v| v["ev"] == "error" && v["code"] == "read_only")
        });
        assert_eq!(err_ev.stream, h2);
        c.expect_repaint(h2);

        drop(c);
        handler2.close();
        server.stop();
        drop(alive2);
        drop(rpc2);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145 review L2: `handle_closed_release` / `clear_role_if_current` (and its
    /// fallback when `shared` is `None`) must reply `not_owner` without clearing
    /// `client_watch` whenever the last-told role is `watch` OR a newer live
    /// epoch is `watch` (`input == None`).
    #[test]
    fn t145_l2_closed_queue_release_on_watch_told_handle_replies_not_owner() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let (sock_w, mut sock_r) = UnixStream::pair().unwrap();
        sock_r
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let w = MuxWriter::new(sock_w, Duration::from_secs(2));
        let target = parse_mux_id("host-a/rs-wall/t1", bus.dir.path(), "host-a").unwrap();
        let shared = Arc::new(HandleShared {
            handle: 33,
            target,
            want_role: "attach",
            conn_viewer: ConnViewer::new(),
            role_write: Arc::new(Mutex::new(())),
            role: Arc::new(Mutex::new(HandleRole {
                tracker: RoleTracker::default(),
                saved_lease: None,
                client_watch: true,
                pending_demote_reason: None,
                viewport: None,
            })),
            live: Mutex::new(None),
            next_live_epoch: AtomicU64::new(2),
            ctrl: Mutex::new(CtrlState::default()),
            ctrl_cv: Condvar::new(),
            active_cancel: Mutex::new(None),
            pending_closes: Mutex::new(Vec::new()),
            has_pending_closes: AtomicBool::new(false),
        });

        // Case A: non-live `shared` whose last-told role is `watch`.
        assert!(
            handle_closed_release(Some(&shared), &shared.role_write, &shared.role, 1, &w, 101)
                .is_none()
        );
        assert!(
            shared.role.lock().unwrap().client_watch,
            "case A must keep client_watch == true"
        );

        // Case B: superseded by a newer live epoch that is `watch` (`input: None`).
        let (live_ctx, live_cancel) = Context::with_cancel(&Context::background());
        *shared.live.lock().unwrap() = Some(LiveHandle {
            epoch: 2,
            stream_id: "s-2".into(),
            live_ctx,
            live_cancel,
            input: None,
            bus: BusHandle {
                session_id: 1,
                conn: bus.conn.clone(),
                client: RpcClient::new(bus.conn.clone(), Duration::ZERO),
            },
        });
        assert!(
            handle_closed_release(Some(&shared), &shared.role_write, &shared.role, 1, &w, 102)
                .is_none()
        );
        assert!(
            shared.role.lock().unwrap().client_watch,
            "case B must keep client_watch == true"
        );

        // Case C: `shared == None` fallback with `client_watch == true`.
        let fb_rw = Arc::new(Mutex::new(()));
        let fb_role = Arc::new(Mutex::new(HandleRole {
            tracker: RoleTracker::default(),
            saved_lease: None,
            client_watch: true,
            pending_demote_reason: None,
            viewport: None,
        }));
        assert!(handle_closed_release(None, &fb_rw, &fb_role, 1, &w, 103).is_none());
        assert!(
            fb_role.lock().unwrap().client_watch,
            "case C fallback must keep client_watch == true"
        );

        let mut dec = FrameDecoder::default();
        let mut buf = [0u8; 4096];
        let mut frames = Vec::new();
        while frames.len() < 3 {
            let n = sock_r.read(&mut buf).unwrap();
            assert!(n > 0);
            dec.feed(&buf[..n]);
            while let Some(f) = dec.next_frame().unwrap() {
                frames.push(f);
            }
        }
        for (idx, want_req) in [101u64, 102, 103].into_iter().enumerate() {
            assert_eq!(frames[idx].ty, ty::REPLY);
            let v: Value = serde_json::from_slice(&frames[idx].payload).unwrap();
            assert_eq!(v["req"], want_req, "{v}");
            assert_eq!(v["ok"], false, "{v}");
            assert_eq!(
                v["error"]["code"], "not_owner",
                "case req={want_req} must reply not_owner: {v}"
            );
        }
    }

    /// t145 review L3(1): `own` handle whose reopen sees a generation change
    /// (recording `pending_demote_reason = Some("upgrade")`), flaps before
    /// writing `EVENT link live`, and then succeeds on the next reopen must emit
    /// `[EVENT link live, EVENT role {role: "attach", reason: "upgrade"}]`.
    #[test]
    fn t145_l3_own_gen_upgrade_then_flap_before_live_emits_role_attach_upgrade() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHooks;
        impl Drop for ClearHooks {
            fn drop(&mut self) {
                *REOPEN_PRE_PUBLISH_CTRL_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHooks;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let screen1 = ChannelScreenHandler::new("inst-upg-flap", 1);
        let rpc_sc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&screen1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_sc1 = CloseChannelScreen(Arc::clone(&screen1));
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub1 = serve_conn1
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => json!({"data": agent_bus::InputOpened {
                        session: "in-g1".into(),
                        handle: 1,
                        cols: 80,
                        rows: 24,
                        instance: "inst-upg-flap".into(),
                        generation: 1,
                        watched: true,
                        lease_recall: true,
                        conn: 5,
                        owner_seq: 1,
                    }}),
                    agent_bus::INPUT_TAKE => json!({"data": agent_bus::InputSize {
                        cols: 95,
                        rows: 25,
                        transient: Some(true),
                        generation: 1,
                        lease: "tok-g1".into(),
                        owned: None,
                        conn: 5,
                        owner_seq: 2,
                    }}),
                    agent_bus::INPUT_CLOSE => json!({}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        serve_conn1.flush().unwrap();
        screen1.push(
            1,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 1,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("t145-l3-upg");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        let r_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let h = c.expect_reply(r_sub)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        let r_tk = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        let rep_tk = c.expect_reply(r_tk);
        assert_eq!(rep_tk["ok"], true, "{rep_tk}");
        assert_eq!(rep_tk["role"], "own", "{rep_tk}");

        // Drop host -> `reconnecting`.
        drop(alive1);
        bus.conn.flush().unwrap();
        let seq_down1 = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        screen1.close();
        drop(input_sub1);
        drop(rpc_sc1);
        serve_conn1.close();

        // Reconnect #1 on generation 2: `try_reopen` sees `!same_gen` (2 != 1),
        // drops `saved_lease`, sets `pending_demote_reason = Some("upgrade")`,
        // and pauses at `REOPEN_PRE_PUBLISH_CTRL_HOOK`; we flap `alive2` so it
        // returns to `Reconnecting` without emitting `link live` or `EVENT role`.
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_PRE_PUBLISH_CTRL_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        }));

        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let screen2 = ChannelScreenHandler::new("inst-upg-flap", 2);
        let rpc_sc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&screen2) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_sc2 = CloseChannelScreen(Arc::clone(&screen2));
        let in_gen2_n = Arc::new(AtomicU64::new(0));
        let in_gen2_cb = Arc::clone(&in_gen2_n);
        let input_sub2 = serve_conn2
            .serve(&input_key, move |msg| {
                let req: agent_bus::InputRequest =
                    serde_json::from_slice(&msg.data).expect("decode InputRequest");
                let resp = match req.action.as_str() {
                    agent_bus::INPUT_OPEN => {
                        let n = in_gen2_cb.fetch_add(1, Ordering::SeqCst) + 1;
                        json!({"data": agent_bus::InputOpened {
                            session: format!("in-g2-{n}"),
                            handle: 1,
                            cols: 80,
                            rows: 24,
                            instance: "inst-upg-flap".into(),
                            generation: 2,
                            watched: true,
                            lease_recall: true,
                            conn: 20 + n,
                            owner_seq: 1,
                        }})
                    }
                    agent_bus::INPUT_RESIZE => json!({"error": "not_owner: not the owner"}),
                    agent_bus::INPUT_SEND => json!({"data": agent_bus::InputSent {
                        seq: req.seq,
                        written: vec![1; req.items.len()],
                        ..Default::default()
                    }}),
                    agent_bus::INPUT_CLOSE => json!({}),
                    other => json!({"error": format!("unexpected {other}")}),
                };
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        serve_conn2.flush().unwrap();
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up2 = bridge.wait_alive_seq("host-a", seq_down1 + 1, Duration::from_secs(5));

        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("reconnect #1 must pause after !same_gen and before publish");
        assert_eq!(
            screen2.next_stream.load(Ordering::SeqCst),
            1,
            "reconnect #1 must have completed screen_open before pausing at pre-publish ctrl check"
        );
        assert_eq!(
            in_gen2_n.load(Ordering::SeqCst),
            1,
            "reconnect #1 must have completed open_input (and !same_gen) before pausing"
        );

        // Flap `alive2` BEFORE releasing the hook.
        drop(alive2);
        bus.conn.flush().unwrap();
        let seq_down2 = bridge.wait_alive_seq("host-a", seq_up2 + 1, Duration::from_secs(5));
        let _ = release_tx.send(());

        // Reconnect #2 on generation 2: must emit `[EVENT link live (gen=2),
        // EVENT role {role: "attach", reason: "upgrade"}]`!
        screen2.push(
            2,
            frame::encode_repaint(
                1,
                frame::RepaintHead {
                    seq: 2,
                    cols: 80,
                    rows: 24,
                    flags: 0,
                },
                b"\x1b[H",
            ),
        );
        let alive3 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_down2 + 1, Duration::from_secs(5));

        let f_live = c.pop_frame("EVENT link live gen=2 after flap");
        assert_eq!(f_live.stream, h);
        assert_eq!(f_live.ty, ty::EVENT);
        let v_live: Value = serde_json::from_slice(&f_live.payload).unwrap();
        assert_eq!(v_live["ev"], "link", "{v_live}");
        assert_eq!(v_live["state"], "live", "{v_live}");
        assert_eq!(v_live["generation"], 2, "{v_live}");

        let f_role = c.pop_frame("EVENT role attach upgrade after flap");
        assert_eq!(f_role.stream, h);
        assert_eq!(f_role.ty, ty::EVENT);
        let v_role: Value = serde_json::from_slice(&f_role.payload).unwrap();
        assert_eq!(
            v_role,
            json!({"ev": "role", "role": "attach", "reason": "upgrade"}),
            "upgrade reason must survive a flap before link live: {v_role}"
        );
        assert_eq!(
            screen2.next_stream.load(Ordering::SeqCst),
            2,
            "reconnect #2 must be a second screen_open after the pre-publish flap"
        );
        assert_eq!(
            in_gen2_n.load(Ordering::SeqCst),
            2,
            "reconnect #2 must be a second open_input carrying pending_demote_reason across the flap"
        );
        c.expect_repaint(h);

        let r_rsz = c.send_req(json!({"op": "resize", "handle": h, "cols": 80, "rows": 24}));
        assert_eq!(c.expect_reply(r_rsz)["error"]["code"], "not_owner");
        let r_key = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyA", "key": "a", "text": "a"
        }));
        assert_eq!(c.expect_reply(r_key)["ok"], true);

        drop(c);
        screen2.close();
        server.stop();
        drop(alive3);
        drop(input_sub2);
        drop(rpc_sc2);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145 review L3(2): a structured `refused` error from `input_open` on
    /// reopen downgrades to `watch` on a single `screen_open` with zero retries,
    /// emits `[EVENT link live, EVENT role watch]`, and later upgrades back to
    /// `attach` once `input_open` succeeds.
    #[test]
    fn t145_l3_structured_input_refusal_downgrades_to_watch_without_retry() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHooks;
        impl Drop for ClearHooks {
            fn drop(&mut self) {
                *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHooks;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };

        let sock_dir = tmp_socket_dir("t145-l3-ref");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        // Accept `attach` offline.
        let r_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let rep_sub = c.expect_reply(r_sub);
        assert_eq!(rep_sub["role"], "attach", "{rep_sub}");
        let h = rep_sub["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "reconnecting");

        let hook_hits = Arc::new(AtomicU64::new(0));
        let hits_cb = Arc::clone(&hook_hits);
        *REOPEN_AFTER_NO_RESPONDERS_HOOK.lock().unwrap() = Some(Box::new(move || {
            hits_cb.fetch_add(1, Ordering::SeqCst);
        }));

        // Host comes up serving `OP_SCREEN` and `OP_INPUT`, with `OP_INPUT`
        // returning a structured `refused` error.
        let serve_conn1 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler1 = BusyTestScreenHandler::new();
        let rpc1 = agent_bus::serve_rpc(
            &serve_conn1,
            "host-a",
            Arc::clone(&handler1) as _,
            &[agent_bus::OP_SCREEN],
        )
        .unwrap();
        let _close_h1 = CloseBusyHandler(Arc::clone(&handler1));
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");
        let input_sub1 = serve_conn1
            .serve(&input_key, move |msg| {
                let resp = json!({"error": "refused: input disabled by host policy"});
                let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
            })
            .unwrap();
        serve_conn1.flush().unwrap();
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let f_live1 = c.pop_frame("structured refusal: EVENT link live");
        assert_eq!(f_live1.stream, h);
        assert_eq!(f_live1.ty, ty::EVENT);
        let v_live1: Value = serde_json::from_slice(&f_live1.payload).unwrap();
        assert_eq!(v_live1["ev"], "link", "{v_live1}");
        assert_eq!(v_live1["state"], "live", "{v_live1}");

        let f_role1 = c.pop_frame("structured refusal: EVENT role watch");
        assert_eq!(f_role1.stream, h);
        assert_eq!(f_role1.ty, ty::EVENT);
        let v_role1: Value = serde_json::from_slice(&f_role1.payload).unwrap();
        assert_eq!(v_role1, json!({"ev": "role", "role": "watch"}));
        c.expect_repaint(h);

        assert_eq!(
            handler1.next_stream.load(Ordering::SeqCst),
            1,
            "structured input refusal must downgrade on a single screen_open"
        );
        assert_eq!(hook_hits.load(Ordering::SeqCst), 0);

        let r_key1 = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyA", "key": "a", "text": "a"
        }));
        assert_eq!(c.expect_reply(r_key1)["error"]["code"], "read_only");
        let r_rel1 = c.send_req(json!({"op": "release", "handle": h}));
        assert_eq!(c.expect_reply(r_rel1)["error"]["code"], "not_owner");

        // Later host restart where `OP_INPUT` succeeds upgrades back to `attach`.
        drop(alive1);
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        handler1.close();
        drop(input_sub1);
        drop(rpc1);
        serve_conn1.close();

        let serve_conn2 = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
        let handler2 = BusyTestScreenHandler::new();
        let rpc2 = agent_bus::serve_rpc(
            &serve_conn2,
            "host-a",
            Arc::clone(&handler2) as _,
            &[agent_bus::OP_SCREEN, agent_bus::OP_INPUT],
        )
        .unwrap();
        let _close_h2 = CloseBusyHandler(Arc::clone(&handler2));
        serve_conn2.flush().unwrap();
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let f_live2 = c.pop_frame("structured refusal upgrade: EVENT link live");
        assert_eq!(f_live2.stream, h);
        let v_live2: Value = serde_json::from_slice(&f_live2.payload).unwrap();
        assert_eq!(v_live2["state"], "live", "{v_live2}");

        let f_role2 = c.pop_frame("structured refusal upgrade: EVENT role attach");
        assert_eq!(f_role2.stream, h);
        let v_role2: Value = serde_json::from_slice(&f_role2.payload).unwrap();
        assert_eq!(v_role2, json!({"ev": "role", "role": "attach"}));
        c.expect_repaint(h);

        let r_key2 = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyB", "key": "b", "text": "b"
        }));
        assert_eq!(c.expect_reply(r_key2)["ok"], true);

        drop(c);
        handler2.close();
        server.stop();
        drop(alive2);
        drop(rpc2);
        serve_conn2.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }

    /// t145 review L3(3): a non-live `release` racing a reopen that downgrades
    /// `own` to `watch`, in BOTH orderings:
    /// (A) non-live `release` wins `role_write` before publish -> replies `ok
    ///     role: attach`, then publish sees `Attach != Watch` and emits `[EVENT
    ///     link live, EVENT role watch]`;
    /// (B) publish wins `role_write` and installs `live (input: None)` first ->
    ///     `release` waits behind `role_write`, so wire order is strictly `[EVENT
    ///     link live, EVENT role watch]` followed by `REPLY not_owner`.
    #[test]
    fn t145_l3_non_live_release_racing_reopen_own_to_watch_downgrade() {
        let _hook_guard = REOPEN_HOOK_TEST_LOCK
            .write()
            .unwrap_or_else(|e| e.into_inner());
        struct ClearHooks;
        impl Drop for ClearHooks {
            fn drop(&mut self) {
                *REOPEN_PRE_PUBLISH_CTRL_HOOK.lock().unwrap() = None;
                *REOPEN_BEFORE_LIVE_WRITE_HOOK.lock().unwrap() = None;
                *WATCH_REPLY_WAIT_HOOK.lock().unwrap() = None;
            }
        }
        let _clear = ClearHooks;

        let Some(bus) = crate::cli::testenv::TestBus::start_as("host-a") else {
            eprintln!("skipping: no agent-busd binary");
            return;
        };
        let input_key = agent_bus::subject_rpc_from("host-a", agent_bus::OP_INPUT, "host-a");

        // Helper to serve `OP_SCREEN` + `OP_INPUT` (either allowing `open`+`take`
        // or returning structured `refused`).
        let start_host = |refuse_input: bool| {
            let conn = agent_bus::connect_local(bus.dir.path(), &bus.host).unwrap();
            let handler = BusyTestScreenHandler::new();
            let rpc = agent_bus::serve_rpc(
                &conn,
                "host-a",
                Arc::clone(&handler) as _,
                &[agent_bus::OP_SCREEN],
            )
            .unwrap();
            let input_opens = Arc::new(AtomicU64::new(0));
            let input_opens_cb = Arc::clone(&input_opens);
            let in_sub = conn
                .serve(&input_key, move |msg| {
                    let req: agent_bus::InputRequest =
                        serde_json::from_slice(&msg.data).expect("decode InputRequest");
                    if req.action == agent_bus::INPUT_OPEN {
                        input_opens_cb.fetch_add(1, Ordering::SeqCst);
                    }
                    let resp = if refuse_input && req.action == agent_bus::INPUT_OPEN {
                        json!({"error": "refused: input disabled"})
                    } else {
                        match req.action.as_str() {
                            agent_bus::INPUT_OPEN => json!({"data": agent_bus::InputOpened {
                                session: "in-1".into(),
                                handle: 1,
                                cols: 80,
                                rows: 24,
                                instance: "inst-busy".into(),
                                generation: 1,
                                watched: true,
                                lease_recall: true,
                                conn: 7,
                                owner_seq: 1,
                            }}),
                            agent_bus::INPUT_TAKE => json!({"data": agent_bus::InputSize {
                                cols: 95,
                                rows: 25,
                                transient: Some(true),
                                generation: 1,
                                lease: "tok-race-watch".into(),
                                owned: None,
                                conn: 7,
                                owner_seq: 2,
                            }}),
                            agent_bus::INPUT_CLOSE => json!({}),
                            other => json!({"error": format!("unexpected {other}")}),
                        }
                    };
                    let _ = msg.respond(serde_json::to_vec(&resp).unwrap());
                })
                .unwrap();
            conn.flush().unwrap();
            (conn, handler, rpc, in_sub, input_opens)
        };

        let (conn1, h1_srv, rpc1, in1, _in1_opens) = start_host(false);
        let _close_1 = CloseBusyHandler(Arc::clone(&h1_srv));
        let alive1 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        let sock_dir = tmp_socket_dir("t145-l3-race");
        let sock = mux_socket_path(&sock_dir);
        let bus_dir = bus.dir.path().to_path_buf();
        let host = bus.host.clone();
        let mut server = MuxServer::start(
            &sock,
            MuxConfig {
                own_host: host.clone(),
                bus_dir: bus_dir.clone(),
                connect: Arc::new(move || agent_bus::connect_local(&bus_dir, &host)),
                from: "wall@host-a".into(),
                read_only: false,
                write_timeout: Duration::from_secs(5),
            },
        )
        .unwrap();
        let bridge = Arc::clone(server.bridge.as_ref().expect("test bridge"));
        let seq_up1 = bridge.wait_alive_seq("host-a", 1, Duration::from_secs(5));

        let mut c = MiniMuxClient::connect(&sock);
        c.hello();

        // Subscribe `attach` and take `own`.
        let r_sub = c.send_req(json!({
            "op": "subscribe", "id": "host-a/rs-wall/t1",
            "mode": "raw", "role": "attach", "flow": "lossy", "history_rows": 0
        }));
        let h = c.expect_reply(r_sub)["handle"].as_u64().unwrap() as u32;
        let _ = c.expect_link(h, "live");
        c.expect_repaint(h);

        let r_tk1 = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(r_tk1)["role"], "own");

        // --- Ordering A: non-live `release` wins `role_write` BEFORE publish ---
        drop(alive1);
        bus.conn.flush().unwrap();
        let seq_down1 = bridge.wait_alive_seq("host-a", seq_up1 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        h1_srv.close();
        drop(in1);
        drop(rpc1);
        conn1.close();

        let (entered_a_tx, entered_a_rx) = std::sync::mpsc::channel::<()>();
        let (release_a_tx, release_a_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_PRE_PUBLISH_CTRL_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = entered_a_tx.send(());
            let _ = release_a_rx.recv();
        }));

        let (conn2, h2_srv, rpc2, in2, in2_opens) = start_host(true);
        let _close_2 = CloseBusyHandler(Arc::clone(&h2_srv));
        let alive2 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up2 = bridge.wait_alive_seq("host-a", seq_down1 + 1, Duration::from_secs(5));

        entered_a_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("Ordering A: try_reopen must pause after input refusal before publish");
        assert_eq!(
            h2_srv.next_stream.load(Ordering::SeqCst),
            1,
            "Ordering A: try_reopen must have completed screen_open before pausing"
        );
        assert_eq!(
            in2_opens.load(Ordering::SeqCst),
            1,
            "Ordering A: try_reopen must have received structured input refusal before pausing"
        );

        // Non-live `release` wins before publish -> replies `ok role: attach`.
        let r_rel_a = c.send_req(json!({"op": "release", "handle": h}));
        let rep_rel_a = c.expect_reply(r_rel_a);
        assert_eq!(rep_rel_a["ok"], true, "{rep_rel_a}");
        assert_eq!(rep_rel_a["role"], "attach", "{rep_rel_a}");

        // Release `try_reopen` -> sees `Attach != Watch` and emits `[link live, role watch]`.
        let _ = release_a_tx.send(());
        let f_live_a = c.pop_frame("Ordering A: EVENT link live");
        assert_eq!(f_live_a.stream, h);
        let v_live_a: Value = serde_json::from_slice(&f_live_a.payload).unwrap();
        assert_eq!(v_live_a["state"], "live", "{v_live_a}");

        let f_role_a = c.pop_frame("Ordering A: EVENT role watch");
        assert_eq!(f_role_a.stream, h);
        let v_role_a: Value = serde_json::from_slice(&f_role_a.payload).unwrap();
        assert_eq!(v_role_a, json!({"ev": "role", "role": "watch"}));
        c.expect_repaint(h);

        let r_key_a = c.send_req(json!({
            "op": "key", "handle": h, "code": "KeyA", "key": "a", "text": "a"
        }));
        assert_eq!(c.expect_reply(r_key_a)["error"]["code"], "read_only");

        // --- Ordering B: publish wins `role_write` and installs `live (input: None)` FIRST ---
        // Restore `input`, upgrade to `attach`, take `own`, then drop host.
        drop(alive2);
        bus.conn.flush().unwrap();
        let seq_down2 = bridge.wait_alive_seq("host-a", seq_up2 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        h2_srv.close();
        drop(in2);
        drop(rpc2);
        conn2.close();

        let (conn3, h3_srv, rpc3, in3, _in3_opens) = start_host(false);
        let _close_3 = CloseBusyHandler(Arc::clone(&h3_srv));
        let alive3 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();
        let seq_up3 = bridge.wait_alive_seq("host-a", seq_down2 + 1, Duration::from_secs(5));

        let _ = c.expect_link(h, "live");
        let _ = c.expect_role(h, "attach");
        c.expect_repaint(h);

        let r_tk2 = c.send_req(json!({
            "op": "take", "handle": h, "cols": 95, "rows": 25,
            "if_vacant": true, "transient": true
        }));
        assert_eq!(c.expect_reply(r_tk2)["role"], "own");

        drop(alive3);
        bus.conn.flush().unwrap();
        let _ = bridge.wait_alive_seq("host-a", seq_up3 + 1, Duration::from_secs(5));
        let _ = c.expect_link(h, "reconnecting");
        h3_srv.close();
        drop(in3);
        drop(rpc3);
        conn3.close();

        let (pub_b_tx, pub_b_rx) = std::sync::mpsc::channel::<()>();
        let (rel_b_tx, rel_b_rx) = std::sync::mpsc::channel::<()>();
        *REOPEN_BEFORE_LIVE_WRITE_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = pub_b_tx.send(());
            let _ = rel_b_rx.recv();
        }));

        let (conn4, h4_srv, rpc4, in4, _in4_opens) = start_host(true);
        let _close_4 = CloseBusyHandler(Arc::clone(&h4_srv));
        let alive4 = bus.conn.declare_alive(&subject_alive("host-a")).unwrap();
        bus.conn.flush().unwrap();

        pub_b_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("Ordering B: try_reopen must pause under role_write after installing live");

        let (wait_b_tx, wait_b_rx) = std::sync::mpsc::channel::<()>();
        *WATCH_REPLY_WAIT_HOOK.lock().unwrap() = Some(Box::new(move || {
            let _ = wait_b_tx.send(());
        }));
        let r_rel_b = c.send_req(json!({"op": "release", "handle": h}));
        wait_b_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("Ordering B: release must see live.input == None and wait on role_write");
        let _ = rel_b_tx.send(());

        // Wire order MUST be strictly `[EVENT link live, EVENT role watch]`
        // BEFORE `REPLY {req: r_rel_b, error: {code: "not_owner"}}`.
        let f_live_b = c.pop_frame("Ordering B: EVENT link live");
        assert_eq!(f_live_b.stream, h);
        let v_live_b: Value = serde_json::from_slice(&f_live_b.payload).unwrap();
        assert_eq!(v_live_b["state"], "live", "{v_live_b}");

        let f_role_b = c.pop_frame("Ordering B: EVENT role watch");
        assert_eq!(f_role_b.stream, h);
        let v_role_b: Value = serde_json::from_slice(&f_role_b.payload).unwrap();
        assert_eq!(v_role_b, json!({"ev": "role", "role": "watch"}));

        let rep_rel_b = c.expect_reply(r_rel_b);
        assert_eq!(
            rep_rel_b["error"]["code"], "not_owner",
            "Ordering B: release after watch downgrade publish must reply not_owner: {rep_rel_b}"
        );
        c.expect_repaint(h);

        drop(c);
        h4_srv.close();
        server.stop();
        drop(alive4);
        drop(in4);
        drop(rpc4);
        conn4.close();
        let _ = std::fs::remove_dir_all(&sock_dir);
    }
}
