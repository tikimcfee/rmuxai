//! `agent screen --mux --socket PATH [--parent-pid PID]`: multiplexed terminal
//! bridge over one g3d-termd-compatible Unix socket (AGREED v1 protocol).
//!
//! One child process per wall serves many `<host>/<ns>/<terminal>` (and
//! `<name>@<host>` shorthand) subscriptions over a single `0600` Unix socket,
//! sharing one bus connection and one viewer liveliness token. Liveness is
//! driven purely by events (`Alive`, Zenoh session drops, stream failures,
//! stream-0 `probe`, OS `pidfd`/`kqueue` parent exit, stdin EOF, and signals)
//! with no retry pacing, pauses, or terminal timers.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read as _};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use agent_bus::{
    AgentRef, CancelFn, Conn, Context, InputItem, InputKey, InputMouse, InputSent, MAX_INPUT_BATCH,
    MAX_INPUT_ITEMS, PROBE_REASON_MANUAL, PROBE_REASON_NETWORK, PROBE_REASON_WAKE, ProbeRequest,
    RpcClient, ViewerToken, host_of_key, subject_alive,
};
use g3d_wire::frame::{self, FrameDecoder, ty};
use serde_json::{Value, json};

use super::root::{BusConnector, Ctx};
use super::screen::{
    Args, LinkExit, LinkTarget, MAX_VIEW_FRAME, MAX_VIEWS, ViewReader, WRITE_TIMEOUT, Writer,
    bind_socket, check_event, check_geometry, clip, encode_link_ended, encode_link_live,
    encode_link_lost, encode_link_reconnecting, now_unix_ms, parse_exit_event, reply_err,
    sanitize_one_line, write_error, write_frame, write_json,
};
use super::screen_input::{MAX_QUEUE_BYTES, MAX_QUEUE_ITEMS};
use super::watch::{Interrupts, nonblocking_pipe};

/// Most active subscriptions on one client connection (well above 48 per host
/// across multiple serving hosts while bounding per-connection threads).
const MAX_HANDLES_PER_CONN: usize = 128;

/// Most pending async `list`/`view` requests queued on one connection.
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

/// Parsed subscription target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MuxTarget {
    pub link: LinkTarget,
    /// Set for `<name>@<host>` or `<host>/agents/agent-<name>`, used to query
    /// the host's recorded end timestamp when found gone on reopen.
    pub agent_name: Option<String>,
}

/// Parses `<host>/<ns>/<terminal>` or `<name>@<host>` (shorthand for
/// `<host>/agents/agent-<name>`), canonicalizing the host name.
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

/// CLI entry point for `agent screen --mux --socket PATH [--parent-pid PID]`.
pub(crate) fn run_mux(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.socket.is_empty() {
        anyhow::bail!(
            "agent screen --mux needs --socket <path>: the socket to serve the bridge on"
        );
    }
    if args.parent_pid == Some(0) {
        anyhow::bail!("--parent-pid must be a positive PID");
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
    };
    let lifecycle = MuxLifecycle {
        stdin_fd: Some(libc::STDIN_FILENO),
        parent_pid: args.parent_pid,
        extra_wake_fd: None,
        stop_flag: None,
    };

    ctx.notice(format!(
        "Serving multiplexed remote screens on {} ({}; Ctrl-C stops)",
        path.display(),
        if args.read_only {
            "read-only"
        } else {
            "views may type"
        }
    ));
    serve_mux_with(listener, cfg, lifecycle, Some(&interrupts), &|m| {
        ctx.notice(m)
    })
}

/// Configuration for a mux bridge instance (used by CLI and tests).
pub(crate) struct MuxConfig {
    pub own_host: String,
    pub bus_dir: PathBuf,
    pub connect: BusConnector,
    pub from: String,
    pub read_only: bool,
}

/// Event-driven exit triggers for a mux bridge.
#[derive(Default)]
pub(crate) struct MuxLifecycle {
    /// If `Some`, closing/EOF on this fd stops the bridge (`STDIN_FILENO` in CLI).
    pub stdin_fd: Option<RawFd>,
    /// If `Some`, exiting of this PID stops the bridge via Linux pidfd / macOS kqueue.
    pub parent_pid: Option<u32>,
    /// Optional extra readable wake fd (for tests stopping an in-process bridge).
    pub extra_wake_fd: Option<RawFd>,
    /// Optional external stop flag checked alongside `extra_wake_fd`.
    pub stop_flag: Option<Arc<AtomicBool>>,
}

/// Runs the mux bridge on `listener` until an exit event fires (stdin EOF,
/// parent exit, signal, or `stop_flag`). Closes every connection and joins
/// every thread before returning.
pub(crate) fn serve_mux_with(
    listener: UnixListener,
    cfg: MuxConfig,
    lifecycle: MuxLifecycle,
    interrupts: Option<&Interrupts>,
    notice: &dyn Fn(String),
) -> anyhow::Result<()> {
    // Open parent watch BEFORE accepting clients so an already-dead parent
    // causes an immediate clean exit (and socket removal via SocketFile drop).
    let parent_fd = match lifecycle.parent_pid {
        Some(pid) => match open_parent_watch(pid)? {
            Some(fd) => Some(fd),
            None => return Ok(()),
        },
        None => None,
    };

    listener.set_nonblocking(true)?;
    let bridge = MuxBridge::start(cfg)?;
    let conns: Arc<Mutex<HashMap<u64, ConnEntry>>> = Arc::default();
    let mut next_conn_id = 0u64;

    loop {
        if should_stop(interrupts, lifecycle.stop_flag.as_deref()) {
            break;
        }
        let mut fds = Vec::with_capacity(5);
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
        let idx_extra = lifecycle.extra_wake_fd.map(|fd| {
            let i = fds.len();
            fds.push(libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            });
            i
        });
        let idx_stdin = lifecycle.stdin_fd.map(|fd| {
            let i = fds.len();
            fds.push(libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            });
            i
        });
        let idx_parent = parent_fd.as_ref().map(|fd| {
            let i = fds.len();
            fds.push(libc::pollfd {
                fd: fd.as_raw_fd(),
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
            if should_stop(interrupts, lifecycle.stop_flag.as_deref()) {
                break;
            }
        }
        if let Some(i) = idx_extra
            && fds[i].revents != 0
        {
            drain_fd(fds[i].fd);
            if should_stop(interrupts, lifecycle.stop_flag.as_deref()) {
                break;
            }
        }
        if let Some(i) = idx_parent
            && fds[i].revents != 0
        {
            break;
        }
        if let Some(i) = idx_stdin
            && fds[i].revents != 0
            && stdin_is_eof(fds[i].fd, fds[i].revents)
        {
            break;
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
    // thread, and tear down the bridge (no thread left behind).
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

/// Checks whether a `poll` readiness event on `stdin_fd` means EOF. Drains any
/// unexpected input bytes without altering `O_NONBLOCK` on fd 0.
fn stdin_is_eof(fd: RawFd, revents: libc::c_short) -> bool {
    if (revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
        return true;
    }
    if (revents & libc::POLLIN) != 0 {
        let mut buf = [0u8; 256];
        // SAFETY: `poll` reported POLLIN, so read returns available bytes or 0 on EOF.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n == 0 {
            return true;
        }
        if n < 0 {
            let err = io::Error::last_os_error();
            return !matches!(
                err.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            );
        }
        return false;
    }
    (revents & libc::POLLHUP) != 0
}

#[cfg(target_os = "linux")]
fn open_parent_watch(pid: u32) -> anyhow::Result<Option<OwnedFd>> {
    if pid == 0 {
        anyhow::bail!("--parent-pid must be a positive PID");
    }
    // SAFETY: Linux pidfd_open(2) takes (pid_t, unsigned int); sets O_CLOEXEC.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0 as libc::c_uint) };
    if fd < 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Ok(None);
        }
        return Err(anyhow::anyhow!("pidfd_open({pid}): {err}"));
    }
    // SAFETY: pidfd_open returned a fresh open file descriptor.
    Ok(Some(unsafe { OwnedFd::from_raw_fd(fd as RawFd) }))
}

#[cfg(target_os = "macos")]
fn open_parent_watch(pid: u32) -> anyhow::Result<Option<OwnedFd>> {
    if pid == 0 {
        anyhow::bail!("--parent-pid must be a positive PID");
    }
    // SAFETY: kqueue(2) creates a new kernel event queue descriptor.
    let kq = unsafe { libc::kqueue() };
    if kq < 0 {
        return Err(anyhow::anyhow!("kqueue: {}", io::Error::last_os_error()));
    }
    // SAFETY: kq is a fresh open file descriptor.
    let kq_fd = unsafe { OwnedFd::from_raw_fd(kq) };
    let flags = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_GETFD) };
    if flags >= 0 {
        let _ = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
    }
    let kev = libc::kevent {
        ident: pid as usize,
        filter: libc::EVFILT_PROC,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_EXIT,
        data: 0,
        udata: std::ptr::null_mut(),
    };
    // SAFETY: valid kevent struct registered against open kq_fd.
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
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Ok(None);
        }
        return Err(anyhow::anyhow!("kevent(EVFILT_PROC, {pid}): {err}"));
    }
    Ok(Some(kq_fd))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn open_parent_watch(_pid: u32) -> anyhow::Result<Option<OwnedFd>> {
    anyhow::bail!("--parent-pid is supported on Linux (pidfd) and macOS (kqueue) only")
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
    let (Ok(handle_sock), Ok(wsock)) = (sock.try_clone(), sock.try_clone()) else {
        return;
    };
    let _ = wsock.set_write_timeout(Some(WRITE_TIMEOUT));
    let w: Writer = Arc::new(Mutex::new(wsock));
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
            let _ = w
                .lock()
                .unwrap()
                .set_write_timeout(Some(Duration::from_secs(1)));
            write_error(
                &w,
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
            serve_mux_conn(sock, w_cl, bridge_cl);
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
            write_error(
                &w,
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
    conn: Conn,
    client: RpcClient,
    viewer: ViewerToken,
    /// Cancels `follow_alive` when tearing down or replacing this session.
    sub_cancel: CancelFn,
}

impl BusSession {
    fn snapshot(&self) -> BusHandle {
        BusHandle {
            conn: self.conn.clone(),
            client: self.client.clone(),
            viewer_id: self.viewer.id().to_string(),
        }
    }
}

#[derive(Clone)]
struct BusHandle {
    conn: Conn,
    client: RpcClient,
    viewer_id: String,
}

struct BridgeState {
    bus: Option<BusSession>,
    /// Hosts whose `rmux/<host>/alive` token is currently held on the bus.
    alive_hosts: HashSet<String>,
    /// Hosts observed alive at any point during this bridge's life (covers
    /// transitive peers reachable via a hub).
    seen_hosts: HashSet<String>,
    /// Active handles grouped by canonical host name.
    by_host: HashMap<String, Vec<Arc<HandleShared>>>,
    /// When a `probe` with `wake`/`network` is running, `Alive up:false`
    /// events caused by it use this `reconnecting` reason.
    active_probe_down_reason: Option<&'static str>,
}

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

struct MuxBridge {
    own_host: String,
    bus_dir: PathBuf,
    connect: BusConnector,
    from: String,
    read_only: bool,
    instance: String,
    next_handle: AtomicU32,
    shutting_down: AtomicBool,
    shutdown_ctx: Context,
    shutdown_cancel: CancelFn,
    state: Mutex<BridgeState>,
    bus_wake_wr: OwnedFd,
    probe_slot: Arc<(Mutex<ProbeSlot>, Condvar)>,
    close_tx: Mutex<Option<std::sync::mpsc::SyncSender<CloseJob>>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl MuxBridge {
    fn start(cfg: MuxConfig) -> anyhow::Result<Arc<Self>> {
        let instance = random_instance_id()?;
        let (shutdown_ctx, shutdown_cancel) = Context::with_cancel(&Context::background());
        let (bus_wake_rd, bus_wake_wr) = nonblocking_pipe()?;
        let (close_tx, close_rx) = std::sync::mpsc::sync_channel::<CloseJob>(MAX_PENDING_CLOSES);

        // Try connecting to the local bus synchronously before accepting clients
        // so `alive_hosts` is already seeded on the very first `subscribe`.
        let initial = open_bus_session(&cfg.connect, &shutdown_ctx);
        let mut init_state = BridgeState {
            bus: None,
            alive_hosts: HashSet::new(),
            seen_hosts: HashSet::new(),
            by_host: HashMap::new(),
            active_probe_down_reason: None,
        };
        let initial_sub = match initial {
            Ok((sess, sub, alive_now)) => {
                for h in alive_now {
                    init_state.seen_hosts.insert(h.clone());
                    init_state.alive_hosts.insert(h);
                }
                init_state.bus = Some(sess);
                Some(sub)
            }
            Err(_) => None,
        };

        let bridge = Arc::new(Self {
            own_host: cfg.own_host,
            bus_dir: cfg.bus_dir,
            connect: cfg.connect,
            from: cfg.from,
            read_only: cfg.read_only,
            instance,
            next_handle: AtomicU32::new(1),
            shutting_down: AtomicBool::new(false),
            shutdown_ctx,
            shutdown_cancel,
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
            threads: Mutex::new(Vec::new()),
        });

        let mut threads = Vec::with_capacity(3);

        // 1. Background best-effort stream/input closer.
        {
            let ctx = bridge.shutdown_ctx.clone();
            threads.push(
                std::thread::Builder::new()
                    .name("screen-mux-closer".into())
                    .spawn(move || run_closer(close_rx, ctx))
                    .map_err(|e| anyhow::anyhow!("spawning mux closer: {e}"))?,
            );
        }

        // 2. Bus alive watcher (follows rmux/*/alive, handles bus_down & reconnect).
        {
            let b = Arc::clone(&bridge);
            threads.push(
                std::thread::Builder::new()
                    .name("screen-mux-alive".into())
                    .spawn(move || b.run_alive_loop(initial_sub, bus_wake_rd))
                    .map_err(|e| anyhow::anyhow!("spawning mux alive watcher: {e}"))?,
            );
        }

        // 3. Serialized probe worker (stream-0 `probe`).
        {
            let b = Arc::clone(&bridge);
            threads.push(
                std::thread::Builder::new()
                    .name("screen-mux-probe".into())
                    .spawn(move || b.run_probe_loop())
                    .map_err(|e| anyhow::anyhow!("spawning mux probe worker: {e}"))?,
            );
        }

        *bridge.threads.lock().unwrap() = threads;
        Ok(bridge)
    }

    fn alloc_handle(&self) -> Option<u32> {
        let h = self.next_handle.fetch_add(1, Ordering::Relaxed);
        // Handle 0 is stream 0 (control); refuse wrap-around.
        if h == 0 || h == u32::MAX {
            return None;
        }
        Some(h)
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

    fn enqueue_close(&self, client: RpcClient, host: String, target: CloseTarget) {
        if let Some(tx) = self.close_tx.lock().unwrap().as_ref() {
            let _ = tx.try_send(CloseJob {
                client,
                host,
                target,
            });
        }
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

    fn mark_local_bus_down(&self) {
        let (old_bus, all_handles) = {
            let mut st = self.state.lock().unwrap();
            let old_bus = st.bus.take();
            if old_bus.is_none() {
                return;
            }
            st.alive_hosts.clear();
            let handles: Vec<Arc<HandleShared>> = st.by_host.values().flatten().cloned().collect();
            (old_bus, handles)
        };
        if let Some(old) = old_bus {
            old.sub_cancel.cancel();
            drop(old.viewer);
            old.conn.close();
        }
        for h in all_handles {
            h.signal_down("bus_down");
        }
        self.wake_bus_watcher();
    }

    fn run_alive_loop(
        self: &Arc<Self>,
        mut current_sub: Option<(agent_bus::Subscription, Context)>,
        wake_rd: OwnedFd,
    ) {
        loop {
            if self.shutting_down.load(Ordering::SeqCst) {
                return;
            }
            if let Some((mut sub, sub_ctx)) = current_sub.take() {
                loop {
                    match sub.next_msg_ctx(&sub_ctx) {
                        Ok(msg) => {
                            let host = host_of_key(&msg.subject, "alive");
                            if host.is_empty() {
                                continue;
                            }
                            if msg.is_delete() {
                                self.on_host_down(host);
                            } else {
                                self.on_host_up(host);
                            }
                        }
                        Err(_) => {
                            let _ = sub.unsubscribe();
                            if self.shutting_down.load(Ordering::SeqCst) {
                                return;
                            }
                            // Local bus connection dropped or was replaced.
                            self.mark_local_bus_down();
                            break;
                        }
                    }
                }
            }

            if self.shutting_down.load(Ordering::SeqCst) {
                return;
            }

            let mut check_existing = true;
            loop {
                if self.shutting_down.load(Ordering::SeqCst) {
                    return;
                }

                // Disconnected from local bus: wait on filesystem events in bus_dir
                // (inotify on Linux, kqueue EVFILT_VNODE on macOS) or wake pipe.
                wait_bus_dir_or_wake(
                    &self.bus_dir,
                    wake_rd.as_raw_fd(),
                    &self.shutting_down,
                    check_existing,
                );
                check_existing = false;
                if self.shutting_down.load(Ordering::SeqCst) {
                    return;
                }
                if let Ok((sess, sub, alive_now)) =
                    open_bus_session(&self.connect, &self.shutdown_ctx)
                {
                    let handles_to_wake: Vec<Arc<HandleShared>> = {
                        let mut st = self.state.lock().unwrap();
                        st.bus = Some(sess);
                        st.alive_hosts.clear();
                        for h in &alive_now {
                            st.seen_hosts.insert(h.clone());
                            st.alive_hosts.insert(h.clone());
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
                    current_sub = Some(sub);
                    break;
                }
            }
        }
    }

    fn is_local_bus_down(&self) -> bool {
        UnixStream::connect(agent_bus::zconfig::local_socket(&self.bus_dir)).is_err()
    }

    fn on_host_down(&self, host: &str) {
        // Distinguish local bus daemon gone vs one remote host's `agent bus run` down.
        if self.is_local_bus_down() {
            self.mark_local_bus_down();
            return;
        }
        let (reason, handles) = {
            let mut st = self.state.lock().unwrap();
            st.alive_hosts.remove(host);
            let reason = st.active_probe_down_reason.unwrap_or("host_offline");
            let handles = st.by_host.get(host).cloned().unwrap_or_default();
            (reason, handles)
        };
        for h in handles {
            h.signal_down(reason);
        }
    }

    fn on_host_up(&self, host: &str) {
        let handles = {
            let mut st = self.state.lock().unwrap();
            st.alive_hosts.insert(host.to_string());
            st.seen_hosts.insert(host.to_string());
            st.by_host.get(host).cloned().unwrap_or_default()
        };
        for h in handles {
            h.signal_up();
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

        // 1. Ask local agent-busd to probe its peer TLS links (t111 Conn::probe).
        let req = ProbeRequest {
            reason: kind.bus_reason().to_string(),
            gone_addrs: Vec::new(),
        };
        if let Err(e) = bus.conn.probe(&req, LOCAL_OP_BOUND) {
            let msg = format!("{e:#}");
            if agent_bus::is_no_bus(&e) || msg.contains("closed") || msg.contains("Session closed")
            {
                self.state.lock().unwrap().active_probe_down_reason = None;
                self.mark_local_bus_down();
                return;
            }
            // Older agent-busd that doesn't answer local/probe: carry on with
            // the liveliness check across our watched hosts.
        }

        // 2. Check current liveliness of every host we have handles on.
        let alive_res = bus.conn.alive_now(&subject_alive("*"), LOCAL_OP_BOUND);
        let alive_now: HashSet<String> = match alive_res {
            Ok(keys) => keys
                .iter()
                .filter_map(|k| {
                    let h = host_of_key(k, "alive");
                    (!h.is_empty()).then(|| h.to_string())
                })
                .collect(),
            Err(_) => {
                self.state.lock().unwrap().active_probe_down_reason = None;
                self.mark_local_bus_down();
                return;
            }
        };

        let (to_down, to_up, live_hosts_to_check) = {
            let mut st = self.state.lock().unwrap();
            st.alive_hosts = alive_now.clone();
            for h in &alive_now {
                st.seen_hosts.insert(h.clone());
            }
            let mut to_down = Vec::new();
            let mut to_up = Vec::new();
            let mut live_hosts = Vec::new();
            for (host, list) in &st.by_host {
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
            let dead_hosts: Mutex<Vec<String>> = Mutex::new(Vec::new());
            std::thread::scope(|scope| {
                for host in &live_hosts_to_check {
                    let client = bus.client.clone();
                    let ctx = self.shutdown_ctx.clone();
                    let dead = &dead_hosts;
                    scope.spawn(move || {
                        if let Err(e) = client.screen_close(&ctx, host, "probe")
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
                    for host in &dead {
                        st.alive_hosts.remove(host);
                        if let Some(list) = st.by_host.get(host) {
                            handles.extend(list.iter().cloned());
                        }
                    }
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
        // Drop close channel so closer exits once drained/canceled.
        self.close_tx.lock().unwrap().take();

        // Drop bus session (undeclaring the viewer liveliness token so serving
        // hosts immediately reap every stream and input session).
        let old_bus = self.state.lock().unwrap().bus.take();
        if let Some(old) = old_bus {
            old.sub_cancel.cancel();
            drop(old.viewer);
            old.conn.close();
        }

        let threads: Vec<JoinHandle<()>> = std::mem::take(&mut *self.threads.lock().unwrap());
        for t in threads {
            let _ = t.join();
        }
    }
}

/// Opens a bus connection, declares a fresh viewer liveliness token, subscribes
/// to `rmux/*/alive`, flushes, and snapshots currently alive hosts.
fn open_bus_session(
    connect: &BusConnector,
    shutdown_ctx: &Context,
) -> anyhow::Result<(BusSession, (agent_bus::Subscription, Context), Vec<String>)> {
    let conn = connect()?;
    let viewer = match conn.declare_viewer() {
        Ok(v) => v,
        Err(e) => {
            conn.close();
            return Err(e);
        }
    };
    let sub = match conn.follow_alive(&subject_alive("*")) {
        Ok(s) => s,
        Err(e) => {
            drop(viewer);
            conn.close();
            return Err(e);
        }
    };
    if let Err(e) = conn.flush_timeout(LOCAL_OP_BOUND) {
        drop(sub);
        drop(viewer);
        conn.close();
        return Err(e);
    }
    let alive_keys = conn
        .alive_now(&subject_alive("*"), LOCAL_OP_BOUND)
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
        conn,
        client,
        viewer,
        sub_cancel,
    };
    Ok((sess, (sub, sub_ctx), alive_hosts))
}

fn run_closer(rx: std::sync::mpsc::Receiver<CloseJob>, shutdown_ctx: Context) {
    while let Ok(job) = rx.recv() {
        if shutdown_ctx.is_done() {
            break;
        }
        let (ctx, cancel) = Context::with_timeout(&shutdown_ctx, CLOSE_RPC_BOUND);
        match job.target {
            CloseTarget::Screen(stream) => {
                let _ = job.client.screen_close(&ctx, &job.host, &stream);
            }
            CloseTarget::Input(session) => {
                let _ = job.client.input_close(&ctx, &job.host, &session);
            }
        }
        cancel.cancel();
    }
}

/// Blocks without polling until either a filesystem event occurs in `bus_dir`
/// (e.g. `bus.sock` created) or `wake_fd` becomes readable.
#[cfg(target_os = "linux")]
fn wait_bus_dir_or_wake(bus_dir: &Path, wake_fd: RawFd, stop: &AtomicBool, check_existing: bool) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    if stop.load(Ordering::SeqCst) {
        return;
    }
    let watch_dir = if bus_dir.is_dir() {
        bus_dir
    } else {
        bus_dir.parent().unwrap_or_else(|| Path::new("/"))
    };
    // SAFETY: Linux inotify_init1 with valid flags.
    let ifd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    if ifd < 0 {
        poll_single_wake(wake_fd);
        return;
    }
    // SAFETY: fresh fd from inotify_init1.
    let inotify_fd = unsafe { OwnedFd::from_raw_fd(ifd) };
    let Ok(cpath) = CString::new(watch_dir.as_os_str().as_bytes()) else {
        poll_single_wake(wake_fd);
        return;
    };
    // SAFETY: valid open inotify fd and NUL-terminated path.
    let wd = unsafe {
        libc::inotify_add_watch(
            inotify_fd.as_raw_fd(),
            cpath.as_ptr(),
            libc::IN_CREATE | libc::IN_MOVED_TO | libc::IN_ATTRIB | libc::IN_MODIFY,
        )
    };
    if wd < 0 {
        poll_single_wake(wake_fd);
        return;
    }
    // Only skip poll on the initial check when a live listener is already up.
    if check_existing
        && bus_dir.join(agent_bus::BUS_URL_FILE).exists()
        && UnixStream::connect(agent_bus::zconfig::local_socket(bus_dir)).is_ok()
    {
        return;
    }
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
    if fds[0].revents != 0 {
        drain_fd(inotify_fd.as_raw_fd());
    }
    if fds[1].revents != 0 {
        drain_fd(wake_fd);
    }
}

#[cfg(target_os = "macos")]
fn wait_bus_dir_or_wake(bus_dir: &Path, wake_fd: RawFd, stop: &AtomicBool, check_existing: bool) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    if stop.load(Ordering::SeqCst) {
        return;
    }
    let watch_dir = if bus_dir.is_dir() {
        bus_dir
    } else {
        bus_dir.parent().unwrap_or_else(|| Path::new("/"))
    };
    let Ok(cpath) = CString::new(watch_dir.as_os_str().as_bytes()) else {
        poll_single_wake(wake_fd);
        return;
    };
    // SAFETY: open directory with O_EVTONLY|O_CLOEXEC on macOS.
    let dfd = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_RDONLY | libc::O_EVTONLY | libc::O_CLOEXEC,
        )
    };
    if dfd < 0 {
        poll_single_wake(wake_fd);
        return;
    }
    let dir_fd = unsafe { OwnedFd::from_raw_fd(dfd) };
    let kq = unsafe { libc::kqueue() };
    if kq < 0 {
        poll_single_wake(wake_fd);
        return;
    }
    let kq_fd = unsafe { OwnedFd::from_raw_fd(kq) };
    let flags = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_GETFD) };
    if flags >= 0 {
        let _ = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
    }
    let kev = libc::kevent {
        ident: dir_fd.as_raw_fd() as usize,
        filter: libc::EVFILT_VNODE,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_WRITE | libc::NOTE_EXTEND | libc::NOTE_RENAME | libc::NOTE_ATTRIB,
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
        poll_single_wake(wake_fd);
        return;
    }
    if check_existing
        && bus_dir.join(agent_bus::BUS_URL_FILE).exists()
        && UnixStream::connect(agent_bus::zconfig::local_socket(bus_dir)).is_ok()
    {
        return;
    }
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
    if fds[1].revents != 0 {
        drain_fd(wake_fd);
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn wait_bus_dir_or_wake(
    _bus_dir: &Path,
    wake_fd: RawFd,
    _stop: &AtomicBool,
    _check_existing: bool,
) {
    poll_single_wake(wake_fd);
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

struct AsyncQueue {
    items: VecDeque<AsyncReq>,
    closed: bool,
}

struct ConnAsyncWorker {
    queue: Arc<(Mutex<AsyncQueue>, Condvar)>,
    cancel: CancelFn,
    thread: Option<JoinHandle<()>>,
}

impl ConnAsyncWorker {
    fn start(bridge: Arc<MuxBridge>, w: Writer) -> anyhow::Result<Self> {
        let queue = Arc::new((
            Mutex::new(AsyncQueue {
                items: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));
        let (ctx, cancel) = Context::with_cancel(&bridge.shutdown_ctx);
        let q_cl = Arc::clone(&queue);
        let thread = std::thread::Builder::new()
            .name("screen-mux-req".into())
            .spawn(move || run_async_reqs(q_cl, bridge, w, ctx))
            .map_err(|e| anyhow::anyhow!("spawning mux request worker: {e}"))?;
        Ok(Self {
            queue,
            cancel,
            thread: Some(thread),
        })
    }

    fn push(&self, w: &Writer, req_id: u64, item: AsyncReq) {
        let (lock, cv) = &*self.queue;
        let mut q = lock.lock().unwrap();
        if q.closed || q.items.len() >= MAX_ASYNC_REQS {
            drop(q);
            let _ = reply_err(
                w,
                req_id,
                "unavailable",
                "too many pending requests on this connection",
            );
            return;
        }
        q.items.push_back(item);
        cv.notify_one();
    }
}

impl Drop for ConnAsyncWorker {
    fn drop(&mut self) {
        self.cancel.cancel();
        {
            let (lock, cv) = &*self.queue;
            lock.lock().unwrap().closed = true;
            cv.notify_all();
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn run_async_reqs(
    queue: Arc<(Mutex<AsyncQueue>, Condvar)>,
    bridge: Arc<MuxBridge>,
    w: Writer,
    conn_ctx: Context,
) {
    let (lock, cv) = &*queue;
    loop {
        let item = {
            let mut q = lock.lock().unwrap();
            while q.items.is_empty() && !q.closed {
                q = cv.wait(q).unwrap();
            }
            if q.closed {
                return;
            }
            q.items.pop_front().unwrap()
        };
        match item {
            AsyncReq::List { req, host, ns } => {
                handle_list_req(&bridge, &w, &conn_ctx, req, &host, &ns);
            }
            AsyncReq::View {
                req,
                host,
                stream,
                delta,
                live,
                live_ctx,
                bus,
            } => {
                if live_ctx.is_done() || conn_ctx.is_done() {
                    let _ = reply_err(&w, req, "unavailable", "terminal handle is not live");
                    continue;
                }
                match bus
                    .client
                    .screen_view(&live_ctx, &host, &stream, delta, live)
                {
                    Ok(v) => {
                        let _ = write_json(
                            &w,
                            ty::REPLY,
                            &json!({"req": req, "ok": true, "offset": v.offset, "max": v.max}),
                        );
                    }
                    Err(e) => {
                        let msg = sanitize_one_line(&format!("{e:#}"));
                        let code = if msg.contains("alt_screen") {
                            "alt_screen"
                        } else if msg.contains("bad_request") {
                            "bad_request"
                        } else {
                            "unavailable"
                        };
                        let _ = reply_err(&w, req, code, &msg);
                    }
                }
            }
        }
    }
}

fn handle_list_req(bridge: &MuxBridge, w: &Writer, ctx: &Context, req: u64, host: &str, ns: &str) {
    let (bus, up) = bridge.bus_and_host_up(host);
    let Some(bus) = bus else {
        let _ = reply_err(w, req, "unavailable", "local bus is down");
        return;
    };
    if !up {
        let _ = reply_err(w, req, "unavailable", &format!("host {host} is offline"));
        return;
    }
    match bus.client.screen_list(ctx, host, ns) {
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
            let _ = write_json(
                w,
                ty::REPLY,
                &json!({"req": req, "ok": true, "terminals": terminals}),
            );
        }
        Err(e) => {
            let raw = format!("{e:#}");
            let msg = sanitize_one_line(&raw);
            let code = if is_refused_error(&e, &raw, &bus.conn, host) {
                "refused"
            } else {
                "unavailable"
            };
            let _ = reply_err(w, req, code, &msg);
        }
    }
}

struct HandleSlot {
    shared: Arc<HandleShared>,
    thread: Option<JoinHandle<()>>,
}

type ConnHandles = Arc<Mutex<HashMap<u32, HandleSlot>>>;

fn serve_mux_conn(sock: UnixStream, w: Writer, bridge: Arc<MuxBridge>) {
    let mut r = ViewReader::new(sock, MAX_VIEW_FRAME);

    // Handshake: HELLO -> WELCOME (PROTOCOL.md 1.8 + mux/link_state).
    let hello = match r.next() {
        Ok(Some(f)) if f.ty == ty::HELLO => f,
        Ok(None) | Err(_) => return,
        Ok(Some(_)) => return write_error(&w, "bad_frame", "the first frame must be HELLO"),
    };
    let proto = serde_json::from_slice::<g3d_wire::Hello>(&hello.payload).map(|h| h.proto);
    match proto {
        Ok([1, _]) => {}
        Ok(p) => {
            return write_error(
                &w,
                "version",
                &format!("this speaks termd protocol 1.x, not {}.{}", p[0], p[1]),
            );
        }
        Err(e) => return write_error(&w, "bad_frame", &format!("HELLO: {e}")),
    }

    let features = if bridge.read_only {
        vec![
            "raw".into(),
            "view".into(),
            "link_state".into(),
            "mux".into(),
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
    };
    if write_frame(&w, &frame::encode_json(ty::WELCOME, 0, &welcome)).is_err() {
        return;
    }

    let Ok(async_worker) = ConnAsyncWorker::start(Arc::clone(&bridge), Arc::clone(&w)) else {
        write_error(
            &w,
            "unavailable",
            "agent screen --mux: no request worker thread",
        );
        return;
    };

    let handles: ConnHandles = Arc::default();
    let refused_threads: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::default();

    loop {
        let f = match r.next() {
            Ok(Some(f)) => f,
            Ok(None) => break,
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                write_error(&w, "bad_frame", &e.to_string());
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
                handle_input_frame(&handles, &w, f.stream, &f.payload);
            }
            ty::REQUEST => {
                let Ok(req) = serde_json::from_slice::<Value>(&f.payload) else {
                    write_error(
                        &w,
                        "bad_frame",
                        "a REQUEST's payload must be one JSON object",
                    );
                    break;
                };
                let Some(id) = req.get("req").and_then(Value::as_u64) else {
                    write_error(&w, "bad_frame", "a REQUEST needs an integer req");
                    break;
                };
                let op = req.get("op").and_then(Value::as_str).unwrap_or_default();
                reap_finished_threads(&refused_threads);
                if handle_request(
                    &bridge,
                    &handles,
                    &refused_threads,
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
                write_error(&w, "bad_frame", "a second HELLO");
                break;
            }
            _ => {
                write_error(
                    &w,
                    "bad_frame",
                    &format!("unknown frame type {:#04x}", f.ty),
                );
                break;
            }
        }
    }

    // Connection teardown: stop async worker, stop and join every handle actor,
    // join any refused subscribe threads, then shut down the socket.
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
    let _ = w.lock().unwrap().shutdown(std::net::Shutdown::Both);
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

fn handle_input_frame(handles: &ConnHandles, w: &Writer, stream: u32, payload: &[u8]) {
    let shared = handles
        .lock()
        .unwrap()
        .get(&stream)
        .map(|s| Arc::clone(&s.shared));
    let Some(shared) = shared else {
        let _ = write_event_error(
            w,
            stream,
            "not_subscribed",
            &format!("INPUT for handle {stream} without a subscription"),
        );
        return;
    };
    let live = shared.live.lock().unwrap().clone();
    let Some(live) = live else {
        let _ = write_event_error(w, stream, "unavailable", "terminal handle is not live");
        return;
    };
    let Some(input) = &live.input else {
        let _ = write_event_error(w, stream, "read_only", "watch subscription is read-only");
        return;
    };
    input.push_bytes(w, payload);
}

#[allow(clippy::too_many_arguments)]
fn handle_request(
    bridge: &Arc<MuxBridge>,
    handles: &ConnHandles,
    refused_threads: &Arc<Mutex<Vec<JoinHandle<()>>>>,
    async_worker: &ConnAsyncWorker,
    w: &Writer,
    req_id: u64,
    op: &str,
    body: &Value,
) -> io::Result<()> {
    match op {
        "ping" => write_json(w, ty::REPLY, &json!({"req": req_id, "ok": true})),

        "probe" => {
            let kind = match body.get("reason") {
                None | Some(Value::Null) => ProbeKind::Manual,
                Some(Value::String(s)) => match s.as_str() {
                    "" | "manual" => ProbeKind::Manual,
                    "wake" => ProbeKind::Wake,
                    "network" => ProbeKind::Network,
                    other => {
                        return reply_err(
                            w,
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
                    return reply_err(w, req_id, "bad_request", "probe: reason must be a string");
                }
            };
            write_json(w, ty::REPLY, &json!({"req": req_id, "ok": true}))?;
            bridge.request_probe(kind);
            Ok(())
        }

        "list" => {
            let Some(raw_host) = body.get("host").and_then(Value::as_str) else {
                return reply_err(w, req_id, "bad_request", "list: missing host");
            };
            if let Err(e) = agent_bus::validate_host(raw_host) {
                return reply_err(w, req_id, "bad_request", &format!("list: {e}"));
            }
            let Some(ns) = body.get("ns").and_then(Value::as_str) else {
                return reply_err(w, req_id, "bad_request", "list: missing ns");
            };
            if ns != "*"
                && let Err(e) = agent_base::config::validate_termd_name("termd namespace", ns)
            {
                return reply_err(w, req_id, "bad_request", &format!("list: {e}"));
            }
            let host = agent_bus::canonical_host(&bridge.bus_dir, &bridge.own_host, raw_host);
            if !bridge.is_known_host(&host) {
                return reply_err(
                    w,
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

        "subscribe" => handle_subscribe(bridge, handles, refused_threads, w, req_id, body),

        "unsubscribe" => {
            let Some(h_u64) = body.get("handle").and_then(Value::as_u64) else {
                return reply_err(w, req_id, "bad_request", "unsubscribe: missing handle");
            };
            let Ok(h) = u32::try_from(h_u64) else {
                return reply_err(
                    w,
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {h_u64}"),
                );
            };
            let slot = handles.lock().unwrap().remove(&h);
            let Some(mut slot) = slot else {
                return reply_err(
                    w,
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
            write_json(w, ty::REPLY, &json!({"req": req_id, "ok": true}))
        }

        "resize" | "take" | "own" | "release" => reply_err(
            w,
            req_id,
            "unsupported",
            &format!("{op}: not supported in mux mode (Phase 2)"),
        ),

        "key" | "paste" | "mouse" => {
            let Some(h_u64) = body.get("handle").and_then(Value::as_u64) else {
                return reply_err(w, req_id, "bad_request", &format!("{op}: missing handle"));
            };
            let Ok(h) = u32::try_from(h_u64) else {
                return reply_err(
                    w,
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
                return reply_err(
                    w,
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {h}"),
                );
            };
            let live = shared.live.lock().unwrap().clone();
            let Some(live) = live else {
                return reply_err(w, req_id, "unavailable", "terminal handle is not live");
            };
            let Some(input) = &live.input else {
                return reply_err(w, req_id, "read_only", "watch subscription is read-only");
            };
            match op {
                "key" => match serde_json::from_value::<g3d_wire::Key>(body.clone()) {
                    Ok(k) => {
                        input.push(
                            w,
                            MuxQueued::Key {
                                req: req_id,
                                key: InputKey::from_wire(&k),
                            },
                        );
                        Ok(())
                    }
                    Err(e) => reply_err(w, req_id, "bad_request", &format!("key: {e}")),
                },
                "paste" => match serde_json::from_value::<g3d_wire::Paste>(body.clone()) {
                    Ok(p) if p.more == Some(true) => reply_err(
                        w,
                        req_id,
                        "unsupported",
                        "paste: mux takes a paste in one request (no paste_stream)",
                    ),
                    Ok(p) if p.text.len() > MAX_INPUT_BATCH => reply_err(
                        w,
                        req_id,
                        "too_large",
                        &format!("paste: {} bytes (at most {MAX_INPUT_BATCH})", p.text.len()),
                    ),
                    Ok(p) => {
                        input.push(
                            w,
                            MuxQueued::Paste {
                                req: req_id,
                                text: p.text,
                                allow_unsafe: p.allow_unsafe == Some(true),
                            },
                        );
                        Ok(())
                    }
                    Err(e) => reply_err(w, req_id, "bad_request", &format!("paste: {e}")),
                },
                "mouse" => match serde_json::from_value::<g3d_wire::Mouse>(body.clone()) {
                    Ok(m) if !m.col.is_finite() || !m.row.is_finite() => reply_err(
                        w,
                        req_id,
                        "bad_request",
                        "mouse: coordinates must be finite numbers",
                    ),
                    Ok(m) => {
                        input.push(
                            w,
                            MuxQueued::Mouse {
                                req: req_id,
                                mouse: InputMouse::from_wire(&m),
                            },
                        );
                        Ok(())
                    }
                    Err(e) => reply_err(w, req_id, "bad_request", &format!("mouse: {e}")),
                },
                _ => unreachable!(),
            }
        }

        "view" => {
            let v = match serde_json::from_value::<g3d_wire::View>(body.clone()) {
                Ok(v) => v,
                Err(e) => return reply_err(w, req_id, "bad_request", &format!("view: {e}")),
            };
            let shared = handles
                .lock()
                .unwrap()
                .get(&v.handle)
                .map(|s| Arc::clone(&s.shared));
            let Some(shared) = shared else {
                return reply_err(
                    w,
                    req_id,
                    "not_subscribed",
                    &format!("not subscribed to handle {}", v.handle),
                );
            };
            let live = shared.live.lock().unwrap().clone();
            let Some(live) = live else {
                return reply_err(w, req_id, "unavailable", "terminal handle is not live");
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

        _ => reply_err(
            w,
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
    w: &Writer,
    req_id: u64,
    body: &Value,
) -> io::Result<()> {
    let Some(raw_id) = body.get("id").and_then(Value::as_str) else {
        return reply_err(w, req_id, "bad_request", "subscribe: missing id");
    };
    let target = match parse_mux_id(raw_id, &bridge.bus_dir, &bridge.own_host) {
        Ok(t) => t,
        Err(e) => return reply_err(w, req_id, "bad_request", &format!("subscribe: {e}")),
    };
    let mode = body.get("mode").and_then(Value::as_str).unwrap_or_default();
    if mode != "raw" {
        let code = if mode.is_empty() {
            "bad_request"
        } else {
            "unsupported"
        };
        return reply_err(w, req_id, code, "subscribe: mux serves mode \"raw\" only");
    }
    let role = match body.get("role").and_then(Value::as_str).unwrap_or_default() {
        "watch" => "watch",
        "attach" => {
            if bridge.read_only {
                return reply_err(
                    w,
                    req_id,
                    "read_only",
                    "subscribe: bridge is running --read-only (subscribe with role \"watch\")",
                );
            }
            "attach"
        }
        "own" | "take" => {
            return reply_err(
                w,
                req_id,
                "unsupported",
                "subscribe: roles \"own\" and \"take\" are not supported in mux mode (Phase 2)",
            );
        }
        other => {
            return reply_err(
                w,
                req_id,
                "bad_request",
                &format!("subscribe: invalid role {other:?} (expected \"watch\" or \"attach\")"),
            );
        }
    };
    if !bridge.is_known_host(&target.link.host) {
        return reply_err(
            w,
            req_id,
            "no_host",
            &format!("host {:?} is not a linked host", target.link.host),
        );
    }
    let history_rows = body
        .get("history_rows")
        .and_then(Value::as_u64)
        .map_or(0, |n| u32::try_from(n).unwrap_or(u32::MAX));

    {
        let open = handles.lock().unwrap();
        if open.len() >= MAX_HANDLES_PER_CONN {
            return reply_err(
                w,
                req_id,
                "unavailable",
                &format!("connection already has {MAX_HANDLES_PER_CONN} subscriptions"),
            );
        }
    }
    let Some(handle_id) = bridge.alloc_handle() else {
        return reply_err(w, req_id, "unavailable", "bridge handle space exhausted");
    };

    let shared = Arc::new(HandleShared {
        handle: handle_id,
        target,
        want_role: role,
        live: Mutex::new(None),
        ctrl: Mutex::new(CtrlState::default()),
        ctrl_cv: Condvar::new(),
        active_cancel: Mutex::new(None),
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
                granted_role: role,
                initial_history_rows: history_rows,
                ever_live: false,
                prev_instance: None,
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
            reply_err(
                w,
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

struct HandleShared {
    handle: u32,
    target: MuxTarget,
    want_role: &'static str,
    live: Mutex<Option<LiveHandle>>,
    ctrl: Mutex<CtrlState>,
    ctrl_cv: Condvar,
    active_cancel: Mutex<Option<CancelFn>>,
}

impl HandleShared {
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

    fn clear_live(&self, bridge: &MuxBridge, close_remote: bool) {
        let old = self.live.lock().unwrap().take();
        if let Some(live) = old {
            live.live_cancel.cancel();
            if let Some(input) = live.input {
                input.stop(bridge, close_remote);
            }
        }
    }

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
        // and any in-flight `screen_view` / `input_send` cancels right away.
        let old = self.live.lock().unwrap().take();
        if let Some(live) = old {
            live.live_cancel.cancel();
            if let Some(input) = live.input {
                input.stop_offline();
            }
        }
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

    fn request_stop(&self) {
        {
            let mut ctrl = self.ctrl.lock().unwrap();
            ctrl.unsubscribed = true;
            self.ctrl_cv.notify_all();
        }
        if let Some(cancel) = self.active_cancel.lock().unwrap().as_ref() {
            cancel.cancel();
        }
        let old = self.live.lock().unwrap().take();
        if let Some(live) = old {
            live.live_cancel.cancel();
            if let Some(input) = live.input {
                input.stop_offline();
            }
        }
    }
}

enum ActorState {
    Init,
    Live {
        bus: BusHandle,
        stream_id: String,
        remote_handle: u32,
    },
    Reconnecting,
    Terminal,
}

struct HandleActor {
    bridge: Arc<MuxBridge>,
    shared: Arc<HandleShared>,
    conn_handles: ConnHandles,
    refused_threads: Arc<Mutex<Vec<JoinHandle<()>>>>,
    w: Writer,
    granted_role: &'static str,
    initial_history_rows: u32,
    ever_live: bool,
    prev_instance: Option<String>,
    last_exit: Option<LinkExit>,
    state: ActorState,
}

impl HandleActor {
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
                } => {
                    self.run_live(bus, stream_id, remote_handle);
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
                    self.try_reopen();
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

        // Clean exit on unsubscribe or disconnect.
        let host_up = self.bridge.is_host_up(&self.shared.target.link.host);
        self.shared.clear_live(&self.bridge, host_up);
        self.shared.set_active_cancel(None);
    }

    fn is_unsubscribed(&self) -> bool {
        self.shared.ctrl.lock().unwrap().unsubscribed
    }

    /// Performs the initial subscribe: either replies `ok:false` (returning
    /// `false`) or replies `ok:true` + first `EVENT link` and sets `self.state`.
    fn initial_subscribe(&mut self, req_id: u64, bus: Option<BusHandle>, up: bool) -> bool {
        let Some(bus) = bus else {
            return self.accept_offline(req_id, "bus_down");
        };
        if !up {
            return self.accept_offline(req_id, "host_offline");
        }

        let (open_ctx, open_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        self.shared.set_active_cancel(Some(open_cancel));
        let link = &self.shared.target.link;
        let res = bus.client.screen_open_terminal(
            &open_ctx,
            &link.host,
            &link.ns,
            &link.terminal,
            self.initial_history_rows,
            &bus.viewer_id,
        );
        self.shared.set_active_cancel(None);

        if self.is_unsubscribed() {
            if let Ok(o) = res {
                self.bridge.enqueue_close(
                    bus.client,
                    link.host.clone(),
                    CloseTarget::Screen(o.stream),
                );
            }
            return false;
        }

        let opened = match res {
            Ok(o) => o,
            Err(e) => {
                // If `signal_down` canceled open_ctx mid-call, accept as offline!
                let down_reason = self.shared.ctrl.lock().unwrap().down_reason.take();
                if let Some(reason) = down_reason {
                    return self.accept_offline(req_id, reason);
                }
                let raw = format!("{e:#}");
                let msg = sanitize_one_line(&raw);
                if agent_bus::is_no_bus(&e) {
                    return self.accept_offline(req_id, "bus_down");
                }
                if is_refused_error(&e, &raw, &bus.conn, &link.host) {
                    let _ = reply_err(&self.w, req_id, "refused", &msg);
                    return false;
                }
                if agent_bus::is_unanswered(&e) {
                    return self.accept_offline(req_id, "host_offline");
                }
                if is_not_found_error(&raw) {
                    let _ = reply_err(&self.w, req_id, "no_terminal", &msg);
                    return false;
                }
                if is_brain_failed_error(&raw) {
                    let _ = write_json(
                        &self.w,
                        ty::REPLY,
                        &json!({
                            "req": req_id,
                            "ok": true,
                            "handle": self.shared.handle,
                            "role": self.granted_role,
                        }),
                    );
                    let _ = write_frame(
                        &self.w,
                        &encode_link_lost(self.shared.handle, link, "brain_failed", Some(&msg)),
                    );
                    self.state = ActorState::Terminal;
                    return true;
                }
                if is_termd_restart_error(&raw) {
                    return self.accept_offline(req_id, "termd_restart");
                }
                let _ = reply_err(&self.w, req_id, "unavailable", &msg);
                return false;
            }
        };

        if let Err(e) = check_geometry(opened.handle, opened.cols, opened.rows) {
            self.bridge.enqueue_close(
                bus.client,
                link.host.clone(),
                CloseTarget::Screen(opened.stream),
            );
            let _ = reply_err(
                &self.w,
                req_id,
                "unavailable",
                &format!("invalid remote terminal geometry: {e}"),
            );
            return false;
        }

        // Open input session when role == "attach".
        let mut input: Option<Arc<MuxInput>> = None;
        if self.shared.want_role == "attach" {
            let (in_ctx, in_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
            self.shared.set_active_cancel(Some(in_cancel));
            let in_res = bus.client.input_open_terminal(
                &in_ctx,
                &link.host,
                &link.ns,
                &link.terminal,
                &self.bridge.from,
                &bus.viewer_id,
            );
            self.shared.set_active_cancel(None);

            match in_res {
                Ok(inp) => match MuxInput::start(
                    self.shared.handle,
                    self.shared.target.link.clone(),
                    self.bridge.from.clone(),
                    bus.clone(),
                    inp.session,
                    inp.watched,
                    Arc::clone(&self.w),
                ) {
                    Ok(m) => input = Some(m),
                    Err(_) => {
                        self.granted_role = "watch";
                    }
                },
                Err(e) => {
                    let raw = format!("{e:#}");
                    let down_reason = self.shared.ctrl.lock().unwrap().down_reason.take();
                    if down_reason.is_some()
                        || agent_bus::is_unanswered(&e)
                        || agent_bus::is_no_bus(&e)
                    {
                        let reason = down_reason.unwrap_or(if agent_bus::is_no_bus(&e) {
                            "bus_down"
                        } else {
                            "host_offline"
                        });
                        self.bridge.enqueue_close(
                            bus.client,
                            link.host.clone(),
                            CloseTarget::Screen(opened.stream),
                        );
                        return self.accept_offline(req_id, reason);
                    }
                    if is_not_found_error(&raw) {
                        self.bridge.enqueue_close(
                            bus.client,
                            link.host.clone(),
                            CloseTarget::Screen(opened.stream),
                        );
                        let _ = reply_err(&self.w, req_id, "no_terminal", &sanitize_one_line(&raw));
                        return false;
                    }
                    // Host serves `screen` but not `input`: downgrade to watch.
                    self.granted_role = "watch";
                }
            }
        }

        if !opened.instance.is_empty() {
            self.prev_instance = Some(opened.instance.clone());
        }
        self.ever_live = true;
        self.last_exit = None;

        // Clear any stale `need_reopen` from before going live, unless the host
        // already dropped while opening.
        {
            let mut ctrl = self.shared.ctrl.lock().unwrap();
            if ctrl.host_down {
                let reason = ctrl.down_reason.take().unwrap_or("host_offline");
                drop(ctrl);
                if let Some(m) = input {
                    m.stop_offline();
                }
                self.bridge.enqueue_close(
                    bus.client,
                    link.host.clone(),
                    CloseTarget::Screen(opened.stream),
                );
                return self.accept_offline(req_id, reason);
            }
            ctrl.down_reason = None;
            ctrl.need_reopen = false;
        }

        // Install live handle so client input/view works immediately after REPLY.
        let (live_ctx, live_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        *self.shared.live.lock().unwrap() = Some(LiveHandle {
            stream_id: opened.stream.clone(),
            live_ctx,
            live_cancel,
            input,
            bus: bus.clone(),
        });

        // Strict wire order: 1) REPLY, 2) EVENT link {state:"live"}, 3) REPAINT (from run_live).
        let mut reply = serde_json::Map::new();
        reply.insert("req".into(), json!(req_id));
        reply.insert("ok".into(), json!(true));
        reply.insert("handle".into(), json!(self.shared.handle));
        reply.insert("role".into(), json!(self.granted_role));
        reply.insert("seq".into(), json!(opened.seq));
        reply.insert("cols".into(), json!(opened.cols));
        reply.insert("rows".into(), json!(opened.rows));
        if !opened.instance.is_empty() {
            reply.insert("instance".into(), json!(opened.instance));
        }
        if opened.generation > 0 {
            reply.insert("generation".into(), json!(opened.generation));
        }
        if write_json(&self.w, ty::REPLY, &Value::Object(reply)).is_err() {
            self.shared.clear_live(&self.bridge, true);
            self.bridge.enqueue_close(
                bus.client,
                link.host.clone(),
                CloseTarget::Screen(opened.stream),
            );
            return false;
        }
        if write_frame(
            &self.w,
            &encode_link_live(
                self.shared.handle,
                link,
                &opened.instance,
                opened.generation,
            ),
        )
        .is_err()
        {
            self.shared.clear_live(&self.bridge, true);
            self.bridge.enqueue_close(
                bus.client,
                link.host.clone(),
                CloseTarget::Screen(opened.stream),
            );
            return false;
        }

        self.state = ActorState::Live {
            bus,
            stream_id: opened.stream,
            remote_handle: opened.handle,
        };
        true
    }

    fn accept_offline(&mut self, req_id: u64, reason: &'static str) -> bool {
        let reply = json!({
            "req": req_id,
            "ok": true,
            "handle": self.shared.handle,
            "role": self.granted_role,
        });
        if write_json(&self.w, ty::REPLY, &reply).is_err() {
            return false;
        }
        if write_frame(
            &self.w,
            &encode_link_reconnecting(self.shared.handle, &self.shared.target.link, reason),
        )
        .is_err()
        {
            return false;
        }
        self.state = ActorState::Reconnecting;
        true
    }

    fn run_live(&mut self, bus: BusHandle, stream_id: String, remote_handle: u32) {
        let link = self.shared.target.link.clone();
        let (pull_ctx, pull_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        self.shared.set_active_cancel(Some(pull_cancel));

        loop {
            if self.is_unsubscribed() {
                self.shared.set_active_cancel(None);
                let up = self.bridge.is_host_up(&link.host);
                self.shared.clear_live(&self.bridge, up);
                if up {
                    self.bridge.enqueue_close(
                        bus.client,
                        link.host,
                        CloseTarget::Screen(stream_id),
                    );
                }
                self.state = ActorState::Terminal;
                return;
            }
            if let Some(reason) = self.shared.take_down_reason() {
                self.shared.set_active_cancel(None);
                self.shared.clear_live(&self.bridge, false);
                let _ = write_frame(
                    &self.w,
                    &encode_link_reconnecting(self.shared.handle, &link, reason),
                );
                self.state = ActorState::Reconnecting;
                return;
            }

            let got = bus.client.screen_next(&pull_ctx, &link.host, &stream_id, 0);

            if self.is_unsubscribed() {
                self.shared.set_active_cancel(None);
                let up = self.bridge.is_host_up(&link.host);
                self.shared.clear_live(&self.bridge, up);
                if up {
                    self.bridge.enqueue_close(
                        bus.client,
                        link.host,
                        CloseTarget::Screen(stream_id),
                    );
                }
                self.state = ActorState::Terminal;
                return;
            }
            if let Some(reason) = self.shared.take_down_reason() {
                self.shared.set_active_cancel(None);
                self.shared.clear_live(&self.bridge, false);
                let _ = write_frame(
                    &self.w,
                    &encode_link_reconnecting(self.shared.handle, &link, reason),
                );
                self.state = ActorState::Reconnecting;
                return;
            }

            let got = match got {
                Ok(g) => g,
                Err(e) => {
                    self.shared.set_active_cancel(None);
                    self.handle_live_error(&bus, &stream_id, e);
                    return;
                }
            };

            if !got.frames.is_empty() {
                match rewrite_mux_frames(
                    &got.frames,
                    remote_handle,
                    self.shared.handle,
                    &mut self.last_exit,
                ) {
                    Ok((out, saw_closed)) => {
                        if !out.is_empty() && write_frame(&self.w, &out).is_err() {
                            self.shared.set_active_cancel(None);
                            self.shared.clear_live(&self.bridge, true);
                            self.bridge.enqueue_close(
                                bus.client,
                                link.host,
                                CloseTarget::Screen(stream_id),
                            );
                            self.state = ActorState::Terminal;
                            return;
                        }
                        if saw_closed {
                            self.shared.set_active_cancel(None);
                            self.shared.clear_live(&self.bridge, true);
                            let _ = write_frame(
                                &self.w,
                                &encode_link_ended(
                                    self.shared.handle,
                                    &link,
                                    now_unix_ms(),
                                    false,
                                    self.last_exit.as_ref(),
                                ),
                            );
                            self.state = ActorState::Terminal;
                            return;
                        }
                    }
                    Err(e) => {
                        self.shared.set_active_cancel(None);
                        self.shared.clear_live(&self.bridge, true);
                        self.bridge.enqueue_close(
                            bus.client,
                            link.host.clone(),
                            CloseTarget::Screen(stream_id),
                        );
                        let msg = sanitize_one_line(&format!("bad remote frame: {e}"));
                        let _ = write_frame(
                            &self.w,
                            &encode_link_lost(self.shared.handle, &link, "failed", Some(&msg)),
                        );
                        self.state = ActorState::Terminal;
                        return;
                    }
                }
            }

            if got.closed {
                self.shared.set_active_cancel(None);
                self.shared.clear_live(&self.bridge, true);
                let _ = write_frame(
                    &self.w,
                    &encode_link_ended(
                        self.shared.handle,
                        &link,
                        now_unix_ms(),
                        false,
                        self.last_exit.as_ref(),
                    ),
                );
                self.state = ActorState::Terminal;
                return;
            }
        }
    }

    fn handle_live_error(&mut self, bus: &BusHandle, stream_id: &str, err: anyhow::Error) {
        let link = self.shared.target.link.clone();
        let raw = format!("{err:#}");
        let msg = sanitize_one_line(&raw);

        if agent_bus::is_no_bus(&err) || self.bridge.is_local_bus_down() {
            self.shared.clear_live(&self.bridge, false);
            {
                let mut ctrl = self.shared.ctrl.lock().unwrap();
                ctrl.host_down = true;
                ctrl.need_reopen = false;
            }
            let _ = write_frame(
                &self.w,
                &encode_link_reconnecting(self.shared.handle, &link, "bus_down"),
            );
            self.state = ActorState::Reconnecting;
            self.bridge.mark_local_bus_down();
            return;
        }
        if is_namespace_reset_error(&raw) {
            self.shared.clear_live(&self.bridge, true);
            let _ = write_frame(
                &self.w,
                &encode_link_lost(self.shared.handle, &link, "namespace_reset", None),
            );
            self.state = ActorState::Terminal;
            return;
        }
        if is_brain_failed_error(&raw) {
            self.shared.clear_live(&self.bridge, true);
            let _ = write_frame(
                &self.w,
                &encode_link_lost(self.shared.handle, &link, "brain_failed", Some(&msg)),
            );
            self.state = ActorState::Terminal;
            return;
        }
        if is_refused_error(&err, &raw, &bus.conn, &link.host) {
            self.shared.clear_live(&self.bridge, true);
            let _ = write_frame(
                &self.w,
                &encode_link_lost(self.shared.handle, &link, "refused", Some(&msg)),
            );
            self.state = ActorState::Terminal;
            return;
        }
        if is_terminal_gone_error(&raw) {
            self.shared.clear_live(&self.bridge, true);
            let (lookup_ctx, lookup_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
            self.shared.set_active_cancel(Some(lookup_cancel));
            let reset = self
                .prev_instance
                .as_deref()
                .filter(|s| !s.is_empty())
                .is_some_and(|old_inst| {
                    check_instance_changed(&raw, old_inst, &bus.client, &lookup_ctx, &link)
                });
            if reset {
                self.shared.set_active_cancel(None);
                if !self.is_unsubscribed() {
                    let _ = write_frame(
                        &self.w,
                        &encode_link_lost(self.shared.handle, &link, "namespace_reset", None),
                    );
                }
                self.state = ActorState::Terminal;
                return;
            }
            let (ended_at_ms, approx) =
                lookup_ended_time(&bus.client, &lookup_ctx, &self.shared.target);
            self.shared.set_active_cancel(None);
            if !self.is_unsubscribed() {
                let _ = write_frame(
                    &self.w,
                    &encode_link_ended(
                        self.shared.handle,
                        &link,
                        ended_at_ms,
                        approx,
                        self.last_exit.as_ref(),
                    ),
                );
            }
            self.state = ActorState::Terminal;
            return;
        }
        if agent_bus::is_unanswered(&err) || !self.bridge.is_host_up(&link.host) {
            self.shared.clear_live(&self.bridge, false);
            let reason = self
                .bridge
                .state
                .lock()
                .unwrap()
                .active_probe_down_reason
                .unwrap_or("host_offline");
            let _ = write_frame(
                &self.w,
                &encode_link_reconnecting(self.shared.handle, &link, reason),
            );
            self.state = ActorState::Reconnecting;
            return;
        }
        if is_termd_restart_error(&raw)
            || raw.contains("no screen stream")
            || is_relay_stream_closed(&raw)
        {
            // When the serving host's bus stops, `Relay::close_all()` can answer
            // `screen stream "..." closed` slightly ahead of `Alive(up:false)`.
            // Check liveliness directly so a stopping host reports `host_offline`
            // (and never `lost/failed`).
            let host_offline = !self.bridge.is_host_up(&link.host)
                || bus
                    .conn
                    .alive_now(&subject_alive(&link.host), LOCAL_OP_BOUND)
                    .is_ok_and(|held| held.is_empty());
            self.shared.clear_live(&self.bridge, !host_offline);
            if !host_offline {
                self.bridge.enqueue_close(
                    bus.client.clone(),
                    link.host.clone(),
                    CloseTarget::Screen(stream_id.to_string()),
                );
            }
            let reason = if host_offline {
                self.bridge
                    .state
                    .lock()
                    .unwrap()
                    .active_probe_down_reason
                    .unwrap_or("host_offline")
            } else {
                "termd_restart"
            };
            let _ = write_frame(
                &self.w,
                &encode_link_reconnecting(self.shared.handle, &link, reason),
            );
            self.state = ActorState::Reconnecting;
            return;
        }

        self.shared.clear_live(&self.bridge, true);
        self.bridge.enqueue_close(
            bus.client.clone(),
            link.host.clone(),
            CloseTarget::Screen(stream_id.to_string()),
        );
        let _ = write_frame(
            &self.w,
            &encode_link_lost(self.shared.handle, &link, "failed", Some(&msg)),
        );
        self.state = ActorState::Terminal;
    }

    fn try_reopen(&mut self) {
        let link = self.shared.target.link.clone();
        let Some(bus) = self.bridge.bus_handle() else {
            self.state = ActorState::Reconnecting;
            return;
        };
        let history = if self.ever_live {
            0
        } else {
            self.initial_history_rows
        };

        let (open_ctx, open_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        self.shared.set_active_cancel(Some(open_cancel));
        let res = bus.client.screen_open_terminal(
            &open_ctx,
            &link.host,
            &link.ns,
            &link.terminal,
            history,
            &bus.viewer_id,
        );
        self.shared.set_active_cancel(None);

        if self.is_unsubscribed() {
            if let Ok(o) = res {
                self.bridge
                    .enqueue_close(bus.client, link.host, CloseTarget::Screen(o.stream));
            }
            self.state = ActorState::Terminal;
            return;
        }
        if self.shared.ctrl.lock().unwrap().host_down {
            if let Ok(o) = res {
                self.bridge
                    .enqueue_close(bus.client, link.host, CloseTarget::Screen(o.stream));
            }
            // Already emitted `link reconnecting`; emit nothing until live/ended/lost.
            self.state = ActorState::Reconnecting;
            return;
        }

        let opened = match res {
            Ok(o) => o,
            Err(e) => {
                let raw = format!("{e:#}");
                let msg = sanitize_one_line(&raw);
                if agent_bus::is_no_bus(&e) {
                    self.state = ActorState::Reconnecting;
                    return;
                }
                if is_refused_error(&e, &raw, &bus.conn, &link.host) {
                    let _ = write_frame(
                        &self.w,
                        &encode_link_lost(self.shared.handle, &link, "refused", Some(&msg)),
                    );
                    self.state = ActorState::Terminal;
                    return;
                }
                if agent_bus::is_unanswered(&e) {
                    self.state = ActorState::Reconnecting;
                    return;
                }
                if is_brain_failed_error(&raw) {
                    let _ = write_frame(
                        &self.w,
                        &encode_link_lost(self.shared.handle, &link, "brain_failed", Some(&msg)),
                    );
                    self.state = ActorState::Terminal;
                    return;
                }
                if is_not_found_error(&raw) {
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
                            check_instance_changed(&raw, old_inst, &bus.client, &lookup_ctx, &link)
                        });
                    if reset {
                        self.shared.set_active_cancel(None);
                        if !self.is_unsubscribed() {
                            let _ = write_frame(
                                &self.w,
                                &encode_link_lost(
                                    self.shared.handle,
                                    &link,
                                    "namespace_reset",
                                    None,
                                ),
                            );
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
                    if self.shared.ctrl.lock().unwrap().host_down {
                        self.state = ActorState::Reconnecting;
                        return;
                    }
                    let _ = write_frame(
                        &self.w,
                        &encode_link_ended(self.shared.handle, &link, ended_at_ms, approx, None),
                    );
                    self.state = ActorState::Terminal;
                    return;
                }
                if is_termd_restart_error(&raw) {
                    self.state = ActorState::Reconnecting;
                    return;
                }
                let _ = write_frame(
                    &self.w,
                    &encode_link_lost(self.shared.handle, &link, "failed", Some(&msg)),
                );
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
            self.bridge.enqueue_close(
                bus.client,
                link.host.clone(),
                CloseTarget::Screen(opened.stream),
            );
            let _ = write_frame(
                &self.w,
                &encode_link_lost(self.shared.handle, &link, "namespace_reset", None),
            );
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
            let _ = write_frame(
                &self.w,
                &encode_link_lost(self.shared.handle, &link, "failed", Some(&msg)),
            );
            self.state = ActorState::Terminal;
            return;
        }

        let mut input: Option<Arc<MuxInput>> = None;
        if self.granted_role == "attach" {
            let (in_ctx, in_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
            self.shared.set_active_cancel(Some(in_cancel));
            let in_res = bus.client.input_open_terminal(
                &in_ctx,
                &link.host,
                &link.ns,
                &link.terminal,
                &self.bridge.from,
                &bus.viewer_id,
            );
            self.shared.set_active_cancel(None);

            match in_res {
                Ok(inp) => {
                    if let Ok(m) = MuxInput::start(
                        self.shared.handle,
                        link.clone(),
                        self.bridge.from.clone(),
                        bus.clone(),
                        inp.session,
                        inp.watched,
                        Arc::clone(&self.w),
                    ) {
                        input = Some(m);
                    }
                }
                Err(e) => {
                    let raw = format!("{e:#}");
                    if self.shared.ctrl.lock().unwrap().host_down
                        || agent_bus::is_unanswered(&e)
                        || agent_bus::is_no_bus(&e)
                    {
                        self.bridge.enqueue_close(
                            bus.client,
                            link.host,
                            CloseTarget::Screen(opened.stream),
                        );
                        self.state = ActorState::Reconnecting;
                        return;
                    }
                    if is_not_found_error(&raw) {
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
                        if self.shared.ctrl.lock().unwrap().host_down {
                            self.state = ActorState::Reconnecting;
                            return;
                        }
                        let _ = write_frame(
                            &self.w,
                            &encode_link_ended(
                                self.shared.handle,
                                &link,
                                ended_at_ms,
                                approx,
                                None,
                            ),
                        );
                        self.state = ActorState::Terminal;
                        return;
                    }
                    // Host stopped serving input; keep watching.
                }
            }
        }

        {
            let mut ctrl = self.shared.ctrl.lock().unwrap();
            if ctrl.unsubscribed || ctrl.host_down {
                let unsub = ctrl.unsubscribed;
                drop(ctrl);
                if let Some(m) = input {
                    m.stop_offline();
                }
                self.bridge.enqueue_close(
                    bus.client,
                    link.host,
                    CloseTarget::Screen(opened.stream),
                );
                self.state = if unsub {
                    ActorState::Terminal
                } else {
                    ActorState::Reconnecting
                };
                return;
            }
            ctrl.down_reason = None;
            ctrl.need_reopen = false;
        }

        if !opened.instance.is_empty() {
            self.prev_instance = Some(opened.instance.clone());
        }
        self.ever_live = true;
        self.last_exit = None;

        let (live_ctx, live_cancel) = Context::with_cancel(&self.bridge.shutdown_ctx);
        *self.shared.live.lock().unwrap() = Some(LiveHandle {
            stream_id: opened.stream.clone(),
            live_ctx,
            live_cancel,
            input,
            bus: bus.clone(),
        });

        // Strict wire order on reopen: `link live`, then fresh `REPAINT` from `run_live`.
        if write_frame(
            &self.w,
            &encode_link_live(
                self.shared.handle,
                &link,
                &opened.instance,
                opened.generation,
            ),
        )
        .is_err()
        {
            self.shared.clear_live(&self.bridge, true);
            self.bridge
                .enqueue_close(bus.client, link.host, CloseTarget::Screen(opened.stream));
            self.state = ActorState::Terminal;
            return;
        }

        self.state = ActorState::Live {
            bus,
            stream_id: opened.stream,
            remote_handle: opened.handle,
        };
    }
}

// ---------------------------------------------------------------------------
// Frame validation & handle rewriting
// ---------------------------------------------------------------------------

/// Validates remote termd frames (matching `check_frames`), rewrites each
/// frame header's stream handle from `remote_handle` to `mux_handle` (keeping
/// header flags verbatim), records any `exit` event, and strips `closed`
/// (returning `saw_closed = true` so the caller emits `EVENT link ended`).
pub(crate) fn rewrite_mux_frames(
    frames: &[u8],
    remote_handle: u32,
    mux_handle: u32,
    last_exit: &mut Option<LinkExit>,
) -> anyhow::Result<(Vec<u8>, bool)> {
    let mut dec = FrameDecoder::new(frame::DEFAULT_MAX_FRAME);
    dec.feed(frames);
    let mut out = Vec::with_capacity(frames.len());
    let mut saw_closed = false;

    while let Some(f) = dec.next_frame().map_err(|e| anyhow::anyhow!("{e}"))? {
        if f.stream != remote_handle {
            anyhow::bail!(
                "a frame for stream {}, not the terminal's {remote_handle}",
                f.stream
            );
        }
        match f.ty {
            ty::OUTPUT if f.payload.len() >= frame::OUTPUT_PREFIX => {}
            ty::REPAINT => {
                let Some((head, _)) = frame::parse_repaint(&f.payload) else {
                    anyhow::bail!("a repaint shorter than its prefix");
                };
                check_geometry(remote_handle, head.cols, head.rows)
                    .map_err(|e| anyhow::anyhow!("a repaint: {e}"))?;
            }
            ty::EVENT => {
                check_event(&f.payload, remote_handle)?;
                if let Some(ex) = parse_exit_event(&f.payload) {
                    *last_exit = Some(ex);
                } else if is_closed_event(&f.payload) {
                    // Mux handles never carry `EVENT closed`: swap for `link ended`.
                    saw_closed = true;
                    continue;
                }
            }
            t => anyhow::bail!("a frame of type {t:#04x} isn't output, a repaint or an event"),
        }
        let mut encoded = frame::encode(f.ty, mux_handle, &f.payload);
        encoded[5] = f.flags;
        out.extend_from_slice(&encoded);
    }
    if dec.pending() > 0 {
        anyhow::bail!("{} bytes after the last whole frame", dec.pending());
    }
    Ok((out, saw_closed))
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

fn is_not_found_error(msg: &str) -> bool {
    msg.contains("not found") || msg.contains(g3d_wire::code::NO_TERMINAL)
}

fn is_terminal_gone_error(msg: &str) -> bool {
    msg.contains("is gone:")
        || msg.contains(g3d_wire::code::NO_TERMINAL)
        || msg.contains(g3d_wire::code::EXITING)
}

fn is_namespace_reset_error(msg: &str) -> bool {
    msg.contains("started over as a new one") || msg.contains("came back as handle")
}

fn is_brain_failed_error(msg: &str) -> bool {
    msg.contains(g3d_wire::code::BRAIN_FAILED)
}

fn is_termd_restart_error(msg: &str) -> bool {
    msg.contains("termd dropped this stream's connection")
        || msg.contains(g3d_wire::code::RESTART)
        || msg.contains(g3d_wire::code::NO_DESCRIPTORS)
        || msg.contains("termd restarted")
}

fn is_relay_stream_closed(msg: &str) -> bool {
    msg.contains("screen stream ") && msg.contains(" closed")
}

/// Returns true when the error means the serving host refuses this namespace
/// (`non_agent_namespaces` off) or its `--remote-ops` lacks `screen` (confirmed
/// by checking whether `rmux/<host>/alive` is still held when `NoResponders`).
fn is_refused_error(err: &anyhow::Error, msg: &str, conn: &Conn, host: &str) -> bool {
    if msg.contains("refused:") || msg.contains("doesn't serve non-agent namespace") {
        return true;
    }
    if agent_bus::is_no_responders(err) {
        return conn
            .alive_now(&subject_alive(host), LOCAL_OP_BOUND)
            .is_ok_and(|held| !held.is_empty());
    }
    false
}

/// Checks whether a `not found` error on reopen was actually caused by the
/// remote namespace restarting with a new `instance`: first inspects the
/// `(namespace instance <id>)` tag added by `agent-termd`, then falls back to
/// `screen_list` on older serving hosts.
fn check_instance_changed(
    err_msg: &str,
    old_instance: &str,
    client: &RpcClient,
    ctx: &Context,
    link: &LinkTarget,
) -> bool {
    if let Some(new_inst) = extract_error_instance(err_msg) {
        return new_inst != old_instance;
    }
    if let Ok(list) = client.screen_list(ctx, &link.host, &link.ns) {
        return list
            .terminals
            .iter()
            .any(|t| !t.instance.is_empty() && t.instance != old_instance);
    }
    false
}

fn extract_error_instance(msg: &str) -> Option<&str> {
    let marker = "(namespace instance ";
    let start = msg.find(marker)? + marker.len();
    let rest = &msg[start..];
    let end = rest.find(')')?;
    let inst = rest[..end].trim();
    (!inst.is_empty()).then_some(inst)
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
}

impl MuxQueued {
    fn req(&self) -> Option<u64> {
        match self {
            MuxQueued::Bytes(_) => None,
            MuxQueued::Key { req, .. }
            | MuxQueued::Paste { req, .. }
            | MuxQueued::Mouse { req, .. } => Some(*req),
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
        }
    }
}

#[derive(Default)]
struct MuxInputQueue {
    items: VecDeque<MuxQueued>,
    bytes: usize,
    closed: bool,
}

impl MuxInputQueue {
    fn next_batch(&mut self) -> Vec<MuxQueued> {
        let mut batch = Vec::new();
        let mut bytes = 0;
        while let Some(f) = self.items.front() {
            if batch.len() >= MAX_INPUT_ITEMS
                || (!batch.is_empty() && bytes + f.size() > MAX_INPUT_BATCH)
            {
                break;
            }
            bytes += f.size();
            batch.push(self.items.pop_front().unwrap());
        }
        self.bytes = self.bytes.saturating_sub(bytes);
        batch
    }
}

struct MuxInput {
    handle: u32,
    host: String,
    queue: Arc<(Mutex<MuxInputQueue>, Condvar)>,
    cancel: CancelFn,
    session_id: Arc<Mutex<String>>,
    client: RpcClient,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl MuxInput {
    fn start(
        handle: u32,
        target: LinkTarget,
        from: String,
        bus: BusHandle,
        session: String,
        watched: bool,
        w: Writer,
    ) -> anyhow::Result<Arc<Self>> {
        let queue = Arc::new((Mutex::new(MuxInputQueue::default()), Condvar::new()));
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let session_id = Arc::new(Mutex::new(session.clone()));
        let host = target.host.clone();
        let client = bus.client.clone();

        let mut pump = MuxInputPump {
            handle,
            target,
            from,
            bus,
            session,
            session_id: Arc::clone(&session_id),
            watched,
            seq: 0,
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
            host,
            queue,
            cancel,
            session_id,
            client,
            thread: Mutex::new(Some(thread)),
        }))
    }

    fn push_bytes(&self, w: &Writer, bytes: &[u8]) {
        for chunk in bytes.chunks(MAX_INPUT_BATCH) {
            self.push(w, MuxQueued::Bytes(chunk.to_vec()));
        }
    }

    fn push(&self, w: &Writer, q: MuxQueued) {
        let (lock, cv) = &*self.queue;
        let mut queue = lock.lock().unwrap();
        if queue.closed {
            drop(queue);
            match q.req() {
                Some(req) => {
                    let _ = reply_err(w, req, "unavailable", "terminal handle is not live");
                }
                None => {
                    let _ = write_event_error(
                        w,
                        self.handle,
                        "unavailable",
                        "terminal handle is not live",
                    );
                }
            }
            return;
        }
        if queue.items.len() >= MAX_QUEUE_ITEMS || queue.bytes + q.size() > MAX_QUEUE_BYTES {
            drop(queue);
            let msg = format!(
                "input queue exceeded {MAX_QUEUE_BYTES} bytes or {MAX_QUEUE_ITEMS} items: dropped"
            );
            match q.req() {
                Some(req) => {
                    let _ = reply_err(w, req, "input_full", &msg);
                }
                None => {
                    let _ = write_event_error(w, self.handle, "input_full", &msg);
                }
            }
            return;
        }
        queue.bytes += q.size();
        queue.items.push_back(q);
        cv.notify_one();
    }

    fn stop(&self, bridge: &MuxBridge, close_remote: bool) {
        self.stop_offline();
        if close_remote {
            let sid = self.session_id.lock().unwrap().clone();
            if !sid.is_empty() {
                bridge.enqueue_close(
                    self.client.clone(),
                    self.host.clone(),
                    CloseTarget::Input(sid),
                );
            }
        }
    }

    fn stop_offline(&self) {
        self.cancel.cancel();
        {
            let (lock, cv) = &*self.queue;
            lock.lock().unwrap().closed = true;
            cv.notify_all();
        }
        let thread = self.thread.lock().unwrap().take();
        if let Some(t) = thread {
            let _ = t.join();
        }
    }
}

struct MuxInputPump {
    handle: u32,
    target: LinkTarget,
    from: String,
    bus: BusHandle,
    session: String,
    session_id: Arc<Mutex<String>>,
    watched: bool,
    seq: u64,
    ctx: Context,
    w: Writer,
    queue: Arc<(Mutex<MuxInputQueue>, Condvar)>,
}

impl MuxInputPump {
    fn run(&mut self) {
        let queue = Arc::clone(&self.queue);
        let (lock, cv) = &*queue;
        let mut last = Instant::now();
        loop {
            let mut q = lock.lock().unwrap();
            while q.items.is_empty() && !q.closed {
                if self.watched {
                    // Watched sessions rely on the bridge's viewer liveliness
                    // token; never send 20 s keepalive batches.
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
                answer_unavailable(
                    &self.w,
                    self.handle,
                    &leftover,
                    "terminal handle is not live",
                );
                return;
            }
            let batch = q.next_batch();
            drop(q);
            last = Instant::now();
            self.send_batch(&batch);
        }
    }

    fn send_batch(&mut self, batch: &[MuxQueued]) {
        let items: Vec<InputItem> = batch.iter().map(MuxQueued::to_item).collect();
        self.seq += 1;
        let mut res = self.send_once(self.seq, &items);
        if let Err(e) = &res
            && !self.ctx.is_done()
            && !is_ambiguous(e)
            && format!("{e:#}").contains("no input session")
        {
            res = match self.reopen() {
                Ok(()) => {
                    self.seq += 1;
                    self.send_once(self.seq, &items)
                }
                Err(e) => Err(e),
            };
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

    fn send_once(&self, seq: u64, items: &[InputItem]) -> anyhow::Result<InputSent> {
        let mut unanswered = None;
        for _ in 0..=INPUT_SEND_RETRIES {
            if self.ctx.is_done() {
                anyhow::bail!("terminal handle is not live");
            }
            match self.bus.client.input_send(
                &self.ctx,
                &self.target.host,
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

    fn reopen(&mut self) -> anyhow::Result<()> {
        let opened = self.bus.client.input_open_terminal(
            &self.ctx,
            &self.target.host,
            &self.target.ns,
            &self.target.terminal,
            &self.from,
            &self.bus.viewer_id,
        )?;
        self.session = opened.session.clone();
        *self.session_id.lock().unwrap() = opened.session;
        self.watched = opened.watched;
        self.seq = 0;
        Ok(())
    }

    fn answer(&self, batch: &[MuxQueued], res: &anyhow::Result<InputSent>) {
        let sent = match res {
            Ok(s) => s,
            Err(e) => {
                let msg = sanitize_one_line(&format!("{e:#}"));
                answer_unavailable(&self.w, self.handle, batch, &msg);
                return;
            }
        };
        let mut told = false;
        for (i, q) in batch.iter().enumerate() {
            let (code, msg) = match (&sent.failed, sent.written.get(i)) {
                (_, Some(n)) => {
                    if let Some(req) = q.req() {
                        let _ = write_json(
                            &self.w,
                            ty::REPLY,
                            &json!({"req": req, "ok": true, "written": n}),
                        );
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
                    let _ = reply_err(&self.w, req, &code, &msg);
                }
                None if !told => {
                    told = true;
                    let _ = write_event_error(&self.w, self.handle, &code, &msg);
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

fn answer_unavailable(w: &Writer, handle: u32, items: &[MuxQueued], msg: &str) {
    let mut told = false;
    for q in items {
        match q.req() {
            Some(req) => {
                let _ = reply_err(w, req, "unavailable", msg);
            }
            None if !told => {
                told = true;
                let _ = write_event_error(w, handle, "unavailable", msg);
            }
            None => {}
        }
    }
}

fn answer_not_sent(w: &Writer, handle: u32, items: &[MuxQueued], why: &str) {
    let msg = format!(
        "not sent: an earlier batch failed ({why}), and what was typed behind it was dropped"
    );
    let mut told = false;
    for q in items {
        match q.req() {
            Some(req) => {
                let _ = reply_err(w, req, "not_sent", &msg);
            }
            None if !told => {
                told = true;
                let _ = write_event_error(w, handle, "not_sent", &msg);
            }
            None => {}
        }
    }
}

fn write_event_error(w: &Writer, handle: u32, code: &str, message: &str) -> io::Result<()> {
    let ev = json!({"ev": "error", "code": code, "message": clip(message)});
    write_frame(w, &frame::encode_json(ty::EVENT, handle, &ev))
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
        let (rewritten, saw_closed) = rewrite_mux_frames(&raw, 9, 77, &mut last_exit).unwrap();
        assert!(saw_closed);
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
        assert!(rewrite_mux_frames(&wrong, 9, 77, &mut None).is_err());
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
        assert_eq!(extract_error_instance("terminal \"t1\" not found"), None);
    }
}
