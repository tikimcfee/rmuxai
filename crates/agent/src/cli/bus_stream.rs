//! Local `<bus_dir>/stream.sock` server hosted inside `agent bus run`.
//!
//! Speaks a tiny 1-line JSON selection header over a mode-0600, UID-checked
//! Unix socket (zero Zenoh dependency for local viewers):
//! - `{"op":"dial","host":"H","service":"S"}\n` -> `{"ok":true}\n` then raw
//!   bidirectional bytes (or `{"ok":false,"code":"...","message":"..."}\n` + close).
//! - `{"op":"watch_links"}\n` -> NDJSON `{"ev":"bus",...}` and
//!   `{"ev":"link","host","up","reason"?,"ver"}` events.
//! - `{"op":"probe","reason":"wake|network|manual"}\n` -> `{"ok":true}\n`.
//!
//! Bus reconnection reuses [`super::bus_dir_watch::BusDirWatcher`] (Linux
//! inotify / macOS kqueue, zero timers).

use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use agent_bus::{
    CancelFn, Conn, Context, DEFAULT_RPC_TIMEOUT, LinkTracker, LinkTryRecv, MAX_STREAMS_PER_CALLER,
    MAX_STREAMS_PER_HOST, ResolvedService, STREAM_WINDOW, ServiceResolver, StreamCounts,
    StreamDialError, StreamErrorCode, StreamTarget, StreamTargetConfig,
};
use agent_store::{CommandRecord, Store, Time};
use serde::{Deserialize, Serialize};

use super::bus_dir_watch::{
    BusDirWatcher, LockAttempt, bind_socket_labeled, check_socket_path_len, drain_fd,
    flock_blocking, open_lock_file, try_flock_nonblocking,
};
use super::root::BusConnector;
use super::watch::nonblocking_pipe;

/// Socket filename inside `<data dir>/bus/` served by `agent bus run`
/// (always alongside `bus.sock`).
pub(crate) const BUS_STREAM_SOCKET_FILE: &str = "stream.sock";

/// Advisory flock guarding `stream.sock` across overlapping `agent bus run`
/// restarts so a successor waits on a kernel lock event for the predecessor
/// to unlink `stream.sock` before binding.
pub(crate) const BUS_STREAM_LOCK_FILE: &str = "stream.lock";

/// Maximum byte length of the initial 1-line JSON selection header on `stream.sock`.
const MAX_HEADER_LINE: usize = 4096;

/// Maximum buffered outbound NDJSON bytes for a single `watch_links` client
/// before disconnecting it so a stalled watcher never wastes memory or blocks others.
const MAX_WATCH_OUT_BYTES: usize = 64 * 1024;

/// Returns the absolute path `<bus_dir>/stream.sock`.
pub(crate) fn stream_socket_path(bus_dir: &Path) -> PathBuf {
    let joined = bus_dir.join(BUS_STREAM_SOCKET_FILE);
    if joined.is_absolute() {
        return joined;
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(&joined))
        .unwrap_or(joined)
}

/// Returns the absolute path `<bus_dir>/stream.lock`.
pub(crate) fn stream_lock_path(bus_dir: &Path) -> PathBuf {
    let joined = bus_dir.join(BUS_STREAM_LOCK_FILE);
    if joined.is_absolute() {
        return joined;
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(&joined))
        .unwrap_or(joined)
}

/// Configuration for [`StreamServer`].
pub(crate) struct StreamServerConfig {
    pub own_host: String,
    pub bus_dir: PathBuf,
    pub connect: BusConnector,
    /// Whether this host serves incoming streams (`OP_STREAM` in `--remote-ops`).
    pub serve_target: bool,
    /// Target service resolver (used when `serve_target` is true).
    pub resolver: Option<Arc<dyn ServiceResolver>>,
    pub open_timeout: Duration,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum StreamSockReq {
    Dial {
        host: String,
        service: String,
    },
    WatchLinks,
    Probe {
        #[serde(default)]
        reason: String,
    },
}

#[derive(Serialize)]
struct OkReply {
    ok: bool,
}

#[derive(Serialize)]
struct ErrReply<'a> {
    ok: bool,
    code: &'a str,
    message: &'a str,
}

struct ActiveTarget {
    target: Mutex<Option<(Arc<StreamTarget>, Conn)>>,
}

impl ActiveTarget {
    fn new() -> Self {
        Self {
            target: Mutex::new(None),
        }
    }

    fn set(&self, t: Option<(Arc<StreamTarget>, Conn)>) {
        let old = std::mem::replace(&mut *self.target.lock().unwrap(), t);
        if let Some((prev, conn)) = old {
            prev.stop();
            conn.close();
        }
    }

    fn snapshot(&self) -> Option<Arc<StreamTarget>> {
        self.target
            .lock()
            .unwrap()
            .as_ref()
            .map(|(t, _)| Arc::clone(t))
    }
}

/// Shared handle allowing `agent bus status` to query serving status and live
/// incoming/outgoing stream counts without holding `StreamServer`.
#[derive(Clone)]
pub(crate) struct StreamStatusHandle {
    serving: Arc<AtomicBool>,
    tracker: Arc<LinkTracker>,
    target: Arc<ActiveTarget>,
}

impl StreamStatusHandle {
    pub(crate) fn is_serving(&self) -> bool {
        self.serving.load(Ordering::SeqCst)
    }

    pub(crate) fn counts(&self) -> StreamCounts {
        let target = self.target.snapshot();
        self.tracker.stream_counts(target.as_deref())
    }
}

/// Background `<bus_dir>/stream.sock` server hosted by `agent bus run`.
pub(crate) struct StreamServer {
    status: StreamStatusHandle,
    stop: Arc<AtomicBool>,
    stop_cancel: CancelFn,
    accept_wake_wr: Arc<OwnedFd>,
    session_wake_wr: OwnedFd,
    thread: Option<JoinHandle<()>>,
}

impl StreamServer {
    pub(crate) fn start_with_lock(
        sock_path: &Path,
        lock_path: Option<&Path>,
        cfg: StreamServerConfig,
    ) -> anyhow::Result<Self> {
        check_socket_path_len(sock_path)?;
        let dir = match sock_path.parent() {
            Some(d) if !d.as_os_str().is_empty() => d,
            _ => Path::new("."),
        };
        agent_termd::check_socket_dir(dir).map_err(|e| {
            anyhow::anyhow!(
                "refusing to serve bus stream in {}: {e:#} (make it a directory of yours with mode 0700)",
                dir.display()
            )
        })?;

        let (accept_wake_rd, accept_wake_wr) = nonblocking_pipe()?;
        let accept_wake_wr = Arc::new(accept_wake_wr);
        let (session_wake_rd, session_wake_wr) = nonblocking_pipe()?;
        let stop = Arc::new(AtomicBool::new(false));
        let (stop_ctx, stop_cancel) = Context::with_cancel(&Context::background());
        let tracker = LinkTracker::with_options(
            cfg.own_host.clone(),
            Some(cfg.bus_dir.clone()),
            STREAM_WINDOW,
            cfg.open_timeout,
        );
        let active_target = Arc::new(ActiveTarget::new());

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
                let (listener, socket_file) = bind_socket_labeled(sock_path, "bus stream")?;
                // Perform initial synchronous bus attach if `bus.sock` is already up so
                // `StreamTarget` declares `stream/open/*` and `serves/stream` and
                // `LinkTracker` publishes `bus_up = true` before `start_with_lock` returns.
                // If the bus is not up yet, the session thread parks on `BusDirWatcher`
                // and connects when it appears.
                let initial = try_open_session(&cfg, &active_target);
                let (ready_tx, ready_rx) = if initial.is_some() {
                    let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
                    (Some(tx), Some(rx))
                } else {
                    (None, None)
                };
                let serving = Arc::new(AtomicBool::new(true));
                let status = StreamStatusHandle {
                    serving: Arc::clone(&serving),
                    tracker: Arc::clone(&tracker),
                    target: Arc::clone(&active_target),
                };

                let stop_cl = Arc::clone(&stop);
                let serving_cl = Arc::clone(&serving);
                let tracker_cl = Arc::clone(&tracker);
                let target_cl = Arc::clone(&active_target);
                let accept_wake_wr_cl = Arc::clone(&accept_wake_wr);
                let stop_ctx_cl = stop_ctx.clone();
                let thread = std::thread::Builder::new()
                    .name("bus-stream-srv".into())
                    .spawn(move || {
                        run_stream_server(
                            listener,
                            cfg,
                            initial,
                            ready_tx,
                            tracker_cl,
                            target_cl,
                            accept_wake_rd,
                            accept_wake_wr_cl,
                            session_wake_rd,
                            stop_cl,
                            stop_ctx_cl,
                        );
                        serving_cl.store(false, Ordering::SeqCst);
                        // Unlink stream.sock BEFORE releasing stream.lock so a waiting
                        // successor never observes our stale socket path.
                        drop(socket_file);
                        drop(lock_file);
                    })
                    .map_err(|e| {
                        active_target.set(None);
                        anyhow::anyhow!("spawning bus stream server thread: {e}")
                    })?;
                if let Some(rx) = ready_rx {
                    let _ = rx.recv();
                }
                Ok(Self {
                    status,
                    stop,
                    stop_cancel,
                    accept_wake_wr,
                    session_wake_wr,
                    thread: Some(thread),
                })
            }
            Some((lp, LockAttempt::Contended(lock_file))) => {
                eprintln!(
                    "agent bus: waiting for previous stream server on {} to release {}",
                    sock_path.display(),
                    lp.display()
                );
                let (acq_rd, acq_wr) = nonblocking_pipe()?;
                let serving = Arc::new(AtomicBool::new(false));
                let status = StreamStatusHandle {
                    serving: Arc::clone(&serving),
                    tracker: Arc::clone(&tracker),
                    target: Arc::clone(&active_target),
                };
                let stop_waiter = Arc::clone(&stop);
                let stop_main = Arc::clone(&stop);
                let serving_cl = Arc::clone(&serving);
                let tracker_cl = Arc::clone(&tracker);
                let target_cl = Arc::clone(&active_target);
                let sock_owned = sock_path.to_path_buf();
                let accept_wake_wr_cl = Arc::clone(&accept_wake_wr);
                let acquired_slot: Arc<Mutex<(bool, Option<std::fs::File>)>> =
                    Arc::new(Mutex::new((false, None)));
                let slot_waiter = Arc::clone(&acquired_slot);

                let waiter = std::thread::Builder::new()
                    .name("bus-stream-lock".into())
                    .spawn(move || {
                        if flock_blocking(&lock_file).is_ok() {
                            let mut guard = slot_waiter.lock().unwrap();
                            if !guard.0 && !stop_waiter.load(Ordering::SeqCst) {
                                guard.1 = Some(lock_file);
                            }
                        }
                        let b = [1u8];
                        // SAFETY: non-blocking 1-byte write to owned wake pipe.
                        let _ = unsafe { libc::write(acq_wr.as_raw_fd(), b.as_ptr().cast(), 1) };
                        drop(acq_wr);
                    })
                    .map_err(|e| anyhow::anyhow!("spawning stream lock waiter thread: {e}"))?;

                let thread = std::thread::Builder::new()
                    .name("bus-stream-srv".into())
                    .spawn(move || {
                        let mut fds = [
                            libc::pollfd {
                                fd: acq_rd.as_raw_fd(),
                                events: libc::POLLIN,
                                revents: 0,
                            },
                            libc::pollfd {
                                fd: accept_wake_rd.as_raw_fd(),
                                events: libc::POLLIN,
                                revents: 0,
                            },
                        ];
                        let mut got_lock = false;
                        while !stop_main.load(Ordering::SeqCst) {
                            // SAFETY: valid 2-element pollfd array for owned pipe fds.
                            let rc = unsafe {
                                libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1)
                            };
                            if rc < 0 {
                                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                                    continue;
                                }
                                break;
                            }
                            if fds[1].revents != 0 {
                                drain_fd(accept_wake_rd.as_raw_fd());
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
                            let mut guard = acquired_slot.lock().unwrap();
                            guard.0 = true;
                            guard.1.take();
                            drop(accept_wake_rd);
                            drop(session_wake_rd);
                            return;
                        }
                        let _ = waiter.join();
                        let lock_file = acquired_slot.lock().unwrap().1.take();
                        let Some(lock_file) = lock_file else {
                            drop(accept_wake_rd);
                            drop(session_wake_rd);
                            return;
                        };
                        let (listener, socket_file) =
                            match bind_socket_labeled(&sock_owned, "bus stream") {
                                Ok(pair) => pair,
                                Err(e) => {
                                    eprintln!(
                                        "agent bus: stream server not started on {}: {e:#}",
                                        sock_owned.display()
                                    );
                                    drop(lock_file);
                                    return;
                                }
                            };
                        let initial = try_open_session(&cfg, &target_cl);
                        serving_cl.store(true, Ordering::SeqCst);
                        run_stream_server(
                            listener,
                            cfg,
                            initial,
                            None,
                            tracker_cl,
                            target_cl,
                            accept_wake_rd,
                            accept_wake_wr_cl,
                            session_wake_rd,
                            stop_main,
                            stop_ctx,
                        );
                        serving_cl.store(false, Ordering::SeqCst);
                        drop(socket_file);
                        drop(lock_file);
                    })
                    .map_err(|e| anyhow::anyhow!("spawning bus stream server thread: {e}"))?;

                Ok(Self {
                    status,
                    stop,
                    stop_cancel,
                    accept_wake_wr,
                    session_wake_wr,
                    thread: Some(thread),
                })
            }
        }
    }

    pub(crate) fn status_handle(&self) -> StreamStatusHandle {
        self.status.clone()
    }

    #[cfg(test)]
    pub(crate) fn counts(&self) -> StreamCounts {
        self.status.counts()
    }

    /// Stops `stream.sock`, undeclares `serves/stream`, aborts active streams,
    /// joins all threads, unlinks `stream.sock`, and releases `stream.lock`.
    pub(crate) fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.stop_cancel.cancel();
        let b = [1u8];
        // SAFETY: non-blocking 1-byte writes to owned wake pipes.
        unsafe {
            let _ = libc::write(self.accept_wake_wr.as_raw_fd(), b.as_ptr().cast(), 1);
            let _ = libc::write(self.session_wake_wr.as_raw_fd(), b.as_ptr().cast(), 1);
        }
        self.status.tracker.stop();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for StreamServer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn try_open_session(
    cfg: &StreamServerConfig,
    active_target: &Arc<ActiveTarget>,
) -> Option<(Conn, Conn)> {
    let alive_conn = (cfg.connect)().ok()?;
    let op_conn = match (cfg.connect)() {
        Ok(c) => c,
        Err(_) => {
            alive_conn.close();
            return None;
        }
    };
    if cfg.serve_target
        && let Some(resolver) = &cfg.resolver
    {
        match (cfg.connect)() {
            Ok(target_conn) => {
                let mut tcfg = StreamTargetConfig::new(cfg.own_host.clone());
                tcfg.max_streams_per_host = MAX_STREAMS_PER_HOST;
                tcfg.max_streams_per_caller = MAX_STREAMS_PER_CALLER;
                tcfg.open_timeout = cfg.open_timeout;
                match StreamTarget::start(target_conn.clone(), tcfg, Arc::clone(resolver)) {
                    Ok(t) => active_target.set(Some((Arc::new(t), target_conn))),
                    Err(e) => {
                        eprintln!("agent bus: stream target not started: {e:#}");
                        target_conn.close();
                        alive_conn.close();
                        op_conn.close();
                        return None;
                    }
                }
            }
            Err(_) => {
                alive_conn.close();
                op_conn.close();
                return None;
            }
        }
    }
    Some((alive_conn, op_conn))
}

#[allow(clippy::too_many_arguments)]
fn run_stream_server(
    listener: UnixListener,
    cfg: StreamServerConfig,
    initial_session: Option<(Conn, Conn)>,
    mut initial_ready: Option<std::sync::mpsc::SyncSender<()>>,
    tracker: Arc<LinkTracker>,
    active_target: Arc<ActiveTarget>,
    accept_wake_rd: OwnedFd,
    accept_wake_wr: Arc<OwnedFd>,
    session_wake_rd: OwnedFd,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
) {
    let _ = listener.set_nonblocking(true);

    // 1. Spawn bus session & BusDirWatcher reconnect thread.
    let bus_dir = cfg.bus_dir.clone();
    let tracker_sess = Arc::clone(&tracker);
    let target_sess = Arc::clone(&active_target);
    let stop_sess = Arc::clone(&stop);
    let stop_ctx_sess = stop_ctx.clone();
    let session_thread = std::thread::Builder::new()
        .name("bus-stream-session".into())
        .spawn(move || {
            let mut pending = initial_session;
            let mut watcher = BusDirWatcher::open(&bus_dir);
            while !stop_sess.load(Ordering::SeqCst) {
                let pair = match pending.take() {
                    Some(p) => Some(p),
                    None => {
                        initial_ready.take();
                        drain_fd(session_wake_rd.as_raw_fd());
                        if stop_sess.load(Ordering::SeqCst) {
                            break;
                        }
                        watcher.refresh(&bus_dir);
                        try_open_session(&cfg, &target_sess)
                    }
                };
                if let Some((alive_conn, op_conn)) = pair {
                    let ready = initial_ready.take();
                    let _ = tracker_sess.run_session_with_ready(
                        alive_conn.clone(),
                        op_conn.clone(),
                        &stop_ctx_sess,
                        move || {
                            if let Some(tx) = ready {
                                let _ = tx.try_send(());
                            }
                        },
                    );
                    // Session ended (bus dropped or stopping): stop target cleanly.
                    target_sess.set(None);
                    alive_conn.close();
                    op_conn.close();
                    if stop_sess.load(Ordering::SeqCst) {
                        break;
                    }
                    watcher = BusDirWatcher::open(&bus_dir);
                    continue;
                }
                if stop_sess.load(Ordering::SeqCst) {
                    break;
                }
                watcher.wait_or_wake(session_wake_rd.as_raw_fd(), &stop_sess);
            }
            target_sess.set(None);
            drop(session_wake_rd);
        })
        .ok();

    // 2. Accept loop on `stream.sock` (event-driven poll(2), zero timers).
    // Hold one spare fd (`/dev/null`) for the EMFILE/ENFILE reserve-fd trick
    // when no active `stream.sock` connection exists to wake a paused accept.
    let conn_state = Arc::new((Mutex::new(0usize), Condvar::new()));
    let conn_close_seq = Arc::new(AtomicU64::new(0));
    run_accept_loop(
        &listener,
        &accept_wake_rd,
        &stop,
        &conn_state,
        &conn_close_seq,
        AcceptLoopHooks {
            accept_fn: |ln: &UnixListener| ln.accept(),
            open_reserve: || std::fs::File::open("/dev/null").ok(),
            on_accept: |sock| {
                spawn_conn_handler(
                    sock,
                    Arc::clone(&tracker),
                    Arc::clone(&stop),
                    stop_ctx.clone(),
                    Arc::clone(&conn_state),
                    Arc::clone(&conn_close_seq),
                    Arc::clone(&accept_wake_wr),
                );
            },
            on_poll: || {},
        },
    );

    drop(listener);
    drop(accept_wake_rd);

    // Stop tracker & target before joining connections so every dial, watch_links,
    // and active pump exits immediately.
    active_target.set(None);
    tracker.stop();
    if let Some(t) = session_thread {
        let _ = t.join();
    }
    let (lock, cv) = &*conn_state;
    let mut active = lock.lock().unwrap();
    while *active > 0 {
        active = cv.wait(active).unwrap();
    }
}

struct AcceptLoopHooks<A, R, H, P> {
    accept_fn: A,
    open_reserve: R,
    on_accept: H,
    on_poll: P,
}

fn run_accept_loop<A, R, H, P>(
    listener: &UnixListener,
    accept_wake_rd: &OwnedFd,
    stop: &AtomicBool,
    conn_state: &Arc<(Mutex<usize>, Condvar)>,
    conn_close_seq: &AtomicU64,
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
            // Retry reopening the reserve fd on every accept-wake when missing,
            // and resume a paused accept loop when either the spare reopens or
            // an active connection has closed.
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
                            eprintln!("agent bus: stream.sock accept hit fd limit ({e})");
                        }
                        let active = *conn_state.0.lock().unwrap();
                        if active > 0 {
                            // Pause accepting until an active stream or watcher
                            // closes and writes to `accept_wake_wr`.
                            accept_paused = true;
                            fds[0].fd = -1;
                        } else if let Some(spare) = reserve_fd.take() {
                            // No active `stream.sock` connections exist to wake a
                            // pause: drop the spare fd, accept + reject with an
                            // error line, close, and try to reopen the spare fd.
                            drop(spare);
                            if let Ok((sock, _)) = (hooks.accept_fn)(listener) {
                                if agent_termd::verify_peer_creds(&sock).is_ok()
                                    && configure_nosigpipe(&sock).is_ok()
                                {
                                    let _ = send_nosigpipe(
                                        &sock,
                                        br#"{"ok":false,"code":"too_many","message":"too many open files on bus stream server"}"#,
                                    );
                                    let _ = send_nosigpipe(&sock, b"\n");
                                }
                                drop(sock);
                            }
                            reserve_fd = (hooks.open_reserve)();
                            if reserve_fd.is_none() {
                                // Spare reopen failed under fd pressure: pause
                                // accepting until a wake reopens the spare or a
                                // connection closes so EMFILE never busy-spins.
                                accept_paused = true;
                                fds[0].fd = -1;
                            }
                        } else {
                            // No active connections and no spare fd: pause anyway
                            // so poll(2) parks on accept_wake_rd instead of
                            // busy-spinning on EMFILE.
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

fn spawn_conn_handler(
    sock: UnixStream,
    tracker: Arc<LinkTracker>,
    stop: Arc<AtomicBool>,
    stop_ctx: Context,
    conn_state: Arc<(Mutex<usize>, Condvar)>,
    conn_close_seq: Arc<AtomicU64>,
    accept_wake_wr: Arc<OwnedFd>,
) {
    {
        let mut n = conn_state.0.lock().unwrap();
        *n += 1;
    }
    let state_cl = Arc::clone(&conn_state);
    let close_seq_cl = Arc::clone(&conn_close_seq);
    let wake_cl = Arc::clone(&accept_wake_wr);
    if std::thread::Builder::new()
        .name("bus-stream-conn".into())
        .spawn(move || {
            struct ConnGuard(Arc<(Mutex<usize>, Condvar)>, Arc<AtomicU64>, Arc<OwnedFd>);
            impl Drop for ConnGuard {
                fn drop(&mut self) {
                    let mut n = self.0.0.lock().unwrap();
                    *n = n.saturating_sub(1);
                    if *n == 0 {
                        self.0.1.notify_all();
                    }
                    drop(n);
                    self.1.fetch_add(1, Ordering::Release);
                    let b = [1u8];
                    // SAFETY: non-blocking 1-byte write to owned wake pipe so
                    // an EMFILE/ENFILE-paused accept loop resumes on close.
                    let _ = unsafe { libc::write(self.2.as_raw_fd(), b.as_ptr().cast(), 1) };
                }
            }
            let _guard = ConnGuard(state_cl, close_seq_cl, wake_cl);
            handle_stream_conn(sock, &tracker, &stop, &stop_ctx);
        })
        .is_err()
    {
        let mut n = conn_state.0.lock().unwrap();
        *n = n.saturating_sub(1);
        if *n == 0 {
            conn_state.1.notify_all();
        }
        drop(n);
        conn_close_seq.fetch_add(1, Ordering::Release);
        let b = [1u8];
        // SAFETY: non-blocking 1-byte write to owned wake pipe.
        let _ = unsafe { libc::write(accept_wake_wr.as_raw_fd(), b.as_ptr().cast(), 1) };
    }
}

fn configure_nosigpipe(sock: &UnixStream) -> io::Result<()> {
    sock.set_nonblocking(true)?;
    #[cfg(target_os = "macos")]
    {
        let on: libc::c_int = 1;
        // SAFETY: valid sockopt on owned UnixStream fd.
        let rc = unsafe {
            libc::setsockopt(
                sock.as_raw_fd(),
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
    Ok(())
}

fn send_nosigpipe(sock: &UnixStream, buf: &[u8]) -> io::Result<usize> {
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_DONTWAIT;
    // SAFETY: valid open fd and slice.
    let n = unsafe { libc::send(sock.as_raw_fd(), buf.as_ptr().cast(), buf.len(), flags) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// Writes a short JSON response line non-blockingly, waking on `POLLOUT` or
/// `stop_wake_rd` (zero timers, zero SIGPIPE).
fn write_reply_line(sock: &UnixStream, line: &[u8], stop_rd: RawFd, stop: &AtomicBool) -> bool {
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

fn write_ok_line(sock: &UnixStream, stop_rd: RawFd, stop: &AtomicBool) -> bool {
    let mut bytes = serde_json::to_vec(&OkReply { ok: true }).unwrap();
    bytes.push(b'\n');
    write_reply_line(sock, &bytes, stop_rd, stop)
}

fn write_err_line(
    sock: &UnixStream,
    code: StreamErrorCode,
    message: &str,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    let clean_msg = agent_base::util::sanitize_terminal(message);
    let mut bytes = serde_json::to_vec(&ErrReply {
        ok: false,
        code: code.as_str(),
        message: &clean_msg,
    })
    .unwrap_or_else(|_| br#"{"ok":false,"code":"bad_request","message":"encode error"}"#.to_vec());
    bytes.push(b'\n');
    let _ = write_reply_line(sock, &bytes, stop_rd, stop);
}

enum HeaderRead {
    Line { line: Vec<u8>, leftover: Vec<u8> },
    TooLong,
    Closed,
}

/// Reads the initial `\n`-terminated JSON header up to [`MAX_HEADER_LINE`]
/// bytes without losing any bytes pipelined after `\n`, wakeable immediately on
/// `stop_rd`.
fn read_header_line(sock: &UnixStream, stop_rd: RawFd, stop: &AtomicBool) -> HeaderRead {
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
                if buf.len() + pos > MAX_HEADER_LINE {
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
            if buf.len() + chunk.len() > MAX_HEADER_LINE {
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

fn handle_stream_conn(
    sock: UnixStream,
    tracker: &Arc<LinkTracker>,
    stop: &Arc<AtomicBool>,
    stop_ctx: &Context,
) {
    if configure_nosigpipe(&sock).is_err() {
        return;
    }
    let Ok((stop_rd, stop_wr)) = nonblocking_pipe() else {
        return;
    };
    let stop_wr_fd = Arc::new(stop_wr);
    let wr_cl = Arc::clone(&stop_wr_fd);
    let _on_stop = stop_ctx.on_done(move || {
        let b = [1u8];
        // SAFETY: non-blocking 1-byte write to owned wake pipe.
        let _ = unsafe { libc::write(wr_cl.as_raw_fd(), b.as_ptr().cast(), 1) };
    });

    let (line, leftover) = match read_header_line(&sock, stop_rd.as_raw_fd(), stop) {
        HeaderRead::Line { line, leftover } => (line, leftover),
        HeaderRead::TooLong => {
            write_err_line(
                &sock,
                StreamErrorCode::BadRequest,
                "header line exceeds 4096 bytes",
                stop_rd.as_raw_fd(),
                stop,
            );
            return;
        }
        HeaderRead::Closed => return,
    };

    let req: StreamSockReq = match serde_json::from_slice(&line) {
        Ok(r) => r,
        Err(e) => {
            write_err_line(
                &sock,
                StreamErrorCode::BadRequest,
                &format!("invalid stream.sock request: {e}"),
                stop_rd.as_raw_fd(),
                stop,
            );
            return;
        }
    };

    match req {
        StreamSockReq::Dial { host, service } => match tracker.open(&host, &service) {
            Ok(opened) => {
                if !write_ok_line(&sock, stop_rd.as_raw_fd(), stop) {
                    drop(opened);
                    return;
                }
                drop(_on_stop);
                drop(stop_rd);
                drop(stop_wr_fd);
                let _ = opened.run_pump(sock, leftover);
            }
            Err(e) => {
                write_err_line(&sock, e.code, &e.message, stop_rd.as_raw_fd(), stop);
            }
        },
        StreamSockReq::Probe { reason } => match tracker.probe(&reason) {
            Ok(()) => {
                let _ = write_ok_line(&sock, stop_rd.as_raw_fd(), stop);
            }
            Err(e) => {
                write_err_line(&sock, e.code, &e.message, stop_rd.as_raw_fd(), stop);
            }
        },
        StreamSockReq::WatchLinks => {
            serve_watch_links(sock, tracker, stop_rd.as_raw_fd(), stop);
        }
    }
}

/// Portable write-side-closed check distinguishing a client's write half-close
/// (`shutdown(SHUT_WR)`) from a full peer `close()` (which closes the peer's
/// read side too). Mirrors `agent-bus`'s stream pump probe:
/// - Non-blocking 0-byte `send()` returns `EPIPE` / `ECONNRESET` on Linux when
///   the peer closed its read side.
/// - On macOS/BSD, XNU `send(0)` can return `Ok(0)` even on a closed Unix peer
///   socket, so we fall back to a 0-timeout `kqueue` `EVFILT_WRITE` `EV_EOF`
///   probe (`SBS_CANTSENDMORE`, set strictly on full close and never `SHUT_WR`).
fn is_peer_write_closed(sock: &UnixStream) -> bool {
    if let Err(e) = send_nosigpipe(sock, &[])
        && matches!(e.raw_os_error(), Some(libc::EPIPE | libc::ECONNRESET))
    {
        return true;
    }
    #[cfg(target_os = "macos")]
    {
        // SAFETY: scratch kqueue fd for a 0-timeout EVFILT_WRITE EV_EOF probe.
        let kq_raw = unsafe { libc::kqueue() };
        if kq_raw < 0 {
            return false;
        }
        // SAFETY: freshly created owned kqueue fd.
        let probe_kq = unsafe { <OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(kq_raw) };
        let add = libc::kevent {
            ident: sock.as_raw_fd() as usize,
            filter: libc::EVFILT_WRITE,
            flags: libc::EV_ADD | libc::EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        let mut out = libc::kevent {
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
        // SAFETY: valid kevent structs on owned probe kqueue fd.
        let rc = unsafe { libc::kevent(probe_kq.as_raw_fd(), &add, 1, &mut out, 1, &zero) };
        return rc > 0 && (out.flags & libc::EV_EOF) != 0;
    }
    #[cfg(not(target_os = "macos"))]
    {
        false
    }
}

/// Streams NDJSON `watch_links` events over `sock`, waking event-driven on the
/// subscription wake pipe, socket readability/writability, or `stop_rd`.
fn serve_watch_links(
    sock: UnixStream,
    tracker: &Arc<LinkTracker>,
    stop_rd: RawFd,
    stop: &AtomicBool,
) {
    let sub = tracker.subscribe_links();
    let Some(sub_wake_fd) = sub.wake_fd() else {
        return;
    };
    let mut out_buf: std::collections::VecDeque<(Vec<u8>, usize)> =
        std::collections::VecDeque::new();
    let mut out_bytes: usize = 0;
    let mut read_eof = false;

    loop {
        if stop.load(Ordering::SeqCst) {
            return;
        }
        sub.drain_wake();
        let mut sub_closed = false;
        loop {
            match sub.try_recv_checked() {
                LinkTryRecv::Event(ev) => {
                    if let Ok(mut line) = serde_json::to_vec(&ev) {
                        line.push(b'\n');
                        if out_bytes.saturating_add(line.len()) > MAX_WATCH_OUT_BYTES {
                            // Stalled watcher: disconnect cleanly.
                            return;
                        }
                        out_bytes += line.len();
                        out_buf.push_back((line, 0));
                    }
                }
                LinkTryRecv::Empty => break,
                LinkTryRecv::Closed => {
                    sub_closed = true;
                    break;
                }
            }
        }

        while let Some((chunk, off)) = out_buf.front_mut() {
            match send_nosigpipe(&sock, &chunk[*off..]) {
                Ok(0) => return,
                Ok(n) => {
                    *off += n;
                    out_bytes = out_bytes.saturating_sub(n);
                    if *off >= chunk.len() {
                        out_buf.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => return,
            }
        }

        if sub_closed && out_buf.is_empty() {
            return;
        }
        // Re-check pending wake before parking so no event can be missed (M1).
        if sub.is_wake_pending() {
            continue;
        }

        let mut sock_events: libc::c_short = 0;
        if !read_eof {
            sock_events |= libc::POLLIN;
        }
        if !out_buf.is_empty() {
            sock_events |= libc::POLLOUT;
        }
        // On macOS, XNU keeps POLLHUP asserted after peer `shutdown(SHUT_WR)`
        // even when `events == 0`, so disable `fds[0]` while idle after
        // `read_eof` (the next write catches full close via EPIPE). On Linux,
        // POLLHUP fires only on full close, so keeping `fds[0]` with `events == 0`
        // detects idle full close immediately without spinning.
        #[cfg(target_os = "macos")]
        let sock_fd = if read_eof && out_buf.is_empty() {
            -1
        } else {
            sock.as_raw_fd()
        };
        #[cfg(not(target_os = "macos"))]
        let sock_fd = sock.as_raw_fd();

        let mut fds = [
            libc::pollfd {
                fd: sock_fd,
                events: sock_events,
                revents: 0,
            },
            libc::pollfd {
                fd: sub_wake_fd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        // SAFETY: valid 3-element pollfd array on owned open fds (or -1 on macOS idle read_eof).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if fds[2].revents != 0 {
            return;
        }
        if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
            return;
        }
        if (fds[0].revents & libc::POLLHUP) != 0 {
            if is_peer_write_closed(&sock) {
                return;
            }
            // Peer only half-closed its write side (`shutdown(SHUT_WR)`): stop
            // polling `POLLIN` and keep streaming until a write error or full close.
            read_eof = true;
        }
        if !read_eof && (fds[0].revents & libc::POLLIN) != 0 {
            // Drain any client bytes or detect client EOF.
            let mut scratch = [0u8; 64];
            // SAFETY: non-blocking recv on owned socket fd.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    scratch.as_mut_ptr().cast(),
                    scratch.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n == 0 {
                if is_peer_write_closed(&sock) {
                    return;
                }
                read_eof = true;
            } else if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::WouldBlock && e.kind() != io::ErrorKind::Interrupted {
                    return;
                }
            }
        }
    }
}

/// Target service resolver mapping `termd/<ns>` to the local `g3d-termd`
/// Unix socket for `<ns>`.
///
/// Security invariants:
/// - Static allowlist: only `termd/<ns>` is served; any other service returns
///   `not_found`.
/// - Namespace validation: `<ns>` must pass `validate_termd_name` (1..=64 bytes
///   of `[A-Za-z0-9._-]`) and explicitly must not be `.` or `..`; invalid names
///   return `refused`.
/// - `--non-agent-namespaces`: when off, only namespaces allowed by
///   [`agent_service::AgentService::is_allowed_agent_namespace`] are served;
///   other valid namespaces return `refused`.
/// - Socket security: delegates to [`agent_termd::dial_raw_socket`] (parent dir
///   `O_NOFOLLOW` + owner UID + mode `0700`, bounded non-blocking connect, and
///   kernel peer UID verification). Missing sockets return `not_found`; unsafe
///   directories or peer UID mismatches return `refused`.
/// - Audit: records stream open and close (verified caller, service, close
///   reason, duration) in `command_log` (best effort), never stream bytes.
pub(crate) struct TermdServiceResolver {
    own_host: String,
    serve_non_agent_namespaces: bool,
    svc: Arc<agent_service::AgentService>,
    build_id: String,
    on_history: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl TermdServiceResolver {
    pub(crate) fn new(
        own_host: String,
        serve_non_agent_namespaces: bool,
        svc: Arc<agent_service::AgentService>,
    ) -> Self {
        let build_id = svc.build_id().to_string();
        Self {
            own_host,
            serve_non_agent_namespaces,
            svc,
            build_id,
            on_history: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_build_id(mut self, build_id: String) -> Self {
        self.build_id = build_id;
        self
    }

    pub(crate) fn with_on_history(mut self, on_history: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.on_history = Some(on_history);
        self
    }

    fn log_command(
        store: &Store,
        host: &str,
        build_id: &str,
        on_history: Option<&(dyn Fn() + Send + Sync)>,
        args: Vec<String>,
        took: Duration,
    ) {
        let mut rec = CommandRecord {
            started_at: Time::now(),
            duration_ms: took.as_millis() as i64,
            host: host.to_owned(),
            args,
            build: build_id.to_owned(),
            ..Default::default()
        };
        if store.log_command(&mut rec).is_ok()
            && let Some(cb) = on_history
        {
            cb();
        }
    }
}

impl ServiceResolver for TermdServiceResolver {
    fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
        let Some(ns) = service.strip_prefix("termd/") else {
            return Err(StreamDialError::new(
                StreamErrorCode::NotFound,
                format!("unknown stream service {service:?} (only termd/<ns> is served)"),
            ));
        };
        if ns.is_empty() || ns == "." || ns == ".." {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!("invalid termd namespace {ns:?}"),
            ));
        }
        if let Err(e) = agent_base::config::validate_termd_name("termd namespace", ns) {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!("{e:#}"),
            ));
        }
        if !self.serve_non_agent_namespaces && !self.svc.is_allowed_agent_namespace(ns) {
            return Err(StreamDialError::new(
                StreamErrorCode::Refused,
                format!(
                    "termd namespace {ns:?} is not served on {} (--non-agent-namespaces is off; run `agent bus restart --non-agent-namespaces on`)",
                    self.own_host
                ),
            ));
        }

        let sock_path = agent_termd::socket_path(ns);
        let stream = match agent_termd::dial_raw_socket(&sock_path) {
            Ok(s) => s,
            Err(err) if agent_termd::is_not_running(&err) => {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    format!("termd namespace {ns:?} is not running on {}", self.own_host),
                ));
            }
            Err(err) => {
                // Keep detailed local filesystem error on this host's stderr;
                // never leak local socket paths to the remote caller.
                eprintln!("agent bus: refusing termd namespace {ns:?} from {caller}: {err:#}");
                return Err(StreamDialError::new(
                    StreamErrorCode::Refused,
                    format!(
                        "termd namespace {ns:?} refused on {} (unsafe socket directory or peer credential mismatch)",
                        self.own_host
                    ),
                ));
            }
        };

        let from = if caller.is_empty() { "remote" } else { caller };
        Self::log_command(
            self.svc.storage(),
            &self.own_host,
            &self.build_id,
            self.on_history.as_deref(),
            vec![
                "stream".into(),
                "open".into(),
                service.to_owned(),
                "--from".into(),
                from.to_owned(),
            ],
            Duration::ZERO,
        );

        let store = Arc::clone(self.svc.storage());
        let host = self.own_host.clone();
        let build_id = self.build_id.clone();
        let on_history = self.on_history.clone();
        let service_owned = service.to_owned();
        let from_owned = from.to_owned();
        let on_close = Some(Box::new(move |why: &str, took: Duration| {
            Self::log_command(
                &store,
                &host,
                &build_id,
                on_history.as_deref(),
                vec![
                    "stream".into(),
                    "close".into(),
                    service_owned.clone(),
                    "--from".into(),
                    from_owned.clone(),
                    "--why".into(),
                    why.to_owned(),
                ],
                took,
            );
        }) as agent_bus::stream::StreamCloseHook);

        Ok(ResolvedService { stream, on_close })
    }
}

/// Formats active stream counts beside `stream: serving (<sock>)` in `agent bus status`.
pub(crate) fn format_stream_counts(counts: &StreamCounts) -> String {
    let mut parts = vec![format!(
        "active: {} in, {} out",
        counts.incoming, counts.outgoing
    )];
    if !counts.by_caller.is_empty() {
        let items: Vec<String> = counts
            .by_caller
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        parts.push(format!("by_caller: {}", items.join(", ")));
    }
    if !counts.by_host.is_empty() {
        let items: Vec<String> = counts
            .by_host
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        parts.push(format!("by_host: {}", items.join(", ")));
    }
    parts.join("; ")
}

/// Default `StreamServerConfig::open_timeout`.
pub(crate) const DEFAULT_STREAM_OPEN_TIMEOUT: Duration = DEFAULT_RPC_TIMEOUT;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::Shutdown;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::mpsc;

    use agent_bus::{
        DaemonConfig, ResolvedService, StreamDialError, connect_local, init_identity,
        installed_busd, start_daemon, subject_alive, trust_peer,
    };

    const TEST_TIMEOUT: Duration = Duration::from_secs(10);

    type ResolveFn =
        Box<dyn Fn(&str, &str) -> Result<ResolvedService, StreamDialError> + Send + Sync>;

    struct FnResolver(ResolveFn);
    impl ServiceResolver for FnResolver {
        fn connect(&self, caller: &str, service: &str) -> Result<ResolvedService, StreamDialError> {
            (self.0)(caller, service)
        }
    }

    fn short_tempdir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("bs-")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    fn read_json_line_desc(r: &mut BufReader<UnixStream>, desc: &str) -> serde_json::Value {
        let mut line = String::new();
        let n = r
            .read_line(&mut line)
            .unwrap_or_else(|e| panic!("reading JSON line ({desc}): {e}"));
        assert!(n > 0, "unexpected EOF waiting for JSON line ({desc})");
        serde_json::from_str(line.trim())
            .unwrap_or_else(|e| panic!("bad JSON ({desc}) {line:?}: {e}"))
    }

    fn read_json_line(r: &mut BufReader<UnixStream>) -> serde_json::Value {
        read_json_line_desc(r, "reply")
    }

    fn wait_watch_event(
        r: &mut BufReader<UnixStream>,
        pred: impl Fn(&serde_json::Value) -> bool,
        desc: &str,
    ) -> serde_json::Value {
        r.get_ref()
            .set_read_timeout(Some(TEST_TIMEOUT))
            .expect("set_read_timeout");
        loop {
            let v = read_json_line_desc(r, desc);
            if pred(&v) {
                return v;
            }
        }
    }

    fn make_connector(dir: PathBuf, host: String) -> BusConnector {
        Arc::new(move || connect_local(&dir, &host))
    }

    #[test]
    fn stream_sock_dial_watch_links_probe_and_errors() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let leaf_lock = stream_lock_path(leaf_dir.path());

        let echo_resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(|_c, svc| {
            if svc != "echo" {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    format!("unknown service {svc}"),
                ));
            }
            let (bus_end, mut svc_end) = UnixStream::pair().unwrap();
            std::thread::spawn(move || {
                let mut b = [0u8; 4096];
                while let Ok(n) = svc_end.read(&mut b) {
                    if n == 0 || svc_end.write_all(&b[..n]).is_err() {
                        break;
                    }
                }
            });
            Ok(ResolvedService {
                stream: bus_end,
                on_close: None,
            })
        })));

        let mut leaf_srv = StreamServer::start_with_lock(
            &leaf_sock,
            Some(&leaf_lock),
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        // Socket must be mode 0600.
        let mode = std::fs::symlink_metadata(&leaf_sock)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        // Start watch_links client BEFORE hub comes up.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        let first = wait_watch_event(&mut watch_r, |v| v["ev"] == "bus", "initial bus ev");
        assert_eq!(first["up"], true);

        // Bad JSON and oversize line return bad_request cleanly.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.write_all(b"not-json\n").unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false);
            assert_eq!(rep["code"], "bad_request");
        }
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            let big = vec![b'a'; MAX_HEADER_LINE + 16];
            s.write_all(&big).unwrap();
            s.write_all(b"\n").unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false);
            assert_eq!(rep["code"], "bad_request");
        }

        // Self-dial -> local; unknown host -> no_host; offline trusted host -> host_offline.
        for (host, want) in [
            ("leaf", "local"),
            ("ghost", "no_host"),
            ("hub", "host_offline"),
        ] {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            writeln!(
                s,
                "{{\"op\":\"dial\",\"host\":\"{host}\",\"service\":\"echo\"}}"
            )
            .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], false, "host={host}: {rep}");
            assert_eq!(rep["code"], want, "host={host}: {rep}");
        }

        // Probe returns ok.
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.write_all(b"{\"op\":\"probe\",\"reason\":\"manual\"}\n")
                .unwrap();
            let mut r = BufReader::new(s);
            let rep = read_json_line(&mut r);
            assert_eq!(rep["ok"], true, "{rep}");
        }

        // Bring up hub's StreamServer + alive token -> watch_links reports hub up!
        let mut hub_srv = StreamServer::start_with_lock(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(echo_resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        hub_conn.flush().unwrap();

        let up_ev = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up",
        );
        assert!(up_ev["ver"].as_u64().unwrap() >= 1);
        assert!(up_ev.get("reason").is_none());

        // Dial with pipelined bytes immediately following the JSON header line!
        {
            let mut s = UnixStream::connect(&leaf_sock).unwrap();
            s.write_all(
                b"{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"echo\"}\npipelined-hello\n",
            )
            .unwrap();
            // Read the `{"ok":true}\n` line byte-by-byte so we don't buffer stream bytes.
            let mut hdr = Vec::new();
            let mut b = [0u8; 1];
            loop {
                s.read_exact(&mut b).unwrap();
                if b[0] == b'\n' {
                    break;
                }
                hdr.push(b[0]);
            }
            let rep: serde_json::Value = serde_json::from_slice(&hdr).unwrap();
            assert_eq!(rep["ok"], true, "{rep}");
            let mut echoed = [0u8; 16];
            s.read_exact(&mut echoed).unwrap();
            assert_eq!(&echoed, b"pipelined-hello\n");
            s.write_all(b"second\n").unwrap();
            s.shutdown(Shutdown::Write).unwrap();
            let mut rest = Vec::new();
            s.read_to_end(&mut rest).unwrap();
            assert_eq!(rest, b"second\n");
        }

        // Stop hub_srv while hub's `alive` token is still held -> watch_links
        // reports hub down with reason `not_ready` (not `host_offline`).
        hub_srv.stop();
        let down_ev = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == false,
            "hub link down",
        );
        assert_eq!(down_ev["reason"], "not_ready");
        assert!(down_ev["ver"].as_u64().unwrap() > up_ev["ver"].as_u64().unwrap());

        drop(watch_r);
        leaf_srv.stop();
        assert!(!leaf_sock.exists(), "stream.sock must be unlinked on stop");
        hub_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    /// Client process killed with SIGKILL while holding an open stream (including
    /// while backpressured!) immediately closes the remote service socket.
    #[test]
    fn stream_sock_sigkill_client_closes_remote_socket() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let (svc_tx, svc_rx) = mpsc::channel::<UnixStream>();
        let svc_tx = Arc::new(Mutex::new(svc_tx));
        let resolver: Arc<dyn ServiceResolver> = Arc::new(FnResolver(Box::new(move |_, _| {
            let (bus_end, svc_end) = UnixStream::pair().unwrap();
            svc_tx.lock().unwrap().send(svc_end).unwrap();
            Ok(ResolvedService {
                stream: bus_end,
                on_close: None,
            })
        })));

        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut hub_srv = StreamServer::start_with_lock(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        hub_conn.flush().unwrap();

        let mut leaf_srv = StreamServer::start_with_lock(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        // Wait until leaf sees hub up.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up",
        );

        // Spawn a real child process (python3 or sh) holding a connected stream.sock fd,
        // wait until it prints READY after sending "hi", then SIGKILL it!
        let mut child = std::process::Command::new("python3")
            .arg("-c")
            .arg(
                "import socket, sys\n\
                 s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n\
                 s.connect(sys.argv[1])\n\
                 s.sendall(b'{\"op\":\"dial\",\"host\":\"hub\",\"service\":\"hold\"}\\n')\n\
                 hdr = b''\n\
                 while not hdr.endswith(b'\\n'): hdr += s.recv(1)\n\
                 assert b'\"ok\":true' in hdr, hdr\n\
                 s.sendall(b'hi')\n\
                 sys.stdout.write('READY\\n')\n\
                 sys.stdout.flush()\n\
                 sys.stdin.read()\n",
            )
            .arg(&leaf_sock)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("spawning python3 client for SIGKILL test");

        let mut stdout_r = BufReader::new(child.stdout.take().unwrap());
        let mut ready = String::new();
        stdout_r.read_line(&mut ready).unwrap();
        assert_eq!(ready.trim(), "READY");

        let mut svc_sock = svc_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        let mut hi = [0u8; 2];
        svc_sock.read_exact(&mut hi).unwrap();
        assert_eq!(&hi, b"hi");
        assert_eq!(hub_srv.counts().incoming, 1);
        assert_eq!(leaf_srv.counts().outgoing, 1);

        // Set read timeout BEFORE SIGKILL (macOS returns EINVAL on SO_RCVTIMEO
        // once the peer has closed the Unix socket).
        svc_sock.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();

        // SIGKILL the client process!
        child.kill().unwrap();
        let _ = child.wait();

        // Target service socket must receive EOF immediately!
        let mut eof_buf = [0u8; 16];
        assert_eq!(
            svc_sock.read(&mut eof_buf).unwrap(),
            0,
            "expected EOF on remote socket after client SIGKILL"
        );

        drop(watch_r);
        leaf_srv.stop();
        hub_srv.stop();
        assert_eq!(hub_srv.counts().incoming, 0);
        assert_eq!(leaf_srv.counts().outgoing, 0);
        hub_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    /// Reuses `BusDirWatcher` to detect local `agent-busd` restart without
    /// polling or timers: `watch_links` emits `bus: false`, then `bus: true`
    /// when `agent-busd` restarts.
    #[test]
    fn stream_sock_reconnects_via_bus_dir_watcher_on_bus_restart() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let dir = short_tempdir();
        let _id = init_identity(dir.path(), "solo").unwrap();
        let d1 = start_daemon(DaemonConfig {
            dir: dir.path().to_path_buf(),
            host: "solo".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();

        let sock_path = stream_socket_path(dir.path());
        let mut srv = StreamServer::start_with_lock(
            &sock_path,
            None,
            StreamServerConfig {
                own_host: "solo".into(),
                bus_dir: dir.path().to_path_buf(),
                connect: make_connector(dir.path().to_path_buf(), "solo".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        let mut watch_sock = UnixStream::connect(&sock_path).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        let ev1 = wait_watch_event(&mut watch_r, |v| v["ev"] == "bus", "initial bus up");
        assert_eq!(ev1["up"], true);

        // Shut down local agent-busd -> watch_links emits bus: false.
        d1.shutdown();
        let ev2 = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "bus" && v["up"] == false,
            "bus down after busd shutdown",
        );
        assert_eq!(ev2["up"], false);

        // Restart local agent-busd -> BusDirWatcher wakes and emits bus: true!
        let d2 = start_daemon(DaemonConfig {
            dir: dir.path().to_path_buf(),
            host: "solo".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();
        let ev3 = wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "bus" && v["up"] == true,
            "bus up after busd restart",
        );
        assert_eq!(ev3["up"], true);

        drop(watch_r);
        srv.stop();
        d2.shutdown();
    }

    fn dial_stream_sock(sock_path: &Path, host: &str, service: &str) -> UnixStream {
        let mut s = UnixStream::connect(sock_path).unwrap();
        s.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        s.set_write_timeout(Some(TEST_TIMEOUT)).unwrap();
        writeln!(
            s,
            "{{\"op\":\"dial\",\"host\":\"{host}\",\"service\":\"{service}\"}}"
        )
        .unwrap();
        let mut hdr = Vec::new();
        let mut b = [0u8; 1];
        loop {
            s.read_exact(&mut b).unwrap();
            if b[0] == b'\n' {
                break;
            }
            hdr.push(b[0]);
        }
        let rep: serde_json::Value = serde_json::from_slice(&hdr)
            .unwrap_or_else(|e| panic!("bad dial reply {:?}: {e}", String::from_utf8_lossy(&hdr)));
        assert_eq!(rep["ok"], true, "dial {host}/{service} failed: {rep}");
        s
    }

    #[test]
    fn termd_resolver_allowlist_namespaces_unsafe_dir_and_audit() {
        let guard = agent_termd::testing::setup();
        let db_dir = short_tempdir();
        let cfg = agent_base::config::Config {
            termd_namespace: "agents".into(),
            database_path: db_dir
                .path()
                .join("rmuxai.db")
                .to_string_lossy()
                .into_owned(),
            log_dir: db_dir.path().join("logs").to_string_lossy().into_owned(),
            state_dir: db_dir.path().join("state").to_string_lossy().into_owned(),
            session_prefix: "agent-".into(),
            host: "hub".into(),
            ..Default::default()
        };
        cfg.ensure_dirs().unwrap();
        let store = Arc::new(Store::open(&cfg.database_path).unwrap());
        let termd = Arc::new(
            agent_termd::Client::new(agent_termd::Options {
                namespace: "agents".into(),
                ..Default::default()
            })
            .unwrap(),
        );
        let svc = Arc::new(agent_service::AgentService::new(
            cfg,
            Arc::clone(&store),
            termd,
            Arc::new(agent_backend::new_registry()),
            "test-build",
        ));
        let resolver_off = TermdServiceResolver::new("hub".into(), false, Arc::clone(&svc));
        let resolver_on = TermdServiceResolver::new("hub".into(), true, Arc::clone(&svc));

        // Non-termd services return not_found.
        for bad in ["", "echo", "ssh", "termd", "../bus.sock", "TERMD/agents"] {
            let err = resolver_on.connect("leaf", bad).err().unwrap();
            assert_eq!(
                err.code,
                StreamErrorCode::NotFound,
                "service={bad:?}: {err}"
            );
        }

        // Invalid namespace names (including `.`, `..`, `/`, spaces, >64 chars) return refused.
        let long_ns = format!("termd/{}", "a".repeat(65));
        for bad in [
            "termd/",
            "termd/.",
            "termd/..",
            "termd/a/b",
            "termd/bad name",
            "termd/bad:ns",
            long_ns.as_str(),
        ] {
            let err = resolver_on.connect("leaf", bad).err().unwrap();
            assert_eq!(err.code, StreamErrorCode::Refused, "service={bad:?}: {err}");
        }

        // `--non-agent-namespaces off` refuses non-agent namespaces while allowing agents.
        for ns in ["termd/rs-wall", "termd/default", "termd/wall"] {
            let err = resolver_off.connect("leaf", ns).err().unwrap();
            assert_eq!(err.code, StreamErrorCode::Refused, "service={ns:?}: {err}");
            assert!(
                err.message.contains("--non-agent-namespaces"),
                "expected flag hint in {err}"
            );
        }
        let err = resolver_off.connect("leaf", "termd/agents").err().unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::NotFound,
            "unstarted agents namespace must return not_found, got {err}"
        );

        // A non-default validated namespace is allowed iff a stored agent lives
        // in it; deleting that agent immediately returns to refused.
        let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
        assert_eq!(err.code, StreamErrorCode::Refused, "{err}");
        store
            .create_agent(&agent_store::Agent {
                name: "w".into(),
                session_name: "agent-w".into(),
                backend: "shell".into(),
                namespace: "team-a".into(),
                created_at: Time::now(),
                ..Default::default()
            })
            .unwrap();
        let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::NotFound,
            "stored agent namespace must be allowed (unstarted -> not_found), got {err}"
        );
        store.delete_agent("w").unwrap();
        let err = resolver_off.connect("leaf", "termd/team-a").err().unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::Refused,
            "deleted agent namespace must immediately return refused, got {err}"
        );

        // Unsafe socket directory (mode 0755) must be refused without leaking
        // local socket paths to the remote caller.
        std::fs::set_permissions(guard.dir(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let err = resolver_on.connect("leaf", "termd/agents").err().unwrap();
        std::fs::set_permissions(guard.dir(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(
            err.code,
            StreamErrorCode::Refused,
            "0755 socket dir must be refused, got {err}"
        );
        let dir_str = guard.dir().to_string_lossy();
        assert!(
            !err.message.contains(dir_str.as_ref()) && !err.message.contains("termd.sock"),
            "resolver error must not leak local socket path: {err}"
        );
    }

    #[test]
    fn stream_sock_e2e_real_g3d_termd_and_command_log() {
        crate::require_termd!();
        let Some(busd) = installed_busd() else {
            return;
        };
        let env = crate::cli::testenv::TestEnv::with_termd();
        let termd = env.termd_ops();
        let ns = termd.namespace().to_string();
        let session = "bs-e2e-term";
        termd
            .create_session(session, &std::collections::HashMap::new())
            .unwrap();

        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let store = Arc::clone(env.ctx.store().unwrap());
        let resolver: Arc<dyn ServiceResolver> = Arc::new(
            TermdServiceResolver::new("hub".into(), true, Arc::clone(env.service()))
                .with_build_id("test-build".into()),
        );
        let hub_sock = stream_socket_path(hub_dir.path());
        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut hub_srv = StreamServer::start_with_lock(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let _hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        hub_conn.flush().unwrap();

        let mut leaf_srv = StreamServer::start_with_lock(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        // Wait via watch_links until leaf sees hub up.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "hub link up",
        );

        let service = format!("termd/{ns}");
        let stream_sock = dial_stream_sock(&leaf_sock, "hub", &service);

        // Speak real g3d-termd wire protocol directly over stream.sock!
        let mut client =
            g3d::Client::handshake(stream_sock, "bus-stream-e2e").expect("g3d handshake");
        assert!(client.welcome.proto[0] >= 1);

        let hub_counts = hub_srv.counts();
        assert_eq!(hub_counts.incoming, 1);
        assert_eq!(hub_counts.by_caller.get("leaf").copied(), Some(1));
        let leaf_counts = leaf_srv.counts();
        assert_eq!(leaf_counts.outgoing, 1);
        assert_eq!(leaf_counts.by_host.get("hub").copied(), Some(1));

        let list: g3d_wire::ListReply = client.request(g3d_wire::Op::List).expect("g3d Op::List");
        assert!(
            list.terminals.iter().any(|t| t.id == session),
            "expected {session} in {:?}",
            list.terminals
        );

        let sub: g3d_wire::SubscribeReply = client
            .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
                id: session.into(),
                mode: g3d_wire::Mode::Raw,
                role: g3d_wire::Role::Attach,
                cols: None,
                rows: None,
                if_vacant: None,
                transient: None,
                lease: None,
                flow: Some(g3d_wire::Flow::Lossy),
                history_rows: Some(100),
                viewport: None,
                state_events: None,
                suspended: None,
                last_created_at: None,
            }))
            .expect("g3d Op::Subscribe");

        let marker = "BUS_STREAM_TERMD_E2E_SECRET_42";
        client
            .input(sub.handle, format!("echo {marker}\n").as_bytes())
            .expect("g3d input");

        let deadline = std::time::Instant::now() + TEST_TIMEOUT;
        let mut seen = Vec::new();
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for PTY output {marker}; got: {:?}",
                String::from_utf8_lossy(&seen)
            );
            let f = client.read_frame().expect("reading g3d frame");
            if matches!(
                f.ty,
                g3d_wire::frame::ty::OUTPUT | g3d_wire::frame::ty::REPAINT
            ) && f.stream == sub.handle
            {
                seen.extend_from_slice(&f.payload);
                if seen.windows(marker.len()).any(|w| w == marker.as_bytes()) {
                    break;
                }
            }
        }

        drop(client);
        // Wait for hub's close audit row to land (after pump tears down on client close).
        agent_base::await_::until("stream close command_log row", || {
            let rows = store
                .list_commands(&agent_store::CommandFilter::default())
                .unwrap_or_default();
            let has_close = rows.iter().any(|r| {
                r.args.len() >= 5
                    && r.args[0] == "stream"
                    && r.args[1] == "close"
                    && r.args[2] == service
                    && r.args[3] == "--from"
                    && r.args[4] == "leaf"
            });
            (format!("rows={}", rows.len()), has_close)
        });

        let rows = store
            .list_commands(&agent_store::CommandFilter::default())
            .unwrap();
        assert!(
            rows.iter().any(|r| {
                r.host == "hub"
                    && r.build == "test-build"
                    && r.args == ["stream", "open", service.as_str(), "--from", "leaf"]
            }),
            "missing stream open audit row in {rows:?}"
        );
        assert!(
            rows.iter()
                .all(|r| !r.args.iter().any(|a| a.contains(marker))),
            "stream payload leaked into command_log: {rows:?}"
        );

        let _ = termd.kill_session(session);
        drop(watch_r);
        leaf_srv.stop();
        hub_srv.stop();
        hub_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }

    /// Two-hop (`leaf-a -> hub -> leaf-b`) real `g3d-termd` open over
    /// `stream.sock` repeated 20 times: as soon as `{"ok":true}\n` arrives,
    /// `leaf-a` writes `HELLO` via `g3d::Client::handshake` and must always
    /// receive `WELCOME` with zero lost first frame or `seq` gap.
    #[test]
    fn stream_sock_two_hop_real_g3d_termd_20_runs() {
        crate::require_termd!();
        let Some(busd) = installed_busd() else {
            return;
        };
        let env = crate::cli::testenv::TestEnv::with_termd();
        let termd = env.termd_ops();
        let ns = termd.namespace().to_string();
        let session = "bs-twohop-term";
        termd
            .create_session(session, &std::collections::HashMap::new())
            .unwrap();

        let hub_dir = short_tempdir();
        let leaf_a_dir = short_tempdir();
        let leaf_b_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_a_id = init_identity(leaf_a_dir.path(), "leaf-a").unwrap();
        let leaf_b_id = init_identity(leaf_b_dir.path(), "leaf-b").unwrap();
        trust_peer(hub_dir.path(), leaf_a_id.public_bundle("")).unwrap();
        trust_peer(hub_dir.path(), leaf_b_id.public_bundle("")).unwrap();

        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        let hub_url = format!("tls://{}", hub_d.leaf_addr());
        trust_peer(leaf_a_dir.path(), hub_id.public_bundle(&hub_url)).unwrap();
        trust_peer(leaf_b_dir.path(), hub_id.public_bundle(&hub_url)).unwrap();

        let leaf_a_d = start_daemon(DaemonConfig {
            dir: leaf_a_dir.path().to_path_buf(),
            host: "leaf-a".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        let leaf_b_d = start_daemon(DaemonConfig {
            dir: leaf_b_dir.path().to_path_buf(),
            host: "leaf-b".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let resolver: Arc<dyn ServiceResolver> = Arc::new(
            TermdServiceResolver::new("leaf-b".into(), true, Arc::clone(env.service()))
                .with_build_id("test-build".into()),
        );
        let leaf_a_sock = stream_socket_path(leaf_a_dir.path());
        let leaf_b_sock = stream_socket_path(leaf_b_dir.path());

        let mut leaf_b_srv = StreamServer::start_with_lock(
            &leaf_b_sock,
            None,
            StreamServerConfig {
                own_host: "leaf-b".into(),
                bus_dir: leaf_b_dir.path().to_path_buf(),
                connect: make_connector(leaf_b_dir.path().to_path_buf(), "leaf-b".into()),
                serve_target: true,
                resolver: Some(resolver),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        let leaf_b_conn = connect_local(leaf_b_dir.path(), "leaf-b").unwrap();
        let _leaf_b_alive = leaf_b_conn.declare_alive(&subject_alive("leaf-b")).unwrap();
        leaf_b_conn.flush().unwrap();

        let mut leaf_a_srv = StreamServer::start_with_lock(
            &leaf_a_sock,
            None,
            StreamServerConfig {
                own_host: "leaf-a".into(),
                bus_dir: leaf_a_dir.path().to_path_buf(),
                connect: make_connector(leaf_a_dir.path().to_path_buf(), "leaf-a".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        let mut watch_sock = UnixStream::connect(&leaf_a_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "leaf-b" && v["up"] == true,
            "leaf-a sees leaf-b up via hub",
        );

        let service = format!("termd/{ns}");
        for run in 0..20 {
            let sock = dial_stream_sock(&leaf_a_sock, "leaf-b", &service);
            let mut client = g3d::Client::handshake(sock, &format!("two-hop-{run}"))
                .unwrap_or_else(|e| panic!("run {run}: HELLO -> WELCOME failed: {e}"));
            let list: g3d_wire::ListReply = client
                .request(g3d_wire::Op::List)
                .unwrap_or_else(|e| panic!("run {run}: Op::List failed: {e}"));
            assert!(
                list.terminals.iter().any(|t| t.id == session),
                "run {run}: missing {session}"
            );
            drop(client);
        }

        let _ = termd.kill_session(session);
        drop(watch_r);
        leaf_a_srv.stop();
        leaf_b_srv.stop();
        leaf_b_conn.close();
        leaf_a_d.shutdown();
        leaf_b_d.shutdown();
        hub_d.shutdown();
    }

    /// L1: when EMFILE hits with `active == 0` and no reserve fd (either the
    /// initial `/dev/null` open failed or the post-reject reopen failed), the
    /// accept loop pauses (`fds[0].fd = -1`) without spinning, retries opening
    /// the spare on each accept-wake, and resumes once the spare reopens or a
    /// connection closes.
    #[test]
    fn emfile_with_no_reserve_fd_pauses_without_spinning_and_resumes_on_reopen_or_close() {
        let dir = short_tempdir();
        let sock_path = dir.path().join("emfile.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        listener.set_nonblocking(true).unwrap();

        let (wake_rd, wake_wr) = nonblocking_pipe().unwrap();
        let wake_wr = Arc::new(wake_wr);
        let poke = |wr: &OwnedFd| {
            let b = [1u8];
            // SAFETY: non-blocking 1-byte write to owned test wake pipe.
            let _ = unsafe { libc::write(wr.as_raw_fd(), b.as_ptr().cast(), 1) };
        };

        let stop = Arc::new(AtomicBool::new(false));
        let conn_state = Arc::new((Mutex::new(0usize), Condvar::new()));
        let conn_close_seq = Arc::new(AtomicU64::new(0));

        // 0 = normal accept, 1 = always EMFILE, 2 = EMFILE once then normal (for spare-drop reject)
        let emfile_mode = Arc::new(AtomicU64::new(1));
        let allow_reserve = Arc::new(AtomicBool::new(false));
        let poll_iters = Arc::new(AtomicU64::new(0));
        let accept_calls = Arc::new(AtomicU64::new(0));

        let (emfile_tx, emfile_rx) = mpsc::channel::<()>();
        let (reserve_tx, reserve_rx) = mpsc::channel::<bool>();
        let (accepted_tx, accepted_rx) = mpsc::channel::<UnixStream>();

        let stop_bg = Arc::clone(&stop);
        let conn_state_bg = Arc::clone(&conn_state);
        let conn_close_seq_bg = Arc::clone(&conn_close_seq);
        let emfile_mode_bg = Arc::clone(&emfile_mode);
        let allow_reserve_bg = Arc::clone(&allow_reserve);
        let poll_iters_bg = Arc::clone(&poll_iters);
        let accept_calls_bg = Arc::clone(&accept_calls);

        let handle = std::thread::spawn(move || {
            run_accept_loop(
                &listener,
                &wake_rd,
                &stop_bg,
                &conn_state_bg,
                &conn_close_seq_bg,
                AcceptLoopHooks {
                    accept_fn: move |ln: &UnixListener| {
                        accept_calls_bg.fetch_add(1, Ordering::SeqCst);
                        match emfile_mode_bg.load(Ordering::SeqCst) {
                            1 => {
                                let _ = emfile_tx.send(());
                                Err(io::Error::from_raw_os_error(libc::EMFILE))
                            }
                            2 => {
                                emfile_mode_bg.store(0, Ordering::SeqCst);
                                let _ = emfile_tx.send(());
                                Err(io::Error::from_raw_os_error(libc::EMFILE))
                            }
                            _ => ln.accept(),
                        }
                    },
                    open_reserve: move || {
                        let ok = allow_reserve_bg.load(Ordering::SeqCst);
                        let res = if ok {
                            std::fs::File::open("/dev/null").ok()
                        } else {
                            None
                        };
                        let _ = reserve_tx.send(res.is_some());
                        res
                    },
                    on_accept: move |sock| {
                        let _ = accepted_tx.send(sock);
                    },
                    on_poll: move || {
                        poll_iters_bg.fetch_add(1, Ordering::SeqCst);
                    },
                },
            );
        });

        // Initial `/dev/null` open fails (`reserve_fd = None`).
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());

        // Case 1: connect client 1 while `active == 0` and no spare fd ->
        // EMFILE pauses accept immediately without spinning.
        let _client1 = UnixStream::connect(&sock_path).unwrap();
        emfile_rx.recv_timeout(TEST_TIMEOUT).unwrap();

        // Two wakes while spare reopen still fails: each tries `open_reserve`
        // once, stays paused, and never calls `accept` again.
        poke(&wake_wr);
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        poke(&wake_wr);
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        assert_eq!(
            accept_calls.load(Ordering::SeqCst),
            1,
            "paused loop must not call accept while spare reopen keeps failing"
        );
        let iters_after_case1 = poll_iters.load(Ordering::SeqCst);
        assert!(
            iters_after_case1 <= 6,
            "accept loop spun under EMFILE without spare fd: poll_iters={iters_after_case1}"
        );

        // Allow spare reopen + clear EMFILE -> wake reopens spare, resumes
        // accept, and accepts the queued client 1.
        allow_reserve.store(true, Ordering::SeqCst);
        emfile_mode.store(0, Ordering::SeqCst);
        poke(&wake_wr);
        assert!(reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        let accepted1 = accepted_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        drop(accepted1);

        // Case 2: loop now holds a spare fd. Fail future spare reopens, inject
        // one EMFILE, and queue client 2 + client 3. Loop drops spare, accepts
        // & rejects client 2 with `too_many`, fails reopen, and pauses without
        // spinning even though client 3 is still queued on the listener.
        allow_reserve.store(false, Ordering::SeqCst);
        emfile_mode.store(2, Ordering::SeqCst);
        let client2 = UnixStream::connect(&sock_path).unwrap();
        let _client3 = UnixStream::connect(&sock_path).unwrap();
        emfile_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());

        client2.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
        let mut r2 = BufReader::new(client2);
        let rej = read_json_line_desc(&mut r2, "EMFILE reserve-fd too_many reply");
        assert_eq!(rej["ok"], false);
        assert_eq!(rej["code"], "too_many");

        let accept_calls_paused = accept_calls.load(Ordering::SeqCst);
        let poll_iters_paused = poll_iters.load(Ordering::SeqCst);
        poke(&wake_wr);
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        assert_eq!(
            accept_calls.load(Ordering::SeqCst),
            accept_calls_paused,
            "must stay paused with client 3 queued while reopen fails"
        );
        assert!(
            poll_iters.load(Ordering::SeqCst) <= poll_iters_paused + 2,
            "accept loop spun after failed spare reopen"
        );

        // Signaling a connection close wakes and resumes accept even while
        // spare reopen still fails, accepting queued client 3.
        conn_close_seq.fetch_add(1, Ordering::Release);
        poke(&wake_wr);
        assert!(!reserve_rx.recv_timeout(TEST_TIMEOUT).unwrap());
        let accepted3 = accepted_rx.recv_timeout(TEST_TIMEOUT).unwrap();
        drop(accepted3);

        stop.store(true, Ordering::SeqCst);
        poke(&wake_wr);
        handle.join().unwrap();
    }

    /// L1: a `watch_links` client that sends its JSON header and half-closes its
    /// write side (`shutdown(SHUT_WR)`) must continue receiving live link events
    /// rather than being disconnected as EOF/POLLHUP.
    #[test]
    fn watch_links_keeps_streaming_after_client_shut_wr() {
        let Some(busd) = installed_busd() else {
            return;
        };
        let hub_dir = short_tempdir();
        let leaf_dir = short_tempdir();
        let hub_id = init_identity(hub_dir.path(), "hub").unwrap();
        let leaf_id = init_identity(leaf_dir.path(), "leaf").unwrap();
        trust_peer(hub_dir.path(), leaf_id.public_bundle("")).unwrap();
        let hub_d = start_daemon(DaemonConfig {
            dir: hub_dir.path().to_path_buf(),
            host: "hub".into(),
            leaf_listen: "127.0.0.1:0".into(),
            remote_ops: None,
            busd_path: Some(busd.clone()),
        })
        .unwrap();
        trust_peer(
            leaf_dir.path(),
            hub_id.public_bundle(&format!("tls://{}", hub_d.leaf_addr())),
        )
        .unwrap();
        let leaf_d = start_daemon(DaemonConfig {
            dir: leaf_dir.path().to_path_buf(),
            host: "leaf".into(),
            leaf_listen: String::new(),
            remote_ops: None,
            busd_path: Some(busd),
        })
        .unwrap();

        let leaf_sock = stream_socket_path(leaf_dir.path());
        let mut leaf_srv = StreamServer::start_with_lock(
            &leaf_sock,
            None,
            StreamServerConfig {
                own_host: "leaf".into(),
                bus_dir: leaf_dir.path().to_path_buf(),
                connect: make_connector(leaf_dir.path().to_path_buf(), "leaf".into()),
                serve_target: false,
                resolver: None,
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();

        // Client sends `watch_links` and immediately half-closes its write side.
        let mut watch_sock = UnixStream::connect(&leaf_sock).unwrap();
        watch_sock.write_all(b"{\"op\":\"watch_links\"}\n").unwrap();
        watch_sock.shutdown(Shutdown::Write).unwrap();
        let mut watch_r = BufReader::new(watch_sock);
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "bus" && v["up"] == true,
            "initial bus up after client SHUT_WR",
        );

        // Bring `hub` alive + serving stream AFTER client's SHUT_WR; the half-closed
        // watcher must still receive both the `up: true` and `up: false` transitions.
        let hub_conn = connect_local(hub_dir.path(), "hub").unwrap();
        let mut hub_alive = hub_conn.declare_alive(&subject_alive("hub")).unwrap();
        hub_conn.flush().unwrap();
        let hub_sock = stream_socket_path(hub_dir.path());
        let mut hub_srv = StreamServer::start_with_lock(
            &hub_sock,
            None,
            StreamServerConfig {
                own_host: "hub".into(),
                bus_dir: hub_dir.path().to_path_buf(),
                connect: make_connector(hub_dir.path().to_path_buf(), "hub".into()),
                serve_target: true,
                resolver: Some(Arc::new(FnResolver(Box::new(|_, _| {
                    let (a, _b) = UnixStream::pair().unwrap();
                    Ok(ResolvedService {
                        stream: a,
                        on_close: None,
                    })
                })))),
                open_timeout: DEFAULT_STREAM_OPEN_TIMEOUT,
            },
        )
        .unwrap();
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == true,
            "live hub up event after client SHUT_WR",
        );

        hub_alive.undeclare().unwrap();
        hub_conn.flush().unwrap();
        wait_watch_event(
            &mut watch_r,
            |v| v["ev"] == "link" && v["host"] == "hub" && v["up"] == false,
            "live hub down event after client SHUT_WR",
        );

        // Full close on client side lets the watcher handler exit cleanly.
        drop(watch_r);
        hub_srv.stop();
        leaf_srv.stop();
        hub_conn.close();
        leaf_d.shutdown();
        hub_d.shutdown();
    }
}
