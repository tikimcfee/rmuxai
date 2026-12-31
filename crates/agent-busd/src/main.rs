#![recursion_limit = "256"]
//! `agent-busd`: the embedded Zenoh router for one host's agent bus.
//!
//!   agent-busd --dir <bus dir> --host <name> [--listen addr:port]
//!              [--remote-ops a,b,c] [--no-stdio] [--parent-pid N]
//!
//! Local clients connect on the unix socket `<bus dir>/bus.sock`.
//!
//! When ready, it atomically writes `bus.url`, `busd.links` and `busd.ready` in
//! `--dir`, and (unless `--no-stdio` is given) prints one JSON line on stdout:
//!
//!   {"pid": N, "client_url": "...", "leaf_addr": "..."}
//!
//! On stdin/stdout (unless `--no-stdio`) it serves `links\n` -> `{"linked": N}\n`,
//! keeps `busd.links` current on Zenoh transport events, answers local round-trip queries on
//! `agent_bus::subject_local(host, "flush")` and `agent_bus::subject_local(host, "probe")`,
//! reloads its trusted peers live on `agent_bus::subject_local(host, "reload_trust")`
//! (`reload.rs`),
//! listens for OS wake and network-change events to probe/redial peer TLS links
//! immediately, and runs until SIGINT, SIGTERM, stdin EOF, or parent exit, removing
//! `bus.url`, `busd.ready`, `busd.links` and `bus.sock` on exit while they are still
//! its own (a newer busd's stay: `agent_bus::remove_owned_runtime_files`).

// A static musl build allocates with mimalloc, as agent does (see its main.rs).
#[cfg(target_env = "musl")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(target_os = "linux")]
#[path = "os_linux.rs"]
mod os_events;
#[cfg(target_os = "macos")]
#[path = "os_macos.rs"]
mod os_events;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
#[path = "os_other.rs"]
mod os_events;
mod parent;
mod probe;
mod reload;

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use agent_bus::dp::{
    DEFAULT_DP_PORT, DataSockServer, DpConfig, DpEndpoint, DpIpcServer, PeerTrustTable,
    data_socket_path, dp_socket_path, peer_dp_addr,
};
use agent_bus::zconfig::{self, RouterSpec};
use agent_bus::{
    BUS_LOG_FILE, BUS_URL_FILE, BUSD_ERR_FILE, BUSD_LINKS_FILE, BUSD_READY_FILE, DISCLAIMED_ENV,
    Identity, LOCAL_PROBE, LOCAL_RELOAD_TRUST, LOCAL_TRUSTED, PeerBundle, RuntimeOwner,
    SingleWriteAppendFile, TrustedPeersResponse, load_identity, load_peers,
    remove_owned_runtime_files, subject_local, validate_host,
};
use serde::Serialize;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;
use zenoh::config::{WhatAmI, ZenohId};
use zenoh::sample::SampleKind;

#[derive(Debug, Clone)]
struct CliArgs {
    dir: PathBuf,
    host: String,
    listen: String,
    remote_ops: Option<Vec<String>>,
    no_stdio: bool,
    parent_pid: i32,
    lease_ms: Option<u64>,
    keep_alive: Option<usize>,
    backoff_init_ms: Option<u64>,
    backoff_max_ms: Option<u64>,
    dp_listen: String,
    dp_port: u16,
    dp_edge: bool,
    dp_gso: Option<bool>,
    dp_connect_timeout_ms: Option<u64>,
    dp_packet_threshold: Option<u32>,
    dp_max_ack_delay_ms: Option<u64>,
    dp_disabled: bool,
}

#[derive(Debug)]
enum ParseOutcome {
    Help,
    Run(Box<CliArgs>),
}

#[derive(Debug)]
struct ParseFailure {
    dir: Option<PathBuf>,
    no_stdio: bool,
    err: anyhow::Error,
}

#[derive(Serialize)]
struct ReadyReply<'a> {
    pid: u32,
    client_url: &'a str,
    leaf_addr: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    dp_addr: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    dp_error: &'a str,
}

#[derive(Serialize)]
struct LinksReply {
    linked: usize,
}

#[derive(Serialize)]
struct ErrorReply<'a> {
    error: &'a str,
}

enum StdinEvent {
    Links,
    Unknown,
    Eof,
}

/// Shared budget for bounded pre-close shutdown steps (`parent_watch`, OS
/// listeners, `probe_task`, and Zenoh listener undeclares) so a stalled hook
/// or framework callback cannot hang `agent-busd` past its stop window.
const SHUTDOWN_STEP_TIMEOUT: Duration = Duration::from_secs(2);

/// Runs one async shutdown step up to `budget`, logging and continuing if it
/// stalls. Returns `true` if `fut` completed within `budget`.
async fn run_shutdown_step<F: std::future::IntoFuture>(
    label: &str,
    budget: Duration,
    fut: F,
) -> bool {
    if tokio::time::timeout(budget, fut.into_future())
        .await
        .is_ok()
    {
        true
    } else {
        tracing::warn!(
            step = label,
            timeout_ms = budget.as_millis() as u64,
            "shutdown step timed out; continuing exit"
        );
        false
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    std::process::exit(run(&args));
}

fn run(args: &[String]) -> i32 {
    let cli = match parse_flags(args) {
        Ok(ParseOutcome::Help) => {
            print_usage(&mut std::io::stdout());
            return 0;
        }
        Ok(ParseOutcome::Run(cli)) => cli,
        Err(fail) => {
            report_err(fail.dir.as_deref(), fail.no_stdio, &fail.err);
            return 1;
        }
    };

    if cli.no_stdio {
        // Put detached `--no-stdio` busd into its own session (notably on macOS
        // disclaimed `posix_spawn`, which has no POSIX_SPAWN_SETSID). Harmless
        // (EPERM) if the caller already called setsid() before exec.
        // SAFETY: setsid(2) has no preconditions.
        unsafe {
            let _ = libc::setsid();
        }
    }

    let parent_pid = if cli.parent_pid > 0 {
        cli.parent_pid
    } else {
        parent::current_ppid()
    };

    if let Err(err) = run_checked(&cli, parent_pid) {
        // The dir is another busd's: say so on stderr, write nothing into it.
        let dir = if err.downcast_ref::<DirServed>().is_some() {
            None
        } else {
            Some(cli.dir.as_path())
        };
        report_err(dir, cli.no_stdio, &err);
        return 1;
    }
    0
}

/// The lock that makes one agent-busd per bus dir: held for the process's life
/// (the kernel drops it when the process exits, however it exits). Not Zenoh's
/// own `bus.sock.lock`: an flock is per open file, so holding that one here would
/// make Zenoh's own listener in this process fail to take it.
const BUSD_LOCK_FILE: &str = "busd.lock";

/// Another agent-busd already serves this bus dir. Its files are that one's, so
/// this error is reported on stderr only, never written into the dir as `busd.err`.
#[derive(Debug)]
struct DirServed {
    dir: PathBuf,
}

impl std::fmt::Display for DirServed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "another agent-busd already serves {}: not starting, and leaving its files alone",
            self.dir.display()
        )
    }
}

impl std::error::Error for DirServed {}

/// Takes [`BUSD_LOCK_FILE`] without waiting: the open file is the lock, kept by
/// the caller. `Err(DirServed)` when another process holds it.
fn lock_bus_dir(dir: &Path) -> anyhow::Result<std::fs::File> {
    use std::os::fd::AsRawFd;
    // std opens with O_CLOEXEC, so no child of ours inherits the lock.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(dir.join(BUSD_LOCK_FILE))
        .map_err(|e| anyhow::anyhow!("opening {}: {e}", dir.join(BUSD_LOCK_FILE).display()))?;
    // SAFETY: flock on a descriptor this function owns.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
            return Err(DirServed {
                dir: dir.to_path_buf(),
            }
            .into());
        }
        return Err(anyhow::anyhow!(
            "locking {}: {err}",
            dir.join(BUSD_LOCK_FILE).display()
        ));
    }
    Ok(file)
}

/// Who started this process, for bus.log: the parent's pid and, on Linux, its
/// command line (one line, control characters dropped, at most 300 chars).
fn launched_by(ppid: i32) -> String {
    #[cfg(target_os = "linux")]
    {
        if let Ok(raw) = std::fs::read(format!("/proc/{ppid}/cmdline")) {
            let cmd: String = String::from_utf8_lossy(&raw)
                .split('\0')
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" ")
                .chars()
                .filter(|c| !c.is_control())
                .take(300)
                .collect();
            return format!("pid {ppid} ({cmd})");
        }
    }
    format!("pid {ppid}")
}

const fn busd_worker_threads(edge_profile: bool) -> usize {
    if edge_profile { 2 } else { 4 }
}

fn run_checked(cli: &CliArgs, parent_pid: i32) -> anyhow::Result<()> {
    // Check `bus.sock` against `sockaddr_un.sun_path` before touching the dir
    // or starting Zenoh so an overlong `--dir` fails fast with a clear error
    // instead of Zenoh's bare SUN_LEN failure (frictions #80, #101).
    agent_bus::check_bus_socket_path_len(&cli.dir)?;
    check_bus_dir(&cli.dir)?;
    validate_host(&cli.host)?;
    init_logging(&cli.dir)?;

    // One agent-busd per bus dir, decided before any runtime file is touched: a
    // stray start against a dir another busd serves must not remove its socket,
    // ready file or links file (a losing start once took a live bus's socket away).
    let _dir_lock = match lock_bus_dir(&cli.dir) {
        Ok(lock) => lock,
        Err(err) => {
            tracing::warn!(
                "agent-busd pid {} not starting, started by {}: {err:#}",
                std::process::id(),
                launched_by(parent::current_ppid()),
            );
            return Err(err);
        }
    };
    tracing::info!(
        "agent-busd pid {} starting, started by {}",
        std::process::id(),
        launched_by(parent::current_ppid()),
    );

    let _ = std::fs::remove_file(cli.dir.join(BUSD_ERR_FILE));
    let _ = std::fs::remove_file(cli.dir.join(BUSD_READY_FILE));
    let _ = std::fs::remove_file(cli.dir.join(BUSD_LINKS_FILE));

    let id = load_identity(&cli.dir, &cli.host)?;
    let peers = load_peers(&cli.dir)?;
    let listen = parse_listen(&cli.listen)?;
    let listen_addr = listen.as_ref().map(ListenSpec::addr);

    let plan = zconfig::router_plan(&RouterSpec {
        dir: &cli.dir,
        id: &id,
        peers: &peers,
        listen: listen_addr.as_deref(),
        remote_ops: cli.remote_ops.as_deref(),
    })?;
    // The TLS links verify peers against swappable trust anchors, so `reload_trust`
    // can add, rename and revoke peers without restarting the router. Both MUST
    // happen before `zenoh::open` binds the listener or dials the hub.
    zenoh_link_tls::enable_dynamic_trust();
    zenoh_link_tls::set_trust_anchors(&plan.trust_pem)
        .map_err(|e| anyhow::anyhow!("loading TLS trust anchors: {e}"))?;
    let applied = reload::Applied {
        trusted: peers.iter().map(|p| p.host.clone()).collect(),
        linked: plan.linked,
        connect: plan.connect,
    };
    let mut zcfg = plan.config;
    // Move the 250..=2000 ms connect-retry backoff into `zenoh-link-tls` so wake
    // and network-change probes can wake it at once without vendoring `zenoh`.
    // `zenoh_link_tls::enable_wakeable_dial*` MUST be called before `zenoh::open`
    // so Zenoh's 1 ms retry never becomes a busy loop.
    zcfg.insert_json5(
        "connect/retry",
        r#"{"period_init_ms": 1, "period_max_ms": 1, "period_increase_factor": 1}"#,
    )
    .map_err(|e| anyhow::anyhow!("configuring wakeable connect retry: {e}"))?;
    if let Some(lease_ms) = cli.lease_ms {
        zcfg.insert_json5("transport/link/tx/lease", &lease_ms.to_string())
            .map_err(|e| anyhow::anyhow!("configuring transport lease: {e}"))?;
    }
    if let Some(keep_alive) = cli.keep_alive {
        zcfg.insert_json5("transport/link/tx/keep_alive", &keep_alive.to_string())
            .map_err(|e| anyhow::anyhow!("configuring transport keep_alive: {e}"))?;
    }

    // Zenoh runs all router networking, TLS links, and forwarding on its own
    // `ZRuntime` pools (`app`, `acc`, `tx`, `rx`, `net`). This runtime drives
    // the main select loop, local `flush`/`probe` queryables, the Linux logind
    // listener, and the QUIC Data Plane (`quinn` drivers + concurrent video/audio
    // `data_fd` pumps), so desktop/hub nodes use 4 workers (avoiding starvation
    // when `probe` runs `block_in_place` alongside active media pumps) while
    // tight-RAM `--dp-edge` nodes stay on 2 workers. `current_thread` cannot be
    // used because Zenoh 1.10.2 calls `tokio::task::block_in_place` inside
    // `ZRuntime::block_in_place` (which panics on `RuntimeFlavor::CurrentThread`).
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(busd_worker_threads(cli.dp_edge))
        .thread_name("busd-rt")
        .enable_all()
        .build()
        .map_err(|e| anyhow::anyhow!("starting async runtime: {e}"))?;

    let res = rt.block_on(serve_router(
        cli,
        parent_pid,
        zcfg,
        &id,
        &peers,
        listen.as_ref(),
        applied,
    ));
    // Bound Tokio blocking-pool teardown so a stalled OS/IO blocking task
    // cannot hang `agent-busd` exit after the router has closed and removed
    // its runtime files.
    rt.shutdown_timeout(Duration::from_secs(1));
    res
}

async fn serve_router(
    cli: &CliArgs,
    parent_pid: i32,
    zcfg: zenoh::Config,
    id: &Identity,
    peers: &[PeerBundle],
    listen: Option<&ListenSpec>,
    applied: reload::Applied,
) -> anyhow::Result<()> {
    let mut sigint =
        signal(SignalKind::interrupt()).map_err(|e| anyhow::anyhow!("signal SIGINT: {e}"))?;
    let mut sigterm =
        signal(SignalKind::terminate()).map_err(|e| anyhow::anyhow!("signal SIGTERM: {e}"))?;

    let _ = std::fs::remove_file(zconfig::local_socket(&cli.dir));

    let dial_shutdown = CancellationToken::new();
    match (cli.backoff_init_ms, cli.backoff_max_ms) {
        (None, None) => {
            zenoh_link_tls::enable_wakeable_dial(dial_shutdown.clone());
        }
        (init, max) => {
            let init = init.map_or(zenoh_link_tls::BACKOFF_INIT, Duration::from_millis);
            let max = max.map_or(zenoh_link_tls::BACKOFF_MAX, Duration::from_millis);
            zenoh_link_tls::enable_wakeable_dial_with_backoff(dial_shutdown.clone(), init, max);
        }
    }

    let session = zenoh::open(zcfg)
        .await
        .map_err(|e| anyhow::anyhow!("opening bus router: {e}"))?;
    // Track peer router transports event-driven using Zenoh's `unstable`
    // connectivity listeners (pinned exact at =1.10.2):
    // - Register `transport_events_listener(history=false)` FIRST for
    //   `TransportEvent::Delete` (unicast routers). Zenoh 1.10.2 fires `Delete`
    //   before `del_transport_unicast` removes the transport from
    //   `manager.transports`, so `serve_open_session` trusts `Delete` directly.
    // - Forward `LinkEvent::Put` (unicast non-unix links) from `link_listener`
    //   (registered with `history=true`) instead of `TransportEvent::Put`. In
    //   Zenoh 1.10.2, `RuntimeHandler::new_unicast` fires `TransportEvent::Put`
    //   via `ConnectivityHandler` BEFORE `compute_region_of`/`get_bound` and
    //   `set_callback`; on rejection, `set_callback` never runs, so no `Delete`
    //   and no `LinkEvent::Put` ever fire. `LinkEvent::Put` only runs in
    //   `notify_new_link_unicast` AFTER `guard.insert`, `add_link`, and
    //   `set_callback` have all succeeded, and `serve_open_session` confirms
    //   each `LinkPut` against `session.info().transports()` + `links()`
    //   outside the Zenoh callback before inserting.
    let (peer_tx, peer_rx) = mpsc::unbounded_channel::<PeerEvent>();
    let transport_tx = peer_tx.clone();
    let transport_listener = session
        .info()
        .transport_events_listener()
        .history(false)
        .callback(move |event: zenoh::session::TransportEvent| {
            if event.kind() != SampleKind::Delete {
                return;
            }
            let t = event.transport();
            if t.is_multicast() || t.whatami() != WhatAmI::Router {
                return;
            }
            let zid = *t.zid();
            let (probe_seq, since_probe_ms) = probe::since_last_probe();
            let _ = transport_tx.send(PeerEvent::RouterDelete(zid));
            tracing::info!(
                zid = %zid,
                probe_seq,
                since_probe_ms,
                "wake-timeline: link_down"
            );
        })
        .await
        .map_err(|e| anyhow::anyhow!("declaring transport events listener: {e}"))?;
    // Track established TLS peer links (post-Zenoh handshake) so backoff resets
    // strictly on transport establishment and never on link age, and forward
    // unicast peer link puts for `busd.links` accounting.
    let link_history_done = Arc::new(AtomicBool::new(false));
    let link_history_done_cb = Arc::clone(&link_history_done);
    let link_listener = session
        .info()
        .link_events_listener()
        .history(true)
        .callback(move |event: zenoh::session::LinkEvent| {
            if event.kind() != SampleKind::Put {
                return;
            }
            let link = event.link();
            let from_history = !link_history_done_cb.load(Ordering::Acquire);
            if is_peer_unicast_link(link) {
                let _ = peer_tx.send(PeerEvent::LinkPut {
                    zid: *link.zid(),
                    from_history,
                });
            }
            let src_proto = link.src().protocol().as_str();
            let dst_proto = link.dst().protocol().as_str();
            if src_proto != "tls" || dst_proto != "tls" {
                return;
            }
            let Ok(src) = link
                .src()
                .address()
                .as_str()
                .parse::<std::net::SocketAddr>()
            else {
                return;
            };
            let Ok(dst) = link
                .dst()
                .address()
                .as_str()
                .parse::<std::net::SocketAddr>()
            else {
                return;
            };
            let backoff_reset = zenoh_link_tls::mark_link_established(src, dst);
            let (probe_seq, since_probe_ms) = probe::since_last_probe();
            tracing::info!(
                zid = %link.zid(),
                %src,
                %dst,
                from_history,
                backoff_reset,
                probe_seq,
                since_probe_ms,
                "wake-timeline: link_up"
            );
            if backoff_reset {
                tracing::debug!(%src, %dst, "peer TLS transport established; backoff reset");
            }
        })
        .await
        .map_err(|e| anyhow::anyhow!("declaring link events listener: {e}"))?;
    // Zenoh 1.10.2 replays `history(true)` synchronously before `.await` returns
    // (`declare_transport_links_listener_inner`), so any `LinkEvent::Put` after
    // this store is a live post-`set_callback` `notify_new_link_unicast` event.
    link_history_done.store(true, Ordering::Release);
    // The router has bound bus.sock: it, and the files written next, are
    // this busd's, and the only ones it removes on exit.
    let mut owner = RuntimeOwner::now(&cli.dir, std::process::id() as i32);

    let result = match resolve_bound_listen(&session, listen).await {
        Ok(leaf_addr) => {
            serve_open_session(
                cli,
                parent_pid,
                &session,
                id,
                peers,
                &leaf_addr,
                applied,
                peer_rx,
                &mut sigint,
                &mut sigterm,
            )
            .await
        }
        Err(err) => Err(err),
    };

    let undeclare_deadline = tokio::time::Instant::now() + SHUTDOWN_STEP_TIMEOUT;
    let rem = || undeclare_deadline.saturating_duration_since(tokio::time::Instant::now());
    run_shutdown_step(
        "transport_listener.undeclare",
        rem(),
        transport_listener.undeclare(),
    )
    .await;
    run_shutdown_step("link_listener.undeclare", rem(), link_listener.undeclare()).await;
    remove_owned_runtime_files(&cli.dir, &owner);
    // Its socket is gone now: any bus.sock found later is another busd's,
    // even one that got the same inode number.
    owner.sock = None;
    // Start `session.close()` before cancelling `dial_shutdown` so Zenoh cancels
    // its runtime task_controller token first; only then wake any dialer parked
    // in `before_dial`/`run_dial` so `peers_connector_retry` exits on Zenoh's
    // own token in one hop instead of spinning at 1 kHz.
    let close_fut = session.close().into_future();
    tokio::pin!(close_fut);
    let close_done = tokio::select! {
        biased;
        _ = &mut close_fut => true,
        _ = tokio::task::yield_now() => false,
    };
    dial_shutdown.cancel();
    if !close_done {
        let _ = tokio::time::timeout(Duration::from_secs(2), close_fut).await;
    }
    // Again after the close: a newer busd may have started meanwhile, and
    // its files stay.
    remove_owned_runtime_files(&cli.dir, &owner);

    result
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PeerEvent {
    LinkPut { zid: ZenohId, from_history: bool },
    RouterDelete(ZenohId),
}

impl PeerEvent {
    fn is_non_history(&self) -> bool {
        !matches!(
            self,
            PeerEvent::LinkPut {
                from_history: true,
                ..
            }
        )
    }
}

enum ParentWatchMode {
    Watching(parent::ParentWatch),
    AlreadyGone,
    None,
}

fn fd_is_fifo(fd: libc::c_int) -> bool {
    // SAFETY: zeroed `libc::stat` is valid out-storage for `fstat(2)`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fstat` only reads metadata of `fd` and writes to `st`.
    if unsafe { libc::fstat(fd, &mut st) } != 0 {
        return false;
    }
    (st.st_mode & libc::S_IFMT) == libc::S_IFIFO
}

fn stdin_is_pipe() -> bool {
    fd_is_fifo(libc::STDIN_FILENO)
}

fn resolve_parent_watch(
    start: std::io::Result<parent::ParentWatchStart>,
    parent_pid: i32,
    no_stdio: bool,
    stdin_is_pipe: bool,
) -> ParentWatchMode {
    match start {
        Ok(parent::ParentWatchStart::Watching(w)) => ParentWatchMode::Watching(w),
        Ok(parent::ParentWatchStart::NotNeeded) => ParentWatchMode::None,
        Ok(parent::ParentWatchStart::AlreadyGone) => ParentWatchMode::AlreadyGone,
        Err(err) => {
            let errno = err.raw_os_error();
            if no_stdio {
                tracing::warn!(
                    parent_pid,
                    ?errno,
                    error = %err,
                    "parent-exit watch unavailable and --no-stdio is set (no stdin pipe); continuing without a parent watch"
                );
            } else if stdin_is_pipe {
                tracing::warn!(
                    parent_pid,
                    ?errno,
                    error = %err,
                    "parent-exit watch unavailable; falling back to stdin EOF (stdin is a pipe)"
                );
            } else {
                tracing::warn!(
                    parent_pid,
                    ?errno,
                    error = %err,
                    "parent-exit watch unavailable and stdin is not a pipe; stdin EOF will only fire if stdin closes"
                );
            }
            ParentWatchMode::None
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_open_session(
    cli: &CliArgs,
    parent_pid: i32,
    session: &zenoh::Session,
    id: &Identity,
    peers: &[PeerBundle],
    leaf_addr: &str,
    applied: reload::Applied,
    mut peer_rx: mpsc::UnboundedReceiver<PeerEvent>,
    sigint: &mut tokio::signal::unix::Signal,
    sigterm: &mut tokio::signal::unix::Signal,
) -> anyhow::Result<()> {
    let mut parent_watch = match resolve_parent_watch(
        parent::ParentWatch::start(parent_pid),
        parent_pid,
        cli.no_stdio,
        stdin_is_pipe(),
    ) {
        ParentWatchMode::Watching(w) => Some(w),
        ParentWatchMode::None => None,
        ParentWatchMode::AlreadyGone => {
            note_parent_exited();
            return Ok(());
        }
    };

    let flush_key = subject_local(&cli.host, "flush");
    let flush_queryable = session
        .declare_queryable(&flush_key)
        .await
        .map_err(|e| anyhow::anyhow!("declaring flush queryable on {flush_key}: {e}"))?;
    let flush_task = tokio::spawn(async move {
        while let Ok(query) = flush_queryable.recv_async().await {
            let key = query.key_expr().clone();
            let _ = query.reply(key, Vec::<u8>::new()).await;
        }
    });

    let probe_key = subject_local(&cli.host, LOCAL_PROBE);
    let probe_queryable = session
        .declare_queryable(&probe_key)
        .await
        .map_err(|e| anyhow::anyhow!("declaring probe queryable on {probe_key}: {e}"))?;

    // Start the QUIC Data Plane (`agent-bus::dp`) + `<bus_dir>/dp.sock` BEFORE
    // publishing `busd.ready` so `agent bus run` can connect immediately upon
    // startup with zero races (`B1`).
    //
    // Data plane failure MUST NEVER take down the Zenoh control plane (`I2`,
    // `PLAN.md §5.4 B3/J8`): log clearly, record `dp_error` in `busd.ready` for
    // `agent bus status`, and continue serving Zenoh cleanly.
    let (mut dp_runtime, dp_error) = match start_data_plane(cli, id, peers, !leaf_addr.is_empty()) {
        Ok(rt) => (rt, String::new()),
        Err(e) => {
            let err = format!("{e:#}");
            tracing::error!(
                host = %cli.host,
                error = %err,
                "data plane startup failed; continuing with Zenoh control plane only"
            );
            (None, err)
        }
    };
    let dp_addr = dp_runtime
        .as_ref()
        .map(|rt| rt.listen_addr.clone())
        .unwrap_or_default();

    let role = if leaf_addr.is_empty() { "leaf" } else { "hub" };
    let parent_watch_mode = if parent_watch.is_some() {
        "kernel"
    } else {
        "none"
    };
    tracing::info!(
        host = %cli.host,
        role = role,
        listen = %leaf_addr,
        dp_listen = %dp_addr,
        dp_enabled = dp_runtime.is_some(),
        dp_error = %dp_error,
        peers = %peers.iter().map(|p| p.host.as_str()).collect::<Vec<_>>().join(","),
        parent_watch = parent_watch_mode,
        "agent-busd started"
    );

    let reload_task = spawn_reload_trust(
        cli,
        session,
        id,
        leaf_addr,
        applied,
        dp_runtime.as_ref().map(|rt| rt.endpoint.clone()),
    )
    .await?;

    let client_url = zconfig::local_locator(&cli.dir);
    write_atomic_file(&cli.dir, BUS_URL_FILE, client_url.as_bytes())
        .map_err(|e| anyhow::anyhow!("recording bus URL: {e}"))?;

    let mut linked_set = seed_linked_routers(session).await;
    let mut startup_seed = linked_set.clone();
    while let Ok(ev) = peer_rx.try_recv() {
        apply_peer_event(session, &mut linked_set, &mut startup_seed, ev).await;
    }
    let mut last_linked = linked_set.len();
    write_links_file(&cli.dir, last_linked)
        .map_err(|e| anyhow::anyhow!("recording bus links: {e}"))?;

    let ready = ReadyReply {
        pid: std::process::id(),
        client_url: &client_url,
        leaf_addr,
        dp_addr: &dp_addr,
        dp_error: &dp_error,
    };
    let mut ready_bytes = serde_json::to_vec(&ready)?;
    ready_bytes.push(b'\n');
    write_atomic_file(&cli.dir, BUSD_READY_FILE, &ready_bytes)
        .map_err(|e| anyhow::anyhow!("recording bus ready state: {e}"))?;

    let mut stdin_rx = if !cli.no_stdio {
        if let Err(e) = write_stdout_line(&ready_bytes) {
            if let Some(dp) = dp_runtime.take() {
                dp.shutdown().await;
            }
            if let Some(pw) = parent_watch.take() {
                pw.stop().await;
            }
            flush_task.abort();
            reload_task.abort();
            return Err(anyhow::anyhow!("writing ready line: {e}"));
        }
        Some(spawn_stdin_reader())
    } else {
        None
    };

    let (probe_tx, mut probe_rx) = mpsc::channel::<probe::ProbeEvent>(32);
    let os_listeners = os_events::OsListeners::start(probe_tx);
    let probe_shutdown = CancellationToken::new();
    let probe_task = {
        let session = session.clone();
        let host = cli.host.clone();
        let shutdown = probe_shutdown.clone();
        let dp_for_probe = dp_runtime.as_ref().map(|rt| rt.endpoint.clone());
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    query = probe_queryable.recv_async() => {
                        let Ok(query) = query else {
                            break;
                        };
                        let payload = query
                            .payload()
                            .map(|p| p.to_bytes().into_owned())
                            .unwrap_or_default();
                        let key = query.key_expr().clone();
                        match probe::parse_probe_request(&payload) {
                            Ok(ev) => {
                                let reply = tokio::select! {
                                    biased;
                                    _ = shutdown.cancelled() => break,
                                    reply = probe::run_probe(
                                        &session,
                                        &host,
                                        &ev,
                                        dp_for_probe.as_ref(),
                                    ) => reply,
                                };
                                if let Ok(bytes) = serde_json::to_vec(&reply) {
                                    let _ = query.reply(key, bytes).await;
                                }
                            }
                            Err(msg) => {
                                let _ = query.reply_err(msg).await;
                            }
                        }
                    }
                    ev = probe_rx.recv() => {
                        let Some(mut ev) = ev else {
                            break;
                        };
                        // Coalesce any additional immediately queued OS events into one probe.
                        while let Ok(extra) = probe_rx.try_recv() {
                            if extra.reason == probe::ProbeReason::Wake {
                                ev.reason = probe::ProbeReason::Wake;
                            }
                            for ip in extra.gone_addrs {
                                if !ev.gone_addrs.contains(&ip) {
                                    ev.gone_addrs.push(ip);
                                }
                            }
                        }
                        tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => break,
                            _ = probe::run_probe(
                                &session,
                                &host,
                                &ev,
                                dp_for_probe.as_ref(),
                            ) => {}
                        }
                    }
                }
            }
            let _ = probe_queryable.undeclare().await;
        })
    };

    let mut peer_events_open = true;
    loop {
        tokio::select! {
            _ = sigint.recv() => break,
            _ = sigterm.recv() => break,
            _ = wait_parent_exit(&mut parent_watch), if parent_watch.is_some() => {
                note_parent_exited();
                break;
            }
            ev = peer_rx.recv(), if peer_events_open => {
                match ev {
                    Some(first) => {
                        let mut saw_non_history = first.is_non_history();
                        apply_peer_event(session, &mut linked_set, &mut startup_seed, first).await;
                        while let Ok(extra) = peer_rx.try_recv() {
                            saw_non_history |= extra.is_non_history();
                            apply_peer_event(session, &mut linked_set, &mut startup_seed, extra)
                                .await;
                        }
                        if saw_non_history && !startup_seed.is_empty() {
                            reconfirm_startup_seed(session, &mut linked_set, &mut startup_seed)
                                .await;
                        }
                        update_links_file(&cli.dir, linked_set.len(), &mut last_linked);
                    }
                    None => {
                        peer_events_open = false;
                    }
                }
            }
            ev = recv_stdin(&mut stdin_rx), if stdin_rx.is_some() => {
                match ev {
                    StdinEvent::Links => {
                        while let Ok(extra) = peer_rx.try_recv() {
                            apply_peer_event(session, &mut linked_set, &mut startup_seed, extra)
                                .await;
                        }
                        if !startup_seed.is_empty() {
                            reconfirm_startup_seed(session, &mut linked_set, &mut startup_seed)
                                .await;
                        }
                        let n = linked_set.len();
                        update_links_file(&cli.dir, n, &mut last_linked);
                        if let Ok(mut line) = serde_json::to_vec(&LinksReply { linked: n }) {
                            line.push(b'\n');
                            let _ = write_stdout_line(&line);
                        }
                    }
                    StdinEvent::Unknown => {
                        if let Ok(mut line) = serde_json::to_vec(&ErrorReply { error: "unknown command" }) {
                            line.push(b'\n');
                            let _ = write_stdout_line(&line);
                        }
                    }
                    StdinEvent::Eof => break,
                }
            }
        }
    }

    let stop_deadline = tokio::time::Instant::now() + SHUTDOWN_STEP_TIMEOUT;
    let rem = || stop_deadline.saturating_duration_since(tokio::time::Instant::now());
    if let Some(pw) = parent_watch.take() {
        run_shutdown_step("parent_watch.stop", rem(), pw.stop()).await;
    }
    probe_shutdown.cancel();
    run_shutdown_step(
        "os_listeners.stop",
        rem().max(SHUTDOWN_STEP_TIMEOUT),
        os_listeners.stop(),
    )
    .await;
    let mut probe_task = probe_task;
    if !run_shutdown_step("probe_task", rem(), &mut probe_task).await {
        probe_task.abort();
    }
    if let Some(dp) = dp_runtime.take() {
        run_shutdown_step(
            "dp.shutdown",
            rem().max(SHUTDOWN_STEP_TIMEOUT),
            dp.shutdown(),
        )
        .await;
    }
    flush_task.abort();
    reload_task.abort();
    Ok(())
}

/// Declares `rmux/<host>/local/reload_trust` and `rmux/<host>/local/trusted`
/// (see `reload.rs`) and answers them on one task, serialized with `applied`.
async fn spawn_reload_trust(
    cli: &CliArgs,
    session: &zenoh::Session,
    id: &Identity,
    leaf_addr: &str,
    applied: reload::Applied,
    dp: Option<DpEndpoint>,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let reload_key = subject_local(&cli.host, LOCAL_RELOAD_TRUST);
    let reload_queryable = session
        .declare_queryable(&reload_key)
        .await
        .map_err(|e| anyhow::anyhow!("declaring reload_trust queryable on {reload_key}: {e}"))?;
    let trusted_key = subject_local(&cli.host, LOCAL_TRUSTED);
    let trusted_queryable = session
        .declare_queryable(&trusted_key)
        .await
        .map_err(|e| anyhow::anyhow!("declaring trusted queryable on {trusted_key}: {e}"))?;
    let reloader = reload::TrustReloader {
        dir: cli.dir.clone(),
        id: id.clone(),
        listen: (!leaf_addr.is_empty()).then(|| leaf_addr.to_string()),
        remote_ops: cli.remote_ops.clone(),
        session: session.clone(),
        dp,
        dp_default_port: cli.dp_port,
        applied: tokio::sync::Mutex::new(applied),
    };
    Ok(tokio::spawn(async move {
        loop {
            tokio::select! {
                res = reload_queryable.recv_async() => {
                    let Ok(query) = res else { break };
                    let key = query.key_expr().clone();
                    match reloader.reload().await {
                        Ok(reply) => match serde_json::to_vec(&reply) {
                            Ok(bytes) => {
                                let _ = query.reply(key, bytes).await;
                            }
                            Err(e) => {
                                let _ = query.reply_err(format!("encoding reply: {e}")).await;
                            }
                        },
                        Err(e) => {
                            tracing::warn!(error = %format!("{e:#}"), "trust reload refused");
                            let _ = query.reply_err(format!("{e:#}")).await;
                        }
                    }
                }
                res = trusted_queryable.recv_async() => {
                    let Ok(query) = res else { break };
                    let key = query.key_expr().clone();
                    let reply = TrustedPeersResponse {
                        trusted: reloader.trusted().await,
                    };
                    match serde_json::to_vec(&reply) {
                        Ok(bytes) => {
                            let _ = query.reply(key, bytes).await;
                        }
                        Err(e) => {
                            let _ = query.reply_err(format!("encoding reply: {e}")).await;
                        }
                    }
                }
            }
        }
    }))
}

struct DpRuntime {
    endpoint: DpEndpoint,
    ipc_server: DpIpcServer,
    data_server: DataSockServer,
    listen_addr: String,
}

impl DpRuntime {
    async fn shutdown(self) {
        self.data_server.shutdown().await;
        self.ipc_server.shutdown().await;
        self.endpoint.shutdown().await;
    }
}

fn parse_dp_listen(raw: &str) -> anyhow::Result<SocketAddr> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        anyhow::bail!("empty --dp-listen address");
    }
    if let Some(port_str) = trimmed.strip_prefix(':') {
        let port: u16 = port_str
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid --dp-listen {raw:?}: {e}"))?;
        return Ok(SocketAddr::from(([0, 0, 0, 0], port)));
    }
    trimmed
        .parse::<SocketAddr>()
        .map_err(|e| anyhow::anyhow!("invalid --dp-listen {raw:?}: {e}"))
}

fn build_dp_config(cli: &CliArgs, is_zenoh_hub: bool) -> anyhow::Result<Option<DpConfig>> {
    if cli.dp_disabled {
        return Ok(None);
    }
    let mut cfg = if !cli.dp_listen.is_empty() {
        let addr = parse_dp_listen(&cli.dp_listen)?;
        DpConfig::hub(addr)
    } else if is_zenoh_hub {
        // A hub without explicit `--dp-listen` does not open a UDP port.
        return Ok(None);
    } else {
        DpConfig::leaf()
    };
    cfg.default_port = cli.dp_port;
    cfg.edge_profile = cli.dp_edge;
    cfg.enable_gso = cli.dp_gso;
    if let Some(ms) = cli.dp_connect_timeout_ms {
        cfg.connect_timeout = Duration::from_millis(ms);
    }
    if let Some(th) = cli.dp_packet_threshold {
        cfg.packet_threshold = th;
    }
    if let Some(ms) = cli.dp_max_ack_delay_ms {
        cfg.max_ack_delay = Some(Duration::from_millis(ms));
    }
    Ok(Some(cfg))
}

fn start_data_plane(
    cli: &CliArgs,
    id: &Identity,
    peers: &[PeerBundle],
    is_zenoh_hub: bool,
) -> anyhow::Result<Option<DpRuntime>> {
    let Some(dp_cfg) = build_dp_config(cli, is_zenoh_hub)? else {
        return Ok(None);
    };
    // Match `zconfig.rs`: a hub trusts every peer bundle; a leaf trusts only
    // its hub bundle(s) carrying a `url`.
    let trust = if dp_cfg.is_hub {
        PeerTrustTable::from_peers(peers)?
    } else {
        let hubs: Vec<PeerBundle> = peers
            .iter()
            .filter(|p| !p.url.is_empty())
            .cloned()
            .collect();
        PeerTrustTable::from_peers(&hubs)?
    };
    let listen_configured = dp_cfg.listen_addr.is_some();
    let default_port = dp_cfg.default_port;
    let endpoint = DpEndpoint::bind(id, trust, dp_cfg)?;
    for p in peers {
        if !p.url.is_empty()
            && let Ok(addr) = peer_dp_addr(&p.url, default_port)
        {
            endpoint.set_peer_addr(&p.host, addr);
        }
    }
    let listen_addr = if listen_configured {
        endpoint
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_default()
    } else {
        String::new()
    };
    let ipc_server = DpIpcServer::bind(&dp_socket_path(&cli.dir), endpoint.clone())?;
    let data_server = DataSockServer::bind(&data_socket_path(&cli.dir), endpoint.clone())?;
    Ok(Some(DpRuntime {
        endpoint,
        ipc_server,
        data_server,
        listen_addr,
    }))
}

async fn wait_parent_exit(watch: &mut Option<parent::ParentWatch>) {
    if let Some(w) = watch.as_mut() {
        w.wait().await;
    }
}

fn is_peer_unicast_link(link: &zenoh::session::Link) -> bool {
    link.group().is_none()
        && link.src().protocol().as_str() != "unixsock-stream"
        && link.dst().protocol().as_str() != "unixsock-stream"
}

async fn seed_linked_routers(session: &zenoh::Session) -> HashSet<ZenohId> {
    let mut zids = HashSet::new();
    for t in session.info().transports().await {
        if t.is_multicast() || t.whatami() != WhatAmI::Router {
            continue;
        }
        // Exclude any transport whose `delete()` already drained its links and
        // fired `cb.closed()` before our listener registered, while
        // `del_transport_unicast` has not yet removed it from `transports`,
        // and apply the same non-unix unicast filter as `link_listener`.
        let zid = *t.zid();
        if session
            .info()
            .links()
            .transport(t)
            .await
            .any(|link| is_peer_unicast_link(&link))
        {
            zids.insert(zid);
        }
    }
    zids
}

fn update_links_file(dir: &Path, count: usize, last_linked: &mut usize) {
    if count != *last_linked {
        match write_links_file(dir, count) {
            Ok(()) => *last_linked = count,
            Err(e) => tracing::warn!(
                path = %dir.join(BUSD_LINKS_FILE).display(),
                error = %e,
                "writing busd.links failed"
            ),
        }
    }
}

async fn confirm_active_router(session: &zenoh::Session, zid: ZenohId) -> bool {
    for t in session.info().transports().await {
        if t.is_multicast() || t.whatami() != WhatAmI::Router || *t.zid() != zid {
            continue;
        }
        if session
            .info()
            .links()
            .transport(t)
            .await
            .any(|link| is_peer_unicast_link(&link))
        {
            return true;
        }
    }
    false
}

/// Re-confirms entries still in `startup_seed` (seeded at startup or observed
/// via `history(true)` replay, never yet confirmed by a non-history
/// `LinkEvent::Put`) on each `links` query and each non-history peer event
/// batch.
///
/// In Zenoh 1.10.2, `init_new_transport_unicast` inserts a transport into
/// `manager.transports` (making it visible to `session.info().transports()`,
/// `links()`, and `link_events_listener().history(true)`) BEFORE
/// `notify_new_transport_unicast` / `set_callback`; a peer router rejected in
/// that window closes without ever emitting `TransportEvent::Delete` or a live
/// `LinkEvent::Put`. Keeping seeded entries in `startup_seed` until evicted as
/// inactive, removed by `RouterDelete`, or confirmed by a live post-`set_callback`
/// `LinkEvent::Put` ensures a history replay batch during Zenoh's setup window
/// cannot prematurely confirm a ghost. The narrow remaining residual is a
/// startup-rejected peer followed by zero subsequent non-history peer events
/// and zero `links` queries, which leaves `busd.links` on disk stale until one
/// arrives or busd restarts.
async fn reconfirm_startup_seed(
    session: &zenoh::Session,
    linked: &mut HashSet<ZenohId>,
    startup_seed: &mut HashSet<ZenohId>,
) {
    let candidates: Vec<ZenohId> = startup_seed.iter().copied().collect();
    for zid in candidates {
        if !linked.contains(&zid) {
            startup_seed.remove(&zid);
        } else if !confirm_active_router(session, zid).await {
            linked.remove(&zid);
            startup_seed.remove(&zid);
        }
    }
}

async fn apply_peer_event(
    session: &zenoh::Session,
    linked: &mut HashSet<ZenohId>,
    startup_seed: &mut HashSet<ZenohId>,
    ev: PeerEvent,
) {
    match ev {
        PeerEvent::LinkPut { zid, from_history } => {
            if !from_history {
                startup_seed.remove(&zid);
            }
            if !linked.contains(&zid) && confirm_active_router(session, zid).await {
                linked.insert(zid);
                if from_history {
                    startup_seed.insert(zid);
                }
            }
        }
        PeerEvent::RouterDelete(zid) => {
            linked.remove(&zid);
            startup_seed.remove(&zid);
        }
    }
}

async fn recv_stdin(rx: &mut Option<mpsc::UnboundedReceiver<StdinEvent>>) -> StdinEvent {
    match rx.as_mut() {
        Some(r) => r.recv().await.unwrap_or(StdinEvent::Eof),
        None => StdinEvent::Eof,
    }
}

fn spawn_stdin_reader() -> mpsc::UnboundedReceiver<StdinEvent> {
    let (tx, rx) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(std::io::stdin());
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => {
                    let _ = tx.send(StdinEvent::Eof);
                    break;
                }
                Ok(_) => match line.trim() {
                    "" => {}
                    "links" => {
                        if tx.send(StdinEvent::Links).is_err() {
                            break;
                        }
                    }
                    _ => {
                        if tx.send(StdinEvent::Unknown).is_err() {
                            break;
                        }
                    }
                },
            }
        }
    });
    rx
}

fn write_stdout_line(line: &[u8]) -> std::io::Result<()> {
    let mut out = std::io::stdout().lock();
    out.write_all(line)?;
    out.flush()
}

fn note_parent_exited() {
    if std::env::var_os(DISCLAIMED_ENV).is_some_and(|v| !v.is_empty()) {
        eprintln!("agent bus: parent process exited");
    }
}

fn check_bus_dir(dir: &Path) -> anyhow::Result<()> {
    let meta = match std::fs::metadata(dir) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(agent_bus::ErrNoIdentity.into());
        }
        Err(e) => anyhow::bail!("stat {}: {e}", dir.display()),
    };
    if !meta.is_dir() {
        anyhow::bail!("bus path {} is not a directory", dir.display());
    }
    let mode = meta.permissions().mode() & 0o777;
    if (mode & 0o077) != 0 {
        anyhow::bail!(
            "bus directory {} is accessible by group or others (mode {mode:04o}); run chmod 700 {}",
            dir.display(),
            dir.display()
        );
    }
    Ok(())
}

fn init_logging(dir: &Path) -> anyhow::Result<()> {
    let log_path = dir.join(BUS_LOG_FILE);
    let writer = SingleWriteAppendFile::open(&log_path)
        .map_err(|e| anyhow::anyhow!("opening {}: {e}", log_path.display()))?;
    let filter = match std::env::var("RUST_LOG") {
        Ok(val) if !val.trim().is_empty() => {
            EnvFilter::try_new(val).unwrap_or_else(|_| EnvFilter::new("warn,agent_busd=info"))
        }
        _ => EnvFilter::new("warn,agent_busd=info"),
    };
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .with_writer(writer)
        .try_init();
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ListenSpec {
    host: String,
    port: u16,
}

impl ListenSpec {
    fn addr(&self) -> String {
        join_host_port(&self.host, self.port)
    }
}

fn parse_listen(listen: &str) -> anyhow::Result<Option<ListenSpec>> {
    if listen.is_empty() {
        return Ok(None);
    }
    let (raw_host, port_str) = split_host_port(listen)
        .map_err(|e| anyhow::anyhow!("leaf listen address {listen:?}: {e}"))?;
    let port_num: i32 = port_str
        .parse()
        .map_err(|e| anyhow::anyhow!("leaf listen address {listen:?}: port {port_str:?}: {e}"))?;
    if port_num < -1 || port_num > i32::from(u16::MAX) {
        anyhow::bail!("leaf listen address {listen:?}: port {port_num} out of range");
    }
    let host = if raw_host.is_empty() {
        "0.0.0.0"
    } else {
        raw_host
    };
    // Port 0 (and legacy -1) let Zenoh bind an ephemeral port once with no
    // bind-and-release race; the bound port is read from the open session.
    let port = if port_num <= 0 { 0 } else { port_num as u16 };
    Ok(Some(ListenSpec {
        host: host.to_string(),
        port,
    }))
}

async fn resolve_bound_listen(
    session: &zenoh::Session,
    listen: Option<&ListenSpec>,
) -> anyhow::Result<String> {
    let Some(spec) = listen else {
        return Ok(String::new());
    };
    if spec.port > 0 {
        return Ok(spec.addr());
    }
    // Uses zenoh's `unstable` feature (`SessionInfo::locators`, pinned exact at
    // =1.10.2 in workspace Cargo.toml) because Zenoh 1.10.2 has no stable API
    // for a session's bound listen locators.
    let locators = session.info().locators().await;
    let Some(port) = bound_tls_port(&locators) else {
        anyhow::bail!(
            "could not read the bound port for leaf listen {:?} from session locators (use an explicit port or an explicit host such as 127.0.0.1:0)",
            spec.addr()
        );
    };
    Ok(join_host_port(&spec.host, port))
}

fn bound_tls_port(locators: &[zenoh::config::Locator]) -> Option<u16> {
    for loc in locators {
        if loc.protocol().as_str() != "tls" {
            continue;
        }
        if let Ok((_, port_str)) = split_host_port(loc.address().as_str())
            && let Ok(port) = port_str.parse::<u16>()
            && port > 0
        {
            return Some(port);
        }
    }
    None
}

fn split_host_port(addr: &str) -> Result<(&str, &str), &'static str> {
    if let Some(rest) = addr.strip_prefix('[') {
        let (host, after) = rest.split_once(']').ok_or("missing ']' in address")?;
        let port = after
            .strip_prefix(':')
            .ok_or("missing port after ']' in address")?;
        if port.is_empty() {
            return Err("empty port");
        }
        Ok((host, port))
    } else {
        let (host, port) = addr.rsplit_once(':').ok_or("missing port in address")?;
        if host.contains(':') {
            return Err("too many colons in address (bracket IPv6 literals)");
        }
        if port.is_empty() {
            return Err("empty port");
        }
        Ok((host, port))
    }
}

fn join_host_port(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn write_links_file(dir: &Path, linked: usize) -> std::io::Result<()> {
    let mut data = serde_json::to_vec(&LinksReply { linked })
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    data.push(b'\n');
    write_atomic_file(dir, BUSD_LINKS_FILE, &data)
}

fn write_atomic_file(dir: &Path, name: &str, data: &[u8]) -> std::io::Result<()> {
    rmux_ipc::write_atomic_mode(&dir.join(name), data, 0o644)
}

fn report_err(dir: Option<&Path>, no_stdio: bool, err: &anyhow::Error) {
    let msg = format!("{err:#}");
    if no_stdio
        && let Some(dir) = dir
        && !dir.as_os_str().is_empty()
        && rmux_ipc::write_atomic(&dir.join(BUSD_ERR_FILE), format!("{msg}\n").as_bytes()).is_ok()
    {
        return;
    }
    eprintln!("{msg}");
}

fn print_usage(out: &mut dyn Write) {
    let _ = writeln!(
        out,
        "Usage: agent-busd --dir <bus dir> --host <name> [--listen addr:port] [--remote-ops a,b,c] [--no-stdio] [--parent-pid N]"
    );
    let _ = writeln!(
        out,
        "  --dir <dir>           bus directory (identity, peers, runtime files, and the unix socket local clients use)"
    );
    let _ = writeln!(out, "  --host <name>         this host's name");
    let _ = writeln!(
        out,
        "  --listen <addr:port>  accept peer links on addr:port"
    );
    let _ = writeln!(
        out,
        "  --remote-ops <ops>    comma-separated ops peers may call on this host"
    );
    let _ = writeln!(
        out,
        "  --no-stdio            communicate via files in --dir instead of stdin/stdout"
    );
    let _ = writeln!(
        out,
        "  --parent-pid <N>            exit if getppid() differs from this PID"
    );
    let _ = writeln!(
        out,
        "  --dp-listen <addr:port>     accept Data Plane QUIC links on UDP addr:port (hub)"
    );
    let _ = writeln!(
        out,
        "  --dp-port <u16>             default Data Plane UDP port (default {DEFAULT_DP_PORT})"
    );
    let _ = writeln!(
        out,
        "  --dp-edge                   use tight-RAM Data Plane flow-control budgets"
    );
    let _ = writeln!(
        out,
        "  --dp-gso <auto|on|off>      Data Plane UDP GSO override (default auto)"
    );
    let _ = writeln!(
        out,
        "  --dp-connect-timeout-ms <N> Data Plane bounded connect/nudge timeout in ms"
    );
    let _ = writeln!(
        out,
        "  --dp-packet-threshold <N>   Data Plane loss detection packet reordering threshold"
    );
    let _ = writeln!(
        out,
        "  --dp-max-ack-delay-ms <N>   Data Plane ACK frequency max ACK delay in ms"
    );
    let _ = writeln!(
        out,
        "  --dp-disabled               disable the QUIC Data Plane completely"
    );
    let _ = writeln!(out, "  --help                      show this help");
}

fn parse_flags(args: &[String]) -> Result<ParseOutcome, ParseFailure> {
    let mut dir: Option<PathBuf> = None;
    let mut host = String::new();
    let mut listen = String::new();
    let mut remote_ops: Option<Vec<String>> = None;
    let mut no_stdio = false;
    let mut parent_pid: i32 = 0;
    let mut lease_ms: Option<u64> = None;
    let mut keep_alive: Option<usize> = None;
    let mut backoff_init_ms: Option<u64> = None;
    let mut backoff_max_ms: Option<u64> = None;
    let mut dp_listen = String::new();
    let mut dp_port: u16 = DEFAULT_DP_PORT;
    let mut dp_edge = false;
    let mut dp_gso: Option<bool> = None;
    let mut dp_connect_timeout_ms: Option<u64> = None;
    let mut dp_packet_threshold: Option<u32> = None;
    let mut dp_max_ack_delay_ms: Option<u64> = None;
    let mut dp_disabled = false;

    // Pre-scan for --no-stdio and --dir so early flag errors in --no-stdio mode
    // can still write busd.err when --dir was supplied later on the command line.
    let mut scan = 0;
    while scan < args.len() {
        let a = args[scan].as_str();
        if a == "--" {
            break;
        }
        if a == "--no-stdio" || a == "-no-stdio" {
            no_stdio = true;
        } else if let Some(v) = a
            .strip_prefix("--no-stdio=")
            .or_else(|| a.strip_prefix("-no-stdio="))
        {
            if let Ok(b) = parse_bool(v) {
                no_stdio = b;
            }
        } else if a == "--dir" || a == "-dir" {
            if let Some(v) = args.get(scan + 1) {
                dir = Some(PathBuf::from(v));
                scan += 1;
            }
        } else if let Some(v) = a.strip_prefix("--dir=").or_else(|| a.strip_prefix("-dir=")) {
            dir = Some(PathBuf::from(v));
        }
        scan += 1;
    }

    let fail = |dir: &Option<PathBuf>, no_stdio: bool, err: anyhow::Error| ParseFailure {
        dir: dir.clone(),
        no_stdio,
        err,
    };

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        if arg == "--" {
            if let Some(extra) = args.get(i + 1) {
                return Err(fail(
                    &dir,
                    no_stdio,
                    anyhow::anyhow!("unexpected argument {extra:?}"),
                ));
            }
            break;
        }
        if !arg.starts_with('-') || arg == "-" {
            return Err(fail(
                &dir,
                no_stdio,
                anyhow::anyhow!("unexpected argument {arg:?}"),
            ));
        }

        let stripped = arg
            .strip_prefix("--")
            .or_else(|| arg.strip_prefix('-'))
            .unwrap_or(arg);
        let (name, inline_val) = match stripped.split_once('=') {
            Some((n, v)) => (n, Some(v)),
            None => (stripped, None),
        };

        match name {
            "h" | "help" => return Ok(ParseOutcome::Help),
            "no-stdio" => {
                no_stdio = match inline_val {
                    Some(v) => parse_bool(v).map_err(|_| {
                        fail(
                            &dir,
                            no_stdio,
                            anyhow::anyhow!("invalid boolean value {v:?} for -no-stdio"),
                        )
                    })?,
                    None => true,
                };
            }
            "dp-edge" => {
                dp_edge = match inline_val {
                    Some(v) => parse_bool(v).map_err(|_| {
                        fail(
                            &dir,
                            no_stdio,
                            anyhow::anyhow!("invalid boolean value {v:?} for -dp-edge"),
                        )
                    })?,
                    None => true,
                };
            }
            "dp-disabled" => {
                dp_disabled = match inline_val {
                    Some(v) => parse_bool(v).map_err(|_| {
                        fail(
                            &dir,
                            no_stdio,
                            anyhow::anyhow!("invalid boolean value {v:?} for -dp-disabled"),
                        )
                    })?,
                    None => true,
                };
            }
            "dir"
            | "host"
            | "listen"
            | "remote-ops"
            | "parent-pid"
            | "lease-ms"
            | "keep-alive"
            | "backoff-init-ms"
            | "backoff-max-ms"
            | "dp-listen"
            | "dp-port"
            | "dp-gso"
            | "dp-connect-timeout-ms"
            | "dp-packet-threshold"
            | "dp-max-ack-delay-ms" => {
                let val = match inline_val {
                    Some(v) => v,
                    None => {
                        i += 1;
                        args.get(i).map(String::as_str).ok_or_else(|| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("flag needs an argument: -{name}"),
                            )
                        })?
                    }
                };
                match name {
                    "dir" => dir = Some(PathBuf::from(val)),
                    "host" => host = val.to_string(),
                    "listen" => listen = val.to_string(),
                    "parent-pid" => {
                        parent_pid = val.parse::<i32>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("invalid value {val:?} for flag -parent-pid: {e}"),
                            )
                        })?;
                    }
                    "lease-ms" => {
                        let parsed = val.parse::<u64>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("invalid value {val:?} for flag -lease-ms: {e}"),
                            )
                        })?;
                        if parsed == 0 {
                            return Err(fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("-lease-ms must be > 0"),
                            ));
                        }
                        lease_ms = Some(parsed);
                    }
                    "keep-alive" => {
                        let parsed = val.parse::<usize>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("invalid value {val:?} for flag -keep-alive: {e}"),
                            )
                        })?;
                        if parsed == 0 {
                            return Err(fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("-keep-alive must be > 0"),
                            ));
                        }
                        keep_alive = Some(parsed);
                    }
                    "backoff-init-ms" => {
                        let parsed = val.parse::<u64>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!(
                                    "invalid value {val:?} for flag -backoff-init-ms: {e}"
                                ),
                            )
                        })?;
                        if parsed == 0 {
                            return Err(fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("-backoff-init-ms must be > 0"),
                            ));
                        }
                        backoff_init_ms = Some(parsed);
                    }
                    "backoff-max-ms" => {
                        let parsed = val.parse::<u64>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!(
                                    "invalid value {val:?} for flag -backoff-max-ms: {e}"
                                ),
                            )
                        })?;
                        if parsed == 0 {
                            return Err(fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("-backoff-max-ms must be > 0"),
                            ));
                        }
                        backoff_max_ms = Some(parsed);
                    }
                    "remote-ops" => {
                        let list = remote_ops.get_or_insert_with(Vec::new);
                        if !val.is_empty() {
                            list.extend(val.split(',').map(str::to_string));
                        }
                    }
                    "dp-listen" => {
                        if !val.is_empty() {
                            parse_dp_listen(val).map_err(|e| fail(&dir, no_stdio, e))?;
                        }
                        dp_listen = val.to_string();
                    }
                    "dp-port" => {
                        let parsed = val.parse::<u16>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("invalid value {val:?} for flag -dp-port: {e}"),
                            )
                        })?;
                        if parsed == 0 {
                            return Err(fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("-dp-port must be > 0"),
                            ));
                        }
                        dp_port = parsed;
                    }
                    "dp-gso" => {
                        dp_gso = match val.trim() {
                            "auto" => None,
                            "on" => Some(true),
                            "off" => Some(false),
                            other => {
                                return Err(fail(
                                    &dir,
                                    no_stdio,
                                    anyhow::anyhow!(
                                        "invalid value {other:?} for flag -dp-gso (expected auto, on, or off)"
                                    ),
                                ));
                            }
                        };
                    }
                    "dp-connect-timeout-ms" => {
                        let parsed = val.parse::<u64>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!(
                                    "invalid value {val:?} for flag -dp-connect-timeout-ms: {e}"
                                ),
                            )
                        })?;
                        if parsed == 0 {
                            return Err(fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("-dp-connect-timeout-ms must be > 0"),
                            ));
                        }
                        dp_connect_timeout_ms = Some(parsed);
                    }
                    "dp-packet-threshold" => {
                        let parsed = val.parse::<u32>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!(
                                    "invalid value {val:?} for flag -dp-packet-threshold: {e}"
                                ),
                            )
                        })?;
                        if parsed == 0 {
                            return Err(fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!("-dp-packet-threshold must be > 0"),
                            ));
                        }
                        dp_packet_threshold = Some(parsed);
                    }
                    "dp-max-ack-delay-ms" => {
                        let parsed = val.parse::<u64>().map_err(|e| {
                            fail(
                                &dir,
                                no_stdio,
                                anyhow::anyhow!(
                                    "invalid value {val:?} for flag -dp-max-ack-delay-ms: {e}"
                                ),
                            )
                        })?;
                        dp_max_ack_delay_ms = Some(parsed);
                    }
                    _ => unreachable!(),
                }
            }
            _ => {
                return Err(fail(
                    &dir,
                    no_stdio,
                    anyhow::anyhow!("flag provided but not defined: -{name}"),
                ));
            }
        }
        i += 1;
    }

    let dir_path = dir.unwrap_or_default();
    if dir_path.as_os_str().is_empty() {
        return Err(ParseFailure {
            dir: None,
            no_stdio,
            err: anyhow::anyhow!("--dir is required"),
        });
    }
    if host.is_empty() {
        return Err(ParseFailure {
            dir: Some(dir_path),
            no_stdio,
            err: anyhow::anyhow!("--host is required"),
        });
    }

    Ok(ParseOutcome::Run(Box::new(CliArgs {
        dir: dir_path,
        host,
        listen,
        remote_ops,
        no_stdio,
        parent_pid,
        lease_ms,
        keep_alive,
        backoff_init_ms,
        backoff_max_ms,
        dp_listen,
        dp_port,
        dp_edge,
        dp_gso,
        dp_connect_timeout_ms,
        dp_packet_threshold,
        dp_max_ack_delay_ms,
        dp_disabled,
    })))
}

fn parse_bool(s: &str) -> Result<bool, ()> {
    match s {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|x| (*x).to_string()).collect()
    }

    #[test]
    fn flags_match_go_errors_and_semantics() {
        assert!(matches!(
            parse_flags(&s(&["--help"])),
            Ok(ParseOutcome::Help)
        ));
        assert!(matches!(parse_flags(&s(&["-h"])), Ok(ParseOutcome::Help)));

        let err = parse_flags(&s(&["--host", "hub"])).unwrap_err();
        assert_eq!(err.err.to_string(), "--dir is required");

        let err = parse_flags(&s(&["--dir", "/var/tmp/x"])).unwrap_err();
        assert_eq!(err.err.to_string(), "--host is required");

        let err = parse_flags(&s(&["--dir", "/var/tmp/x", "--host", "hub", "extra"])).unwrap_err();
        assert_eq!(err.err.to_string(), "unexpected argument \"extra\"");

        let Ok(ParseOutcome::Run(cli)) = parse_flags(&s(&[
            "--dir",
            "/var/tmp/x",
            "--host",
            "hub",
            "--remote-ops",
            "",
        ])) else {
            panic!("expected valid parse");
        };
        assert_eq!(cli.remote_ops, Some(Vec::<String>::new()));

        let Ok(ParseOutcome::Run(cli)) = parse_flags(&s(&[
            "--dir=/var/tmp/x",
            "--host=hub",
            "--remote-ops=list,status",
            "--no-stdio",
            "--parent-pid",
            "42",
        ])) else {
            panic!("expected valid parse");
        };
        assert_eq!(
            cli.remote_ops,
            Some(vec!["list".to_string(), "status".to_string()])
        );
        assert!(cli.no_stdio);
        assert_eq!(cli.parent_pid, 42);
    }

    #[test]
    fn parse_listen_handles_zero_negative_and_explicit_ports() {
        assert_eq!(parse_listen("").unwrap(), None);
        assert_eq!(
            parse_listen("127.0.0.1:7422").unwrap(),
            Some(ListenSpec {
                host: "127.0.0.1".to_string(),
                port: 7422,
            })
        );
        assert_eq!(
            parse_listen("127.0.0.1:0").unwrap(),
            Some(ListenSpec {
                host: "127.0.0.1".to_string(),
                port: 0,
            })
        );
        assert_eq!(
            parse_listen("127.0.0.1:-1").unwrap(),
            Some(ListenSpec {
                host: "127.0.0.1".to_string(),
                port: 0,
            })
        );
        assert_eq!(
            parse_listen(":0").unwrap(),
            Some(ListenSpec {
                host: "0.0.0.0".to_string(),
                port: 0,
            })
        );
        assert_eq!(
            parse_listen("[::1]:0").unwrap().map(|s| s.addr()),
            Some("[::1]:0".to_string())
        );
        assert!(parse_listen("127.0.0.1:-2").is_err());
        assert!(parse_listen("127.0.0.1:70000").is_err());
    }

    #[test]
    fn bound_tls_port_extracts_port_or_returns_none() {
        let unix: zenoh::config::Locator = "unixsock-stream//var/tmp/bus.sock".parse().unwrap();
        let tls_v4: zenoh::config::Locator = "tls/127.0.0.1:41234".parse().unwrap();
        let tls_v6: zenoh::config::Locator = "tls/[::1]:42345".parse().unwrap();
        let tls_zero: zenoh::config::Locator = "tls/127.0.0.1:0".parse().unwrap();

        assert_eq!(bound_tls_port(&[]), None);
        assert_eq!(bound_tls_port(std::slice::from_ref(&unix)), None);
        assert_eq!(bound_tls_port(&[unix.clone(), tls_zero]), None);
        assert_eq!(bound_tls_port(&[unix.clone(), tls_v4]), Some(41234));
        assert_eq!(bound_tls_port(&[unix, tls_v6]), Some(42345));
    }

    #[test]
    fn resolve_parent_watch_never_fails_startup_on_non_esrch_errors() {
        use std::sync::Arc;

        #[derive(Clone, Default)]
        struct BufWriter(Arc<Mutex<Vec<u8>>>);

        impl Write for BufWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
            type Writer = BufWriter;
            fn make_writer(&'a self) -> Self::Writer {
                self.clone()
            }
        }

        assert!(matches!(
            resolve_parent_watch(Ok(parent::ParentWatchStart::NotNeeded), 1, false, true),
            ParentWatchMode::None
        ));
        assert!(matches!(
            resolve_parent_watch(Ok(parent::ParentWatchStart::AlreadyGone), 42, true, false),
            ParentWatchMode::AlreadyGone
        ));

        // Check `fd_is_fifo` on a real OS pipe vs `/dev/null`.
        let mut fds = [0 as libc::c_int; 2];
        // SAFETY: `fds` is a valid 2-int array for `pipe(2)`.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        assert!(fd_is_fifo(fds[0]));
        assert!(fd_is_fifo(fds[1]));
        // SAFETY: closing descriptors returned by `pipe(2)`.
        unsafe {
            libc::close(fds[0]);
            libc::close(fds[1]);
        }
        let devnull = std::fs::File::open("/dev/null").expect("open /dev/null");
        assert!(!fd_is_fifo(std::os::fd::AsRawFd::as_raw_fd(&devnull)));

        // ENOSYS / EPERM / EMFILE never abort startup, and log wording accurately
        // distinguishes --no-stdio, piped stdin, and non-pipe stdin.
        let logs = BufWriter::default();
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(logs.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(sub);

        for errno in [libc::ENOSYS, libc::EPERM, libc::EMFILE] {
            for (no_stdio, is_pipe, want) in [
                (
                    true,
                    false,
                    "parent-exit watch unavailable and --no-stdio is set",
                ),
                (false, true, "falling back to stdin EOF (stdin is a pipe)"),
                (
                    false,
                    false,
                    "stdin is not a pipe; stdin EOF will only fire if stdin closes",
                ),
            ] {
                logs.0.lock().unwrap().clear();
                assert!(matches!(
                    resolve_parent_watch(
                        Err(std::io::Error::from_raw_os_error(errno)),
                        42,
                        no_stdio,
                        is_pipe,
                    ),
                    ParentWatchMode::None
                ));
                let text = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
                assert!(
                    text.contains(want),
                    "errno={errno} no_stdio={no_stdio} is_pipe={is_pipe}: want {want:?} in:\n{text}"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn apply_peer_event_ignores_unconfirmed_link_put_and_tracks_confirmed_router() {
        let mk_dir = || {
            tempfile::Builder::new()
                .prefix("abdu-")
                .permissions(std::fs::Permissions::from_mode(0o700))
                .tempdir()
                .expect("tempdir")
        };
        let hub_dir = mk_dir();
        let leaf_dir = mk_dir();
        let hub_id = agent_bus::init_identity(hub_dir.path(), "hub").expect("hub identity");
        let leaf_id = agent_bus::init_identity(leaf_dir.path(), "leaf").expect("leaf identity");
        agent_bus::trust_peer(hub_dir.path(), leaf_id.public_bundle("")).expect("hub trusts leaf");

        let hub_peers = load_peers(hub_dir.path()).expect("hub peers");
        let hub_cfg = zconfig::router_config(&RouterSpec {
            dir: hub_dir.path(),
            id: &hub_id,
            listen: Some("127.0.0.1:0"),
            peers: &hub_peers,
            remote_ops: None,
        })
        .expect("hub router_config");
        let hub = zenoh::open(hub_cfg).await.expect("open hub router");
        let bound_port = bound_tls_port(&hub.info().locators().await).expect("hub tls port");
        let hub_url = format!("tls://127.0.0.1:{bound_port}");

        // An unconfirmed LinkPut (e.g. a peer rejected or closed before active
        // transport confirmation) must NOT stick in `linked`.
        let ghost_zid = "123456789abcdef0123456789abcdef0"
            .parse::<ZenohId>()
            .expect("parse ghost zid");
        let mut linked = HashSet::new();
        let mut startup_seed = HashSet::new();
        apply_peer_event(
            &hub,
            &mut linked,
            &mut startup_seed,
            PeerEvent::LinkPut {
                zid: ghost_zid,
                from_history: false,
            },
        )
        .await;
        assert!(
            linked.is_empty(),
            "unconfirmed LinkPut must not insert into linked set"
        );

        let (link_tx, mut link_rx) = mpsc::unbounded_channel::<ZenohId>();
        let listener = hub
            .info()
            .link_events_listener()
            .history(false)
            .callback(move |ev: zenoh::session::LinkEvent| {
                if ev.kind() == SampleKind::Put {
                    let _ = link_tx.send(*ev.link().zid());
                }
            })
            .await
            .expect("link listener");

        // A real connected peer router IS confirmed against transports()+links(),
        // and RouterDelete removes it.
        agent_bus::trust_peer(leaf_dir.path(), hub_id.public_bundle(&hub_url))
            .expect("leaf trusts hub");
        let leaf_peers = load_peers(leaf_dir.path()).expect("leaf peers");
        let leaf_cfg = zconfig::router_config(&RouterSpec {
            dir: leaf_dir.path(),
            id: &leaf_id,
            listen: None,
            peers: &leaf_peers,
            remote_ops: None,
        })
        .expect("leaf router_config");
        let leaf = zenoh::open(leaf_cfg).await.expect("open leaf router");
        let leaf_zid = leaf.zid();
        let got_zid = tokio::time::timeout(Duration::from_secs(10), link_rx.recv())
            .await
            .expect("timed out waiting for LinkEvent::Put")
            .expect("link_rx closed");
        assert_eq!(got_zid, leaf_zid);

        // History LinkPut inserts the live peer AND records it in startup_seed
        // so it remains subject to reconfirmation until a non-history event.
        apply_peer_event(
            &hub,
            &mut linked,
            &mut startup_seed,
            PeerEvent::LinkPut {
                zid: leaf_zid,
                from_history: true,
            },
        )
        .await;
        assert_eq!(linked.len(), 1);
        assert!(linked.contains(&leaf_zid));
        assert!(
            startup_seed.contains(&leaf_zid),
            "history LinkPut must keep zid in startup_seed"
        );

        // Non-router (local client) connecting to hub must not be confirmed as a router.
        let cli_cfg = zconfig::client_config(hub_dir.path()).expect("client_config");
        let cli = zenoh::open(cli_cfg).await.expect("open local client");
        let cli_zid = cli.zid();
        let got_cli = tokio::time::timeout(Duration::from_secs(10), link_rx.recv())
            .await
            .expect("timed out waiting for client LinkEvent::Put")
            .expect("link_rx closed");
        assert_eq!(got_cli, cli_zid);
        apply_peer_event(
            &hub,
            &mut linked,
            &mut startup_seed,
            PeerEvent::LinkPut {
                zid: cli_zid,
                from_history: false,
            },
        )
        .await;
        assert_eq!(linked.len(), 1, "client LinkPut must not count as a router");

        // Router connected solely over unixsock-stream (bus.sock) must be ignored
        // by seed_linked_routers and confirm_active_router, matching link_listener.
        let mut unix_router_cfg = zenoh::Config::default();
        unix_router_cfg.insert_json5("mode", r#""router""#).unwrap();
        unix_router_cfg
            .insert_json5(
                "connect/endpoints",
                &serde_json::to_string(&vec![zconfig::local_locator(hub_dir.path())]).unwrap(),
            )
            .unwrap();
        unix_router_cfg
            .insert_json5("scouting/multicast/enabled", "false")
            .unwrap();
        unix_router_cfg
            .insert_json5("scouting/gossip/enabled", "false")
            .unwrap();
        unix_router_cfg
            .insert_json5("listen/endpoints", "[]")
            .unwrap();
        let unix_router = zenoh::open(unix_router_cfg)
            .await
            .expect("open unix-connected router");
        let unix_router_zid = unix_router.zid();
        let got_unix = tokio::time::timeout(Duration::from_secs(10), link_rx.recv())
            .await
            .expect("timed out waiting for unix router LinkEvent::Put")
            .expect("link_rx closed");
        assert_eq!(got_unix, unix_router_zid);
        assert!(
            !confirm_active_router(&hub, unix_router_zid).await,
            "unix-connected router must not be confirmed as a peer link"
        );
        let seeded = seed_linked_routers(&hub).await;
        assert!(
            seeded.contains(&leaf_zid) && !seeded.contains(&unix_router_zid),
            "seed_linked_routers must include TLS peer and exclude unix router: {seeded:?}"
        );

        // Startup seed reconfirmation evicts any ghost zid rejected inside Zenoh's
        // setup window while keeping still-active seeded zids in `startup_seed`
        // (so a history replay during the setup window cannot prematurely drain
        // them) until a non-history LinkPut confirms them.
        startup_seed.insert(ghost_zid);
        linked.insert(ghost_zid);
        reconfirm_startup_seed(&hub, &mut linked, &mut startup_seed).await;
        assert!(!startup_seed.contains(&ghost_zid));
        assert!(!linked.contains(&ghost_zid));
        assert!(linked.contains(&leaf_zid));
        assert!(
            startup_seed.contains(&leaf_zid),
            "active seeded zid stays in startup_seed until confirmed by non-history event"
        );

        // A live (non-history) LinkPut confirms `leaf_zid` and removes it from `startup_seed`.
        apply_peer_event(
            &hub,
            &mut linked,
            &mut startup_seed,
            PeerEvent::LinkPut {
                zid: leaf_zid,
                from_history: false,
            },
        )
        .await;
        assert!(!startup_seed.contains(&leaf_zid));
        assert!(linked.contains(&leaf_zid));

        // RouterDelete removes the router zid.
        apply_peer_event(
            &hub,
            &mut linked,
            &mut startup_seed,
            PeerEvent::RouterDelete(leaf_zid),
        )
        .await;
        assert!(linked.is_empty());

        let _ = listener.undeclare().await;
        let _ = unix_router.close().await;
        let _ = cli.close().await;
        let _ = leaf.close().await;
        let _ = hub.close().await;
    }

    #[test]
    fn overlong_dir_fails_up_front_before_touching_files() {
        let base = tempfile::Builder::new()
            .prefix("busd-sunlen-")
            .tempdir()
            .unwrap();
        let pad = "a".repeat(agent_bus::max_socket_path_len());
        let long_dir = base.path().join(&pad);
        std::fs::create_dir_all(&long_dir).unwrap();
        std::fs::set_permissions(&long_dir, std::fs::Permissions::from_mode(0o700)).unwrap();

        let cli = CliArgs {
            dir: long_dir.clone(),
            host: "test-host".into(),
            listen: String::new(),
            remote_ops: None,
            no_stdio: true,
            parent_pid: 0,
            lease_ms: None,
            keep_alive: None,
            backoff_init_ms: None,
            backoff_max_ms: None,
            dp_listen: String::new(),
            dp_port: DEFAULT_DP_PORT,
            dp_edge: false,
            dp_gso: None,
            dp_connect_timeout_ms: None,
            dp_packet_threshold: None,
            dp_max_ack_delay_ms: None,
            dp_disabled: false,
        };
        let err = run_checked(&cli, 0).expect_err("overlong --dir must fail up front");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("bus.sock")
                && msg.contains("Unix socket limit")
                && msg.contains("108 on Linux")
                && msg.contains("104 on macOS")
                && msg.contains("--dir"),
            "unexpected error: {msg}"
        );
        // Must fail before creating bus.log or busd.lock.
        assert!(!long_dir.join(BUS_LOG_FILE).exists());
        assert!(!long_dir.join(BUSD_LOCK_FILE).exists());

        // `report_err` with `--no-stdio` writes the clear error to busd.err
        // without calling `run()` in-process (which calls `setsid()`).
        report_err(Some(&long_dir), true, &err);
        let err_file = std::fs::read_to_string(long_dir.join(BUSD_ERR_FILE)).unwrap();
        assert!(
            err_file.contains("bus.sock") && err_file.contains("Unix socket limit"),
            "busd.err = {err_file}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_step_completes_fast_and_bounds_stalled_future() {
        assert!(
            run_shutdown_step("fast", Duration::from_secs(2), async {}).await,
            "immediately-ready shutdown step must return true"
        );
        assert!(
            !run_shutdown_step(
                "stalled",
                Duration::from_secs(2),
                std::future::pending::<()>()
            )
            .await,
            "stalled shutdown step must time out and return false"
        );
    }

    #[test]
    fn parse_dp_flags_and_build_dp_config() {
        let Ok(ParseOutcome::Run(cli)) = parse_flags(&s(&[
            "--dir",
            "/var/tmp/dp-hub",
            "--host",
            "hub",
            "--listen",
            "0.0.0.0:7422",
            "--dp-listen",
            "[::]:7423",
            "--dp-port",
            "7499",
            "--dp-edge",
            "--dp-gso",
            "off",
            "--dp-connect-timeout-ms",
            "400",
            "--dp-packet-threshold",
            "8",
            "--dp-max-ack-delay-ms",
            "3",
        ])) else {
            panic!("expected valid DP flags");
        };
        assert_eq!(cli.dp_listen, "[::]:7423");
        assert_eq!(cli.dp_port, 7499);
        assert!(cli.dp_edge);
        assert_eq!(cli.dp_gso, Some(false));
        assert_eq!(cli.dp_connect_timeout_ms, Some(400));
        assert_eq!(cli.dp_packet_threshold, Some(8));
        assert_eq!(cli.dp_max_ack_delay_ms, Some(3));
        assert!(!cli.dp_disabled);

        let cfg = build_dp_config(&cli, true).unwrap().expect("hub DP config");
        assert!(cfg.is_hub);
        assert_eq!(cfg.listen_addr, Some("[::]:7423".parse().unwrap()));
        assert_eq!(cfg.default_port, 7499);
        assert!(cfg.edge_profile);
        assert_eq!(cfg.enable_gso, Some(false));
        assert_eq!(cfg.connect_timeout, Duration::from_millis(400));
        assert_eq!(cfg.packet_threshold, 8);
        assert_eq!(cfg.max_ack_delay, Some(Duration::from_millis(3)));

        // Hub without --dp-listen keeps DP inactive (no unsolicited UDP port).
        let mut hub_no_dp = cli.clone();
        hub_no_dp.dp_listen.clear();
        assert!(build_dp_config(&hub_no_dp, true).unwrap().is_none());

        // Leaf without --dp-listen enables outbound-only DP.
        let leaf_cfg = build_dp_config(&hub_no_dp, false)
            .unwrap()
            .expect("leaf DP config");
        assert!(!leaf_cfg.is_hub);
        assert!(leaf_cfg.listen_addr.is_none());

        // --dp-disabled disables DP on both hub and leaf.
        let mut disabled = cli.clone();
        disabled.dp_disabled = true;
        assert!(build_dp_config(&disabled, true).unwrap().is_none());
        assert!(build_dp_config(&disabled, false).unwrap().is_none());

        // Invalid values rejected cleanly.
        assert!(parse_flags(&s(&["--dir", "/tmp/x", "--host", "h", "--dp-gso", "maybe"])).is_err());
        assert!(parse_flags(&s(&["--dir", "/tmp/x", "--host", "h", "--dp-port", "0"])).is_err());
        assert!(
            parse_flags(&s(&[
                "--dir",
                "/tmp/x",
                "--host",
                "h",
                "--dp-listen",
                "not-a-sockaddr"
            ]))
            .is_err()
        );
        assert!(
            parse_flags(&s(&[
                "--dir",
                "/tmp/x",
                "--host",
                "h",
                "--dp-connect-timeout-ms",
                "0"
            ]))
            .is_err()
        );
        assert!(
            parse_flags(&s(&[
                "--dir",
                "/tmp/x",
                "--host",
                "h",
                "--dp-packet-threshold",
                "0"
            ]))
            .is_err()
        );
    }

    #[test]
    fn busd_runtime_worker_threads_profile() {
        assert_eq!(busd_worker_threads(false), 4);
        assert_eq!(busd_worker_threads(true), 2);
    }
}
