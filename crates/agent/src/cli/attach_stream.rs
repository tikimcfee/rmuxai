//! Remote `agent attach name@host` and `agent resume name@host --attach` over
//! `<bus_dir>/stream.sock` using `g3d --fd N`.
//!
//! State model:
//! - `g3d-termd` is the single authority for terminal state (owner, lease,
//!   size, writer, liveness).
//! - The bus (`stream.sock`) is opaque byte transport plus monotonic
//!   `watch_links` host liveness (`alive` AND `serves/stream`).
//! - This runner owns no terminal state; it runs `g3d --fd N` as a direct child
//!   in the foreground process group and redials on exit 75 strictly on events
//!   (never a timer).

use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use agent_base::gostd::strconv::quote;
use agent_bus::{AgentRef, Context, LinkFeedEvent, StreamDialError, StreamErrorCode};
use agent_service::AGENT_STATUS_ENDED;
use agent_termd::{
    AttachMode, AttachPlan, AttachProbe, DEFAULT_NAMESPACE, attach_binary,
    build_attach_plan_for_fd, probe_attach_stream, probe_g3d_attach_caps, probe_g3d_fd_support,
};
use anyhow::Context as _;
use serde::{Deserialize, Serialize};

use super::attach::{ATTACH_OWNED_EXIT_CODE, format_owned_error, gone_attach_error};
use super::bus_dir_watch::{BusDirWatcher, drain_fd};
use super::bus_stream::stream_socket_path;
use super::exit::ExitError;
use super::output::plural;
use super::remote::{call_remote, is_no_responders, known_hosts, trusted_hosts};
use super::root::Ctx;
use super::watch::nonblocking_pipe;

/// Exit code matching `g3d --fd` (`EX_TEMPFAIL`): returned when remote
/// `g3d-termd` repeatedly drops the stream (`ERROR restart` / EOF) across
/// [`MAX_IMMEDIATE_REDIALS`] consecutive immediate redials without any
/// `watch_links` transition in between.
pub const ATTACH_RECONNECT_EXIT_CODE: i32 = 75;

/// Structural retry bound (not a timer) on consecutive immediate redials when
/// `g3d --fd` exits 75 while `watch_links` still reports the host link up (for
/// example, a remote `g3d-termd` crash loop). Any `watch_links` transition for
/// the host or local bus resets this counter to 0, as does any `g3d` exit code
/// other than 75. On the `(MAX_IMMEDIATE_REDIALS + 1)`-th consecutive exit 75
/// without a link transition, `agent attach` fails loud with exit 75.
pub const MAX_IMMEDIATE_REDIALS: u32 = 3;

/// Maximum byte length of a single JSON line read from `stream.sock` (`dial`
/// reply or `watch_links` NDJSON event).
const MAX_STREAM_LINE: usize = 8192;

#[derive(Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum StreamSockClientReq<'a> {
    Dial { host: &'a str, service: &'a str },
    WatchLinks,
}

#[derive(Deserialize)]
struct DialReply {
    ok: bool,
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

#[derive(Debug)]
enum DialFailure {
    LocalSocketUnavailable(io::Error),
    Rejected(StreamDialError),
    Io(anyhow::Error),
}

fn is_link_wait_code(code: StreamErrorCode) -> bool {
    matches!(
        code,
        StreamErrorCode::HostOffline | StreamErrorCode::NotReady | StreamErrorCode::BusDown
    )
}

fn format_dial_error(err: DialFailure, host: &str, ns: &str, sock_path: &Path) -> anyhow::Error {
    match err {
        DialFailure::LocalSocketUnavailable(e) => anyhow::anyhow!(
            "local bus stream socket ({}) is not running ({e}); start or restart the bus with agent bus start / agent bus restart",
            sock_path.display()
        ),
        DialFailure::Io(e) => e.context(format!("dialing terminal stream to {host} (termd/{ns})")),
        DialFailure::Rejected(e) => {
            let msg = agent_base::util::sanitize_terminal(&e.message);
            match e.code {
                StreamErrorCode::NoHost => anyhow::anyhow!(
                    "{host} is not linked on the bus; link it with agent bus trust <{host}.pub.json> and agent bus restart"
                ),
                StreamErrorCode::HostOffline => anyhow::anyhow!(
                    "{host} is not linked on the bus (offline); check agent bus status or run agent bus start on {host}"
                ),
                StreamErrorCode::NotReady => anyhow::anyhow!(
                    "{host} is online on the bus but is not serving terminal streams ({msg}); ensure stream is in --remote-ops and update agent on {host}"
                ),
                StreamErrorCode::Refused => {
                    anyhow::anyhow!("{host} refused terminal stream for termd/{ns}: {msg}")
                }
                StreamErrorCode::NotFound => {
                    anyhow::anyhow!("termd namespace {ns:?} is not running on {host}: {msg}")
                }
                StreamErrorCode::TooMany => {
                    anyhow::anyhow!("{host} has too many open bus streams: {msg}")
                }
                StreamErrorCode::BusDown => anyhow::anyhow!(
                    "this host's bus is not connected ({msg}); check agent bus status"
                ),
                StreamErrorCode::Timeout => anyhow::anyhow!(
                    "timed out opening terminal stream to {host} (termd/{ns}): {msg}"
                ),
                StreamErrorCode::Local | StreamErrorCode::BadRequest => anyhow::anyhow!(
                    "stream dial to {host} (termd/{ns}) failed ({}): {msg}",
                    e.code
                ),
            }
        }
    }
}

/// Formats an RPC `NoRespondersError` when reaching `host` for attach/resume
/// into a clear "not linked on the bus" error instead of attempting SSH.
pub(crate) fn format_unlinked_host_error(
    ctx: &Ctx,
    host: &str,
    err: anyhow::Error,
) -> anyhow::Error {
    if !is_no_responders(&err) {
        return err;
    }
    let trusted = trusted_hosts(ctx).iter().any(|h| h == host);
    if trusted {
        anyhow::anyhow!(
            "{host} is not linked on the bus right now (trusted, but offline); check agent bus status or run agent bus start on {host}"
        )
    } else {
        anyhow::anyhow!(
            "{host} is not linked on the bus; link it with agent bus trust <{host}.pub.json> and agent bus restart ({})",
            known_hosts(ctx)
        )
    }
}

/// Resolves `(namespace, session)` for `r` via the bus `list` RPC, then opens
/// the remote session over `<bus_dir>/stream.sock` with `g3d --fd N`.
pub(crate) fn attach_remote(ctx: &Ctx, r: &AgentRef, mode: AttachMode) -> anyhow::Result<()> {
    let resp = call_remote(ctx, &r.host, |c| {
        c.list_host(&Context::background(), &r.host)
    })
    .map_err(|e| format_unlinked_host_error(ctx, &r.host, e))
    .with_context(|| format!("looking up {r} on {}", r.host))?;

    let Some(a) = resp.agents.iter().find(|a| a.name == r.name) else {
        anyhow::bail!(
            "agent {} not found on host {} ({} there: agent list --host {})",
            quote(&r.name),
            r.host,
            plural(resp.agents.len(), "agent"),
            r.host
        );
    };

    if a.attached == Some(false) {
        let reason = if a.status == AGENT_STATUS_ENDED.as_str() {
            a.end_reason.as_str()
        } else {
            ""
        };
        return Err(gone_attach_error(
            &r.to_string(),
            &a.session,
            reason,
            a.resumable == Some(true),
        ));
    }

    let ns = if a.namespace.is_empty() {
        DEFAULT_NAMESPACE
    } else {
        a.namespace.as_str()
    };
    attach_remote_session(ctx, &r.to_string(), &r.host, ns, &a.session, mode)
}

/// Opens a remote `g3d-termd` session `(host, ns, session)` over
/// `<bus_dir>/stream.sock` using `g3d --fd N` as a child process with
/// event-driven exit-75 redial.
pub(crate) fn attach_remote_session(
    ctx: &Ctx,
    target_label: &str,
    host: &str,
    ns: &str,
    session: &str,
    mode: AttachMode,
) -> anyhow::Result<()> {
    validate_remote_target(ns, session)?;

    let cfg = ctx.cfg();
    let g3d_bin = attach_binary(&cfg.g3d_binary, &cfg.termd_binary)
        .with_context(|| format!("attaching to {target_label}"))?;
    if !probe_g3d_fd_support(&g3d_bin) {
        anyhow::bail!(
            "g3d ({}) predates --fd (g3d-termd 1.10); update g3d to attach over the bus stream",
            agent_base::util::sanitize_terminal(&g3d_bin.to_string_lossy())
        );
    }

    let bus_dir = PathBuf::from(cfg.bus_dir());
    let sock_path = stream_socket_path(&bus_dir);
    let service = format!("termd/{ns}");

    let (g3d_restore, g3d_if_vacant) = probe_g3d_attach_caps(&g3d_bin, true);
    let probe = match mode {
        AttachMode::Transient { force: false } => {
            let probe_sock = dial_stream_sock(&sock_path, host, &service)
                .map_err(|e| format_dial_error(e, host, ns, &sock_path))?;
            let (daemon_if_vacant, owner) = probe_attach_stream(probe_sock, session)?;
            AttachProbe {
                daemon_if_vacant,
                owner,
                g3d_restore,
                g3d_if_vacant,
            }
        }
        AttachMode::Durable
        | AttachMode::NoTake
        | AttachMode::Watch
        | AttachMode::Transient { force: true } => AttachProbe {
            daemon_if_vacant: true,
            owner: None,
            g3d_restore,
            g3d_if_vacant,
        },
    };

    // Evaluate initial attach plan BEFORE opening watch_links or dialing the
    // attach stream so an owned pre-check refuses cleanly with exit 4 + hint.
    let initial_note = match build_attach_plan_for_fd(&g3d_bin, 3, session, mode, &probe, false) {
        AttachPlan::Owned { owner, restores } => {
            return Err(owned_exit_error(target_label, owner.as_ref(), restores));
        }
        AttachPlan::Exec { note, .. } => note,
    };
    if let Some(note) = initial_note {
        ctx.notice(note);
    }

    // Open persistent watch_links BEFORE the initial dial so every subsequent
    // link transition is strictly ordered against `LinkTracker`'s mutex.
    let mut watcher = WatchLinksClient::connect(&sock_path, host)
        .map_err(|e| format_dial_error(e, host, ns, &sock_path))?;

    let mut stream = dial_stream_sock(&sock_path, host, &service)
        .map_err(|e| format_dial_error(e, host, ns, &sock_path))?;

    // Drain any initial snapshot already buffered in watch_links so `host_ver`
    // is populated before `g3d` starts.
    watcher.drain_nonblocking();

    let signals = AttachSignals::install().context("installing attach signal handlers")?;

    let mut redial = false;
    let mut immediate_redials: u32 = 0;
    let mut last_transition_seq = watcher.transition_seq();

    loop {
        stream = ensure_fd_at_least_3(stream).context("preparing stream fd for g3d --fd")?;
        let raw_fd = stream.as_raw_fd();
        let AttachPlan::Exec { bin, argv, .. } =
            build_attach_plan_for_fd(&g3d_bin, raw_fd, session, mode, &probe, redial)
        else {
            unreachable!("initial owned refusal already returned; redial never returns Owned");
        };

        let saved_tty = SavedTermios::capture_stdin();
        watcher.note_attached();
        signals.clear_child_exited();

        let mut cmd = Command::new(&bin);
        if let Some((first, rest)) = argv.split_first() {
            cmd.arg0(first).args(rest);
        }
        // SAFETY: pre_exec only invokes async-signal-safe fcntl/signal/sigprocmask
        // calls to clear FD_CLOEXEC on `raw_fd` and restore default signal state
        // for the child `g3d` process.
        unsafe {
            cmd.pre_exec(move || {
                if libc::fcntl(raw_fd, libc::F_SETFD, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                reset_child_signals();
                Ok(())
            });
        }
        let mut child = cmd
            .spawn()
            .with_context(|| format!("running {bin} for {target_label}"))?;

        // Close parent's copy immediately so `g3d` is the sole owner of the
        // `stream.sock` fd and closing/detaching `g3d` triggers EOF immediately.
        drop(stream);

        let (status, stop_sig) = wait_child_and_watch(&mut child, &mut watcher, &signals)?;

        if stop_sig != 0 {
            if let Some(sig) = status.signal() {
                saved_tty.restore();
                return Err(ExitError::silent(
                    128 + sig,
                    anyhow::anyhow!("g3d terminated by signal {sig}"),
                )
                .into());
            }
            let code = status.code().unwrap_or(1);
            if code == 0 {
                return Ok(());
            }
            return Err(ExitError::silent(code, anyhow::anyhow!("g3d exited {code}")).into());
        }

        if let Some(sig) = status.signal() {
            saved_tty.restore();
            return Err(ExitError::silent(
                128 + sig,
                anyhow::anyhow!("g3d terminated by signal {sig}"),
            )
            .into());
        }

        let code = status.code().unwrap_or(1);
        if code == 0 {
            return Ok(());
        }
        if code == ATTACH_OWNED_EXIT_CODE {
            let mut err = ExitError::silent(
                ATTACH_OWNED_EXIT_CODE,
                anyhow::anyhow!("{target_label} is already owned by another client"),
            );
            if matches!(mode, AttachMode::Transient { .. } | AttachMode::Durable) {
                err = err.with_hint(owned_hint(target_label, probe.g3d_restore));
            }
            return Err(err.into());
        }
        if code != ATTACH_RECONNECT_EXIT_CODE {
            return Err(ExitError::silent(code, anyhow::anyhow!("g3d exited {code}")).into());
        }

        // `g3d --fd` exited 75 (ERROR restart or stream EOF). Drain any queued
        // watch_links events before deciding immediate redial vs link wait.
        watcher.drain_nonblocking();
        if watcher.transition_seq() != last_transition_seq {
            immediate_redials = 0;
            last_transition_seq = watcher.transition_seq();
        }

        if watcher.can_immediate_redial() {
            if immediate_redials >= MAX_IMMEDIATE_REDIALS {
                return Err(ExitError::new(
                    ATTACH_RECONNECT_EXIT_CODE,
                    anyhow::anyhow!(
                        "the remote termd on {host} keeps restarting ({MAX_IMMEDIATE_REDIALS} consecutive reconnects); run agent attach {target_label} again once it is stable"
                    ),
                )
                .into());
            }
            immediate_redials += 1;
            match dial_stream_sock(&sock_path, host, &service) {
                Ok(new_stream) => {
                    stream = new_stream;
                    redial = true;
                    continue;
                }
                Err(DialFailure::Rejected(e)) if is_link_wait_code(e.code) => {
                    watcher.mark_link_down_from_dial(e.code.as_str());
                }
                Err(DialFailure::LocalSocketUnavailable(_)) => {
                    watcher.mark_bus_down_from_dial();
                }
                Err(other) => {
                    return Err(format_dial_error(other, host, ns, &sock_path));
                }
            }
        }

        // Link (or local bus) is down: wait purely event-driven on watch_links
        // (reconnecting via BusDirWatcher on local bus restart). Zero timers.
        if !ctx.quiet() {
            let reason = watcher.down_reason();
            let _ = writeln!(
                ctx.err(),
                "[{target_label}: connection lost ({reason}); waiting for {host} link up — Ctrl-C to stop]"
            );
        }

        loop {
            match watcher.wait_for_link_up(&bus_dir, &sock_path, &signals) {
                LinkWaitOutcome::Interrupted(sig) => {
                    if !ctx.quiet() {
                        let _ = writeln!(ctx.err(), "[stopped waiting for {host}]");
                    }
                    return Err(ExitError::silent(
                        128 + sig,
                        anyhow::anyhow!("interrupted while waiting for {host}"),
                    )
                    .into());
                }
                LinkWaitOutcome::Up => {
                    immediate_redials = 0;
                    last_transition_seq = watcher.transition_seq();
                    match dial_stream_sock(&sock_path, host, &service) {
                        Ok(new_stream) => {
                            stream = new_stream;
                            redial = true;
                            break;
                        }
                        Err(DialFailure::Rejected(e)) if is_link_wait_code(e.code) => {
                            watcher.mark_link_down_from_dial(e.code.as_str());
                        }
                        Err(DialFailure::LocalSocketUnavailable(_)) => {
                            watcher.mark_bus_down_from_dial();
                        }
                        Err(other) => {
                            return Err(format_dial_error(other, host, ns, &sock_path));
                        }
                    }
                }
            }
        }
    }
}

fn validate_remote_target(ns: &str, session: &str) -> anyhow::Result<()> {
    if ns.is_empty() || ns == "." || ns == ".." {
        anyhow::bail!("invalid remote termd namespace {ns:?}");
    }
    agent_base::config::validate_termd_name("termd namespace", ns)?;
    agent_termd::validate_terminal_id(session)?;
    Ok(())
}

fn owned_hint(target: &str, restores: bool) -> String {
    if restores {
        format!(
            "agent attach --force {target} takes it anyway and puts the size and owner back on detach; agent attach --no-take {target} views it at its current size"
        )
    } else {
        format!(
            "agent attach --force {target} takes it anyway (this g3d binary predates --restore, so size and owner will not be restored on detach); agent attach --no-take {target} views it at its current size"
        )
    }
}

fn owned_exit_error(
    target: &str,
    owner: Option<&g3d_wire::OwnerInfo>,
    restores: bool,
) -> anyhow::Error {
    let msg = format_owned_error(target, owner);
    ExitError::new(ATTACH_OWNED_EXIT_CODE, anyhow::anyhow!("{msg}"))
        .with_hint(owned_hint(target, restores))
        .into()
}

fn connect_stream_sock_verified(sock_path: &Path) -> Result<UnixStream, DialFailure> {
    if let Some(dir) = sock_path.parent().filter(|p| !p.as_os_str().is_empty())
        && let Err(e) = agent_termd::check_socket_dir(dir)
    {
        if e.chain().any(|c| {
            c.downcast_ref::<io::Error>()
                .is_some_and(|ioe| ioe.kind() == io::ErrorKind::NotFound)
        }) {
            return Err(DialFailure::LocalSocketUnavailable(io::Error::new(
                io::ErrorKind::NotFound,
                format!("bus directory {} does not exist", dir.display()),
            )));
        }
        return Err(DialFailure::Io(
            e.context(format!("unsafe bus directory {}", dir.display())),
        ));
    }
    let sock = UnixStream::connect(sock_path).map_err(|e| {
        if matches!(
            e.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
        ) {
            DialFailure::LocalSocketUnavailable(e)
        } else {
            DialFailure::Io(anyhow::anyhow!(
                "connecting to {}: {e}",
                sock_path.display()
            ))
        }
    })?;
    if let Err(e) = agent_termd::verify_peer_creds(&sock) {
        return Err(DialFailure::Io(
            e.context(format!("verifying peer on {}", sock_path.display())),
        ));
    }
    set_nosigpipe(&sock).map_err(|e| DialFailure::Io(e.into()))?;
    Ok(sock)
}

fn set_nosigpipe(sock: &UnixStream) -> io::Result<()> {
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
    #[cfg(not(target_os = "macos"))]
    let _ = sock;
    Ok(())
}

fn write_all_nosigpipe(sock: &UnixStream, buf: &[u8]) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let flags = 0;

    let mut off = 0usize;
    while off < buf.len() {
        // SAFETY: valid open socket fd and slice range.
        let n = unsafe {
            libc::send(
                sock.as_raw_fd(),
                buf[off..].as_ptr().cast(),
                buf.len() - off,
                flags,
            )
        };
        if n > 0 {
            off += n as usize;
        } else if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "stream.sock closed while writing request",
            ));
        } else {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
    }
    Ok(())
}

/// Reads one `\n`-terminated JSON line directly from `sock` byte-by-byte
/// (capped at [`MAX_STREAM_LINE`]) without any `BufReader` buffering so zero
/// bytes after `\n` are ever consumed from the kernel socket buffer before
/// handing `sock` to `g3d --fd N`.
fn read_reply_line_exact(sock: &mut UnixStream) -> io::Result<Vec<u8>> {
    let mut line = Vec::with_capacity(128);
    let mut b = [0u8; 1];
    loop {
        match sock.read(&mut b) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "stream.sock closed before dial reply",
                ));
            }
            Ok(_) => {
                if b[0] == b'\n' {
                    if line.last() == Some(&b'\r') {
                        line.pop();
                    }
                    return Ok(line);
                }
                if line.len() >= MAX_STREAM_LINE {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("stream.sock dial reply exceeded {MAX_STREAM_LINE} bytes"),
                    ));
                }
                line.push(b[0]);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
}

fn dial_stream_sock(
    sock_path: &Path,
    host: &str,
    service: &str,
) -> Result<UnixStream, DialFailure> {
    let mut sock = connect_stream_sock_verified(sock_path)?;
    sock.set_nonblocking(false)
        .map_err(|e| DialFailure::Io(e.into()))?;

    let mut req = serde_json::to_vec(&StreamSockClientReq::Dial { host, service })
        .map_err(|e| DialFailure::Io(e.into()))?;
    req.push(b'\n');
    write_all_nosigpipe(&sock, &req)
        .map_err(|e| DialFailure::Io(anyhow::anyhow!("sending stream dial request: {e}")))?;

    let line = read_reply_line_exact(&mut sock)
        .map_err(|e| DialFailure::Io(anyhow::anyhow!("reading stream dial reply: {e}")))?;
    let reply: DialReply = serde_json::from_slice(&line)
        .map_err(|e| DialFailure::Io(anyhow::anyhow!("parsing stream dial reply: {e}")))?;
    if reply.ok {
        return Ok(sock);
    }
    let clean_msg = agent_base::util::sanitize_terminal(&reply.message);
    Err(DialFailure::Rejected(StreamDialError::new(
        StreamErrorCode::parse(&reply.code),
        clean_msg,
    )))
}

fn ensure_fd_at_least_3(stream: UnixStream) -> io::Result<UnixStream> {
    if stream.as_raw_fd() >= 3 {
        return Ok(stream);
    }
    // SAFETY: F_DUPFD_CLOEXEC allocates a fresh fd >= 3 from an owned open fd.
    let new_fd = unsafe { libc::fcntl(stream.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) };
    if new_fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `new_fd` is freshly duplicated and owned exclusively here.
    let owned = unsafe { OwnedFd::from_raw_fd(new_fd) };
    drop(stream);
    Ok(UnixStream::from(owned))
}

// ---------------------------------------------------------------------------
// Persistent non-blocking `watch_links` client + `BusDirWatcher` reconnect
// ---------------------------------------------------------------------------

enum LinkWaitOutcome {
    Up,
    Interrupted(i32),
}

struct WatchLinksClient {
    sock: Option<UnixStream>,
    buf: Vec<u8>,
    target_host: String,
    bus_up: bool,
    host_up: bool,
    host_ver: u64,
    seen_initial_host_ver: bool,
    saw_down_since_attach: bool,
    /// Set when `dial` observed a link drop before `watch_links` delivered the
    /// matching `down` event, so a stale pre-drop `up` snapshot cannot wake
    /// `wait_for_link_up` before the `down` event (or a socket reconnect) lands.
    awaiting_down_before_up: bool,
    last_down_reason: Option<String>,
    transition_seq: u64,
}

impl WatchLinksClient {
    fn connect(sock_path: &Path, target_host: &str) -> Result<Self, DialFailure> {
        let sock = open_watch_links_sock(sock_path)?;
        Ok(Self {
            sock: Some(sock),
            buf: Vec::with_capacity(512),
            target_host: target_host.to_string(),
            bus_up: true,
            host_up: true,
            host_ver: 0,
            seen_initial_host_ver: false,
            saw_down_since_attach: false,
            awaiting_down_before_up: false,
            last_down_reason: None,
            transition_seq: 0,
        })
    }

    fn sock_fd(&self) -> RawFd {
        self.sock.as_ref().map_or(-1, AsRawFd::as_raw_fd)
    }

    fn transition_seq(&self) -> u64 {
        self.transition_seq
    }

    fn note_attached(&mut self) {
        self.saw_down_since_attach = false;
    }

    fn can_immediate_redial(&self) -> bool {
        self.sock.is_some() && self.bus_up && self.host_up && !self.saw_down_since_attach
    }

    fn down_reason(&self) -> &str {
        self.last_down_reason
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(if self.bus_up {
                "host_offline"
            } else {
                "bus_down"
            })
    }

    fn mark_link_down_from_dial(&mut self, reason: &str) {
        let already_down = !self.host_up || !self.bus_up || self.saw_down_since_attach;
        self.host_up = false;
        self.saw_down_since_attach = true;
        self.last_down_reason = Some(reason.to_string());
        if !already_down {
            // `LinkTracker::open` observed the drop under the same lock that
            // queued the `down` event to this watcher. Wait past that `down`
            // event (or a fresh socket reconnect) so a stale queued `up`
            // snapshot never triggers a premature redial.
            self.awaiting_down_before_up = true;
        }
    }

    fn mark_bus_down_from_dial(&mut self) {
        self.on_eof();
    }

    fn on_eof(&mut self) {
        self.sock = None;
        self.buf.clear();
        self.bus_up = false;
        self.host_up = false;
        self.host_ver = 0;
        self.seen_initial_host_ver = false;
        self.saw_down_since_attach = true;
        self.awaiting_down_before_up = false;
        self.last_down_reason = Some("bus_down".to_string());
        self.transition_seq += 1;
    }

    fn apply_event(&mut self, ev: LinkFeedEvent) {
        match ev {
            LinkFeedEvent::Bus { up } => {
                if up != self.bus_up {
                    self.transition_seq += 1;
                }
                self.bus_up = up;
                if !up {
                    self.host_up = false;
                    self.saw_down_since_attach = true;
                    self.awaiting_down_before_up = false;
                    self.last_down_reason = Some("bus_down".to_string());
                }
            }
            LinkFeedEvent::Link {
                host,
                up,
                reason,
                ver,
            } => {
                if host != self.target_host {
                    return;
                }
                if self.seen_initial_host_ver && ver < self.host_ver {
                    return;
                }
                if !up {
                    if self.host_up || (self.seen_initial_host_ver && ver > self.host_ver) {
                        self.transition_seq += 1;
                    }
                    self.seen_initial_host_ver = true;
                    self.host_ver = ver;
                    self.host_up = false;
                    self.saw_down_since_attach = true;
                    self.awaiting_down_before_up = false;
                    self.last_down_reason = reason
                        .map(|r| agent_base::util::sanitize_terminal(&r))
                        .filter(|r| !r.is_empty())
                        .or_else(|| Some("host_offline".to_string()));
                } else {
                    if self.awaiting_down_before_up {
                        // Stale pre-drop `up` snapshot still in flight before
                        // the matching `down` event: record version but keep
                        // waiting for `down` then the new `up`.
                        self.seen_initial_host_ver = true;
                        self.host_ver = ver;
                        return;
                    }
                    if self.seen_initial_host_ver && (ver > self.host_ver || !self.host_up) {
                        self.transition_seq += 1;
                    } else if !self.host_up {
                        // Reconnected watch_links reporting the host up again.
                        self.transition_seq += 1;
                    }
                    self.seen_initial_host_ver = true;
                    self.host_ver = ver;
                    self.host_up = true;
                    self.last_down_reason = None;
                }
            }
        }
    }

    fn drain_nonblocking(&mut self) {
        let mut tmp = [0u8; 2048];
        loop {
            let Some(sock) = self.sock.as_ref() else {
                return;
            };
            // SAFETY: non-blocking recv on owned UnixStream fd into stack buffer.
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
                for &b in chunk {
                    if b == b'\n' {
                        if self.buf.last() == Some(&b'\r') {
                            self.buf.pop();
                        }
                        if !self.buf.is_empty()
                            && let Ok(ev) = serde_json::from_slice::<LinkFeedEvent>(&self.buf)
                        {
                            self.apply_event(ev);
                        }
                        self.buf.clear();
                    } else if self.buf.len() < MAX_STREAM_LINE {
                        self.buf.push(b);
                    } else {
                        // Oversize malformed line: drop watcher and reconnect cleanly.
                        self.on_eof();
                        return;
                    }
                }
                continue;
            }
            if n == 0 {
                self.on_eof();
                return;
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            if err.kind() == io::ErrorKind::WouldBlock {
                return;
            }
            self.on_eof();
            return;
        }
    }

    fn wait_for_link_up(
        &mut self,
        bus_dir: &Path,
        sock_path: &Path,
        signals: &AttachSignals,
    ) -> LinkWaitOutcome {
        let mut dir_watcher: Option<BusDirWatcher> = None;

        loop {
            if let Some(sig) = signals.take_stop_signal() {
                return LinkWaitOutcome::Interrupted(sig);
            }

            if self.sock.is_none() {
                let dw = dir_watcher.get_or_insert_with(|| BusDirWatcher::open(bus_dir));
                dw.refresh(bus_dir);
                match open_watch_links_sock(sock_path) {
                    Ok(sock) => {
                        self.sock = Some(sock);
                        self.buf.clear();
                        self.bus_up = false;
                        self.host_up = false;
                        self.host_ver = 0;
                        self.seen_initial_host_ver = false;
                        self.awaiting_down_before_up = false;
                        dir_watcher = None;
                    }
                    Err(_) => {
                        dw.wait_or_wake(signals.wake_fd(), &STOP_FLAG);
                        continue;
                    }
                }
            }

            self.drain_nonblocking();
            if self.sock.is_some() && self.bus_up && self.host_up && !self.awaiting_down_before_up {
                return LinkWaitOutcome::Up;
            }
            if self.sock.is_none() {
                continue;
            }
            if let Some(sig) = signals.take_stop_signal() {
                return LinkWaitOutcome::Interrupted(sig);
            }

            let mut fds = [
                libc::pollfd {
                    fd: self.sock_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: signals.wake_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: valid 2-element pollfd array on owned open fds.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
            if rc < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                self.on_eof();
                continue;
            }
            if fds[1].revents != 0 {
                drain_fd(signals.wake_fd());
                if let Some(sig) = signals.take_stop_signal() {
                    return LinkWaitOutcome::Interrupted(sig);
                }
            }
            if fds[0].revents != 0 {
                if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
                    self.on_eof();
                } else {
                    self.drain_nonblocking();
                }
            }
        }
    }
}

fn open_watch_links_sock(sock_path: &Path) -> Result<UnixStream, DialFailure> {
    let sock = connect_stream_sock_verified(sock_path)?;
    sock.set_nonblocking(false)
        .map_err(|e| DialFailure::Io(e.into()))?;
    let mut req = serde_json::to_vec(&StreamSockClientReq::WatchLinks)
        .map_err(|e| DialFailure::Io(e.into()))?;
    req.push(b'\n');
    write_all_nosigpipe(&sock, &req)
        .map_err(|e| DialFailure::Io(anyhow::anyhow!("sending watch_links request: {e}")))?;
    sock.set_nonblocking(true)
        .map_err(|e| DialFailure::Io(e.into()))?;
    Ok(sock)
}

// ---------------------------------------------------------------------------
// Self-pipe signal handling & child wait loop
// ---------------------------------------------------------------------------

static SIGNAL_LOCK: Mutex<()> = Mutex::new(());
static SIGNAL_WAKE_WR: AtomicI32 = AtomicI32::new(-1);
static CHILD_EXITED: AtomicBool = AtomicBool::new(false);
static STOP_FLAG: AtomicBool = AtomicBool::new(false);
static STOP_SIGNAL: AtomicI32 = AtomicI32::new(0);

extern "C" fn on_attach_signal(sig: libc::c_int) {
    if sig == libc::SIGCHLD {
        CHILD_EXITED.store(true, Ordering::SeqCst);
    } else {
        STOP_SIGNAL.store(sig, Ordering::SeqCst);
        STOP_FLAG.store(true, Ordering::SeqCst);
    }
    let fd = SIGNAL_WAKE_WR.load(Ordering::Acquire);
    if fd >= 0 {
        let byte = [sig as u8];
        // SAFETY: 1-byte write to non-blocking pipe fd is async-signal-safe.
        let _ = unsafe { libc::write(fd, byte.as_ptr().cast(), 1) };
    }
}

struct AttachSignals {
    _guard: std::sync::MutexGuard<'static, ()>,
    wake_rd: OwnedFd,
    _wake_wr: OwnedFd,
    prev: Vec<(libc::c_int, libc::sigaction)>,
}

impl AttachSignals {
    fn install() -> io::Result<Self> {
        let guard = SIGNAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let (wake_rd, wake_wr) = nonblocking_pipe()?;
        CHILD_EXITED.store(false, Ordering::SeqCst);
        STOP_FLAG.store(false, Ordering::SeqCst);
        STOP_SIGNAL.store(0, Ordering::SeqCst);
        SIGNAL_WAKE_WR.store(wake_wr.as_raw_fd(), Ordering::Release);

        let mut prev = Vec::with_capacity(5);
        for &(sig, flags) in &[
            (libc::SIGCHLD, libc::SA_NOCLDSTOP),
            (libc::SIGTERM, 0),
            (libc::SIGHUP, 0),
            (libc::SIGINT, 0),
            (libc::SIGQUIT, 0),
        ] {
            // SAFETY: installing an async-signal-safe sigaction handler and
            // saving the previous disposition to restore on Drop.
            unsafe {
                let mut old: libc::sigaction = std::mem::zeroed();
                if libc::sigaction(sig, std::ptr::null(), &mut old) != 0 {
                    continue;
                }
                if sig == libc::SIGHUP && old.sa_sigaction == libc::SIG_IGN {
                    continue;
                }
                let mut sa: libc::sigaction = std::mem::zeroed();
                sa.sa_sigaction =
                    on_attach_signal as extern "C" fn(libc::c_int) as libc::sighandler_t;
                sa.sa_flags = flags;
                libc::sigemptyset(&mut sa.sa_mask);
                if libc::sigaction(sig, &sa, &mut old) == 0 {
                    prev.push((sig, old));
                }
            }
        }
        Ok(Self {
            _guard: guard,
            wake_rd,
            _wake_wr: wake_wr,
            prev,
        })
    }

    fn wake_fd(&self) -> RawFd {
        self.wake_rd.as_raw_fd()
    }

    fn clear_child_exited(&self) {
        CHILD_EXITED.store(false, Ordering::SeqCst);
    }

    fn take_stop_signal(&self) -> Option<i32> {
        let sig = STOP_SIGNAL.swap(0, Ordering::SeqCst);
        if sig != 0 {
            STOP_FLAG.store(false, Ordering::SeqCst);
            Some(sig)
        } else {
            None
        }
    }

    fn drain_signals(&self) -> Vec<i32> {
        let mut out = Vec::new();
        let mut buf = [0u8; 64];
        // Read one bounded batch (64 bytes); `poll` wakes immediately if more
        // signals are queued.
        // SAFETY: non-blocking read on owned signal wake pipe.
        let n = unsafe { libc::read(self.wake_rd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
        if n > 0 {
            for &b in &buf[..n as usize] {
                out.push(b as i32);
            }
        }
        STOP_SIGNAL.store(0, Ordering::SeqCst);
        STOP_FLAG.store(false, Ordering::SeqCst);
        out
    }
}

impl Drop for AttachSignals {
    fn drop(&mut self) {
        SIGNAL_WAKE_WR.store(-1, Ordering::Release);
        for (sig, old) in self.prev.drain(..) {
            // SAFETY: restoring previously captured sigaction structs.
            unsafe {
                let _ = libc::sigaction(sig, &old, std::ptr::null_mut());
            }
        }
        CHILD_EXITED.store(false, Ordering::SeqCst);
        STOP_FLAG.store(false, Ordering::SeqCst);
        STOP_SIGNAL.store(0, Ordering::SeqCst);
    }
}

/// Async-signal-safe reset called in `Command::pre_exec` so child `g3d` starts
/// with default dispositions and an unblocked signal mask.
unsafe fn reset_child_signals() {
    for sig in [
        libc::SIGCHLD,
        libc::SIGTERM,
        libc::SIGHUP,
        libc::SIGINT,
        libc::SIGQUIT,
        libc::SIGPIPE,
    ] {
        // SAFETY: signal(SIG_DFL) is async-signal-safe in POSIX.
        unsafe {
            libc::signal(sig, libc::SIG_DFL);
        }
    }
    // SAFETY: sigemptyset + sigprocmask are async-signal-safe in POSIX.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigprocmask(libc::SIG_SETMASK, &set, std::ptr::null_mut());
    }
}

fn wait_child_and_watch(
    child: &mut std::process::Child,
    watcher: &mut WatchLinksClient,
    signals: &AttachSignals,
) -> anyhow::Result<(std::process::ExitStatus, i32)> {
    let mut stop_sig = 0i32;

    loop {
        if let Some(status) = child.try_wait().context("waiting for g3d")? {
            return Ok((status, stop_sig));
        }

        // Forward any signal bytes already queued before entering poll (once
        // per received signal — never double-forwarding from both the atomic
        // and the self-pipe).
        for sig in signals.drain_signals() {
            if sig != libc::SIGCHLD {
                stop_sig = sig;
                // SAFETY: forwarding signal to our direct child pid before reaping.
                unsafe {
                    let _ = libc::kill(child.id() as libc::pid_t, sig);
                }
            }
        }

        if let Some(status) = child.try_wait().context("waiting for g3d")? {
            return Ok((status, stop_sig));
        }

        let watch_fd = watcher.sock_fd();
        let mut fds = [
            libc::pollfd {
                fd: signals.wake_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: watch_fd,
                events: if watch_fd >= 0 { libc::POLLIN } else { 0 },
                revents: 0,
            },
        ];
        // SAFETY: valid 2-element pollfd array on owned open fds (or -1).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            let err = io::Error::last_os_error();
            let _ = child.kill();
            let _ = child.wait();
            return Err(err).context("polling g3d child and watch_links");
        }

        if fds[0].revents != 0 {
            for sig in signals.drain_signals() {
                if sig != libc::SIGCHLD {
                    stop_sig = sig;
                    // SAFETY: forwarding signal to our direct child pid before reaping.
                    unsafe {
                        let _ = libc::kill(child.id() as libc::pid_t, sig);
                    }
                }
            }
        }

        if watch_fd >= 0 && fds[1].revents != 0 {
            if (fds[1].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
                watcher.on_eof();
            } else {
                watcher.drain_nonblocking();
            }
        }
    }
}

struct SavedTermios(Option<libc::termios>);

impl SavedTermios {
    fn capture_stdin() -> Self {
        // SAFETY: standard POSIX isatty/tcgetattr on stdin.
        unsafe {
            if libc::isatty(libc::STDIN_FILENO) != 1 {
                return Self(None);
            }
            let mut t: libc::termios = std::mem::zeroed();
            if libc::tcgetattr(libc::STDIN_FILENO, &mut t) == 0 {
                Self(Some(t))
            } else {
                Self(None)
            }
        }
    }

    fn restore(&self) {
        if let Some(ref t) = self.0 {
            // SAFETY: restoring previously captured termios on stdin.
            unsafe {
                let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, t);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;

    #[test]
    fn read_reply_line_exact_preserves_pipelined_bytes_after_newline() {
        let (mut client, mut server) = UnixStream::pair().unwrap();
        let writer = std::thread::spawn(move || {
            server
                .write_all(b"{\"ok\":true}\nHELLO_PAYLOAD_BYTES")
                .unwrap();
        });
        let line = read_reply_line_exact(&mut client).unwrap();
        assert_eq!(line, br#"{"ok":true}"#);
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        writer.join().unwrap();
        assert_eq!(rest, b"HELLO_PAYLOAD_BYTES");
    }

    #[test]
    fn dial_stream_sock_maps_all_rejection_codes_and_sanitizes_control_chars() {
        let dir = tempfile::Builder::new()
            .prefix("as-dial-")
            .tempdir_in("/tmp")
            .unwrap();
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let sock_path = dir.path().join("stream.sock");

        for (code, msg, want_substr) in [
            ("no_host", "unknown host \"ghost\"", "not linked on the bus"),
            ("host_offline", "host hub is offline", "offline"),
            (
                "not_ready",
                "no serves/stream",
                "not serving terminal streams",
            ),
            (
                "refused",
                "policy\x07 denied",
                "refused terminal stream for termd/agents: policy denied",
            ),
            ("not_found", "no socket", "is not running on hub"),
            ("too_many", "cap hit", "too many open bus streams"),
            ("bus_down", "disconnected", "bus is not connected"),
            (
                "timeout",
                "open_timeout",
                "timed out opening terminal stream",
            ),
        ] {
            let _ = std::fs::remove_file(&sock_path);
            let ln = UnixListener::bind(&sock_path).unwrap();
            let code_s = code.to_string();
            let msg_s = msg.to_string();
            let srv = std::thread::spawn(move || {
                let (mut conn, _) = ln.accept().unwrap();
                let mut req = [0u8; 256];
                let _ = conn.read(&mut req);
                let reply = serde_json::json!({
                    "ok": false,
                    "code": code_s,
                    "message": msg_s,
                });
                let mut bytes = serde_json::to_vec(&reply).unwrap();
                bytes.push(b'\n');
                conn.write_all(&bytes).unwrap();
            });

            let err = dial_stream_sock(&sock_path, "hub", "termd/agents").unwrap_err();
            srv.join().unwrap();
            let rendered = format_dial_error(err, "hub", "agents", &sock_path).to_string();
            assert!(
                rendered.contains(want_substr),
                "code={code}: rendered={rendered:?}, want {want_substr:?}"
            );
            assert!(
                !rendered.chars().any(char::is_control),
                "code={code}: control char leaked into {rendered:?}"
            );
        }
    }

    #[test]
    fn watch_links_state_machine_tracks_transitions_and_stale_snapshot_guard() {
        let (client, _peer) = UnixStream::pair().unwrap();
        let mut w = WatchLinksClient {
            sock: Some(client),
            buf: Vec::new(),
            target_host: "hub".into(),
            bus_up: true,
            host_up: true,
            host_ver: 0,
            seen_initial_host_ver: false,
            saw_down_since_attach: false,
            awaiting_down_before_up: false,
            last_down_reason: None,
            transition_seq: 0,
        };

        // Initial snapshot confirming bus up + host up does NOT bump transition_seq.
        w.apply_event(LinkFeedEvent::Bus { up: true });
        w.apply_event(LinkFeedEvent::Link {
            host: "hub".into(),
            up: true,
            reason: None,
            ver: 1,
        });
        assert_eq!(w.transition_seq(), 0);
        assert!(w.can_immediate_redial());

        // Dial raced a link drop before watch_links delivered down:
        // stale up snapshot at ver=1 (or ver=1 again) must NOT mark host_up true.
        w.mark_link_down_from_dial("host_offline");
        assert!(!w.can_immediate_redial());
        w.apply_event(LinkFeedEvent::Link {
            host: "hub".into(),
            up: true,
            reason: None,
            ver: 1,
        });
        assert!(
            !w.host_up,
            "stale up must not clear awaiting_down_before_up"
        );

        // Matching down event lands, then fresh up event lands -> transitions & wakes.
        w.apply_event(LinkFeedEvent::Link {
            host: "hub".into(),
            up: false,
            reason: Some("host_offline".into()),
            ver: 2,
        });
        assert!(!w.host_up);
        assert!(!w.awaiting_down_before_up);
        let seq_down = w.transition_seq();
        assert!(seq_down > 0);

        w.apply_event(LinkFeedEvent::Link {
            host: "hub".into(),
            up: true,
            reason: None,
            ver: 3,
        });
        assert!(w.host_up);
        assert!(w.transition_seq() > seq_down);
    }

    #[test]
    fn immediate_redial_bound_exits_75_after_max_consecutive_restarts() {
        let dir = tempfile::Builder::new()
            .prefix("as-loop-")
            .tempdir_in("/tmp")
            .unwrap();
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();

        let bus_dir = dir.path().join("bus");
        std::fs::create_dir_all(&bus_dir).unwrap();
        std::fs::set_permissions(
            &bus_dir,
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let sock_path = stream_socket_path(&bus_dir);
        let ln = UnixListener::bind(&sock_path).unwrap();

        // Fake g3d that verifies --fd N is open and readable, then always exits 75.
        let count_file = dir.path().join("runs.txt");
        let fake_g3d = dir.path().join("fake-g3d");
        agent_base::util::write_exec_script(
            &fake_g3d,
            &format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do\n\
                   if [ \"$a\" = \"--help\" ]; then exit 0; fi\n\
                 done\n\
                 printf 'run %s\\n' \"$*\" >> '{}'\n\
                 exit 75\n",
                count_file.display()
            ),
            0o755,
        )
        .unwrap();

        // Fake stream.sock: serves 1 watch_links (always up) + (1 + MAX_IMMEDIATE_REDIALS) dials.
        let total_dials = (1 + MAX_IMMEDIATE_REDIALS) as usize;
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let srv = std::thread::spawn(move || {
            let mut watchers = Vec::new();
            let mut dials = 0usize;
            while dials < total_dials || watchers.is_empty() {
                let (mut conn, _) = ln.accept().unwrap();
                let line = read_reply_line_exact(&mut conn).unwrap();
                let v: serde_json::Value = serde_json::from_slice(&line).unwrap();
                if v["op"] == "watch_links" {
                    conn.write_all(
                        b"{\"ev\":\"bus\",\"up\":true}\n{\"ev\":\"link\",\"host\":\"hub\",\"up\":true,\"ver\":1}\n",
                    )
                    .unwrap();
                    watchers.push(conn);
                } else if v["op"] == "dial" {
                    dials += 1;
                    conn.write_all(b"{\"ok\":true}\n").unwrap();
                    drop(conn);
                }
            }
            // Keep watch_links open until the attach loop finishes so no EOF
            // triggers a link transition before the structural retry bound hits.
            let _ = done_rx.recv();
            drop(watchers);
        });

        let mut env = super::super::testenv::TestEnv::new();
        env.change_cfg(|c| {
            c.database_path = dir.path().join("rmuxai.db").to_string_lossy().into_owned();
            c.g3d_binary = fake_g3d.to_string_lossy().into_owned();
        });

        let err = attach_remote_session(
            &env.ctx,
            "worker@hub",
            "hub",
            "agents",
            "agent-worker",
            AttachMode::NoTake,
        )
        .expect_err("crash loop must stop with exit 75");
        let _ = done_tx.send(());
        srv.join().unwrap();

        assert_eq!(
            super::super::exit::exit_code(&err),
            ATTACH_RECONNECT_EXIT_CODE
        );
        let msg = format!("{err:#}");
        assert!(
            msg.contains("keeps restarting") && msg.contains("agent attach worker@hub"),
            "unexpected message: {msg:?}"
        );
        let runs = std::fs::read_to_string(&count_file).unwrap();
        let lines: Vec<&str> = runs.lines().collect();
        // 1 initial run + MAX_IMMEDIATE_REDIALS (3) consecutive immediate redials = 4 total.
        assert_eq!(
            lines.len(),
            (1 + MAX_IMMEDIATE_REDIALS) as usize,
            "runs:\n{runs}"
        );
        for line in &lines {
            assert!(line.contains("--fd "), "missing --fd in argv: {line:?}");
        }
    }

    #[test]
    fn attach_remote_session_dial_refusals_exit_1_without_auto_redial() {
        let dir = tempfile::Builder::new()
            .prefix("as-refuse-")
            .tempdir_in("/tmp")
            .unwrap();
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let bus_dir = dir.path().join("bus");
        std::fs::create_dir_all(&bus_dir).unwrap();
        std::fs::set_permissions(
            &bus_dir,
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let sock_path = stream_socket_path(&bus_dir);

        let fake_g3d = dir.path().join("fake-g3d");
        agent_base::util::write_exec_script(
            &fake_g3d,
            "#!/bin/sh\n\
             for a in \"$@\"; do [ \"$a\" = \"--help\" ] && exit 0; done\n\
             exit 99\n",
            0o755,
        )
        .unwrap();

        let mut env = super::super::testenv::TestEnv::new();
        env.change_cfg(|c| {
            c.database_path = dir.path().join("rmuxai.db").to_string_lossy().into_owned();
            c.g3d_binary = fake_g3d.to_string_lossy().into_owned();
        });

        for (code, msg, want) in [
            (
                "not_ready",
                "no serves/stream",
                "not serving terminal streams",
            ),
            (
                "host_offline",
                "hub offline",
                "not linked on the bus (offline)",
            ),
            (
                "refused",
                "non-agent-namespaces off",
                "hub refused terminal stream for termd/agents",
            ),
            (
                "timeout",
                "open_timeout",
                "timed out opening terminal stream",
            ),
        ] {
            let _ = std::fs::remove_file(&sock_path);
            let ln = UnixListener::bind(&sock_path).unwrap();
            let code_s = code.to_string();
            let msg_s = msg.to_string();
            let dials = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let dials_cl = std::sync::Arc::clone(&dials);
            let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

            let srv = std::thread::spawn(move || {
                let mut watchers = Vec::new();
                // Expect 1 watch_links + 1 dial (no auto-redial).
                for _ in 0..2 {
                    let (mut conn, _) = ln.accept().unwrap();
                    let line = read_reply_line_exact(&mut conn).unwrap();
                    let v: serde_json::Value = serde_json::from_slice(&line).unwrap();
                    if v["op"] == "watch_links" {
                        conn.write_all(
                            b"{\"ev\":\"bus\",\"up\":true}\n{\"ev\":\"link\",\"host\":\"hub\",\"up\":true,\"ver\":1}\n",
                        )
                        .unwrap();
                        watchers.push(conn);
                    } else if v["op"] == "dial" {
                        dials_cl.fetch_add(1, Ordering::SeqCst);
                        let reply = serde_json::json!({
                            "ok": false,
                            "code": code_s,
                            "message": msg_s,
                        });
                        let mut bytes = serde_json::to_vec(&reply).unwrap();
                        bytes.push(b'\n');
                        conn.write_all(&bytes).unwrap();
                    }
                }
                let _ = done_rx.recv();
                drop(watchers);
            });

            let err = attach_remote_session(
                &env.ctx,
                "w@hub",
                "hub",
                "agents",
                "agent-w",
                AttachMode::NoTake,
            )
            .expect_err("refusal must fail");
            let _ = done_tx.send(());
            srv.join().unwrap();

            assert_eq!(
                super::super::exit::exit_code(&err),
                1,
                "code={code}: expected exit 1"
            );
            assert_eq!(
                dials.load(Ordering::SeqCst),
                1,
                "code={code}: must dial once with zero auto-redials"
            );
            let text = format!("{err:#}");
            assert!(
                text.contains(want),
                "code={code}: err={text:?}, want {want:?}"
            );
        }
    }
}
