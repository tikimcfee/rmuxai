//! Remote `agent attach name@host` and `agent resume name@host --attach` over
//! `<bus_dir>/stream.sock` using `g3d --fd N`.
//!
//! State model:
//! - `g3d-termd` is the single authority for terminal state (owner, lease,
//!   size, writer, liveness).
//! - The bus (`stream.sock`) is opaque byte transport plus monotonic
//!   `watch_links` host liveness (`alive` AND `serves/stream`).
//! - This runner owns no terminal state; it runs `g3d --fd N` as a direct child
//!   in the foreground process group and redials on exit 75 (lost after Live) or
//!   exit 76 (failed before Live) strictly on events (never a timer).

use std::cell::Cell;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use agent_base::gostd::strconv::quote;
use agent_bus::{AgentRef, Context, FleetRequest, LinkFeedEvent, StreamDialError, StreamErrorCode};
use agent_service::AGENT_STATUS_ENDED;
use agent_termd::{
    AttachMode, AttachPlan, AttachProbe, DEFAULT_NAMESPACE, EXIT_RECONNECT,
    EXIT_RECONNECT_PRE_LIVE, G3dCapsCache, G3dProbeOutcome, attach_binary,
    build_attach_plan_for_fd, probe_attach_stream,
};
use anyhow::Context as _;
use serde::{Deserialize, Serialize};

use super::attach::{ATTACH_OWNED_EXIT_CODE, format_owned_error, gone_attach_error};
use super::bus_dir_watch::BusDirWatcher;
use super::bus_stream::stream_socket_path;
use super::exit::ExitError;
use super::output::plural;
use super::remote::{call_remote, is_no_responders, known_hosts, trusted_hosts};
use super::root::Ctx;
use super::signals::nonblocking_pipe;

/// Exit code (`EX_TEMPFAIL`, matching `g3d --fd` post-Live exit): returned when
/// remote attach exhausts [`MAX_IMMEDIATE_REDIALS`] without a link transition.
pub const ATTACH_RECONNECT_EXIT_CODE: i32 = EXIT_RECONNECT;

/// Exit code from `g3d --fd` (`EX_PROTOCOL`) when a connection fails before
/// reaching Live (`WELCOME` + `subscribe` ok).
pub const ATTACH_RECONNECT_PRE_LIVE_EXIT_CODE: i32 = EXIT_RECONNECT_PRE_LIVE;

/// Structural retry bound (not a timer) on consecutive before-Live immediate
/// redials while `watch_links` still reports the host link up.
///
/// With a `g3d` binary that advertises `fd_live_exit` via
/// `g3d capabilities --json`, only before-Live failures (exit `76`) count
/// toward this bound, and any session that reached Live (exit `75`) or any
/// `watch_links` transition resets the counter to 0 — so healthy long-lived
/// sessions survive any number of remote `g3d-termd` upgrades. Against an older
/// `g3d` that exits `75` for both cases, every exit `75` counts toward this
/// bound between `watch_links` transitions as a fallback. On the
/// `(MAX_IMMEDIATE_REDIALS + 1)`-th counted failure without a link transition,
/// `agent attach` fails loud with exit `75` ([`ATTACH_RECONNECT_EXIT_CODE`]).
pub const MAX_IMMEDIATE_REDIALS: u32 = 3;

/// Maximum byte length of a single JSON line read from `stream.sock` (`dial`
/// reply or `watch_links` NDJSON event), matching `bus_stream`'s 4 KiB cap.
const MAX_STREAM_LINE: usize = 4096;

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
pub(crate) enum DialFailure {
    LocalSocketUnavailable(io::Error),
    Rejected(StreamDialError),
    Interrupted,
    Io(anyhow::Error),
}

pub(crate) fn sanitize_one_line(s: &str) -> String {
    let cleaned = agent_base::util::sanitize_terminal(s);
    cleaned
        .chars()
        .map(|c| {
            if c == '\n' || c == '\r' || c == '\t' || c.is_control() {
                ' '
            } else {
                c
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn is_link_wait_code(code: StreamErrorCode) -> bool {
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
        DialFailure::Interrupted => {
            anyhow::anyhow!("interrupted while dialing {host} (termd/{ns})")
        }
        DialFailure::Io(e) => e.context(format!("dialing terminal stream to {host} (termd/{ns})")),
        DialFailure::Rejected(e) => {
            let msg = sanitize_one_line(&e.message);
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

/// Resolves `(namespace, session)` for `r` via the bus `fleet` RPC, then opens
/// the remote session over `<bus_dir>/stream.sock` with `g3d --fd N`.
pub(crate) fn attach_remote(ctx: &Ctx, r: &AgentRef, mode: AttachMode) -> anyhow::Result<()> {
    let resp = call_remote(ctx, &r.host, |c| {
        c.fleet(
            &Context::background(),
            &r.host,
            FleetRequest { report: false },
        )
    })
    .map_err(|e| format_unlinked_host_error(ctx, &r.host, e))
    .with_context(|| format!("looking up {r} on {}", r.host))?;

    let Some(a) = super::remote_ops::find_fleet_agent(&resp.agents, &r.name) else {
        anyhow::bail!(
            "agent {} not found on host {} ({} there: agent fleet --host {})",
            quote(&r.name),
            r.host,
            plural(super::remote_ops::count_fleet_agents(&resp.agents), "agent"),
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
/// event-driven redial (exit `75` post-Live, exit `76` pre-Live).
pub(crate) fn attach_remote_session(
    ctx: &Ctx,
    target_label: &str,
    host: &str,
    ns: &str,
    session: &str,
    mode: AttachMode,
) -> anyhow::Result<()> {
    attach_remote_session_inner(
        ctx,
        target_label,
        host,
        ns,
        session,
        mode,
        AttachSignals::install,
    )
}

fn attach_remote_session_inner(
    ctx: &Ctx,
    target_label: &str,
    host: &str,
    ns: &str,
    session: &str,
    mode: AttachMode,
    install_signals: impl FnOnce() -> io::Result<AttachSignals>,
) -> anyhow::Result<()> {
    validate_remote_target(ns, session)?;

    let cfg = ctx.cfg();
    let g3d_bin = attach_binary(&cfg.g3d_binary, &cfg.termd_binary)
        .with_context(|| format!("attaching to {target_label}"))?;
    let mut caps_cache = G3dCapsCache::new();
    let mut g3d_caps = match caps_cache.probe(&g3d_bin) {
        G3dProbeOutcome::Ready(c) => c,
        G3dProbeOutcome::TimedOut => {
            anyhow::bail!(
                "timed out probing g3d capabilities ({})",
                sanitize_one_line(&g3d_bin.to_string_lossy())
            );
        }
    };
    if !g3d_caps.fd {
        anyhow::bail!(
            "g3d ({}) predates --fd (g3d-termd 1.10); update g3d to attach over the bus stream",
            sanitize_one_line(&g3d_bin.to_string_lossy())
        );
    }

    let bus_dir = PathBuf::from(cfg.bus_dir());
    let sock_path = stream_socket_path(&bus_dir);
    let service = format!("termd/{ns}");

    let (g3d_restore, g3d_if_vacant) = (g3d_caps.restore, g3d_caps.if_vacant);
    let mut probe = match mode {
        AttachMode::Transient { force: false } => {
            let probe_sock = dial_stream_sock(&sock_path, host, &service, false)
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

    let mut stream = dial_stream_sock(&sock_path, host, &service, false)
        .map_err(|e| format_dial_error(e, host, ns, &sock_path))?;

    // Drain any initial snapshot already buffered in watch_links so `host_ver`
    // is populated before `g3d` starts.
    watcher.drain_nonblocking();

    let signals = install_signals().context("installing attach signal handlers")?;

    let mut redial = false;
    let mut immediate_redials: u32 = 0;
    let mut last_transition_seq = watcher.transition_seq();

    loop {
        if redial
            && let G3dProbeOutcome::Ready(refreshed) = caps_cache.probe(&g3d_bin)
            && refreshed.fd
        {
            g3d_caps = refreshed;
            probe.g3d_restore = refreshed.restore;
            probe.g3d_if_vacant = refreshed.if_vacant;
        }
        stream = ensure_fd_at_least_3(stream).context("preparing stream fd for g3d --fd")?;
        let raw_fd = stream.as_raw_fd();
        let AttachPlan::Exec { bin, argv, .. } =
            build_attach_plan_for_fd(&g3d_bin, raw_fd, session, mode, &probe, redial)
        else {
            unreachable!("initial owned refusal already returned; redial never returns Owned");
        };

        let saved_tty = SavedTermios::capture_stdin();
        watcher.note_attached();
        let ignored_mask = signals.ignored_mask();

        let mut cmd = Command::new(&bin);
        if let Some((first, rest)) = argv.split_first() {
            cmd.arg0(first).args(rest);
        }
        // SAFETY: pre_exec only invokes async-signal-safe fcntl/signal/sigprocmask
        // calls to clear FD_CLOEXEC on `raw_fd` and restore default signal state
        // (preserving inherited SIG_IGN on SIGHUP/SIGINT/SIGQUIT) for `g3d`.
        unsafe {
            cmd.pre_exec(move || {
                if libc::fcntl(raw_fd, libc::F_SETFD, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                reset_child_signals(ignored_mask);
                Ok(())
            });
        }
        let mut child = cmd
            .spawn()
            .with_context(|| format!("running {bin} for {target_label}"))?;

        // Close parent's copy immediately so `g3d` is the sole owner of the
        // `stream.sock` fd and closing/detaching `g3d` triggers EOF immediately.
        drop(stream);

        let (status, forwarded_stop_sig) =
            match wait_child_and_watch(&mut child, &mut watcher, &signals) {
                Ok(res) => res,
                Err(err) => {
                    saved_tty.restore();
                    return Err(err);
                }
            };

        // Restore saved terminal state after every non-zero `g3d` exit
        // (including signal death, exit 75/76 before redial, or exit 1/2/3/4/101).
        if status.signal().is_some() || status.code() != Some(0) {
            saved_tty.restore();
        }

        // Drain any stop signal that arrived right as `g3d` exited, before
        // deciding on any immediate redial.
        let stop_sig = if forwarded_stop_sig != 0 {
            forwarded_stop_sig
        } else {
            signals.take_stop_signal().unwrap_or(0)
        };

        if let Some(sig) = status.signal() {
            return Err(ExitError::from_signal(
                sig,
                anyhow::anyhow!("g3d terminated by signal {sig}"),
            )
            .into());
        }

        let code = status.code().unwrap_or(1);
        if code == 0 {
            return Ok(());
        }
        let is_reconnect_code =
            code == ATTACH_RECONNECT_EXIT_CODE || code == ATTACH_RECONNECT_PRE_LIVE_EXIT_CODE;
        if stop_sig != 0 {
            if is_reconnect_code {
                return Err(ExitError::from_signal(
                    stop_sig,
                    anyhow::anyhow!("interrupted by signal {stop_sig} before redial"),
                )
                .into());
            }
            return Err(ExitError::silent(code, anyhow::anyhow!("g3d exited {code}")).into());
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
        if !is_reconnect_code {
            return Err(ExitError::silent(code, anyhow::anyhow!("g3d exited {code}")).into());
        }

        // `g3d --fd` exited 75 (lost after Live, or either case on older g3d)
        // or 76 (failed before Live). Drain queued watch_links events before
        // deciding immediate redial vs link wait.
        let reached_live = g3d_caps.fd_live_exit && code == ATTACH_RECONNECT_EXIT_CODE;
        watcher.drain_nonblocking();
        if reached_live || watcher.transition_seq() != last_transition_seq {
            immediate_redials = 0;
            last_transition_seq = watcher.transition_seq();
        }

        if watcher.can_immediate_redial() {
            if !reached_live {
                if immediate_redials >= MAX_IMMEDIATE_REDIALS {
                    let msg = if g3d_caps.fd_live_exit {
                        format!(
                            "reached the consecutive before-live immediate redial limit ({MAX_IMMEDIATE_REDIALS} reconnects to {host} failed before reaching live without a link transition); run agent attach {target_label} again"
                        )
                    } else {
                        format!(
                            "reached the immediate redial limit ({MAX_IMMEDIATE_REDIALS} reconnects on {host} without a link transition — older g3d cannot distinguish before-live failures from post-live restarts); update g3d or run agent attach {target_label} again"
                        )
                    };
                    return Err(ExitError::new(
                        ATTACH_RECONNECT_EXIT_CODE,
                        anyhow::anyhow!("{msg}"),
                    )
                    .into());
                }
                immediate_redials += 1;
            }
            match dial_stream_sock(&sock_path, host, &service, true) {
                Ok(new_stream) => {
                    stream = new_stream;
                    redial = true;
                    continue;
                }
                Err(DialFailure::Interrupted) => {
                    let sig = signals.take_stop_signal().unwrap_or(libc::SIGINT);
                    return Err(ExitError::from_signal(
                        sig,
                        anyhow::anyhow!("interrupted while redialing {host}"),
                    )
                    .into());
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
                    return Err(ExitError::from_signal(
                        sig,
                        anyhow::anyhow!("interrupted while waiting for {host}"),
                    )
                    .into());
                }
                LinkWaitOutcome::Up => {
                    immediate_redials = 0;
                    last_transition_seq = watcher.transition_seq();
                    match dial_stream_sock(&sock_path, host, &service, true) {
                        Ok(new_stream) => {
                            stream = new_stream;
                            redial = true;
                            break;
                        }
                        Err(DialFailure::Interrupted) => {
                            let sig = signals.take_stop_signal().unwrap_or(libc::SIGINT);
                            return Err(ExitError::from_signal(
                                sig,
                                anyhow::anyhow!("interrupted while redialing {host}"),
                            )
                            .into());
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

fn connect_stream_sock_verified_with_stop(
    sock_path: &Path,
    stop_flag: &AtomicBool,
) -> Result<UnixStream, DialFailure> {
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
    let sock = loop {
        match UnixStream::connect(sock_path) {
            Ok(s) => break s,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                if stop_flag.load(Ordering::SeqCst) {
                    return Err(DialFailure::Interrupted);
                }
                continue;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) =>
            {
                return Err(DialFailure::LocalSocketUnavailable(e));
            }
            Err(e) => {
                return Err(DialFailure::Io(anyhow::anyhow!(
                    "connecting to {}: {e}",
                    sock_path.display()
                )));
            }
        }
    };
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

fn write_all_nosigpipe_with_stop(
    sock: &UnixStream,
    buf: &[u8],
    wake_fd: Option<RawFd>,
    stop_flag: &AtomicBool,
) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    let base_flags = libc::MSG_NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let base_flags = 0;
    let flags = if wake_fd.is_some() {
        base_flags | libc::MSG_DONTWAIT
    } else {
        base_flags
    };

    let mut off = 0usize;
    while off < buf.len() {
        if wake_fd.is_some() && stop_flag.load(Ordering::SeqCst) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "interrupted while writing stream.sock request",
            ));
        }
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
                if stop_flag.load(Ordering::SeqCst) {
                    return Err(err);
                }
                continue;
            }
            if err.kind() == io::ErrorKind::WouldBlock
                && let Some(wfd) = wake_fd
            {
                let mut fds = [
                    libc::pollfd {
                        fd: sock.as_raw_fd(),
                        events: libc::POLLOUT,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd: wfd,
                        events: libc::POLLIN,
                        revents: 0,
                    },
                ];
                // SAFETY: valid 2-element pollfd array on owned fds.
                let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
                if rc < 0 {
                    let perr = io::Error::last_os_error();
                    if perr.kind() == io::ErrorKind::Interrupted {
                        if stop_flag.load(Ordering::SeqCst) {
                            return Err(perr);
                        }
                        continue;
                    }
                    return Err(perr);
                }
                if fds[1].revents != 0 || stop_flag.load(Ordering::SeqCst) {
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "interrupted while writing stream.sock request",
                    ));
                }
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
/// handing `sock` to `g3d --fd N` or a stream consumer.
///
/// When `wake_fd` is `Some(fd)`, reads non-blockingly and polls `[sock, fd]`
/// so Ctrl-C / context cancellation aborts an in-flight dial immediately
/// without waiting for `stream.sock` to reply.
fn read_reply_line_exact_with_stop(
    sock: &mut UnixStream,
    wake_fd: Option<RawFd>,
    stop_flag: &AtomicBool,
) -> io::Result<Vec<u8>> {
    let mut line = Vec::with_capacity(128);
    let mut b = [0u8; 1];
    loop {
        if wake_fd.is_some() && stop_flag.load(Ordering::SeqCst) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "interrupted while waiting for stream.sock reply",
            ));
        }
        let read_res = if wake_fd.is_some() {
            // SAFETY: non-blocking 1-byte recv on owned open UnixStream fd.
            let n = unsafe {
                libc::recv(
                    sock.as_raw_fd(),
                    b.as_mut_ptr().cast(),
                    1,
                    libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        } else {
            sock.read(&mut b)
        };
        match read_res {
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
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                if stop_flag.load(Ordering::SeqCst) {
                    return Err(e);
                }
                continue;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let Some(wfd) = wake_fd else {
                    return Err(e);
                };
                let mut fds = [
                    libc::pollfd {
                        fd: sock.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd: wfd,
                        events: libc::POLLIN,
                        revents: 0,
                    },
                ];
                // SAFETY: valid 2-element pollfd array on owned fds.
                let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
                if rc < 0 {
                    let perr = io::Error::last_os_error();
                    if perr.kind() == io::ErrorKind::Interrupted {
                        if stop_flag.load(Ordering::SeqCst) {
                            return Err(perr);
                        }
                        continue;
                    }
                    return Err(perr);
                }
                if fds[1].revents != 0 || stop_flag.load(Ordering::SeqCst) {
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "interrupted while waiting for stream.sock reply",
                    ));
                }
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
fn read_reply_line_exact(sock: &mut UnixStream) -> io::Result<Vec<u8>> {
    read_reply_line_exact_with_stop(sock, None, &STOP_FLAG)
}

fn classify_dial_io_error_with_stop(
    err: io::Error,
    action: &str,
    is_redial: bool,
    stop_flag: &AtomicBool,
) -> DialFailure {
    if err.kind() == io::ErrorKind::Interrupted && stop_flag.load(Ordering::SeqCst) {
        return DialFailure::Interrupted;
    }
    if is_redial
        && matches!(
            err.kind(),
            io::ErrorKind::UnexpectedEof
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::BrokenPipe
                | io::ErrorKind::WriteZero
        )
    {
        return DialFailure::LocalSocketUnavailable(err);
    }
    DialFailure::Io(anyhow::anyhow!("{action}: {err}"))
}

fn dial_stream_sock(
    sock_path: &Path,
    host: &str,
    service: &str,
    is_redial: bool,
) -> Result<UnixStream, DialFailure> {
    dial_stream_sock_with_pipeline(sock_path, host, service, &[], is_redial, None, &STOP_FLAG)
}

/// Dials `(host, service)` over `<bus_dir>/stream.sock`, optionally pipelining
/// `initial_bytes` immediately after the dial JSON line in the same write so
/// callers (such as `transcript/<agent>` sending `TranscriptStreamStart`) save
/// a round trip while reading only the exact `DialReply` line from the socket.
///
/// When `wake_fd` is `Some(fd)`, both request write and reply read poll
/// `[sock, fd]` so cancellation (`stop_flag` + `fd` wake) breaks out
/// immediately without waiting for `stream.sock` to answer.
pub(crate) fn dial_stream_sock_with_pipeline(
    sock_path: &Path,
    host: &str,
    service: &str,
    initial_bytes: &[u8],
    is_redial: bool,
    wake_fd: Option<RawFd>,
    stop_flag: &AtomicBool,
) -> Result<UnixStream, DialFailure> {
    if wake_fd.is_some() && stop_flag.load(Ordering::SeqCst) {
        return Err(DialFailure::Interrupted);
    }
    let mut sock = connect_stream_sock_verified_with_stop(sock_path, stop_flag)?;
    sock.set_nonblocking(wake_fd.is_some())
        .map_err(|e| DialFailure::Io(e.into()))?;

    let mut req = serde_json::to_vec(&StreamSockClientReq::Dial { host, service })
        .map_err(|e| DialFailure::Io(e.into()))?;
    req.push(b'\n');
    req.extend_from_slice(initial_bytes);
    write_all_nosigpipe_with_stop(&sock, &req, wake_fd, stop_flag).map_err(|e| {
        classify_dial_io_error_with_stop(e, "sending stream dial request", is_redial, stop_flag)
    })?;

    let line = read_reply_line_exact_with_stop(&mut sock, wake_fd, stop_flag).map_err(|e| {
        classify_dial_io_error_with_stop(e, "reading stream dial reply", is_redial, stop_flag)
    })?;
    let reply: DialReply = serde_json::from_slice(&line)
        .map_err(|e| DialFailure::Io(anyhow::anyhow!("parsing stream dial reply: {e}")))?;
    if reply.ok {
        if wake_fd.is_some() {
            sock.set_nonblocking(false)
                .map_err(|e| DialFailure::Io(e.into()))?;
        }
        return Ok(sock);
    }
    let clean_msg = sanitize_one_line(&reply.message);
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

pub(crate) enum LinkWaitOutcome {
    Up,
    Interrupted(i32),
}

pub(crate) struct WatchLinksClient {
    sock: Option<UnixStream>,
    buf: Vec<u8>,
    target_host: String,
    bus_up: bool,
    host_up: bool,
    host_ver: u64,
    seen_initial_host_ver: bool,
    /// True once the current `watch_links` connection has decoded at least one
    /// `LinkFeedEvent` snapshot line. An EOF while this is false means the
    /// server closed before delivering any snapshot; `wait_for_link_up` treats
    /// that as bus-down and waits on `BusDirWatcher` before reconnecting so it
    /// never busy-spins.
    seen_snapshot_event: bool,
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
        Self::connect_with_stop(sock_path, target_host, None, &STOP_FLAG)
    }

    pub(crate) fn connect_with_stop(
        sock_path: &Path,
        target_host: &str,
        wake_fd: Option<RawFd>,
        stop_flag: &AtomicBool,
    ) -> Result<Self, DialFailure> {
        let sock = open_watch_links_sock_with_stop(sock_path, wake_fd, stop_flag)?;
        Ok(Self {
            sock: Some(sock),
            buf: Vec::with_capacity(512),
            target_host: target_host.to_string(),
            bus_up: true,
            host_up: true,
            host_ver: 0,
            seen_initial_host_ver: false,
            seen_snapshot_event: false,
            saw_down_since_attach: false,
            awaiting_down_before_up: false,
            last_down_reason: None,
            transition_seq: 0,
        })
    }

    pub(crate) fn sock_fd(&self) -> RawFd {
        self.sock.as_ref().map_or(-1, AsRawFd::as_raw_fd)
    }

    pub(crate) fn transition_seq(&self) -> u64 {
        self.transition_seq
    }

    pub(crate) fn note_attached(&mut self) {
        self.saw_down_since_attach = false;
    }

    pub(crate) fn can_immediate_redial(&self) -> bool {
        self.sock.is_some() && self.bus_up && self.host_up && !self.saw_down_since_attach
    }

    pub(crate) fn down_reason(&self) -> &str {
        self.last_down_reason
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(if self.bus_up {
                "host_offline"
            } else {
                "bus_down"
            })
    }

    pub(crate) fn mark_link_down_from_dial(&mut self, reason: &str) {
        let already_down = !self.host_up || !self.bus_up || self.saw_down_since_attach;
        self.host_up = false;
        self.saw_down_since_attach = true;
        self.last_down_reason = Some(sanitize_one_line(reason));
        if !already_down {
            // `LinkTracker::open` observed the drop under the same lock that
            // queued the `down` event to this watcher. Wait past that `down`
            // event (or a fresh socket reconnect) so a stale queued `up`
            // snapshot never triggers a premature redial.
            self.awaiting_down_before_up = true;
        }
    }

    pub(crate) fn mark_bus_down_from_dial(&mut self) {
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
        self.seen_snapshot_event = true;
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
                        .map(|r| sanitize_one_line(&r))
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

    pub(crate) fn drain_nonblocking(&mut self) {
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
        self.wait_for_link_up_with_hook(bus_dir, sock_path, signals, || {})
    }

    fn wait_for_link_up_with_hook(
        &mut self,
        bus_dir: &Path,
        sock_path: &Path,
        signals: &AttachSignals,
        on_dir_wait: impl FnMut(),
    ) -> LinkWaitOutcome {
        self.wait_for_link_up_core(
            bus_dir,
            sock_path,
            signals.wake_fd(),
            &STOP_FLAG,
            || signals.take_stop_signal(),
            on_dir_wait,
        )
    }

    pub(crate) fn wait_for_link_up_with_stop(
        &mut self,
        bus_dir: &Path,
        sock_path: &Path,
        wake_fd: RawFd,
        stop_flag: &AtomicBool,
    ) -> LinkWaitOutcome {
        self.wait_for_link_up_core(
            bus_dir,
            sock_path,
            wake_fd,
            stop_flag,
            || stop_flag.load(Ordering::SeqCst).then_some(libc::SIGINT),
            || {},
        )
    }

    fn wait_for_link_up_core(
        &mut self,
        bus_dir: &Path,
        sock_path: &Path,
        wake_fd: RawFd,
        stop_flag: &AtomicBool,
        mut take_stop: impl FnMut() -> Option<i32>,
        mut on_dir_wait: impl FnMut(),
    ) -> LinkWaitOutcome {
        let mut dir_watcher: Option<BusDirWatcher> = None;
        let mut wait_dir_before_connect = false;

        loop {
            if let Some(sig) = take_stop() {
                return LinkWaitOutcome::Interrupted(sig);
            }

            if self.sock.is_none() {
                let dw = dir_watcher.get_or_insert_with(|| BusDirWatcher::open(bus_dir));
                if dw.refresh(bus_dir) {
                    // Watcher transitioned to a newly armed fd or directory
                    // inode: re-check the socket instead of parking on a watch
                    // that could have missed creation events beforehand.
                    wait_dir_before_connect = false;
                }
                if wait_dir_before_connect {
                    wait_dir_before_connect = false;
                    on_dir_wait();
                    dw.wait_or_wake_nodrain(wake_fd, stop_flag);
                    continue;
                }
                match open_watch_links_sock_with_stop(sock_path, Some(wake_fd), stop_flag) {
                    Ok(sock) => {
                        self.sock = Some(sock);
                        self.buf.clear();
                        self.bus_up = false;
                        self.host_up = false;
                        self.host_ver = 0;
                        self.seen_initial_host_ver = false;
                        self.seen_snapshot_event = false;
                        self.awaiting_down_before_up = false;
                        // Keep `dir_watcher` armed until the first snapshot
                        // arrives so an immediate EOF before any snapshot never
                        // misses a `stream.sock` unlink/rebind or busy-spins.
                    }
                    Err(DialFailure::Interrupted) => {
                        let sig = take_stop().unwrap_or(libc::SIGINT);
                        return LinkWaitOutcome::Interrupted(sig);
                    }
                    Err(_) => {
                        on_dir_wait();
                        dw.wait_or_wake_nodrain(wake_fd, stop_flag);
                        continue;
                    }
                }
            }

            self.drain_nonblocking();
            if self.seen_snapshot_event {
                dir_watcher = None;
            }
            if self.sock.is_some() && self.bus_up && self.host_up && !self.awaiting_down_before_up {
                return LinkWaitOutcome::Up;
            }
            if self.sock.is_none() {
                if !self.seen_snapshot_event {
                    wait_dir_before_connect = true;
                }
                continue;
            }
            if let Some(sig) = take_stop() {
                return LinkWaitOutcome::Interrupted(sig);
            }

            let mut fds = [
                libc::pollfd {
                    fd: self.sock_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: wake_fd,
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
                let had_snapshot = self.seen_snapshot_event;
                self.on_eof();
                if !had_snapshot {
                    wait_dir_before_connect = true;
                }
                continue;
            }
            if fds[1].revents != 0
                && let Some(sig) = take_stop()
            {
                return LinkWaitOutcome::Interrupted(sig);
            }
            if fds[0].revents != 0 {
                if (fds[0].revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
                    let had_snapshot = self.seen_snapshot_event;
                    self.on_eof();
                    if !had_snapshot {
                        wait_dir_before_connect = true;
                    }
                } else {
                    self.drain_nonblocking();
                    if self.seen_snapshot_event {
                        dir_watcher = None;
                    }
                    if self.sock.is_none() && !self.seen_snapshot_event {
                        wait_dir_before_connect = true;
                    }
                }
            }
        }
    }
}

fn open_watch_links_sock_with_stop(
    sock_path: &Path,
    wake_fd: Option<RawFd>,
    stop_flag: &AtomicBool,
) -> Result<UnixStream, DialFailure> {
    if wake_fd.is_some() && stop_flag.load(Ordering::SeqCst) {
        return Err(DialFailure::Interrupted);
    }
    let sock = connect_stream_sock_verified_with_stop(sock_path, stop_flag)?;
    sock.set_nonblocking(wake_fd.is_some())
        .map_err(|e| DialFailure::Io(e.into()))?;
    let mut req = serde_json::to_vec(&StreamSockClientReq::WatchLinks)
        .map_err(|e| DialFailure::Io(e.into()))?;
    req.push(b'\n');
    write_all_nosigpipe_with_stop(&sock, &req, wake_fd, stop_flag).map_err(|e| {
        classify_dial_io_error_with_stop(e, "sending watch_links request", false, stop_flag)
    })?;
    sock.set_nonblocking(true)
        .map_err(|e| DialFailure::Io(e.into()))?;
    Ok(sock)
}

// ---------------------------------------------------------------------------
// Self-pipe signal handling & child wait loop
// ---------------------------------------------------------------------------

static SIGNAL_LOCK: Mutex<()> = Mutex::new(());
static SIGNAL_WAKE_WR: AtomicI32 = AtomicI32::new(-1);
/// Monotonic flag set by `on_attach_signal` for non-`SIGCHLD` stop signals so
/// blocking syscalls (`connect`/`send`/`read`/`BusDirWatcher`) break out on
/// `EINTR`. The self-pipe (`wake_rd`) remains the single source of truth for
/// which signal(s) were received and consumed.
static STOP_FLAG: AtomicBool = AtomicBool::new(false);

const IGN_SIGHUP: u8 = 1 << 0;
const IGN_SIGINT: u8 = 1 << 1;
const IGN_SIGQUIT: u8 = 1 << 2;

const fn sig_ignore_bit(sig: libc::c_int) -> u8 {
    match sig {
        libc::SIGHUP => IGN_SIGHUP,
        libc::SIGINT => IGN_SIGINT,
        libc::SIGQUIT => IGN_SIGQUIT,
        _ => 0,
    }
}

extern "C" fn on_attach_signal(sig: libc::c_int) {
    let saved_errno = super::bus::save_errno();
    let fd = SIGNAL_WAKE_WR.load(Ordering::Acquire);
    if fd >= 0 {
        let byte = [sig as u8];
        // SAFETY: 1-byte write to non-blocking pipe fd is async-signal-safe.
        let _ = unsafe { libc::write(fd, byte.as_ptr().cast(), 1) };
    }
    if sig != libc::SIGCHLD {
        // Store AFTER writing the pipe byte so any observer seeing
        // `STOP_FLAG == true` is guaranteed the byte is already in `wake_rd`.
        STOP_FLAG.store(true, Ordering::SeqCst);
    }
    super::bus::restore_errno(saved_errno);
}

struct AttachSignals {
    _guard: std::sync::MutexGuard<'static, ()>,
    wake_rd: OwnedFd,
    #[cfg_attr(not(test), allow(dead_code))]
    wake_wr: OwnedFd,
    prev: Vec<(libc::c_int, libc::sigaction)>,
    ignored_mask: u8,
    latched_stop: Cell<Option<i32>>,
}

impl AttachSignals {
    fn install() -> io::Result<Self> {
        Self::install_set(&[
            (libc::SIGCHLD, libc::SA_NOCLDSTOP | libc::SA_RESTART),
            (libc::SIGTERM, 0),
            (libc::SIGHUP, 0),
            (libc::SIGINT, 0),
            (libc::SIGQUIT, 0),
        ])
    }

    #[cfg(test)]
    fn install_child_only() -> io::Result<Self> {
        // Under plain `cargo test`, sibling unit tests run in the same process
        // and may install `SIGINT`/`SIGTERM` handlers (e.g., `transcript.rs`).
        // Installing only `SIGCHLD` with `SA_RESTART` keeps in-process unit
        // tests completely safe while still driving child-exit wakeups via the
        // self-pipe.
        Self::install_set(&[(libc::SIGCHLD, libc::SA_NOCLDSTOP | libc::SA_RESTART)])
    }

    fn install_set(specs: &[(libc::c_int, libc::c_int)]) -> io::Result<Self> {
        let guard = SIGNAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let (wake_rd, wake_wr) = nonblocking_pipe()?;
        STOP_FLAG.store(false, Ordering::SeqCst);
        SIGNAL_WAKE_WR.store(wake_wr.as_raw_fd(), Ordering::Release);

        let mut prev = Vec::with_capacity(specs.len());
        let mut ignored_mask = 0u8;
        for &(sig, flags) in specs {
            // SAFETY: installing an async-signal-safe sigaction handler and
            // saving the previous disposition to restore on Drop.
            unsafe {
                let mut old: libc::sigaction = std::mem::zeroed();
                if libc::sigaction(sig, std::ptr::null(), &mut old) != 0 {
                    continue;
                }
                let ign_bit = sig_ignore_bit(sig);
                if ign_bit != 0 && old.sa_sigaction == libc::SIG_IGN {
                    ignored_mask |= ign_bit;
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
            wake_wr,
            prev,
            ignored_mask,
            latched_stop: Cell::new(None),
        })
    }

    fn wake_fd(&self) -> RawFd {
        self.wake_rd.as_raw_fd()
    }

    fn ignored_mask(&self) -> u8 {
        self.ignored_mask
    }

    #[cfg(test)]
    fn inject_for_test(&self, sig: libc::c_int) {
        if sig != libc::SIGCHLD {
            STOP_FLAG.store(true, Ordering::SeqCst);
        }
        let byte = [sig as u8];
        // SAFETY: writing 1 byte to owned non-blocking self-pipe.
        let _ = unsafe { libc::write(self.wake_wr.as_raw_fd(), byte.as_ptr().cast(), 1) };
    }

    /// Drains all signal bytes currently queued in the self-pipe. The self-pipe
    /// is the single source of truth across both `wait_child_and_watch` and
    /// `wait_for_link_up`.
    fn drain_signals(&self) -> Vec<i32> {
        let mut out = Vec::new();
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: non-blocking read on owned signal wake pipe.
            let n =
                unsafe { libc::read(self.wake_rd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
            if n > 0 {
                for &b in &buf[..n as usize] {
                    out.push(b as i32);
                }
                if (n as usize) < buf.len() {
                    break;
                }
                continue;
            }
            if n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        out
    }

    /// Consumes queued signal bytes from the self-pipe and returns the most
    /// recent non-`SIGCHLD` stop signal, if any.
    fn take_stop_signal(&self) -> Option<i32> {
        for sig in self.drain_signals() {
            if sig != libc::SIGCHLD {
                self.latched_stop.set(Some(sig));
            }
        }
        self.latched_stop.take()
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
        STOP_FLAG.store(false, Ordering::SeqCst);
    }
}

/// Async-signal-safe reset called in `Command::pre_exec` so child `g3d` starts
/// with default dispositions (preserving inherited `SIG_IGN` on `SIGHUP`,
/// `SIGINT`, and `SIGQUIT`) and an unblocked signal mask.
unsafe fn reset_child_signals(ignored_mask: u8) {
    for sig in [
        libc::SIGCHLD,
        libc::SIGTERM,
        libc::SIGHUP,
        libc::SIGINT,
        libc::SIGQUIT,
        libc::SIGPIPE,
    ] {
        if (ignored_mask & sig_ignore_bit(sig)) != 0 {
            continue;
        }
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
                "policy\x07 denied\nforged: line\twith\ttab\x1b[31mred",
                "refused terminal stream for termd/agents: policy denied forged: line with tab[31mred",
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

            let err = dial_stream_sock(&sock_path, "hub", "termd/agents", false).unwrap_err();
            srv.join().unwrap();
            let rendered = format_dial_error(err, "hub", "agents", &sock_path).to_string();
            assert!(
                rendered.contains(want_substr),
                "code={code}: rendered={rendered:?}, want {want_substr:?}"
            );
            assert!(
                !rendered.contains('\n') && !rendered.contains('\r') && !rendered.contains('\t'),
                "code={code}: newline/tab leaked into {rendered:?}"
            );
            assert!(
                !rendered.chars().any(char::is_control),
                "code={code}: control char leaked into {rendered:?}"
            );
        }
    }

    #[test]
    fn dial_stream_sock_redial_maps_eof_to_local_socket_unavailable_initial_is_fatal() {
        let dir = tempfile::Builder::new()
            .prefix("as-eof-")
            .tempdir_in("/tmp")
            .unwrap();
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        let sock_path = dir.path().join("stream.sock");

        for is_redial in [false, true] {
            let _ = std::fs::remove_file(&sock_path);
            let ln = UnixListener::bind(&sock_path).unwrap();
            let srv = std::thread::spawn(move || {
                let (mut conn, _) = ln.accept().unwrap();
                let mut req = [0u8; 256];
                let _ = conn.read(&mut req);
                drop(conn);
            });
            let err = dial_stream_sock(&sock_path, "hub", "termd/agents", is_redial).unwrap_err();
            srv.join().unwrap();
            if is_redial {
                assert!(
                    matches!(err, DialFailure::LocalSocketUnavailable(_)),
                    "redial EOF must map to LocalSocketUnavailable, got {err:?}"
                );
            } else {
                assert!(
                    matches!(err, DialFailure::Io(_)),
                    "initial attach EOF must stay fatal Io, got {err:?}"
                );
            }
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
            seen_snapshot_event: false,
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
    fn watch_links_eof_before_snapshot_parks_on_bus_dir_watcher_without_busy_spin() {
        let dir = tempfile::Builder::new()
            .prefix("as-wlspin-")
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

        // First listener accepts one watch_links connection and closes
        // immediately (EOF before any snapshot). It stays bound until the
        // waiter proves it entered BusDirWatcher (`entered_dir_wait_rx`), so
        // without the L3 fix the waiter would reconnect to `ln1` instead of
        // parking and `entered_dir_wait_rx` would never fire.
        let ln1 = UnixListener::bind(&sock_path).unwrap();
        let (entered_dir_wait_tx, entered_dir_wait_rx) = std::sync::mpsc::channel::<()>();
        let (rebound_tx, rebound_rx) = std::sync::mpsc::channel::<()>();
        let sock_path_srv = sock_path.clone();
        let accepts_on_first = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accepts_cl = std::sync::Arc::clone(&accepts_on_first);
        let srv = std::thread::spawn(move || {
            let (mut conn, _) = ln1.accept().unwrap();
            accepts_cl.fetch_add(1, Ordering::SeqCst);
            let _ = read_reply_line_exact(&mut conn);
            drop(conn);

            // Wait strictly until `wait_for_link_up` has entered BusDirWatcher
            // (which cannot happen while `ln1` is accepting unless L3 parked).
            rebound_rx.recv().unwrap();
            ln1.set_nonblocking(true).unwrap();
            assert!(
                ln1.accept().is_err(),
                "wait_for_link_up must not busy-spin reconnecting before BusDirWatcher fires"
            );
            drop(ln1);
            let _ = std::fs::remove_file(&sock_path_srv);
            // Publish the replacement socket atomically (bind + listen + chmod
            // on a temp path, then rename into place), matching production
            // `bus_stream` (`bind_socket_labeled`). A raw `UnixListener::bind`
            // on `stream.sock` emits `IN_CREATE` before `listen(2)`, letting
            // `BusDirWatcher` wake into `ECONNREFUSED` and re-park forever.
            let (ln2, _sf2) =
                super::super::bus_sock::bind_socket_labeled(&sock_path_srv, "bus stream").unwrap();
            let (mut conn2, _) = ln2.accept().unwrap();
            let _ = read_reply_line_exact(&mut conn2);
            conn2
                .write_all(
                    b"{\"ev\":\"bus\",\"up\":true}\n{\"ev\":\"link\",\"host\":\"hub\",\"up\":true,\"ver\":1}\n",
                )
                .unwrap();
            // Keep socket open until the waiter thread returns.
            rebound_rx.recv().unwrap();
            drop(conn2);
        });

        let bus_dir_w = bus_dir.clone();
        let sock_path_w = sock_path.clone();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<bool>();
        let waiter = std::thread::spawn(move || {
            let signals = AttachSignals::install_child_only().unwrap();
            let mut w = WatchLinksClient {
                sock: None,
                buf: Vec::new(),
                target_host: "hub".into(),
                bus_up: false,
                host_up: false,
                host_ver: 0,
                seen_initial_host_ver: false,
                seen_snapshot_event: false,
                saw_down_since_attach: true,
                awaiting_down_before_up: false,
                last_down_reason: Some("bus_down".into()),
                transition_seq: 0,
            };
            let up = matches!(
                w.wait_for_link_up_with_hook(&bus_dir_w, &sock_path_w, &signals, || {
                    let _ = entered_dir_wait_tx.send(());
                }),
                LinkWaitOutcome::Up
            );
            let _ = done_tx.send(up);
        });

        entered_dir_wait_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("EOF before any snapshot must park on BusDirWatcher before reconnecting");
        // Now swap to healthy listener (which also asserts ln1 saw zero 2nd accepts).
        rebound_tx.send(()).unwrap();
        let up = done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("wait_for_link_up must reconnect via BusDirWatcher and return Up");
        assert!(up);
        let _ = rebound_tx.send(());
        waiter.join().unwrap();
        srv.join().unwrap();
        assert_eq!(accepts_on_first.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn self_pipe_is_single_truth_for_stop_signals_across_sigchld_and_wait() {
        let signals = AttachSignals::install_child_only().unwrap();
        signals.inject_for_test(libc::SIGCHLD);
        signals.inject_for_test(libc::SIGINT);
        signals.inject_for_test(libc::SIGCHLD);
        assert_eq!(signals.take_stop_signal(), Some(libc::SIGINT));
        assert_eq!(signals.take_stop_signal(), None);
    }

    #[test]
    fn stop_signal_on_exit_75_aborts_before_immediate_redial() {
        let dir = tempfile::Builder::new()
            .prefix("as-stop75-")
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

        // Fake g3d ignores SIGINT and exits 75 once the stream fd closes, so
        // an injected SIGINT queued in the self-pipe before/at exit must halt
        // before any immediate redial.
        let fake_g3d = dir.path().join("fake-g3d");
        agent_base::util::write_exec_script(
            &fake_g3d,
            "#!/bin/sh\n\
             for a in \"$@\"; do [ \"$a\" = \"--help\" ] && exit 0; done\n\
             trap '' INT\n\
             exit 75\n",
            0o755,
        )
        .unwrap();

        let dials = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let dials_cl = std::sync::Arc::clone(&dials);
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let srv = std::thread::spawn(move || {
            let mut watchers = Vec::new();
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
                    conn.write_all(b"{\"ok\":true}\n").unwrap();
                    drop(conn);
                }
            }
            let _ = done_rx.recv();
            drop(watchers);
        });

        let mut env = super::super::testenv::TestEnv::new();
        env.change_cfg(|c| {
            c.database_path = dir.path().join("rmuxai.db").to_string_lossy().into_owned();
            c.g3d_binary = fake_g3d.to_string_lossy().into_owned();
        });

        let err = attach_remote_session_inner(
            &env.ctx,
            "worker@hub",
            "hub",
            "agents",
            "agent-worker",
            AttachMode::NoTake,
            || {
                let sigs = AttachSignals::install_child_only()?;
                sigs.inject_for_test(libc::SIGINT);
                Ok(sigs)
            },
        )
        .expect_err("stop signal on exit 75 must abort without redial");
        let _ = done_tx.send(());
        srv.join().unwrap();

        assert_eq!(
            super::super::exit::exit_signal(&err),
            Some(libc::SIGINT),
            "expected SIGINT signal exit, got {err:#}"
        );
        assert_eq!(
            dials.load(Ordering::SeqCst),
            1,
            "must not redial after stop signal arrived on exit 75"
        );
    }

    #[test]
    fn immediate_redial_bound_exits_75_after_max_per_epoch_redials_for_older_g3d() {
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

        // Older fake g3d: rejects `capabilities` (exit 2), accepts `--help` (exit 0),
        // and always exits 75 (cannot tell post-Live from pre-Live).
        let count_file = dir.path().join("runs.txt");
        let fake_g3d = dir.path().join("fake-g3d");
        agent_base::util::write_exec_script(
            &fake_g3d,
            &format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"capabilities\" ]; then exit 2; fi\n\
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

        let err = attach_remote_session_inner(
            &env.ctx,
            "worker@hub",
            "hub",
            "agents",
            "agent-worker",
            AttachMode::NoTake,
            AttachSignals::install_child_only,
        )
        .expect_err("older-g3d fallback redial limit must stop with exit 75");
        let _ = done_tx.send(());
        srv.join().unwrap();

        assert_eq!(
            super::super::exit::exit_code(&err),
            ATTACH_RECONNECT_EXIT_CODE
        );
        let msg = format!("{err:#}");
        assert!(
            msg.contains("immediate redial limit")
                && msg.contains("older g3d")
                && msg.contains("agent attach worker@hub"),
            "unexpected message: {msg:?}"
        );
        let runs = std::fs::read_to_string(&count_file).unwrap();
        let lines: Vec<&str> = runs.lines().collect();
        // 1 initial run + MAX_IMMEDIATE_REDIALS (3) immediate redials = 4 total.
        assert_eq!(
            lines.len(),
            (1 + MAX_IMMEDIATE_REDIALS) as usize,
            "runs:\n{runs}"
        );
        for line in &lines {
            assert!(line.contains("--fd "), "missing --fd in argv: {line:?}");
        }
    }

    /// Helper: runs `attach_remote_session_inner` with a fake `g3d` that advertises
    /// `fd_live_exit` via `g3d capabilities --json` and exits with each code in `codes`
    /// on successive attach runs, returning `(result, attach_runs, caps_probe_count)`.
    fn run_scripted_new_g3d_exits(
        prefix: &str,
        codes: &[i32],
    ) -> (anyhow::Result<()>, Vec<String>, usize) {
        let dir = tempfile::Builder::new()
            .prefix(prefix)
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

        let runs_file = dir.path().join("runs.txt");
        let caps_file = dir.path().join("caps.txt");
        let codes_file = dir.path().join("codes.txt");
        let codes_text: String = codes.iter().map(|c| format!("{c}\n")).collect();
        std::fs::write(&codes_file, codes_text).unwrap();

        let fake_g3d = dir.path().join("fake-g3d");
        agent_base::util::write_exec_script(
            &fake_g3d,
            &format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"capabilities\" ] && [ \"$2\" = \"--json\" ]; then\n\
                   printf 'probe\\n' >> '{}'\n\
                   printf '{{\"version\":\"0.1.0\",\"proto\":[1,10],\"capabilities\":[\"fd\",\"fd_live_exit\",\"if_vacant\",\"restore\"]}}\\n'\n\
                   exit 0\n\
                 fi\n\
                 printf 'run %s\\n' \"$*\" >> '{}'\n\
                 n=$(wc -l < '{}')\n\
                 code=$(sed -n \"${{n}}p\" '{}')\n\
                 exit \"${{code:-1}}\"\n",
                caps_file.display(),
                runs_file.display(),
                runs_file.display(),
                codes_file.display(),
            ),
            0o755,
        )
        .unwrap();

        let expected_dials = codes.len();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let srv = std::thread::spawn(move || {
            let mut watchers = Vec::new();
            let mut dials = 0usize;
            while dials < expected_dials || watchers.is_empty() {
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
            let _ = done_rx.recv();
            drop(watchers);
        });

        let mut env = super::super::testenv::TestEnv::new();
        env.change_cfg(|c| {
            c.database_path = dir.path().join("rmuxai.db").to_string_lossy().into_owned();
            c.g3d_binary = fake_g3d.to_string_lossy().into_owned();
        });

        let res = attach_remote_session_inner(
            &env.ctx,
            "worker@hub",
            "hub",
            "agents",
            "agent-worker",
            AttachMode::NoTake,
            AttachSignals::install_child_only,
        );
        let _ = done_tx.send(());
        srv.join().unwrap();

        let runs: Vec<String> = std::fs::read_to_string(&runs_file)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect();
        let caps_count = std::fs::read_to_string(&caps_file)
            .unwrap_or_default()
            .lines()
            .count();
        (res, runs, caps_count)
    }

    #[test]
    fn new_g3d_post_live_75_never_hits_redial_bound_and_caches_probe() {
        // 6 consecutive post-Live exit 75s (> MAX_IMMEDIATE_REDIALS=3) on the
        // same link epoch followed by clean exit 0 must all succeed, and the
        // capability probe must run only once (cached by path + mtime).
        let (res, runs, caps_count) =
            run_scripted_new_g3d_exits("as-live75-", &[75, 75, 75, 75, 75, 75, 0]);
        assert!(res.is_ok(), "post-Live 75s must keep redialing: {res:?}");
        assert_eq!(runs.len(), 7, "runs: {runs:?}");
        assert_eq!(
            caps_count, 1,
            "g3d capabilities --json must be cached across redials when mtime is unchanged"
        );
    }

    #[test]
    fn new_g3d_pre_live_76_hits_bound_and_live_75_resets_it() {
        // 1. 4 consecutive pre-Live exit 76s hit MAX_IMMEDIATE_REDIALS (3) and fail
        //    loud with exit 75 and the consecutive before-live message.
        let (res, runs, caps_count) = run_scripted_new_g3d_exits("as-pre76-", &[76, 76, 76, 76]);
        let err = res.expect_err("4 consecutive pre-Live 76s must fail loud");
        assert_eq!(
            super::super::exit::exit_code(&err),
            ATTACH_RECONNECT_EXIT_CODE
        );
        let msg = format!("{err:#}");
        assert!(
            msg.contains("consecutive before-live immediate redial limit")
                && msg.contains("agent attach worker@hub"),
            "unexpected message: {msg:?}"
        );
        assert_eq!(runs.len(), (1 + MAX_IMMEDIATE_REDIALS) as usize);
        assert_eq!(caps_count, 1);

        // 2. 2 pre-Live 76s, then 1 Live 75 (resets counter to 0), then 4 pre-Live
        //    76s: must run 7 times total and fail on the 7th (not the 4th!).
        let (res2, runs2, caps_count2) =
            run_scripted_new_g3d_exits("as-reset75-", &[76, 76, 75, 76, 76, 76, 76]);
        let err2 = res2.expect_err("4 consecutive 76s after a Live 75 reset must fail on run 7");
        assert_eq!(
            super::super::exit::exit_code(&err2),
            ATTACH_RECONNECT_EXIT_CODE
        );
        assert_eq!(runs2.len(), 7, "runs2: {runs2:?}");
        assert_eq!(caps_count2, 1);

        // 3. 2 pre-Live 76s, 1 Live 75 (resets), 2 pre-Live 76s, then clean 0 -> Ok(()).
        let (res3, runs3, _) = run_scripted_new_g3d_exits("as-reset-ok-", &[76, 76, 75, 76, 76, 0]);
        assert!(
            res3.is_ok(),
            "Live 75 reset followed by 2 pre-Live 76s and 0 must succeed: {res3:?}"
        );
        assert_eq!(runs3.len(), 6, "runs3: {runs3:?}");
    }

    #[test]
    fn stop_signal_on_exit_76_aborts_before_immediate_redial() {
        let dir = tempfile::Builder::new()
            .prefix("as-stop76-")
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

        let fake_g3d = dir.path().join("fake-g3d");
        agent_base::util::write_exec_script(
            &fake_g3d,
            "#!/bin/sh\n\
             if [ \"$1\" = \"capabilities\" ] && [ \"$2\" = \"--json\" ]; then\n\
               printf '{\"version\":\"0.1.0\",\"proto\":[1,10],\"capabilities\":[\"fd\",\"fd_live_exit\",\"if_vacant\",\"restore\"]}\\n'\n\
               exit 0\n\
             fi\n\
             trap '' INT\n\
             exit 76\n",
            0o755,
        )
        .unwrap();

        let dials = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let dials_cl = std::sync::Arc::clone(&dials);
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let srv = std::thread::spawn(move || {
            let mut watchers = Vec::new();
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
                    conn.write_all(b"{\"ok\":true}\n").unwrap();
                    drop(conn);
                }
            }
            let _ = done_rx.recv();
            drop(watchers);
        });

        let mut env = super::super::testenv::TestEnv::new();
        env.change_cfg(|c| {
            c.database_path = dir.path().join("rmuxai.db").to_string_lossy().into_owned();
            c.g3d_binary = fake_g3d.to_string_lossy().into_owned();
        });

        let err = attach_remote_session_inner(
            &env.ctx,
            "worker@hub",
            "hub",
            "agents",
            "agent-worker",
            AttachMode::NoTake,
            || {
                let sigs = AttachSignals::install_child_only()?;
                sigs.inject_for_test(libc::SIGINT);
                Ok(sigs)
            },
        )
        .expect_err("stop signal on exit 76 must abort without redial");
        let _ = done_tx.send(());
        srv.join().unwrap();

        assert_eq!(
            super::super::exit::exit_signal(&err),
            Some(libc::SIGINT),
            "expected SIGINT signal exit, got {err:#}"
        );
        assert_eq!(
            dials.load(Ordering::SeqCst),
            1,
            "must not redial after stop signal arrived on exit 76"
        );
    }

    #[test]
    fn mid_attach_g3d_upgrade_invalidates_caps_cache_and_enables_live_exit() {
        let dir = tempfile::Builder::new()
            .prefix("as-upbin-")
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

        let runs_file = dir.path().join("runs.txt");
        let caps_file = dir.path().join("caps.txt");
        let new_bin = dir.path().join("new-g3d");
        let fake_g3d = dir.path().join("fake-g3d");

        // New g3d binary that will atomically replace `fake-g3d` during run 1:
        // advertises `fd_live_exit`, exits 75 four more times (> MAX_IMMEDIATE_REDIALS),
        // then exits 0 on run 6.
        agent_base::util::write_exec_script(
            &new_bin,
            &format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"capabilities\" ] && [ \"$2\" = \"--json\" ]; then\n\
                   printf 'new-probe\\n' >> '{}'\n\
                   printf '{{\"version\":\"0.1.0\",\"proto\":[1,10],\"capabilities\":[\"fd\",\"fd_live_exit\",\"if_vacant\",\"restore\"]}}\\n'\n\
                   exit 0\n\
                 fi\n\
                 printf 'new %s\\n' \"$*\" >> '{}'\n\
                 n=$(wc -l < '{}')\n\
                 if [ \"$n\" -ge 6 ]; then exit 0; fi\n\
                 exit 75\n",
                caps_file.display(),
                runs_file.display(),
                runs_file.display(),
            ),
            0o755,
        )
        .unwrap();

        // Start with an older g3d (rejects `capabilities` with exit 2); during run 1
        // it atomically renames `new-g3d` over `fake-g3d` and exits 75.
        agent_base::util::write_exec_script(
            &fake_g3d,
            &format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"capabilities\" ]; then exit 2; fi\n\
                 for a in \"$@\"; do [ \"$a\" = \"--help\" ] && exit 0; done\n\
                 printf 'old %s\\n' \"$*\" >> '{}'\n\
                 mv -f '{}' '{}'\n\
                 exit 75\n",
                runs_file.display(),
                new_bin.display(),
                fake_g3d.display(),
            ),
            0o755,
        )
        .unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let srv = std::thread::spawn(move || {
            let mut watchers = Vec::new();
            let mut dials = 0usize;
            while dials < 6 || watchers.is_empty() {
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
            let _ = done_rx.recv();
            drop(watchers);
        });

        let mut env = super::super::testenv::TestEnv::new();
        env.change_cfg(|c| {
            c.database_path = dir.path().join("rmuxai.db").to_string_lossy().into_owned();
            c.g3d_binary = fake_g3d.to_string_lossy().into_owned();
        });

        let res = attach_remote_session_inner(
            &env.ctx,
            "worker@hub",
            "hub",
            "agents",
            "agent-worker",
            AttachMode::NoTake,
            AttachSignals::install_child_only,
        );
        let _ = done_tx.send(());
        srv.join().unwrap();

        assert!(
            res.is_ok(),
            "mid-attach binary upgrade must invalidate caps cache and allow >3 post-Live 75s: {res:?}"
        );
        let runs = std::fs::read_to_string(&runs_file).unwrap();
        assert_eq!(runs.lines().count(), 6, "runs:\n{runs}");
        let caps_probes = std::fs::read_to_string(&caps_file).unwrap();
        assert_eq!(
            caps_probes.lines().count(),
            1,
            "new binary must be probed once on mtime/inode change and cached thereafter: {caps_probes:?}"
        );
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

            let err = attach_remote_session_inner(
                &env.ctx,
                "w@hub",
                "hub",
                "agents",
                "agent-w",
                AttachMode::NoTake,
                AttachSignals::install_child_only,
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
