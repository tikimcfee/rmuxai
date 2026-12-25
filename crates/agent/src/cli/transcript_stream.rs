//! Event-driven serving-side live transcript tailer for `stream.sock`
//! `transcript/<agent>`.
//!
//! Serves the exact same bounded, serving-host-scrubbed event shape,
//! path-free [`TranscriptSession`], and HMAC-SHA256 authenticated
//! `session_token` cursor as `OP_TRANSCRIPT` (`cli/transcript.rs`), driven
//! strictly by a single `poll(2)` loop over:
//! 1. `svc_end` (the paired Unix stream socket — `POLLOUT` backpressure,
//!    `POLLIN`/`POLLHUP`/`POLLERR` peer disconnect detection),
//! 2. OS filesystem watch (`inotify` on Linux, `kqueue` `EVFILT_VNODE` on
//!    macOS),
//! 3. Bus `status` + `lifecycle` callback wake pipe (Claude `Stop` provisional
//!    replies, transcript switch, agent `ended` / `removed` clean close),
//! 4. Shutdown `stop_rd` wake pipe (signaled on `on_close` / `Drop` /
//!    `StreamServer::stop()`).
//!
//! Zero poll intervals, zero timers, zero `thread::sleep`.

mod bootstrap;
mod io;
mod startup;
mod status;
mod tailer;
mod watcher;
#[cfg(target_os = "linux")]
mod watcher_linux;
#[cfg(target_os = "macos")]
mod watcher_macos;

use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
#[cfg(test)]
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use agent_base::gostd::os::errno_text;
use agent_base::gostd::strconv;
#[cfg(doc)]
use agent_bus::TranscriptSession;
use agent_bus::stream::StreamCloseHook;
use agent_bus::{
    Conn, ResolvedService, StreamDialError, StreamErrorCode, validate_transcript_session_id,
};
use agent_service::AgentService;

use super::bus_sock::{configure_nosigpipe, wake_fd};
use super::root::{Ctx, CtxShare};
use super::signals::nonblocking_pipe;
use super::transcript::{ResolvedRpcTarget, resolve_rpc_target};

use tailer::{TailerParams, run_transcript_tailer};
#[cfg(test)]
use watcher::TranscriptFileWatcher;

#[cfg(test)]
pub(crate) type Phase1ParkHook = Arc<dyn Fn(&Path) + Send + Sync>;

/// Test-only observation hooks for deterministic synchronization (zero sleeps,
/// zero `yield_now` polling loops).
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct TailerTestHooks {
    /// Fired when the tailer parks with `out.total_bytes >= OUT_HIGH_WATER`.
    pub(crate) on_backpressure: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Incremented once per Phase 2 store/stat/read cycle (verifying unrelated
    /// `<log_dir>` writes do not wake a full cycle).
    pub(crate) disk_cycles: Option<Arc<std::sync::atomic::AtomicUsize>>,
    /// Fired after `run_transcript_tailer` drops `svc_end` and exits.
    pub(crate) on_exit: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Fired right before Phase 1 enters `poll(2)` (after installing/upgrading
    /// `pending_watcher` and re-checking disk), passing the watched directory.
    pub(crate) on_phase1_park: Option<Phase1ParkHook>,
    /// Fired right after Phase 2 successfully re-arms `watcher` (e.g., when a
    /// fallback grandparent watch upgrades to the newly created `list_dir`).
    pub(crate) on_rearm: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Optional `SO_SNDBUF` override on the tailer's `svc_end` socket.
    pub(crate) svc_sndbuf: Option<libc::c_int>,
    /// Set to `true` when Phase 2 reuses a warm `OP_TRANSCRIPT` checkpoint.
    pub(crate) used_checkpoint: Option<Arc<AtomicBool>>,
}

/// Minimum socketpair buffer size (`64 KiB`) for `svc_end -> bus_end` so macOS
/// (whose XNU `AF_UNIX` `SOCK_STREAM` default `sendspace`/`recvspace` is 8 KiB)
/// matches `splice_local_stream`'s `BUF_CAP` and does not stall short final
/// bursts in `drain_and_close`.
const MIN_TAIL_SOCK_BUF: libc::c_int = 64 * 1024;

fn raise_unix_sock_buf(fd: RawFd, opt: libc::c_int, min_bytes: libc::c_int) {
    let mut cur: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: valid owned socket fd and c_int output buffer.
    let ok = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            (&raw mut cur).cast(),
            &raw mut len,
        ) == 0
    };
    if !ok || cur < min_bytes {
        // SAFETY: valid owned socket fd and c_int buffer size option.
        unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                opt,
                (&raw const min_bytes).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
}

/// Maximum byte length of the 1-line JSON `TranscriptStreamStart` frame.
const MAX_START_LINE: usize = 4096;

/// RAII teardown guard owned by `ResolvedService::on_close`: signals `stop_rd`
/// and joins the tailer thread deterministically on close or drop (zero leaked
/// threads or FDs).
struct TailerGuard {
    stop: Arc<AtomicBool>,
    stop_wr: OwnedFd,
    handle: Option<JoinHandle<()>>,
}

impl TailerGuard {
    fn stop_and_join(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        wake_fd(self.stop_wr.as_raw_fd());
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for TailerGuard {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

/// Which stream service target was dialed on `stream.sock`.
pub(crate) enum StreamTargetKind {
    /// `transcript/<agent>`: store-registered agent's current session (or a
    /// session owned by `<agent>` when `TranscriptStreamStart::session_id` is set).
    Agent(String),
    /// `transcript-session/<id>`: exact indexed session `<id>` on this host.
    Session(String),
}

enum TailerInit {
    Agent {
        agent: String,
    },
    Session {
        dialed_id: String,
        target: Box<ResolvedRpcTarget>,
    },
}

fn make_quiet_ctx(ctx_share: &Option<CtxShare>, svc: &Arc<AgentService>) -> Ctx {
    match ctx_share {
        Some(share) => share.quiet_ctx_with_service(Arc::clone(svc)),
        None => Ctx::quiet_from_service(Arc::clone(svc)),
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn open_transcript_stream_with_line_cap(
    own_host: String,
    agent: String,
    svc: Arc<AgentService>,
    bus: Option<Conn>,
    max_line_bytes: usize,
    audit_on_close: Option<StreamCloseHook>,
    hooks: TailerTestHooks,
) -> Result<ResolvedService, StreamDialError> {
    open_transcript_stream_target(
        own_host,
        StreamTargetKind::Agent(agent),
        false,
        svc,
        None,
        bus,
        max_line_bytes,
        audit_on_close,
        hooks,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn open_transcript_stream_target(
    own_host: String,
    kind: StreamTargetKind,
    is_remote: bool,
    svc: Arc<AgentService>,
    ctx_share: Option<CtxShare>,
    bus: Option<Conn>,
    max_line_bytes: usize,
    audit_on_close: Option<StreamCloseHook>,
    #[cfg(test)] hooks: TailerTestHooks,
) -> Result<ResolvedService, StreamDialError> {
    let init = match kind {
        StreamTargetKind::Agent(agent) => {
            if let Err(e) = agent_service::validate_agent_name(&agent) {
                return Err(StreamDialError::new(
                    StreamErrorCode::Refused,
                    format!("{e:#}"),
                ));
            }
            // Store-only lookup: normalize the agent name to its stored case before bus
            // subjects and state lookups (on case-insensitive filesystems,
            // `<log_dir>/<AGENT>.transcripts` can resolve a differently cased agent
            // while SQLite and bus subjects are case-sensitive). Accept both live agents
            // (even before their first prompt writes a transcript) and cleaned-up agents
            // whose registered transcripts remain in `<name>.transcripts`.
            let (agent, live_agent) = match svc.agent(&agent) {
                Ok(a) => (a.name, true),
                Err(_) => match svc.storage().list_agents().ok().and_then(|all| {
                    all.into_iter()
                        .find(|a| a.name.eq_ignore_ascii_case(&agent))
                }) {
                    Some(a) => (a.name, true),
                    None => (agent, false),
                },
            };
            let has_refs = !svc.transcripts(&agent).is_empty();
            if !has_refs && !live_agent {
                return Err(StreamDialError::new(
                    StreamErrorCode::NotFound,
                    format!(
                        "no agent named {} on host {own_host}",
                        strconv::quote(&agent)
                    ),
                ));
            }
            TailerInit::Agent { agent }
        }
        StreamTargetKind::Session(session_id) => {
            if let Err(e) = validate_transcript_session_id(&session_id) {
                return Err(StreamDialError::new(
                    StreamErrorCode::BadRequest,
                    format!("{e}"),
                ));
            }
            let qctx = make_quiet_ctx(&ctx_share, &svc);
            let target = resolve_rpc_target(&qctx, "", &session_id, true, is_remote)
                .map_err(|e| e.into_stream_error_for(is_remote, "resolve"))?;
            TailerInit::Session {
                dialed_id: session_id,
                target: Box::new(target),
            }
        }
    };

    let (bus_end, svc_end) = UnixStream::pair().map_err(|e| {
        StreamDialError::new(
            StreamErrorCode::Refused,
            format!("creating transcript stream pair: {}", errno_text(&e)),
        )
    })?;
    if let Err(e) = configure_nosigpipe(&svc_end) {
        return Err(StreamDialError::new(
            StreamErrorCode::Refused,
            format!("configuring transcript stream socket: {}", errno_text(&e)),
        ));
    }
    raise_unix_sock_buf(svc_end.as_raw_fd(), libc::SO_SNDBUF, MIN_TAIL_SOCK_BUF);
    raise_unix_sock_buf(bus_end.as_raw_fd(), libc::SO_RCVBUF, MIN_TAIL_SOCK_BUF);
    #[cfg(test)]
    if let Some(sz) = hooks.svc_sndbuf {
        // SAFETY: valid owned UnixStream fd and c_int SO_SNDBUF size.
        unsafe {
            libc::setsockopt(
                svc_end.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&raw const sz).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
    let (stop_rd, stop_wr) = nonblocking_pipe().map_err(|e| {
        StreamDialError::new(
            StreamErrorCode::Refused,
            format!("creating transcript stream wake pipe: {}", errno_text(&e)),
        )
    })?;

    let stop = Arc::new(AtomicBool::new(false));
    let stop_cl = Arc::clone(&stop);
    let handle = std::thread::Builder::new()
        .name("bus-tx-tail".into())
        .spawn(move || {
            #[cfg(test)]
            let on_exit = hooks.on_exit.clone();
            run_transcript_tailer(TailerParams {
                svc_end,
                stop_rd,
                stop: stop_cl,
                own_host,
                init,
                is_remote,
                svc,
                ctx_share,
                bus,
                max_line_bytes,
                #[cfg(test)]
                hooks,
            });
            #[cfg(test)]
            if let Some(cb) = on_exit {
                cb();
            }
        })
        .map_err(|e| {
            StreamDialError::new(
                StreamErrorCode::Refused,
                format!("spawning transcript tailer: {e}"),
            )
        })?;

    let mut guard = TailerGuard {
        stop,
        stop_wr,
        handle: Some(handle),
    };
    let on_close: StreamCloseHook = Box::new(move |why: &str, took: Duration| {
        guard.stop_and_join();
        if let Some(cb) = audit_on_close {
            cb(why, took);
        }
    });

    Ok(ResolvedService {
        stream: bus_end,
        on_close: Some(on_close),
    })
}

#[cfg(test)]
#[path = "transcript_stream_test.rs"]
mod tests;
