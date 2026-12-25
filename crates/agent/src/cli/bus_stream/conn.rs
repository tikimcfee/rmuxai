//! Per-connection `stream.sock` request dispatch: local transcript dials,
//! remote QUIC Data Plane upgrades with Zenoh fallback, probes, and
//! `watch_links` handoff.

use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use agent_bus::dp::{DpDialParams, DpIpcClient, DpIpcResp, dp_socket_path};
use agent_bus::{
    Context, DoneGuard, LinkTracker, MAX_STREAMS_PER_HOST, ResolvedService, ServiceResolver,
    StreamErrorCode, StreamOpenReply, StreamSockReq,
};

use super::super::bus_sock::{
    ActiveConns, HeaderRead, configure_nosigpipe, read_header_line, wake_fd, write_reply_line,
};
use super::MAX_HEADER_LINE;
use super::dp::{StreamDpConfig, resolve_dp_dial_addr};
#[cfg(test)]
use super::server::LocalStreamTestHooks;
use super::splice::{serve_watch_links, splice_local_stream};

/// Shared read-only and atomic dispatch state handed to every `stream.sock`
/// connection thread.
pub(super) struct StreamConnContext {
    pub(super) bus_dir: PathBuf,
    pub(super) own_host: String,
    pub(super) local_resolver: Option<Arc<dyn ServiceResolver>>,
    pub(super) local_streams: Arc<AtomicUsize>,
    pub(super) tracker: Arc<LinkTracker>,
    pub(super) dp_cfg: StreamDpConfig,
    pub(super) dp_active: Arc<AtomicBool>,
    pub(super) stop: Arc<AtomicBool>,
    pub(super) stop_ctx: Context,
    #[cfg(test)]
    pub(super) local_hooks: LocalStreamTestHooks,
}

/// Connection-scoped shutdown wake pipe registered with `stop_ctx`.
///
/// Field declaration order matches required teardown order: drop `_on_stop`
/// first (unregistering the callback from `stop_ctx`), then close `rd`, then
/// drop `_wr`.
struct ConnStopPipe {
    _on_stop: Option<DoneGuard>,
    rd: OwnedFd,
    _wr: Arc<OwnedFd>,
}

impl ConnStopPipe {
    fn new(stop_ctx: &Context) -> Option<Self> {
        let (rd, wr) = super::super::signals::nonblocking_pipe().ok()?;
        let wr = Arc::new(wr);
        let wr_cl = Arc::clone(&wr);
        let on_stop = stop_ctx.on_done(move || wake_fd(wr_cl.as_raw_fd()));
        Some(Self {
            _on_stop: on_stop,
            rd,
            _wr: wr,
        })
    }

    fn rd(&self) -> RawFd {
        self.rd.as_raw_fd()
    }
}

/// RAII slot capping concurrent local in-process `transcript/<agent>` streams
/// at `MAX_STREAMS_PER_HOST` (`64`), mirroring `StreamTarget`'s remote cap.
struct LocalStreamSlot {
    counter: Arc<AtomicUsize>,
    #[cfg(test)]
    on_free: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl LocalStreamSlot {
    fn try_acquire(
        counter: &Arc<AtomicUsize>,
        #[cfg(test)] on_free: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Option<Self> {
        let mut cur = counter.load(Ordering::Acquire);
        loop {
            if cur >= MAX_STREAMS_PER_HOST {
                return None;
            }
            match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    return Some(Self {
                        counter: Arc::clone(counter),
                        #[cfg(test)]
                        on_free,
                    });
                }
                Err(next) => cur = next,
            }
        }
    }
}

impl Drop for LocalStreamSlot {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        #[cfg(test)]
        if let Some(cb) = &self.on_free {
            cb();
        }
    }
}

pub(super) fn spawn_conn_handler(
    sock: UnixStream,
    ctx: Arc<StreamConnContext>,
    conns: &ActiveConns,
) {
    let guard = conns.enter();
    let _ = std::thread::Builder::new()
        .name("bus-stream-conn".into())
        .spawn(move || {
            let _guard = guard;
            handle_stream_conn(sock, &ctx);
        });
}

fn write_ok_line(sock: &UnixStream, stop_rd: RawFd, stop: &AtomicBool) -> bool {
    let mut bytes = serde_json::to_vec(&StreamOpenReply::ok(0)).unwrap();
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
    let mut bytes = serde_json::to_vec(&StreamOpenReply::err(code.as_str(), clean_msg))
        .unwrap_or_else(|_| {
            br#"{"ok":false,"code":"bad_request","message":"encode error"}"#.to_vec()
        });
    bytes.push(b'\n');
    let _ = write_reply_line(sock, &bytes, stop_rd, stop);
}

pub(super) fn handle_stream_conn(sock: UnixStream, ctx: &StreamConnContext) {
    if configure_nosigpipe(&sock).is_err() {
        return;
    }
    let Some(stop_pipe) = ConnStopPipe::new(&ctx.stop_ctx) else {
        return;
    };

    let (line, leftover) = match read_header_line(&sock, MAX_HEADER_LINE, stop_pipe.rd(), &ctx.stop)
    {
        HeaderRead::Line { line, leftover } => (line, leftover),
        HeaderRead::TooLong => {
            write_err_line(
                &sock,
                StreamErrorCode::BadRequest,
                "header line exceeds 4096 bytes",
                stop_pipe.rd(),
                &ctx.stop,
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
                stop_pipe.rd(),
                &ctx.stop,
            );
            return;
        }
    };

    match req {
        StreamSockReq::Dial { host, service }
            if !host.is_empty()
                && agent_bus::canonical_host(&ctx.bus_dir, &ctx.own_host, &host)
                    .eq_ignore_ascii_case(&ctx.own_host)
                && (service.starts_with("transcript/")
                    || service.starts_with(agent_bus::TRANSCRIPT_SESSION_SERVICE_PREFIX)) =>
        {
            handle_local_transcript_dial(sock, ctx, &service, leftover, stop_pipe.rd());
        }
        StreamSockReq::Dial { host, service } => {
            handle_remote_dial(sock, ctx, &host, &service, leftover, stop_pipe);
        }
        StreamSockReq::Probe { reason } => {
            handle_probe(&sock, ctx, &reason, stop_pipe.rd());
        }
        StreamSockReq::WatchLinks => {
            serve_watch_links(sock, &ctx.tracker, stop_pipe.rd(), &ctx.stop);
        }
    }
}

fn handle_local_transcript_dial(
    sock: UnixStream,
    ctx: &StreamConnContext,
    service: &str,
    leftover: Vec<u8>,
    stop_rd: RawFd,
) {
    if let Err(e) = agent_bus::validate_stream_service(service) {
        write_err_line(
            &sock,
            StreamErrorCode::BadRequest,
            &format!("{e:#}"),
            stop_rd,
            &ctx.stop,
        );
        return;
    }
    let Some(resolver) = ctx.local_resolver.as_ref() else {
        write_err_line(
            &sock,
            StreamErrorCode::NotReady,
            "transcript stream service is not configured on this host",
            stop_rd,
            &ctx.stop,
        );
        return;
    };
    let Some(_slot) = LocalStreamSlot::try_acquire(
        &ctx.local_streams,
        #[cfg(test)]
        ctx.local_hooks.on_slot_free.clone(),
    ) else {
        write_err_line(
            &sock,
            StreamErrorCode::TooMany,
            "too many active local transcript streams on this host",
            stop_rd,
            &ctx.stop,
        );
        return;
    };
    let started = Instant::now();
    match resolver.connect(&ctx.own_host, service) {
        Ok(resolved) => {
            let ResolvedService {
                stream: svc_sock,
                on_close,
            } = resolved;
            if !write_ok_line(&sock, stop_rd, &ctx.stop) {
                drop(svc_sock);
                if let Some(cb) = on_close {
                    cb("peer_closed", started.elapsed());
                }
                return;
            }
            let reason = splice_local_stream(
                sock,
                svc_sock,
                leftover,
                stop_rd,
                &ctx.stop,
                #[cfg(test)]
                &ctx.local_hooks,
            );
            if let Some(cb) = on_close {
                cb(reason, started.elapsed());
            }
        }
        Err(e) => {
            write_err_line(&sock, e.code, &e.message, stop_rd, &ctx.stop);
        }
    }
}

fn handle_remote_dial(
    sock: UnixStream,
    ctx: &StreamConnContext,
    host: &str,
    service: &str,
    leftover: Vec<u8>,
    stop_pipe: ConnStopPipe,
) {
    let dial_start = Instant::now();
    let (canonical, gate_res) = ctx.tracker.check_dial_gate(host, service);
    let since_host_up_ms = ctx.tracker.since_host_up_ms(&canonical);
    let peer_serves_dp = match gate_res {
        Ok(v) => v,
        Err(e) => {
            let open_ms = dial_start.elapsed().as_millis() as u64;
            write_err_line(&sock, e.code, &e.message, stop_pipe.rd(), &ctx.stop);
            tracing::info!(
                host = ?canonical,
                service = ?service,
                outcome = "err",
                open_ms,
                since_host_up_ms,
                code = e.code.as_str(),
                "wake-timeline: stream_open"
            );
            return;
        }
    };

    // Upgrade transparently to QUIC Data Plane (`rmux-dp/1`) when both
    // sides advertise DP and a direct hub <-> leaf path applies (`B3`, `J2`).
    if ctx.dp_cfg.enabled
        && ctx.dp_active.load(Ordering::Acquire)
        && peer_serves_dp
        && try_dp_quic_dial(
            &sock,
            ctx,
            &DpDialAttempt {
                canonical: &canonical,
                service,
                leftover: &leftover,
                dial_start,
                since_host_up_ms,
            },
            stop_pipe.rd(),
        )
    {
        return;
    }

    let (canonical, result) = ctx.tracker.open_with_host(host, service);
    let open_ms = dial_start.elapsed().as_millis() as u64;
    let since_host_up_ms = ctx.tracker.since_host_up_ms(&canonical);
    match result {
        Ok(opened) => {
            let ok_sent = write_ok_line(&sock, stop_pipe.rd(), &ctx.stop);
            tracing::info!(
                host = ?opened.target_host(),
                service = ?service,
                outcome = "ok",
                open_ms,
                since_host_up_ms,
                code = "",
                "wake-timeline: stream_open"
            );
            if !ok_sent {
                drop(opened);
                return;
            }
            drop(stop_pipe);
            let _ = opened.run_pump(sock, leftover);
        }
        Err(e) => {
            write_err_line(&sock, e.code, &e.message, stop_pipe.rd(), &ctx.stop);
            tracing::info!(
                host = ?canonical,
                service = ?service,
                outcome = "err",
                open_ms,
                since_host_up_ms,
                code = e.code.as_str(),
                "wake-timeline: stream_open"
            );
        }
    }
}

/// Metadata for an attempted QUIC Data Plane dial upgrade on `stream.sock`.
struct DpDialAttempt<'a> {
    canonical: &'a str,
    service: &'a str,
    leftover: &'a [u8],
    dial_start: Instant,
    since_host_up_ms: Option<u64>,
}

/// Attempts a QUIC Data Plane dial via `<bus_dir>/dp.sock`. Returns `true` when
/// handled (either succeeded or failed terminally without Zenoh fallback), and
/// `false` when the caller should fall back to Zenoh `BusStream`.
fn try_dp_quic_dial(
    sock: &UnixStream,
    ctx: &StreamConnContext,
    attempt: &DpDialAttempt<'_>,
    stop_rd: RawFd,
) -> bool {
    let DpDialAttempt {
        canonical,
        service,
        leftover,
        dial_start,
        since_host_up_ms,
    } = *attempt;
    let Some(peer_addr_opt) = resolve_dp_dial_addr(&ctx.bus_dir, canonical, &ctx.dp_cfg) else {
        return false;
    };
    let mut params = DpDialParams::new(canonical, service)
        .with_write_ok_reply(true)
        .with_initial_bytes(leftover.to_vec());
    if let Some(addr) = peer_addr_opt {
        params = params.with_peer_addr(addr);
    }
    match DpIpcClient::dial(&dp_socket_path(&ctx.bus_dir), &params, sock.as_raw_fd()) {
        Ok(DpIpcResp::Dial { ok: true, .. }) => {
            let open_ms = dial_start.elapsed().as_millis() as u64;
            tracing::info!(
                host = ?canonical,
                service = ?service,
                transport = "quic",
                outcome = "ok",
                open_ms,
                since_host_up_ms,
                code = "",
                "wake-timeline: stream_open"
            );
            true
        }
        Ok(DpIpcResp::Dial {
            ok: false,
            fallback_zenoh: false,
            code,
            message,
            ..
        }) => {
            let open_ms = dial_start.elapsed().as_millis() as u64;
            let err_code = StreamErrorCode::parse(&code);
            write_err_line(sock, err_code, &message, stop_rd, &ctx.stop);
            tracing::info!(
                host = ?canonical,
                service = ?service,
                transport = "quic",
                outcome = "err",
                open_ms,
                since_host_up_ms,
                code = err_code.as_str(),
                "wake-timeline: stream_open"
            );
            true
        }
        Ok(DpIpcResp::Dial {
            ok: false,
            fallback_zenoh: true,
            message,
            ..
        }) => {
            tracing::warn!(
                host = %canonical,
                service = %service,
                reason = %message,
                "data plane QUIC dial failed; falling back to Zenoh BusStream"
            );
            false
        }
        Ok(DpIpcResp::Error { message }) => {
            tracing::warn!(
                host = %canonical,
                service = %service,
                reason = %message,
                "dp.sock dial error; falling back to Zenoh BusStream"
            );
            false
        }
        Ok(other) => {
            tracing::warn!(
                host = %canonical,
                service = %service,
                response = ?other,
                "unexpected dp.sock dial response; falling back to Zenoh BusStream"
            );
            false
        }
        Err(e) => {
            tracing::warn!(
                host = %canonical,
                service = %service,
                error = %e,
                "dp.sock unavailable; falling back to Zenoh BusStream"
            );
            false
        }
    }
}

fn handle_probe(sock: &UnixStream, ctx: &StreamConnContext, reason: &str, stop_rd: RawFd) {
    let probe_start = Instant::now();
    let result = ctx.tracker.probe(reason);
    let probe_ms = probe_start.elapsed().as_millis() as u64;
    match result {
        Ok(()) => {
            let _ = write_ok_line(sock, stop_rd, &ctx.stop);
            tracing::info!(
                reason = ?reason,
                outcome = "ok",
                probe_ms,
                code = "",
                "wake-timeline: stream_probe"
            );
        }
        Err(e) => {
            write_err_line(sock, e.code, &e.message, stop_rd, &ctx.stop);
            tracing::info!(
                reason = ?reason,
                outcome = "err",
                probe_ms,
                code = e.code.as_str(),
                "wake-timeline: stream_probe"
            );
        }
    }
}
