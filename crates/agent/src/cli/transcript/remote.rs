//! Remote CLI `agent transcript <name>@<host> [--follow]` client over
//! `OP_TRANSCRIPT` (paged) and `stream.sock` (event-driven live follow with
//! automatic reconnect on link drop).

use std::io::Write;
use std::os::fd::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use agent_bus::{
    AgentRef, Context, StreamErrorCode, TRANSCRIPT_OFFSET_NONE, TranscriptRequest,
    TranscriptStreamFrame, TranscriptStreamSession, TranscriptStreamStart,
    clean_transcript_stream_frame,
};

use super::super::logs::typed_json_line;
use super::super::root::Ctx;
use super::ReaderGone;
use super::local_stream::StreamOptions;

const MAX_REMOTE_STREAM_FRAME_BYTES: usize = 2 * 1024 * 1024;

#[cfg(target_os = "linux")]
pub(super) fn is_pipe_fd(fd: RawFd) -> bool {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: valid fstat on process fd into zeroed stat struct.
    unsafe { libc::fstat(fd, &mut st) == 0 && (st.st_mode & libc::S_IFMT) == libc::S_IFIFO }
}

#[cfg(not(target_os = "linux"))]
pub(super) fn is_pipe_fd(_fd: RawFd) -> bool {
    false
}

pub(super) fn run_remote_transcript(
    ctx: &Ctx,
    bctx: &Context,
    r: &AgentRef,
    opts: &StreamOptions,
    out: &mut dyn Write,
    out_pipe_fd: Option<RawFd>,
) -> anyhow::Result<()> {
    if opts.requests {
        anyhow::bail!(
            "remote transcript reads do not serve request blobs; run agent transcript --requests {} on {}",
            r.name,
            r.host
        );
    }
    if opts.follow {
        let bus_dir = PathBuf::from(ctx.cfg().bus_dir());
        let sock_path = super::super::bus_stream::stream_socket_path(&bus_dir);
        run_remote_transcript_follow_on_sock(
            ctx,
            bctx,
            r,
            opts,
            &bus_dir,
            &sock_path,
            out,
            out_pipe_fd,
        )
    } else {
        run_remote_transcript_paged(ctx, bctx, r, opts, out)
    }
}

fn run_remote_transcript_paged(
    ctx: &Ctx,
    bctx: &Context,
    r: &AgentRef,
    opts: &StreamOptions,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    let results_str = opts.shape.results.as_str().to_string();
    super::super::remote::call_remote(ctx, &r.host, |client| {
        let mut from = opts.from;
        let mut session_token = String::new();
        let mut last_session: Option<TranscriptStreamSession> = None;

        loop {
            if bctx.is_done() || opts.reader_gone.as_ref().is_some_and(|g| g()) {
                return Ok(());
            }
            let req = TranscriptRequest {
                agent: r.name.clone(),
                from,
                until: opts.until,
                talk: opts.shape.talk,
                results: results_str.clone(),
                requests: false,
                session_token: session_token.clone(),
                max_bytes: 0,
                ..TranscriptRequest::default()
            };
            let resp = client.transcript(bctx, r, req)?;
            if resp.session_changed {
                anyhow::bail!(
                    "remote transcript for {r} switched or was rewritten while reading; run agent transcript {r} again"
                );
            }
            let session_frame = TranscriptStreamSession {
                session: resp.session,
                session_token: resp.session_token.clone(),
                scrubbed: resp.scrubbed,
                ..TranscriptStreamSession::default()
            };
            if last_session.as_ref() != Some(&session_frame) {
                let line = typed_json_line("session", &session_frame)?;
                out.write_all(line.as_bytes())?;
                last_session = Some(session_frame);
            }
            for ev in resp.events {
                let mut map = match ev {
                    serde_json::Value::Object(m) => m,
                    other => anyhow::bail!(
                        "remote transcript for {r} returned non-object event: {other}"
                    ),
                };
                map.remove("type");
                let line = typed_json_line("event", &map)?;
                out.write_all(line.as_bytes())?;
            }
            out.flush()?;
            if !resp.truncated {
                return Ok(());
            }
            if resp.next_from <= from {
                anyhow::bail!(
                    "remote transcript page for {r} did not advance cursor (from={from}, next_from={})",
                    resp.next_from
                );
            }
            from = resp.next_from;
            session_token = resp.session_token;
        }
    })
}

fn encode_transcript_stream_start(
    from: i64,
    from_seq: i64,
    session_token: &str,
    opts: &StreamOptions,
) -> anyhow::Result<Vec<u8>> {
    let start = TranscriptStreamStart {
        from,
        from_seq,
        session_token: session_token.to_string(),
        talk: opts.shape.talk,
        results: opts.shape.results.as_str().to_string(),
        requests: false,
        ..TranscriptStreamStart::default()
    };
    let mut line = serde_json::to_vec(&start)?;
    line.push(b'\n');
    Ok(line)
}

fn format_transcript_dial_error(
    err: super::super::attach_stream::DialFailure,
    host: &str,
    agent: &str,
    sock_path: &Path,
) -> anyhow::Error {
    use super::super::attach_stream::{DialFailure, sanitize_one_line};
    match err {
        DialFailure::LocalSocketUnavailable(e) => anyhow::anyhow!(
            "local bus stream socket ({}) is not running ({e}); start or restart the bus with agent bus start / agent bus restart",
            sock_path.display()
        ),
        DialFailure::Interrupted => {
            anyhow::anyhow!("interrupted while dialing {host} (transcript/{agent})")
        }
        DialFailure::Io(e) => e.context(format!(
            "dialing transcript stream to {host} (transcript/{agent})"
        )),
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
                    "{host} is online on the bus but is not serving transcript streams ({msg}); ensure stream is in --remote-ops and update agent on {host}"
                ),
                StreamErrorCode::Refused => {
                    anyhow::anyhow!("{host} refused transcript stream for transcript/{agent}: {msg}")
                }
                StreamErrorCode::NotFound => {
                    anyhow::anyhow!("agent {agent:?} was not found on {host}: {msg}")
                }
                StreamErrorCode::TooMany => {
                    anyhow::anyhow!("{host} has too many open bus streams: {msg}")
                }
                StreamErrorCode::BusDown => anyhow::anyhow!(
                    "this host's bus is not connected ({msg}); check agent bus status"
                ),
                StreamErrorCode::Timeout => anyhow::anyhow!(
                    "timed out opening transcript stream to {host} (transcript/{agent}): {msg}"
                ),
                StreamErrorCode::Local | StreamErrorCode::BadRequest => anyhow::anyhow!(
                    "stream dial to {host} (transcript/{agent}) failed ({}): {msg}",
                    e.code
                ),
            }
        }
    }
}

enum FollowReadOutcome {
    Done,
    BareEof { made_progress: bool },
}

/// Persistent resume cursor and last-emitted session frame tracked across
/// `stream.sock` reconnects in [`run_remote_transcript_follow_on_sock`].
struct RemoteFollowCursor {
    last_at: i64,
    last_seq: i64,
    session_token: String,
    last_session: Option<TranscriptStreamSession>,
}

impl RemoteFollowCursor {
    fn new(from: i64) -> Self {
        Self {
            last_at: from,
            last_seq: TRANSCRIPT_OFFSET_NONE,
            session_token: String::new(),
            last_session: None,
        }
    }

    fn encode_start(&self, opts: &StreamOptions) -> anyhow::Result<Vec<u8>> {
        encode_transcript_stream_start(self.last_at, self.last_seq, &self.session_token, opts)
    }

    fn apply_session(
        &mut self,
        s: TranscriptStreamSession,
        out: &mut dyn Write,
        made_progress: &mut bool,
    ) -> anyhow::Result<()> {
        if !s.session_token.is_empty() && s.session_token != self.session_token {
            self.session_token = s.session_token.clone();
            *made_progress = true;
        }
        if self.last_session.as_ref() != Some(&s) {
            let line = typed_json_line("session", &s)?;
            out.write_all(line.as_bytes())?;
            out.flush()?;
            self.last_session = Some(s);
        }
        Ok(())
    }

    fn apply_event(
        &mut self,
        mut map: serde_json::Map<String, serde_json::Value>,
        out: &mut dyn Write,
        made_progress: &mut bool,
    ) -> anyhow::Result<()> {
        let is_provisional = map
            .get("say")
            .and_then(|s| s.get("provisional"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
            || map
                .get("provisional")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
        if !is_provisional && let Some(at) = map.get("at").and_then(|v| v.as_i64()) {
            let seq = map
                .get("seq")
                .and_then(|v| v.as_i64())
                .unwrap_or(TRANSCRIPT_OFFSET_NONE);
            if at > self.last_at {
                self.last_at = at;
                self.last_seq = seq;
                *made_progress = true;
            } else if at == self.last_at && seq > self.last_seq {
                self.last_seq = seq;
                *made_progress = true;
            }
        }
        map.remove("type");
        let line = typed_json_line("event", &map)?;
        out.write_all(line.as_bytes())?;
        out.flush()?;
        Ok(())
    }
}

struct RemoteStreamSink<'a> {
    out: &'a mut dyn Write,
    out_pipe_fd: Option<RawFd>,
    reader_gone: Option<&'a ReaderGone>,
    stop_rd: RawFd,
    stop_flag: &'a AtomicBool,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_remote_transcript_follow_on_sock(
    ctx: &Ctx,
    bctx: &Context,
    r: &AgentRef,
    opts: &StreamOptions,
    bus_dir: &Path,
    sock_path: &Path,
    out: &mut dyn Write,
    out_pipe_fd: Option<RawFd>,
) -> anyhow::Result<()> {
    use super::super::attach_stream::{
        DialFailure, LinkWaitOutcome, MAX_IMMEDIATE_REDIALS, WatchLinksClient,
        dial_stream_sock_with_pipeline, is_link_wait_code,
    };

    let (stop_rd, stop_wr) = super::super::signals::nonblocking_pipe()?;
    let stop_flag = Arc::new(AtomicBool::new(bctx.is_done()));
    let stop_wr_fd = Arc::new(stop_wr);
    let flag_cl = Arc::clone(&stop_flag);
    let wr_cl = Arc::clone(&stop_wr_fd);
    let _on_cancel = bctx.on_done(move || {
        flag_cl.store(true, Ordering::SeqCst);
        super::super::bus_sock::wake_fd(wr_cl.as_raw_fd());
    });
    if bctx.is_done() {
        stop_flag.store(true, Ordering::SeqCst);
        super::super::bus_sock::wake_fd(stop_wr_fd.as_raw_fd());
        return Ok(());
    }

    let wake_fd = Some(stop_rd.as_raw_fd());
    let service = format!("transcript/{}", r.name);
    let mut cursor = RemoteFollowCursor::new(opts.from);

    // Open persistent watch_links BEFORE the initial dial so every subsequent
    // link transition is strictly ordered against `LinkTracker`'s mutex.
    let mut watcher =
        match WatchLinksClient::connect_with_stop(sock_path, &r.host, wake_fd, &stop_flag) {
            Ok(w) => w,
            Err(DialFailure::Interrupted) => return Ok(()),
            Err(e) => return Err(format_transcript_dial_error(e, &r.host, &r.name, sock_path)),
        };

    let start_line = cursor.encode_start(opts)?;
    let mut sock = match dial_stream_sock_with_pipeline(
        sock_path,
        &r.host,
        &service,
        &start_line,
        false,
        wake_fd,
        &stop_flag,
    ) {
        Ok(s) => s,
        Err(DialFailure::Interrupted) => return Ok(()),
        Err(e) => return Err(format_transcript_dial_error(e, &r.host, &r.name, sock_path)),
    };

    watcher.drain_nonblocking();
    ctx.notice(format!("Following {r} (bounded, scrubbed). Ctrl-C stops."));

    let mut immediate_redials: u32 = 0;
    let mut last_transition_seq = watcher.transition_seq();

    loop {
        watcher.note_attached();
        let outcome = read_remote_stream_until_eof(
            r,
            &sock,
            &mut watcher,
            &mut RemoteStreamSink {
                out,
                out_pipe_fd,
                reader_gone: opts.reader_gone.as_ref(),
                stop_rd: stop_rd.as_raw_fd(),
                stop_flag: &stop_flag,
            },
            &mut cursor,
        )?;
        drop(sock);

        let made_progress = match outcome {
            FollowReadOutcome::Done => return Ok(()),
            FollowReadOutcome::BareEof { made_progress } => made_progress,
        };

        if stop_flag.load(Ordering::SeqCst) || opts.reader_gone.as_ref().is_some_and(|g| g()) {
            return Ok(());
        }

        watcher.drain_nonblocking();
        if made_progress || watcher.transition_seq() != last_transition_seq {
            immediate_redials = 0;
            last_transition_seq = watcher.transition_seq();
        }

        let start_line = cursor.encode_start(opts)?;
        if watcher.can_immediate_redial() {
            if !made_progress {
                if immediate_redials >= MAX_IMMEDIATE_REDIALS {
                    anyhow::bail!(
                        "reached the immediate reconnect limit ({MAX_IMMEDIATE_REDIALS} reconnects to {} without progress or a link transition); run agent transcript {r} --follow again",
                        r.host
                    );
                }
                immediate_redials += 1;
            }
            match dial_stream_sock_with_pipeline(
                sock_path,
                &r.host,
                &service,
                &start_line,
                true,
                wake_fd,
                &stop_flag,
            ) {
                Ok(new_sock) => {
                    ctx.notice(format!("[{r}: stream interrupted; reconnected]"));
                    sock = new_sock;
                    continue;
                }
                Err(DialFailure::Interrupted) => return Ok(()),
                Err(DialFailure::Rejected(e)) if is_link_wait_code(e.code) => {
                    watcher.mark_link_down_from_dial(e.code.as_str());
                }
                Err(DialFailure::LocalSocketUnavailable(_)) => {
                    watcher.mark_bus_down_from_dial();
                }
                Err(other) => {
                    return Err(format_transcript_dial_error(
                        other, &r.host, &r.name, sock_path,
                    ));
                }
            }
        }

        // Link (or local bus) is down: wait purely event-driven on watch_links
        // (reconnecting via BusDirWatcher on local bus restart). Zero timers.
        ctx.notice(format!(
            "[{r}: connection lost ({}); waiting for {} link up — Ctrl-C to stop]",
            watcher.down_reason(),
            r.host
        ));

        loop {
            match watcher.wait_for_link_up_with_stop(
                bus_dir,
                sock_path,
                stop_rd.as_raw_fd(),
                &stop_flag,
            ) {
                LinkWaitOutcome::Interrupted(_) => return Ok(()),
                LinkWaitOutcome::Up => {
                    if opts.reader_gone.as_ref().is_some_and(|g| g()) {
                        return Ok(());
                    }
                    immediate_redials = 0;
                    last_transition_seq = watcher.transition_seq();
                    let start_line = cursor.encode_start(opts)?;
                    match dial_stream_sock_with_pipeline(
                        sock_path,
                        &r.host,
                        &service,
                        &start_line,
                        true,
                        wake_fd,
                        &stop_flag,
                    ) {
                        Ok(new_sock) => {
                            sock = new_sock;
                            break;
                        }
                        Err(DialFailure::Interrupted) => return Ok(()),
                        Err(DialFailure::Rejected(e)) if is_link_wait_code(e.code) => {
                            watcher.mark_link_down_from_dial(e.code.as_str());
                        }
                        Err(DialFailure::LocalSocketUnavailable(_)) => {
                            watcher.mark_bus_down_from_dial();
                        }
                        Err(other) => {
                            return Err(format_transcript_dial_error(
                                other, &r.host, &r.name, sock_path,
                            ));
                        }
                    }
                }
            }
        }
    }
}

fn read_remote_stream_until_eof(
    r: &AgentRef,
    sock: &std::os::unix::net::UnixStream,
    watcher: &mut super::super::attach_stream::WatchLinksClient,
    sink: &mut RemoteStreamSink<'_>,
    cursor: &mut RemoteFollowCursor,
) -> anyhow::Result<FollowReadOutcome> {
    sock.set_nonblocking(true)?;
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut tmp = [0u8; 8192];
    let mut made_progress = false;

    loop {
        if sink.stop_flag.load(Ordering::SeqCst) || sink.reader_gone.is_some_and(|g| g()) {
            return Ok(FollowReadOutcome::Done);
        }

        // Drain all currently buffered bytes from the stream before polling so
        // an `end` / `session_changed` / `error` frame already in the kernel
        // buffer is always decoded before observing POLLHUP / EOF.
        let mut eof = false;
        loop {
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
                        if buf.last() == Some(&b'\r') {
                            buf.pop();
                        }
                        if !buf.is_empty() {
                            let mut frame: TranscriptStreamFrame = serde_json::from_slice(&buf)
                                .map_err(|e| {
                                    anyhow::anyhow!(
                                        "invalid transcript stream frame from {r}: {e}"
                                    )
                                })?;
                            buf.clear();
                            clean_transcript_stream_frame(&mut frame);
                            match frame {
                                TranscriptStreamFrame::Session(s) => {
                                    cursor.apply_session(s, sink.out, &mut made_progress)?;
                                }
                                TranscriptStreamFrame::Event(map) => {
                                    cursor.apply_event(map, sink.out, &mut made_progress)?;
                                }
                                TranscriptStreamFrame::End(_) => {
                                    return Ok(FollowReadOutcome::Done);
                                }
                                TranscriptStreamFrame::SessionChanged(_) => {
                                    anyhow::bail!(
                                        "remote transcript for {r} switched or was rewritten; run agent transcript {r} --follow again"
                                    );
                                }
                                TranscriptStreamFrame::Error(e) => {
                                    anyhow::bail!(
                                        "remote transcript stream error ({}): {}",
                                        e.code,
                                        e.message
                                    );
                                }
                            }
                        }
                    } else if buf.len() < MAX_REMOTE_STREAM_FRAME_BYTES {
                        buf.push(b);
                    } else {
                        anyhow::bail!(
                            "remote transcript stream frame from {r} exceeded {MAX_REMOTE_STREAM_FRAME_BYTES} bytes"
                        );
                    }
                }
                continue;
            }
            if n == 0 {
                eof = true;
                break;
            }
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                if sink.stop_flag.load(Ordering::SeqCst) {
                    return Ok(FollowReadOutcome::Done);
                }
                continue;
            }
            if err.kind() == std::io::ErrorKind::WouldBlock {
                break;
            }
            eof = true;
            break;
        }

        if eof {
            return Ok(FollowReadOutcome::BareEof { made_progress });
        }

        watcher.drain_nonblocking();

        let watch_fd = watcher.sock_fd();
        let mut fds = [
            libc::pollfd {
                fd: sock.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: sink.stop_rd,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: watch_fd,
                events: if watch_fd >= 0 { libc::POLLIN } else { 0 },
                revents: 0,
            },
            libc::pollfd {
                fd: sink.out_pipe_fd.unwrap_or(-1),
                events: 0,
                revents: 0,
            },
        ];
        // SAFETY: valid 4-element pollfd array on owned/valid fds (negative fds ignored by poll).
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Ok(FollowReadOutcome::BareEof { made_progress });
        }
        if fds[1].revents != 0 || sink.stop_flag.load(Ordering::SeqCst) {
            return Ok(FollowReadOutcome::Done);
        }
        if sink.out_pipe_fd.is_some() && (fds[3].revents & (libc::POLLERR | libc::POLLHUP)) != 0 {
            return Ok(FollowReadOutcome::Done);
        }
        if fds[2].revents != 0 {
            watcher.drain_nonblocking();
        }
    }
}
