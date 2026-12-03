//! `agent screen`: an agent's live screen, served on a Unix socket that speaks
//! enough of g3d-termd's protocol for a terminal view (the phone's TermdView)
//! to subscribe to it as it would to termd itself.
//!
//! The frames are termd's own, from the agent's host: there, the bus's
//! `screen` op relays one termd subscription per viewer (`watch`, `raw`,
//! `lossy`; agent_termd::screen), read only while a `next` pull waits. Here,
//! one thread per viewer pulls and writes what comes to the viewer's socket,
//! so a viewer that stops reading stops the pulls, and termd's own lag and
//! repaint catch it up. For an agent on this host the same relay runs in this
//! process. Nothing here interprets the VT: it only goes to the viewer's
//! emulator.

use std::io::{self, Read, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_bus::{AgentRef, Context, RpcClient, ScreenFrames, ScreenOpened};
use agent_service::AgentService;
use agent_termd::screen::Relay;
use g3d_wire::frame::{self, FrameDecoder, ty};
use serde_json::{Value, json};

use super::command::{ArgRule, Def, Doc};
use super::remote::{call_remote, parse_target};
use super::root::{BusConnector, Ctx};
use super::watch::Interrupts;

pub const DOC: Doc = Doc {
    use_line: "screen <name>[@host] --socket <path>",
    short: "Serve an agent's live screen on a socket, for a terminal view",
    long: r#"Screen serves an agent's terminal, live and read-only, on a Unix socket
that speaks g3d-termd's protocol: a terminal view (an emulator, such as
the phone's TermdView) connects to --socket as it would to termd, says
HELLO, and subscribes as a watcher. It then gets what termd sends: a
repaint, then the program's output as it comes, and the terminal's
events (its size, title, exit, closed), as termd's own frames.

An agent on another host is addressed as name@host (needs a running bus,
and that host's bus serving its "screen" op). There, the bus subscribes to
the agent's terminal for each viewer and reads it only while this side
pulls, so a viewer that falls behind is caught up by termd itself: it drops
what the viewer missed and sends a fresh repaint. An agent on this host is
relayed the same way, in this process.

It is read-only: the view's keys and typed text are refused or dropped. It
never writes the agent's screen to this terminal: to watch an agent here,
use "agent capture" (a snapshot) or "agent attach" (its terminal).

The socket's directory must be yours and closed to group and others (mode
0700), and only your own processes may connect. The socket is removed when
the command ends (Ctrl-C, or SIGTERM). If the bus or the other host's relay
fails mid-stream, the view is told to reconnect (termd's "restart" error),
and it subscribes again for a fresh repaint."#,
    example: r#"  agent screen builder --socket ~/.local/run/screens/builder.sock
  agent screen builder@hub --socket ~/.local/run/screens/hub-builder.sock"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent screen`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "socket",
        value_name = "string",
        default_value = "",
        help = "The Unix socket to serve the screen on (its directory must be mode 0700)"
    )]
    pub socket: String,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.socket.is_empty() {
        anyhow::bail!("agent screen needs --socket <path>: the socket to serve the screen on");
    }
    let (r, remote) = parse_target(ctx, &args.args[0])?;
    let source: Arc<dyn Source> = if remote {
        // Fail now, not when a view first connects: the agent is there, and
        // its host's bus serves screen (closing no stream is no error).
        call_remote(ctx, &r.host, |c| {
            c.status(&Context::background(), &r)?;
            c.screen_close(&Context::background(), &r.host, "probe")
        })?;
        Arc::new(RemoteSource {
            agent: r.clone(),
            connect: ctx.bus_connector(),
        })
    } else {
        let svc = Arc::clone(ctx.service()?);
        svc.screen_target(&r.name)?;
        Arc::new(LocalSource {
            svc,
            name: r.name.clone(),
            relay: Relay::new(agent_service::screen_limits()),
        })
    };

    let path = PathBuf::from(&args.socket);
    let listener = bind_socket(&path)?;
    let _socket = SocketFile(path.clone());
    let interrupts = Interrupts::new();
    ctx.notice(format!(
        "Serving {}'s screen on {} (Ctrl-C stops)",
        r,
        path.display()
    ));
    serve(listener, source, &|| interrupts.fired())
}

/// Where a view's frames come from: the agent's host over the bus, or this
/// process's relay.
pub(crate) trait Source: Send + Sync {
    /// Starts a stream, its first repaint with up to `history_rows` rows of
    /// scrollback.
    fn open(&self, history_rows: u32) -> anyhow::Result<Box<dyn Stream>>;
    /// Whether `err` (from open) means the bus didn't answer, rather than a
    /// refusal: the view should try again later.
    fn unanswered(&self, err: &anyhow::Error) -> bool;
}

/// One open stream.
pub(crate) trait Stream: Send {
    fn opened(&self) -> &ScreenOpened;
    /// The next frames; returns early (with none) once `cancel` was called.
    fn next(&mut self) -> anyhow::Result<ScreenFrames>;
    /// Makes a waiting `next` return, and closes the stream.
    fn canceller(&self) -> Box<dyn Fn() + Send + Sync>;
}

struct RemoteSource {
    agent: AgentRef,
    connect: BusConnector,
}

impl Source for RemoteSource {
    fn open(&self, history_rows: u32) -> anyhow::Result<Box<dyn Stream>> {
        let nc = (self.connect)()?;
        let client = RpcClient::new(nc.clone(), Duration::ZERO);
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let opened = match client.screen_open(&ctx, &self.agent, history_rows) {
            Ok(o) => o,
            Err(e) => {
                nc.close();
                return Err(e);
            }
        };
        Ok(Box::new(RemoteStream {
            host: self.agent.host.clone(),
            client,
            nc,
            ctx,
            cancel: Arc::new(cancel),
            opened,
        }))
    }

    fn unanswered(&self, err: &anyhow::Error) -> bool {
        agent_bus::is_unanswered(err) || agent_bus::is_no_bus(err)
    }
}

struct RemoteStream {
    host: String,
    client: RpcClient,
    nc: agent_bus::Conn,
    ctx: Context,
    cancel: Arc<agent_bus::CancelFn>,
    opened: ScreenOpened,
}

impl Stream for RemoteStream {
    fn opened(&self) -> &ScreenOpened {
        &self.opened
    }

    fn next(&mut self) -> anyhow::Result<ScreenFrames> {
        if self.ctx.is_done() {
            return Ok(ScreenFrames::default());
        }
        match self
            .client
            .screen_next(&self.ctx, &self.host, &self.opened.stream, 0)
        {
            Err(_) if self.ctx.is_done() => Ok(ScreenFrames::default()),
            r => r,
        }
    }

    fn canceller(&self) -> Box<dyn Fn() + Send + Sync> {
        let cancel = Arc::clone(&self.cancel);
        Box::new(move || cancel.cancel())
    }
}

impl Drop for RemoteStream {
    fn drop(&mut self) {
        let _ = self
            .client
            .screen_close(&Context::background(), &self.host, &self.opened.stream);
        self.nc.close();
    }
}

struct LocalSource {
    svc: Arc<AgentService>,
    name: String,
    relay: Relay,
}

impl Source for LocalSource {
    fn open(&self, history_rows: u32) -> anyhow::Result<Box<dyn Stream>> {
        let (ns, id) = self.svc.screen_target(&self.name)?;
        let o = self.relay.open(&ns, &id, history_rows)?;
        Ok(Box::new(LocalStream {
            relay: self.relay.clone(),
            stop: Arc::new(AtomicBool::new(false)),
            opened: ScreenOpened {
                stream: o.stream,
                handle: o.handle,
                cols: o.cols,
                rows: o.rows,
                seq: o.seq,
            },
        }))
    }

    fn unanswered(&self, _err: &anyhow::Error) -> bool {
        false
    }
}

struct LocalStream {
    relay: Relay,
    stop: Arc<AtomicBool>,
    opened: ScreenOpened,
}

impl Stream for LocalStream {
    fn opened(&self) -> &ScreenOpened {
        &self.opened
    }

    fn next(&mut self) -> anyhow::Result<ScreenFrames> {
        let stop = Arc::clone(&self.stop);
        let p = self
            .relay
            .next(&self.opened.stream, 0, &move || stop.load(Ordering::SeqCst))?;
        Ok(ScreenFrames {
            frames: p.frames,
            seq: p.seq,
            lagged: p.lagged,
            closed: p.closed,
        })
    }

    fn canceller(&self) -> Box<dyn Fn() + Send + Sync> {
        let stop = Arc::clone(&self.stop);
        let relay = self.relay.clone();
        let stream = self.opened.stream.clone();
        Box::new(move || {
            stop.store(true, Ordering::SeqCst);
            relay.close(&stream);
        })
    }
}

impl Drop for LocalStream {
    fn drop(&mut self) {
        self.relay.close(&self.opened.stream);
    }
}

/// Removes the socket file when dropped.
struct SocketFile(PathBuf);

impl Drop for SocketFile {
    fn drop(&mut self) {
        if std::fs::symlink_metadata(&self.0).is_ok_and(|m| m.file_type().is_socket()) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}

/// Binds `path` for serving: in a directory of ours that group and others
/// can't reach, in place of a stale socket nothing listens on, mode 0600.
pub(crate) fn bind_socket(path: &Path) -> anyhow::Result<UnixListener> {
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d.to_path_buf(),
        _ => PathBuf::from("."),
    };
    agent_termd::check_socket_dir(&dir).map_err(|e| {
        anyhow::anyhow!(
            "refusing to serve the screen in {}: {e:#} (make it a directory of yours with mode 0700)",
            dir.display()
        )
    })?;
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_socket() => {
            if UnixStream::connect(path).is_ok() {
                anyhow::bail!("something already serves on {}", path.display());
            }
            std::fs::remove_file(path)
                .map_err(|e| anyhow::anyhow!("removing stale socket {}: {e}", path.display()))?;
        }
        Ok(_) => anyhow::bail!("{} exists and isn't a socket", path.display()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => anyhow::bail!("{}: {e}", path.display()),
    }
    let listener = UnixListener::bind(path)
        .map_err(|e| anyhow::anyhow!("listening on {}: {e}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    Ok(listener)
}

/// Accepts views until `stop`, each on a thread of its own.
pub(crate) fn serve(
    listener: UnixListener,
    source: Arc<dyn Source>,
    stop: &dyn Fn() -> bool,
) -> anyhow::Result<()> {
    listener.set_nonblocking(true)?;
    loop {
        if stop() {
            return Ok(());
        }
        match listener.accept() {
            Ok((sock, _)) => {
                let source = Arc::clone(&source);
                let _ = std::thread::Builder::new()
                    .name("screen-view".into())
                    .spawn(move || serve_view(sock, source));
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(anyhow::anyhow!("accepting a view: {e}")),
        }
    }
}

/// The largest frame a view may send: it sends only a handshake, requests
/// and keys.
const MAX_VIEW_FRAME: usize = 1 << 20;

/// How long a view may take to say HELLO and subscribe.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a write to a view may block before the view is dropped.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long to wait before telling a view the bus didn't answer, so a view
/// that reconnects at once doesn't spin.
const UNANSWERED_PAUSE: Duration = Duration::from_secs(1);

/// The socket a view is written to, by its reader and its forwarder.
type Writer = Arc<Mutex<UnixStream>>;

fn write_frame(w: &Writer, bytes: &[u8]) -> io::Result<()> {
    w.lock().unwrap().write_all(bytes)
}

fn write_json(w: &Writer, ty: u8, v: &Value) -> io::Result<()> {
    write_frame(w, &frame::encode_json(ty, 0, v))
}

/// Ends a view with termd's ERROR frame, `code` and `message`.
fn write_error(w: &Writer, code: &str, message: &str) {
    let _ = write_json(w, ty::ERROR, &json!({"code": code, "message": message}));
    let _ = w.lock().unwrap().shutdown(std::net::Shutdown::Both);
}

fn reply_err(w: &Writer, req: u64, code: &str, message: &str) -> io::Result<()> {
    write_json(
        w,
        ty::REPLY,
        &json!({"req": req, "ok": false, "error": {"code": code, "message": message}}),
    )
}

/// Reads frames off a view's socket.
struct ViewReader {
    sock: UnixStream,
    dec: FrameDecoder,
}

impl ViewReader {
    fn next(&mut self) -> io::Result<Option<frame::Frame>> {
        let mut buf = [0u8; 16 << 10];
        loop {
            match self.dec.next_frame() {
                Ok(Some(f)) => return Ok(Some(f)),
                Ok(None) => {}
                Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string())),
            }
            let n = match self.sock.read(&mut buf) {
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if n == 0 {
                return Ok(None);
            }
            self.dec.feed(&buf[..n]);
        }
    }
}

/// Serves one view: the handshake, its subscribe, then its stream's frames
/// until the view leaves or the stream ends. Its other requests are refused
/// and its input dropped.
fn serve_view(sock: UnixStream, source: Arc<dyn Source>) {
    if agent_termd::verify_peer_creds(&sock).is_err() {
        return;
    }
    let _ = sock.set_read_timeout(Some(HANDSHAKE_TIMEOUT));
    let _ = sock.set_write_timeout(Some(WRITE_TIMEOUT));
    let Ok(wsock) = sock.try_clone() else {
        return;
    };
    let w: Writer = Arc::new(Mutex::new(wsock));
    let mut r = ViewReader {
        sock,
        dec: FrameDecoder::new(MAX_VIEW_FRAME),
    };

    // HELLO, then WELCOME: a daemon with raw output and nothing else, so a
    // view sends no key requests.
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
    let welcome = g3d_wire::Welcome {
        proto: g3d_wire::PROTO,
        daemon: format!("rmuxai-screen/{}", env!("CARGO_PKG_VERSION")),
        engine: "relay".into(),
        ns: None,
        pid: Some(std::process::id()),
        features: vec!["raw".into()],
        max_frame: frame::DEFAULT_MAX_FRAME as u64,
        instance: None,
        generation: None,
        holder: None,
    };
    if write_frame(&w, &frame::encode_json(ty::WELCOME, 0, &welcome)).is_err() {
        return;
    }

    // Requests until a subscribe: then the stream's forwarder writes its
    // frames, and this thread goes on answering (refusing) the view.
    let mut cancel: Option<Box<dyn Fn() + Send + Sync>> = None;
    let mut forwarder: Option<std::thread::JoinHandle<()>> = None;
    let gone = Arc::new(AtomicBool::new(false));
    loop {
        let f = match r.next() {
            Ok(Some(f)) => f,
            Ok(None) => break,
            Err(e) if cancel.is_none() || e.kind() == io::ErrorKind::InvalidData => {
                if e.kind() == io::ErrorKind::InvalidData {
                    write_error(&w, "bad_frame", &e.to_string());
                }
                break;
            }
            // Subscribed: the view may go quiet for as long as it likes.
            Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {
                continue;
            }
            Err(_) => break,
        };
        match f.ty {
            ty::INPUT => {}
            ty::REQUEST => {
                let Ok(req) = serde_json::from_slice::<Value>(&f.payload) else {
                    write_error(&w, "bad_frame", "a REQUEST's payload must be one JSON object");
                    break;
                };
                let Some(id) = req.get("req").and_then(Value::as_u64) else {
                    write_error(&w, "bad_frame", "a REQUEST needs an integer req");
                    break;
                };
                let op = req.get("op").and_then(Value::as_str).unwrap_or_default();
                if op != "subscribe" {
                    let (code, msg) = refusal(op);
                    if reply_err(&w, id, code, &msg).is_err() {
                        break;
                    }
                    continue;
                }
                if cancel.is_some() {
                    let msg = "this connection already subscribes to the screen";
                    if reply_err(&w, id, "already_subscribed", msg).is_err() {
                        break;
                    }
                    continue;
                }
                if let Err(msg) = check_subscribe(&req) {
                    if reply_err(&w, id, "read_only", &msg).is_err() {
                        break;
                    }
                    continue;
                }
                let history = req
                    .get("history_rows")
                    .and_then(Value::as_u64)
                    .map_or(0, |n| u32::try_from(n).unwrap_or(u32::MAX));
                let stream = match source.open(history) {
                    Ok(s) => s,
                    Err(e) if source.unanswered(&e) => {
                        std::thread::sleep(UNANSWERED_PAUSE);
                        write_error(&w, "unavailable", &format!("{e:#}"));
                        break;
                    }
                    Err(e) => {
                        let _ = reply_err(&w, id, "no_terminal", &format!("{e:#}"));
                        continue;
                    }
                };
                let o = stream.opened();
                let ok = json!({"req": id, "ok": true, "handle": o.handle, "role": "watch",
                    "seq": o.seq, "cols": o.cols, "rows": o.rows});
                if write_json(&w, ty::REPLY, &ok).is_err() {
                    break;
                }
                cancel = Some(stream.canceller());
                let w = Arc::clone(&w);
                let gone = Arc::clone(&gone);
                forwarder = std::thread::Builder::new()
                    .name("screen-forward".into())
                    .spawn(move || forward(stream, &w, &gone))
                    .ok();
                let _ = r.sock.set_read_timeout(None);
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
    gone.store(true, Ordering::SeqCst);
    if let Some(cancel) = cancel {
        cancel();
    }
    let _ = w.lock().unwrap().shutdown(std::net::Shutdown::Both);
    if let Some(f) = forwarder {
        let _ = f.join();
    }
}

/// What a request other than subscribe gets: read-only refusals for what
/// would write, and unsupported for the rest.
fn refusal(op: &str) -> (&'static str, String) {
    match op {
        "key" | "paste" | "mouse" | "resize" | "take" => (
            "read_only",
            format!("{op}: this is a read-only view of an agent's screen (agent screen)"),
        ),
        _ => (
            "unsupported",
            format!(
                "{}: agent screen serves only subscribe",
                if op.is_empty() { "a request" } else { op }
            ),
        ),
    }
}

/// A subscribe this serves: raw output, as a watcher.
fn check_subscribe(req: &Value) -> Result<(), String> {
    let field = |k: &str| req.get(k).and_then(Value::as_str).unwrap_or_default();
    if field("mode") != "raw" {
        return Err("agent screen serves mode \"raw\" only".into());
    }
    if field("role") != "watch" {
        return Err(
            "this is a read-only view of an agent's screen: subscribe with role \"watch\"".into(),
        );
    }
    Ok(())
}

/// Writes a stream's frames to the view until the stream ends, fails, or
/// the view goes; then closes the view's connection.
fn forward(stream: Box<dyn Stream>, w: &Writer, gone: &AtomicBool) {
    forward_frames(stream, w, gone);
    let _ = w.lock().unwrap().shutdown(std::net::Shutdown::Both);
}

fn forward_frames(mut stream: Box<dyn Stream>, w: &Writer, gone: &AtomicBool) {
    let handle = stream.opened().handle;
    loop {
        let got = stream.next();
        if gone.load(Ordering::SeqCst) {
            return;
        }
        let got = match got {
            Ok(g) => g,
            Err(e) => {
                // The bus, or the relay on the agent's host, lost the stream:
                // the view subscribes again for a fresh repaint.
                return write_error(w, "restart", &format!("{e:#}"));
            }
        };
        if let Err(e) = check_frames(&got.frames, handle) {
            return write_error(w, "bad_frame", &format!("the screen's frames: {e}"));
        }
        if !got.frames.is_empty() && write_frame(w, &got.frames).is_err() {
            return;
        }
        if got.closed {
            return;
        }
    }
}

/// Checks `frames` is whole termd frames a view may get from a watcher's
/// subscription: output, repaints and events (each a JSON object), all for
/// `handle`. Another host sent them, so nothing else goes to the view.
pub(crate) fn check_frames(frames: &[u8], handle: u32) -> anyhow::Result<()> {
    let mut dec = FrameDecoder::new(frame::DEFAULT_MAX_FRAME);
    dec.feed(frames);
    while let Some(f) = dec.next_frame().map_err(|e| anyhow::anyhow!("{e}"))? {
        match f.ty {
            ty::OUTPUT if f.payload.len() >= frame::OUTPUT_PREFIX => {}
            ty::REPAINT if f.payload.len() >= frame::REPAINT_PREFIX => {}
            ty::EVENT if serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| v.is_object()) => {}
            t => anyhow::bail!("a frame of type {t:#04x} isn't output, a repaint or an event"),
        }
        if f.stream != handle {
            anyhow::bail!(
                "a frame for stream {}, not the terminal's {handle}",
                f.stream
            );
        }
    }
    if dec.pending() > 0 {
        anyhow::bail!("{} bytes after the last whole frame", dec.pending());
    }
    Ok(())
}

#[cfg(test)]
mod screen_test {
    use std::time::Instant;

    use super::*;
    use crate::cli::root::SharedBuf;
    use crate::cli::testenv::TestEnv;
    use crate::cli::watch::{INTERRUPT_TESTS, interrupt_until};

    /// A short 0700 directory for a socket, removed on drop.
    struct SockDir(PathBuf);

    impl SockDir {
        fn new() -> Self {
            Self(agent_termd::testing::create_socket_dir("scr-").expect("a socket dir"))
        }
        fn sock(&self) -> PathBuf {
            self.0.join("view.sock")
        }
    }

    impl Drop for SockDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A test view: speaks termd's protocol to agent screen's socket, as
    /// TermdView does.
    struct View {
        sock: UnixStream,
        dec: FrameDecoder,
    }

    impl View {
        fn connect(path: &Path) -> View {
            let sock = UnixStream::connect(path).expect("connecting to the screen socket");
            sock.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
            View {
                sock,
                dec: FrameDecoder::default(),
            }
        }

        fn send(&mut self, ty: u8, stream: u32, payload: &[u8]) {
            self.sock
                .write_all(&frame::encode(ty, stream, payload))
                .unwrap();
        }

        fn send_json(&mut self, ty: u8, v: Value) {
            self.send(ty, 0, v.to_string().as_bytes());
        }

        /// The next frame, or None at the end of the connection.
        fn read(&mut self) -> Option<frame::Frame> {
            let mut buf = [0u8; 64 << 10];
            loop {
                if let Some(f) = self.dec.next_frame().unwrap() {
                    return Some(f);
                }
                let n = self.sock.read(&mut buf).expect("reading the view's socket");
                if n == 0 {
                    return None;
                }
                self.dec.feed(&buf[..n]);
            }
        }

        fn read_json(&mut self, want: u8) -> Value {
            let f = self.read().expect("a frame");
            assert_eq!(f.ty, want, "{}", String::from_utf8_lossy(&f.payload));
            serde_json::from_slice(&f.payload).unwrap()
        }

        /// HELLO as TermdView says it; returns the WELCOME.
        fn hello(&mut self) -> Value {
            self.send_json(
                ty::HELLO,
                json!({"proto": [1, 5], "client": "tb-termd-view/0.1"}),
            );
            self.read_json(ty::WELCOME)
        }

        fn subscribe(&mut self, req: u64, role: &str) -> Value {
            self.send_json(
                ty::REQUEST,
                json!({"req": req, "op": "subscribe", "id": "agent", "mode": "raw",
                    "role": role, "flow": "lossy", "history_rows": 800}),
            );
            self.read_json(ty::REPLY)
        }

        /// Reads frames until one satisfies `done`; returns them all.
        fn read_until(&mut self, done: impl Fn(&frame::Frame) -> bool) -> Vec<frame::Frame> {
            let mut got = Vec::new();
            loop {
                let f = self.read().expect("the view's connection ended");
                let stop = done(&f);
                got.push(f);
                if stop {
                    return got;
                }
            }
        }

        /// Reads frames until their output, taken together (a frame can end
        /// anywhere), shows `text`; returns them all.
        fn read_until_output(&mut self, text: &str) -> Vec<frame::Frame> {
            let mut got = Vec::new();
            let mut seen = Vec::new();
            while !String::from_utf8_lossy(&seen).contains(text) {
                let f = self.read().expect("the view's connection ended");
                if f.ty == ty::OUTPUT {
                    seen.extend_from_slice(&f.payload[frame::OUTPUT_PREFIX..]);
                }
                got.push(f);
            }
            got
        }
    }

    fn type_in(env: &TestEnv, text: &str) {
        let t = env.termd_ops();
        t.send_keys("rpc-cli-worker", text).unwrap();
        t.send_special_key("rpc-cli-worker", "Enter").unwrap();
    }

    /// Serves `source` on a socket in `dir` until the returned flag is set.
    fn serve_local(
        dir: &SockDir,
        source: Arc<dyn Source>,
    ) -> (Arc<AtomicBool>, std::thread::JoinHandle<anyhow::Result<()>>) {
        let listener = bind_socket(&dir.sock()).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s = Arc::clone(&stop);
        let h = std::thread::spawn(move || serve(listener, source, &|| s.load(Ordering::SeqCst)));
        (stop, h)
    }

    // A view subscribes as TermdView does and gets termd's repaint, then the
    // agent's output; it is told of no "key" feature, its key request is
    // refused, its INPUT goes nowhere, and a subscribe as anything but a
    // watcher is refused.
    #[test]
    fn a_view_watches_an_agent_here() {
        let env = TestEnv::setup_cli();
        let dir = SockDir::new();
        let source: Arc<dyn Source> = Arc::new(LocalSource {
            svc: Arc::clone(env.service()),
            name: "worker".into(),
            relay: Relay::new(agent_service::screen_limits()),
        });
        let (stop, h) = serve_local(&dir, source);

        let mut v = View::connect(&dir.sock());
        let welcome = v.hello();
        let features: Vec<&str> = welcome["features"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(features, ["raw"]);
        assert!(welcome["max_frame"].as_u64().unwrap() > 0);

        let refused = v.subscribe(1, "own");
        assert_eq!(refused["ok"], false, "{refused}");
        assert_eq!(refused["error"]["code"], "read_only");

        let reply = v.subscribe(2, "watch");
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["role"], "watch");
        let handle = reply["handle"].as_u64().unwrap() as u32;
        assert!(reply["cols"].as_u64().unwrap() > 0 && reply["rows"].as_u64().unwrap() > 0);
        let first = v.read().unwrap();
        assert_eq!(first.ty, ty::REPAINT);
        assert_eq!(first.stream, handle);

        // Read-only: a key request is refused, typed INPUT dropped.
        v.send_json(
            ty::REQUEST,
            json!({"req": 3, "op": "key", "handle": handle, "key": "Enter"}),
        );
        v.send(ty::INPUT, handle, b"echo input-leaked-$((1+1))\r");
        let got = v.read_until(|f| f.ty == ty::REPLY);
        let refusal: Value = serde_json::from_slice(&got.last().unwrap().payload).unwrap();
        assert_eq!(refusal["req"], 3);
        assert_eq!(refusal["ok"], false);
        assert_eq!(refusal["error"]["code"], "read_only");

        type_in(&env, "printf 'screen-%s\\n' watched");
        let got = v.read_until_output("screen-watched");
        assert!(got.iter().all(|f| f.stream == handle));
        assert!(
            !env.termd_ops()
                .capture("rpc-cli-worker", 50)
                .unwrap()
                .contains("input-leaked-2"),
            "the view's INPUT reached the terminal"
        );

        drop(v);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    // Through the bus, the way the phone watches another host's agent: agent
    // screen NAME@HOST serves the socket, the host's bus relays the agent's
    // terminal; the socket goes when the command ends. When the bus stops
    // answering mid-stream, the view is told to reconnect (restart).
    #[test]
    fn a_view_watches_another_hosts_agent_over_the_bus() {
        let _serial = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let mut env = TestEnv::setup_cli();
        crate::require_bus!(env.serve_as_h1());
        let dir = SockDir::new();
        let sock = dir.sock();

        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let share = env.ctx.share().unwrap();
        let (o, e) = (out.clone(), err.clone());
        let path = sock.to_string_lossy().into_owned();
        let h = std::thread::spawn(move || {
            let mut ctx = share.ctx(o.writer(), e.writer());
            crate::cli::root::run_words(&mut ctx, &["screen", "worker@h1", "--socket", &path])
        });
        let deadline = Instant::now() + Duration::from_secs(20);
        while !err.contents().contains("Ctrl-C stops") {
            assert!(!h.is_finished(), "screen returned early: {}", err.contents());
            assert!(Instant::now() < deadline, "no notice: {:?}", err.contents());
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            err.contents(),
            format!(
                "Serving worker@h1's screen on {} (Ctrl-C stops)\n",
                sock.display()
            )
        );
        let mode = std::fs::metadata(&sock).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);

        let mut v = View::connect(&sock);
        v.hello();
        let reply = v.subscribe(1, "watch");
        assert_eq!(reply["ok"], true, "{reply}");
        let handle = reply["handle"].as_u64().unwrap() as u32;
        assert_eq!(v.read().unwrap().ty, ty::REPAINT);
        type_in(&env, "printf 'over-the-%s\\n' bus");
        let got = v.read_until_output("over-the-bus");
        assert!(got.iter().all(|f| f.stream == handle));

        // The bus stops answering: the view hears restart, and the end.
        env.stop_serving();
        type_in(&env, "printf 'more-%s\\n' output");
        let got = v.read_until(|f| f.ty == ty::ERROR);
        let e: Value = serde_json::from_slice(&got.last().unwrap().payload).unwrap();
        assert_eq!(e["code"], "restart", "{e}");
        assert!(v.read().is_none(), "the connection stayed open");

        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("screen's result");
        assert!(!sock.exists(), "the socket outlived the command");
        assert_eq!(out.contents(), "");
    }

    // The socket's directory must be closed to group and others; something
    // already serving there is refused, a stale socket replaced.
    #[test]
    fn bind_refuses_an_open_directory_and_a_live_socket() {
        let dir = SockDir::new();
        std::fs::set_permissions(&dir.0, std::fs::Permissions::from_mode(0o755)).unwrap();
        let err = bind_socket(&dir.sock()).unwrap_err();
        assert!(
            format!("{err:#}").contains("refusing to serve the screen in"),
            "{err:#}"
        );
        std::fs::set_permissions(&dir.0, std::fs::Permissions::from_mode(0o700)).unwrap();

        let live = bind_socket(&dir.sock()).unwrap();
        let err = bind_socket(&dir.sock()).unwrap_err();
        assert!(format!("{err:#}").contains("already serves"), "{err:#}");
        drop(live);
        // Dropped without removing: a stale socket, which bind replaces.
        bind_socket(&dir.sock()).unwrap();

        let file = dir.0.join("file");
        std::fs::write(&file, "x").unwrap();
        let err = bind_socket(&file).unwrap_err();
        assert!(format!("{err:#}").contains("isn't a socket"), "{err:#}");
    }

    // A view that doesn't start with HELLO, or names no req, is ended with
    // termd's bad_frame; other requests get a refusal and the view goes on.
    #[test]
    fn a_view_that_breaks_the_protocol_is_ended() {
        let env = TestEnv::setup_cli();
        let dir = SockDir::new();
        let source: Arc<dyn Source> = Arc::new(LocalSource {
            svc: Arc::clone(env.service()),
            name: "worker".into(),
            relay: Relay::new(agent_service::screen_limits()),
        });
        let (stop, h) = serve_local(&dir, source);

        let mut v = View::connect(&dir.sock());
        v.send_json(ty::REQUEST, json!({"req": 1, "op": "list"}));
        assert_eq!(v.read_json(ty::ERROR)["code"], "bad_frame");
        assert!(v.read().is_none());

        let mut v = View::connect(&dir.sock());
        v.hello();
        v.send_json(ty::REQUEST, json!({"req": 1, "op": "list"}));
        let r = v.read_json(ty::REPLY);
        assert_eq!((r["ok"].as_bool(), r["error"]["code"].as_str()), (Some(false), Some("unsupported")));
        v.send_json(ty::REQUEST, json!({"op": "subscribe"}));
        assert_eq!(v.read_json(ty::ERROR)["code"], "bad_frame");

        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    // Only whole output, repaint and event frames for the terminal's handle
    // reach a view.
    #[test]
    fn check_frames_lets_only_a_watchers_frames_through() {
        let out = frame::encode_output(7, 10, b"hi\x1b[2J");
        let ev = frame::encode_json(ty::EVENT, 7, &json!({"ev": "closed"}));
        let mut ok = out.clone();
        ok.extend(&ev);
        check_frames(&ok, 7).unwrap();
        check_frames(&[], 7).unwrap();

        for (bad, why) in [
            (frame::encode_json(ty::WELCOME, 0, &json!({})), "type 0x81"),
            (frame::encode_json(ty::ERROR, 0, &json!({"code": "x"})), "type 0xff"),
            (frame::encode_json(ty::REPLY, 0, &json!({"req": 1})), "type 0x82"),
            (frame::encode(ty::EVENT, 7, b"not json"), "type 0x84"),
            (frame::encode(ty::OUTPUT, 7, b"short"), "type 0x83"),
            (frame::encode_output(8, 0, b"x"), "stream 8"),
            (out[..out.len() - 1].to_vec(), "after the last whole frame"),
        ] {
            let err = check_frames(&bad, 7).unwrap_err();
            assert!(err.to_string().contains(why), "{why}: {err}");
        }
    }
}
