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

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent_bus::{AgentRef, Context, RpcClient, ScreenFrames, ScreenOpened, ViewerToken, subject_alive};
use agent_service::AgentService;
use agent_termd::screen::Relay;
use g3d_wire::frame::{self, FrameDecoder, ty};
use serde_json::{Value, json};

use super::command::{ArgRule, Cmd, Def, Doc};
use super::remote::{call_remote, parse_target};
use super::root::{BusConnector, Ctx};
use super::screen_input::{
    Input, LocalInput, RemoteInput, ScreenOwnerObs, StartOwn, Typing, ViewInput, ViewRole,
    encode_role_event, owned_reply_json, parse_opt_dims_field, parse_take_args, splice_role_events,
};
use super::watch::Interrupts;

fn screen_args(_cmd: &Cmd, m: &clap::ArgMatches, args: &[String]) -> anyhow::Result<()> {
    let mux = m.get_one::<bool>("mux") == Some(&true);
    let n = args.len();
    if mux {
        if n != 0 {
            anyhow::bail!("accepts 0 arg(s) with --mux, received {n}");
        }
        return Ok(());
    }
    if n != 1 {
        anyhow::bail!("accepts 1 arg(s), received {n}");
    }
    Ok(())
}

pub const DOC: Doc = Doc {
    use_line: "screen [<name>[@host]] --socket <path>",
    short: "Serve live terminal screens on a socket, for a terminal view or wall",
    long: r#"Screen serves live terminal screens on a Unix socket speaking g3d-termd's
protocol: a terminal view (such as the phone's TermdView, or a multi-device
wall) connects to --socket as it would to termd, says HELLO, and subscribes.

Single-view mode ("agent screen <name>[@host] --socket <path>") serves one
agent's terminal. An agent on another host is addressed as name@host (needs a
running bus, and that host's bus serving its "screen" op). There, the bus
subscribes to the agent's terminal for each viewer and reads it only while this
side pulls, so a viewer that falls behind is caught up by termd itself: it
drops what the viewer missed and sends a fresh repaint. An agent on this host
is relayed the same way, in this process. It emits EVENT link on the handle
before REPAINT and across state changes.

Multiplexed wall bridge mode ("agent screen --mux --socket <path>") is a thin
development and testing entry point over the same mux server that "agent bus
run" serves at <data dir>/bus/mux.sock. It shares one bus connection across
many subscriptions on one socket (both agents and plain remote shells,
addressed as <host>/<ns>/<terminal> or <name>@<host>), with a viewer liveliness
token per client connection. It announces features "mux", "link_state",
"take_if_vacant", "release", "transient_take", "lease_recall", "viewport",
"owner_meta" and "writer_meta", assigns unique bridge handles rewritten into
frame headers, handles stream-0 "probe" and "list" plus per-handle INPUT, "key",
"paste", "mouse", "take", "release", "resize", "viewport", "view", "repaint" and
"unsubscribe", recalls transient leases across same-generation reconnects, and
connection state purely from bus Alive events and probes (emitting EVENT link
live/reconnecting/lost/ended with no timers or retry pauses). It exits cleanly
on SIGINT/SIGTERM/SIGHUP, removing its socket.

In single-view mode, a view that subscribes as "attach" types into the agent's
terminal: its typed bytes (INPUT), and its "key" and "paste" requests go there
in order through an input session of its own. A view's "take" (or subscribe as
"own") makes it the terminal's owner so its "resize" sets the size (refused
while someone else owns it unless --force-take or explicit if_vacant: false);
"release" lets go in place, and a transient lease restores the previous size
when the view releases or closes. Typing needs that host to serve "input" (its
--remote-ops); without it, or with --read-only, the view is read-only.
Permission prompts are answered with "agent approve" and "agent deny"; a
message goes with "agent send". It never writes the terminal to this stdout:
use "agent capture" or "agent attach" here.

The socket's directory must be yours and closed to group and others (mode
0700), and only your own processes may connect, at most 32 connections at once.
The socket is removed when the command ends, and all streams are closed."#,
    example: r#"  agent screen builder --socket ~/.local/run/screens/builder.sock
  agent screen builder@hub --socket ~/.local/run/screens/hub-builder.sock
  agent screen --mux --socket ~/.local/run/screens/remote.sock"#,
    args: ArgRule::Custom(screen_args),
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
    #[arg(
        long = "mux",
        help = "Multiplexed wall bridge mode: serve many <host>/<ns>/<terminal> subscriptions over --socket"
    )]
    pub mux: bool,
    #[arg(
        long = "read-only",
        help = "Serve the screen only: refuse the views' keys and drop their typed text"
    )]
    pub read_only: bool,
    #[arg(
        long = "force-take",
        help = "Let a view's take (or subscribe as own) take the terminal from another owner"
    )]
    pub force_take: bool,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.mux {
        return super::screen_mux::run_mux(ctx, args);
    }
    if args.socket.is_empty() {
        anyhow::bail!("agent screen needs --socket <path>: the socket to serve the screen on");
    }
    let (r, remote) = parse_target(ctx, &args.args[0])?;
    let me = ctx.caller_agent();
    let from = format!(
        "{}@{}",
        if me.is_empty() { "user" } else { &me },
        ctx.cfg().host
    );
    let (source, input): (Arc<dyn Source>, Option<Arc<dyn Input>>) = if remote {
        // Fail now, not when a view first connects: the agent is there, and
        // its host's bus serves screen (closing no stream is no error).
        call_remote(ctx, &r.host, |c| {
            c.status(&Context::background(), &r)?;
            c.screen_close(&Context::background(), &r.host, "probe")
        })?;
        // Whether it serves input too: closing no session is no error.
        let input: Option<Arc<dyn Input>> = if args.read_only {
            None
        } else {
            match call_remote(ctx, &r.host, |c| {
                c.input_close(&Context::background(), &r.host, "probe")
            }) {
                Ok(()) => Some(Arc::new(RemoteInput {
                    agent: r.clone(),
                    connect: ctx.bus_connector(),
                    from: from.clone(),
                })),
                Err(e) => {
                    ctx.notice(format!(
                        "{}'s bus doesn't serve \"input\" ({}): views are read-only",
                        r.host,
                        first_line(&format!("{e:#}"))
                    ));
                    None
                }
            }
        };
        let source: Arc<dyn Source> = Arc::new(RemoteSource {
            agent: r.clone(),
            connect: ctx.bus_connector(),
        });
        (source, input)
    } else {
        let svc = Arc::clone(ctx.service()?);
        let (ns, terminal) = svc.screen_target(&r.name)?;
        let input: Option<Arc<dyn Input>> = (!args.read_only).then(|| {
            Arc::new(LocalInput {
                svc: Arc::clone(&svc),
                name: r.name.clone(),
                from: from.clone(),
                relay: agent_service::input_relay(&svc),
            }) as Arc<dyn Input>
        });
        let source: Arc<dyn Source> = Arc::new(LocalSource {
            svc,
            host: ctx.cfg().host.clone(),
            ns,
            terminal,
            name: r.name.clone(),
            relay: Relay::new(agent_service::screen_limits()),
        });
        (source, input)
    };
    let typing = input.map(|input| {
        Arc::new(Typing {
            input,
            force_take: args.force_take,
        })
    });

    let path = PathBuf::from(&args.socket);
    let (listener, _socket) = bind_socket(&path)?;
    let interrupts = Interrupts::new();
    ctx.notice(format!(
        "Serving {}'s screen on {} ({}; Ctrl-C stops)",
        r,
        path.display(),
        if typing.is_some() {
            "views may type"
        } else {
            "read-only"
        }
    ));
    serve(listener, source, typing, &|| interrupts.fired(), &|m| {
        ctx.notice(m)
    })
}

/// The first line of `s`.
fn first_line(s: &str) -> &str {
    s.lines().next().unwrap_or_default()
}

/// Whether an `open` failure may pass if the view tries again: the bus
/// didn't answer, the host was busy, or it serves its most streams (one
/// nobody pulls closes within a minute). Anything else is a refusal.
fn may_pass(err: &anyhow::Error) -> bool {
    if agent_bus::is_unanswered(err) || agent_bus::is_no_bus(err) {
        return true;
    }
    let msg = format!("{err:#}");
    msg.starts_with("busy:") || msg.contains("screen streams, its most")
}

/// Target identity carried in every `EVENT link`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LinkTarget {
    pub host: String,
    pub ns: String,
    pub terminal: String,
}

/// Exit info carried optionally in `EVENT link { state: "ended" }`: either
/// `{code}` or `{signal}`, never both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LinkExit {
    Code(i32),
    Signal(String),
}

impl LinkExit {
    pub(crate) fn to_json(&self) -> Value {
        match self {
            LinkExit::Code(c) => json!({"code": c}),
            LinkExit::Signal(s) => json!({"signal": sanitize_one_line(s)}),
        }
    }
}

/// Parses a termd `EVENT exit` payload into a [`LinkExit`], ensuring at most
/// one of `code` or `signal` is kept.
pub(crate) fn parse_exit_event(payload: &[u8]) -> Option<LinkExit> {
    let Ok(g3d_wire::Event::Exit { code, signal, .. }) = serde_json::from_slice(payload) else {
        return None;
    };
    if let Some(c) = code {
        return Some(LinkExit::Code(c));
    }
    signal
        .as_deref()
        .map(sanitize_one_line)
        .filter(|s| !s.is_empty())
        .map(LinkExit::Signal)
}

/// Parses a validated `EVENT owner` payload into a [`super::screen_input::ScreenOwnerObs`]
/// when `owner_seq` is present (`> 0`). Returns `None` for other events or
/// `EVENT owner` frames lacking `owner_seq` (older daemons).
pub(crate) fn parse_owner_event(
    payload: &[u8],
    generation: u64,
) -> Option<super::screen_input::ScreenOwnerObs> {
    let v: Value = serde_json::from_slice(payload).ok()?;
    if v.get("ev").and_then(Value::as_str) != Some("owner") {
        return None;
    }
    let owner_seq = v.get("owner_seq").and_then(Value::as_u64).unwrap_or(0);
    if owner_seq == 0 {
        return None;
    }
    let (conn, transient) = match v.get("owner") {
        Some(Value::Object(o)) => (
            o.get("conn").and_then(Value::as_u64),
            o.get("transient").and_then(Value::as_bool).unwrap_or(false),
        ),
        _ => (None, false),
    };
    let reason = v
        .get("reason")
        .and_then(Value::as_str)
        .map(agent_termd::sanitize_client)
        .filter(|s| !s.is_empty());
    Some(super::screen_input::ScreenOwnerObs {
        generation,
        owner_seq,
        conn,
        transient,
        reason,
    })
}

/// Current wall-clock time as Unix epoch milliseconds.
pub(crate) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Strips control/bidi characters, flattens newlines/tabs into spaces, trims,
/// and clips to at most [`MAX_MESSAGE`] UTF-8 bytes on a character boundary.
pub(crate) fn sanitize_one_line(s: &str) -> String {
    let mut out = String::with_capacity(s.len().min(MAX_MESSAGE));
    let mut prev_space = false;
    for c in s.chars() {
        if matches!(c, '\r' | '\n' | '\t') {
            if !prev_space && !out.is_empty() {
                out.push(' ');
                prev_space = true;
            }
            continue;
        }
        if c.is_control()
            || matches!(
                c,
                '\u{200B}'..='\u{200F}'
                    | '\u{2028}'..='\u{202E}'
                    | '\u{2060}'
                    | '\u{2066}'..='\u{2069}'
                    | '\u{FEFF}'
            )
        {
            continue;
        }
        prev_space = c == ' ';
        out.push(c);
    }
    clip(out.trim()).to_string()
}

pub(crate) fn encode_link_live(
    handle: u32,
    target: &LinkTarget,
    instance: &str,
    generation: u64,
) -> Vec<u8> {
    let mut obj = serde_json::Map::new();
    obj.insert("ev".into(), json!("link"));
    obj.insert("state".into(), json!("live"));
    obj.insert("host".into(), json!(target.host));
    obj.insert("ns".into(), json!(target.ns));
    obj.insert("terminal".into(), json!(target.terminal));
    if !instance.is_empty() {
        obj.insert("instance".into(), json!(sanitize_one_line(instance)));
    }
    if generation > 0 {
        obj.insert("generation".into(), json!(generation));
    }
    frame::encode_json(ty::EVENT, handle, &Value::Object(obj))
}

/// The `EVENT link live` to send before a pull's frames when the host's relay
/// rode a termd engine restart in the same namespace instance: the pull
/// reports a different brain `generation` than the handle last announced
/// (`announced`, updated here), and its frames start with the new
/// subscription's repaint. None when nothing changed, or when either side
/// had no generation (an older host): then there is nothing to compare.
pub(crate) fn generation_changed(
    handle: u32,
    target: &LinkTarget,
    instance: &str,
    announced: &mut u64,
    got: u64,
) -> Option<Vec<u8>> {
    if got == 0 || got == *announced {
        return None;
    }
    let was = std::mem::replace(announced, got);
    (was != 0).then(|| encode_link_live(handle, target, instance, got))
}

pub(crate) fn encode_link_reconnecting(handle: u32, target: &LinkTarget, reason: &str) -> Vec<u8> {
    let ev = json!({
        "ev": "link",
        "state": "reconnecting",
        "host": target.host,
        "ns": target.ns,
        "terminal": target.terminal,
        "reason": reason,
    });
    frame::encode_json(ty::EVENT, handle, &ev)
}

pub(crate) fn encode_link_lost(
    handle: u32,
    target: &LinkTarget,
    reason: &str,
    message: Option<&str>,
) -> Vec<u8> {
    let mut obj = serde_json::Map::new();
    obj.insert("ev".into(), json!("link"));
    obj.insert("state".into(), json!("lost"));
    obj.insert("host".into(), json!(target.host));
    obj.insert("ns".into(), json!(target.ns));
    obj.insert("terminal".into(), json!(target.terminal));
    obj.insert("reason".into(), json!(reason));
    if let Some(m) = message {
        let clean = sanitize_one_line(m);
        if !clean.is_empty() {
            obj.insert("message".into(), json!(clean));
        }
    }
    frame::encode_json(ty::EVENT, handle, &Value::Object(obj))
}

pub(crate) fn encode_link_ended(
    handle: u32,
    target: &LinkTarget,
    ended_at_ms: u64,
    ended_at_approx: bool,
    exit: Option<&LinkExit>,
) -> Vec<u8> {
    let mut obj = serde_json::Map::new();
    obj.insert("ev".into(), json!("link"));
    obj.insert("state".into(), json!("ended"));
    obj.insert("host".into(), json!(target.host));
    obj.insert("ns".into(), json!(target.ns));
    obj.insert("terminal".into(), json!(target.terminal));
    obj.insert("ended_at_ms".into(), json!(ended_at_ms));
    obj.insert("ended_at_approx".into(), json!(ended_at_approx));
    if let Some(ex) = exit {
        obj.insert("exit".into(), ex.to_json());
    }
    frame::encode_json(ty::EVENT, handle, &Value::Object(obj))
}

/// Where a view's frames come from: the agent's host over the bus, or this
/// process's relay.
pub(crate) trait Source: Send + Sync {
    /// Target metadata reported in `EVENT link`.
    fn target(&self) -> LinkTarget;
    /// Starts a stream, its first repaint with up to `history_rows` rows of
    /// scrollback.
    fn open(&self, history_rows: u32) -> anyhow::Result<Box<dyn Stream>>;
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
    fn target(&self) -> LinkTarget {
        LinkTarget {
            host: self.agent.host.clone(),
            ns: "agents".into(),
            terminal: format!("agent-{}", self.agent.name),
        }
    }

    fn open(&self, history_rows: u32) -> anyhow::Result<Box<dyn Stream>> {
        let nc = (self.connect)()?;
        let client = RpcClient::new(nc.clone(), Duration::ZERO);
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let viewer = nc.declare_viewer().ok();
        let viewer_id = viewer.as_ref().map_or("", ViewerToken::id);
        let opened = match client.screen_open_agent(&ctx, &self.agent, history_rows, viewer_id) {
            Ok(o) => o,
            Err(e) => {
                drop(viewer);
                nc.close();
                return Err(e);
            }
        };
        let cancel = Arc::new(cancel);
        let host_offline = Arc::new(AtomicBool::new(false));
        let alive_thread = match nc.follow_alive(&subject_alive(&self.agent.host)) {
            Ok(mut sub) => {
                let watch_ctx = ctx.clone();
                let watch_cancel = Arc::clone(&cancel);
                let offline_flag = Arc::clone(&host_offline);
                std::thread::Builder::new()
                    .name("screen-alive".into())
                    .spawn(move || {
                        while let Ok(msg) = sub.next_msg_ctx(&watch_ctx) {
                            if msg.is_delete() {
                                offline_flag.store(true, Ordering::SeqCst);
                                watch_cancel.cancel();
                                break;
                            }
                        }
                        let _ = sub.unsubscribe();
                    })
                    .ok()
            }
            Err(_) => None,
        };
        Ok(Box::new(RemoteStream {
            host: self.agent.host.clone(),
            client,
            _viewer: viewer,
            nc,
            ctx,
            cancel,
            host_offline,
            alive_thread,
            opened,
        }))
    }
}

struct RemoteStream {
    host: String,
    client: RpcClient,
    _viewer: Option<ViewerToken>,
    nc: agent_bus::Conn,
    ctx: Context,
    cancel: Arc<agent_bus::CancelFn>,
    host_offline: Arc<AtomicBool>,
    alive_thread: Option<std::thread::JoinHandle<()>>,
    opened: ScreenOpened,
}

impl Stream for RemoteStream {
    fn opened(&self) -> &ScreenOpened {
        &self.opened
    }

    fn next(&mut self) -> anyhow::Result<ScreenFrames> {
        if self.host_offline.load(Ordering::SeqCst) {
            anyhow::bail!("host {} is offline", self.host);
        }
        if self.ctx.is_done() {
            return Ok(ScreenFrames::default());
        }
        match self
            .client
            .screen_next(&self.ctx, &self.host, &self.opened.stream, 0)
        {
            Err(_) if self.host_offline.load(Ordering::SeqCst) => {
                anyhow::bail!("host {} is offline", self.host);
            }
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
        self.cancel.cancel();
        if let Some(t) = self.alive_thread.take() {
            let _ = t.join();
        }
        if !self.host_offline.load(Ordering::SeqCst) {
            let (close_ctx, close_cancel) =
                Context::with_timeout(&Context::background(), Duration::from_secs(2));
            let _ = self
                .client
                .screen_close(&close_ctx, &self.host, &self.opened.stream);
            close_cancel.cancel();
        }
        self._viewer = None;
        self.nc.close();
    }
}

struct LocalSource {
    svc: Arc<AgentService>,
    host: String,
    ns: String,
    terminal: String,
    name: String,
    relay: Relay,
}

impl Source for LocalSource {
    fn target(&self) -> LinkTarget {
        LinkTarget {
            host: self.host.clone(),
            ns: self.ns.clone(),
            terminal: self.terminal.clone(),
        }
    }

    fn open(&self, history_rows: u32) -> anyhow::Result<Box<dyn Stream>> {
        let (ns, id) = self.svc.screen_target(&self.name)?;
        let o = self.relay.open_for(&ns, &id, history_rows, &self.host)?;
        Ok(Box::new(LocalStream {
            relay: self.relay.clone(),
            stop: Arc::new(AtomicBool::new(false)),
            opened: ScreenOpened {
                stream: o.stream,
                handle: o.handle,
                cols: o.cols,
                rows: o.rows,
                seq: o.seq,
                instance: o.instance,
                generation: o.generation,
                watched: false,
            },
        }))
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
            generation: p.generation,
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

/// The socket file this process bound, removed when dropped if it is still
/// that file (another `agent screen` may have replaced it since).
#[derive(Debug)]
pub(crate) struct SocketFile {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl SocketFile {
    fn ours(&self) -> bool {
        std::fs::symlink_metadata(&self.path).is_ok_and(|m| {
            m.file_type().is_socket() && m.dev() == self.dev && m.ino() == self.ino
        })
    }
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        if self.ours() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Binds `path` for serving: in a directory of ours that group and others
/// can't reach, in place of a stale socket nothing listens on, mode 0600.
/// The file goes when the returned [`SocketFile`] drops.
pub(crate) fn bind_socket(path: &Path) -> anyhow::Result<(UnixListener, SocketFile)> {
    super::screen_mux::check_socket_path_len(path)?;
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
        Ok(m) if m.file_type().is_socket() => match UnixStream::connect(path) {
            Ok(_) => anyhow::bail!("something already serves on {}", path.display()),
            // Nothing listens: a socket left behind.
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => {
                std::fs::remove_file(path).map_err(|e| {
                    anyhow::anyhow!("removing stale socket {}: {e}", path.display())
                })?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => anyhow::bail!(
                "{} is a socket that may be in use (connecting to it: {e}): remove it, or serve on another path",
                path.display()
            ),
        },
        Ok(_) => anyhow::bail!("{} exists and isn't a socket", path.display()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => anyhow::bail!("{}: {e}", path.display()),
    }
    let listener = UnixListener::bind(path)
        .map_err(|e| anyhow::anyhow!("listening on {}: {e}", path.display()))?;
    let m = std::fs::symlink_metadata(path)
        .map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    let file = SocketFile {
        path: path.to_path_buf(),
        dev: m.dev(),
        ino: m.ino(),
    };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))?;
    Ok((listener, file))
}

/// The most views served at once; one more is refused.
pub(crate) const MAX_VIEWS: usize = 32;

/// How long, at exit, the views get to close their streams (on another host,
/// a close request each), so that host doesn't hold them until they idle out.
const EXIT_GRACE: Duration = Duration::from_secs(1);

/// The views being served, by a number of their own: a handle on each one's
/// socket, which exit shuts down.
type Views = Arc<Mutex<HashMap<u64, UnixStream>>>;

/// Accepts views until `stop`, each on a thread of its own, at most
/// [`MAX_VIEWS`] at once. A failed accept (out of descriptors, an aborted
/// connection) is reported through `notice` and served on after a pause. At
/// `stop` it closes every view, and waits a moment for them to close their
/// streams.
pub(crate) fn serve(
    listener: UnixListener,
    source: Arc<dyn Source>,
    typing: Option<Arc<Typing>>,
    stop: &dyn Fn() -> bool,
    notice: &dyn Fn(String),
) -> anyhow::Result<()> {
    listener.set_nonblocking(true)?;
    let views: Views = Arc::default();
    let mut next_id = 0u64;
    let mut backoff = Duration::ZERO;
    while !stop() {
        let sock = match listener.accept() {
            Ok((sock, _)) => sock,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                backoff = (backoff * 2).clamp(Duration::from_millis(100), Duration::from_secs(1));
                notice(format!(
                    "agent screen: accepting a view: {e} (serving on, in {}ms)",
                    backoff.as_millis()
                ));
                std::thread::sleep(backoff);
                continue;
            }
        };
        backoff = Duration::ZERO;
        let _ = sock.set_nonblocking(false);
        if agent_termd::verify_peer_creds(&sock).is_err() {
            continue;
        }
        let (Ok(handle), Ok(wsock)) = (sock.try_clone(), sock.try_clone()) else {
            continue;
        };
        let _ = wsock.set_write_timeout(Some(WRITE_TIMEOUT));
        let w: Writer = Arc::new(Mutex::new(wsock));
        {
            let mut open = views.lock().unwrap();
            if open.len() >= MAX_VIEWS {
                drop(open);
                let _ = w.lock().unwrap().set_write_timeout(Some(Duration::from_secs(1)));
                write_error(
                    &w,
                    "unavailable",
                    &format!("agent screen serves at most {MAX_VIEWS} views at once"),
                );
                continue;
            }
            open.insert(next_id, handle);
        }
        let id = next_id;
        next_id += 1;
        let (source, views_cl, w_cl) = (Arc::clone(&source), Arc::clone(&views), Arc::clone(&w));
        let typing = typing.clone();
        let spawned = std::thread::Builder::new()
            .name("screen-view".into())
            .spawn(move || {
                serve_view(sock, w_cl, source, typing);
                views_cl.lock().unwrap().remove(&id);
            });
        if let Err(e) = spawned {
            views.lock().unwrap().remove(&id);
            write_error(&w, "unavailable", &format!("agent screen: no thread for the view: {e}"));
        }
    }
    for sock in views.lock().unwrap().values() {
        let _ = sock.shutdown(std::net::Shutdown::Both);
    }
    let deadline = std::time::Instant::now() + EXIT_GRACE;
    while !views.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

/// The largest frame a view may send: it sends only a handshake, requests
/// and keys.
pub(crate) const MAX_VIEW_FRAME: usize = 1 << 20;

/// How long a view may take to say HELLO and subscribe.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a write to a view may block before the view is dropped.
pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long to wait before telling a view the bus didn't answer, so a view
/// that reconnects at once doesn't spin.
const UNANSWERED_PAUSE: Duration = Duration::from_secs(1);

/// The socket a view is written to, by its reader, its forwarder and its
/// typing.
pub(crate) type Writer = Arc<Mutex<UnixStream>>;

pub(crate) fn write_frame(w: &Writer, bytes: &[u8]) -> io::Result<()> {
    w.lock().unwrap().write_all(bytes)
}

pub(crate) fn write_json(w: &Writer, ty: u8, v: &Value) -> io::Result<()> {
    write_frame(w, &frame::encode_json(ty, 0, v))
}

/// The most of a message (another host's error, say) a view is sent.
const MAX_MESSAGE: usize = 1024;

/// `s`, cut to [`MAX_MESSAGE`] bytes at a character boundary.
pub(crate) fn clip(s: &str) -> &str {
    if s.len() <= MAX_MESSAGE {
        return s;
    }
    let mut end = MAX_MESSAGE;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Ends a view with termd's ERROR frame, `code` and `message`.
pub(crate) fn write_error(w: &Writer, code: &str, message: &str) {
    let _ = write_json(w, ty::ERROR, &json!({"code": code, "message": clip(message)}));
    let _ = w.lock().unwrap().shutdown(std::net::Shutdown::Both);
}

pub(crate) fn reply_err(w: &Writer, req: u64, code: &str, message: &str) -> io::Result<()> {
    write_json(
        w,
        ty::REPLY,
        &json!({"req": req, "ok": false, "error": {"code": code, "message": clip(message)}}),
    )
}

/// Reads frames off a view's socket.
pub(crate) struct ViewReader {
    sock: UnixStream,
    dec: FrameDecoder,
}

impl ViewReader {
    pub(crate) fn new(sock: UnixStream, max_frame: usize) -> Self {
        Self {
            sock,
            dec: FrameDecoder::new(max_frame),
        }
    }

    pub(crate) fn next(&mut self) -> io::Result<Option<frame::Frame>> {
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
/// until the view leaves or the stream ends. With `typing`, a view that
/// subscribed as `attach` or `own` types into the terminal; any other view's
/// typing requests are refused and its input dropped.
/// `w` writes to `sock`, whose peer is checked already.
fn serve_view(sock: UnixStream, w: Writer, source: Arc<dyn Source>, typing: Option<Arc<Typing>>) {
    let _ = sock.set_read_timeout(Some(HANDSHAKE_TIMEOUT));
    let mut r = ViewReader {
        sock,
        dec: FrameDecoder::new(MAX_VIEW_FRAME),
    };

    // HELLO, then WELCOME: a daemon with raw output, and key events and
    // pastes when views may type (else a view sends no key requests).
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
        // The single-view relay speaks termd protocol 1.9; it does not serve
        // 1.10's state_table or suspend, so it keeps saying 1.9 whatever
        // g3d-wire's own PROTO is.
        proto: [1, 9],
        daemon: format!("rmuxai-screen/{}", env!("CARGO_PKG_VERSION")),
        engine: "relay".into(),
        ns: None,
        pid: Some(std::process::id()),
        features: if typing.is_some() {
            vec![
                "raw".into(),
                "key".into(),
                "paste".into(),
                "link_state".into(),
                "take_if_vacant".into(),
                "release".into(),
                "transient_take".into(),
                "lease_recall".into(),
                "viewport".into(),
                "owner_meta".into(),
                "writer_meta".into(),
            ]
        } else {
            vec![
                "raw".into(),
                "link_state".into(),
                "owner_meta".into(),
                "writer_meta".into(),
            ]
        },
        max_frame: frame::DEFAULT_MAX_FRAME as u64,
        instance: None,
        generation: None,
        holder: None,
        conn: None,
    };
    if write_frame(&w, &frame::encode_json(ty::WELCOME, 0, &welcome)).is_err() {
        return;
    }

    // Requests until a subscribe: then the stream's forwarder writes its
    // frames, and this thread goes on answering the view, passing what it
    // types to its input when it may type.
    let mut cancel: Option<Box<dyn Fn() + Send + Sync>> = None;
    let mut forwarder: Option<std::thread::JoinHandle<()>> = None;
    let mut input: Option<ViewInput> = None;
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
            ty::INPUT => {
                if let Some(i) = &input {
                    i.input(&w, f.stream, &f.payload);
                }
            }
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
                    if input.as_ref().is_some_and(|i| i.request(&w, id, op, &req)) {
                        continue;
                    }
                    let (code, msg) = refusal(op, input.is_some());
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
                let role = match check_subscribe(&req, typing.is_some()) {
                    Ok(role) => role,
                    Err(msg) => {
                        if reply_err(&w, id, "read_only", &msg).is_err() {
                            break;
                        }
                        continue;
                    }
                };
                let viewport = match parse_opt_dims_field(&req, "viewport") {
                    Ok(v) => v,
                    Err(e) => {
                        if reply_err(&w, id, "bad_request", &format!("subscribe: {e}")).is_err() {
                            break;
                        }
                        continue;
                    }
                };
                let own_spec = if role == "own"
                    && let Some(t) = &typing
                {
                    let explicit_if_vacant = req
                        .get("if_vacant")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    match parse_take_args(&req, !t.force_take, true, false) {
                        Ok(opts) => Some((opts, explicit_if_vacant)),
                        Err(e) => {
                            if reply_err(&w, id, "bad_request", &format!("subscribe: {e}")).is_err()
                            {
                                break;
                            }
                            continue;
                        }
                    }
                } else {
                    None
                };
                let history = req
                    .get("history_rows")
                    .and_then(Value::as_u64)
                    .map_or(0, |n| u32::try_from(n).unwrap_or(u32::MAX));
                let stream = match source.open(history) {
                    Ok(s) => s,
                    // Try again soon (termd's view does, while the socket is
                    // here): after a pause, so it doesn't spin.
                    Err(e) if may_pass(&e) => {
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
                if let Err(e) = check_geometry(o.handle, o.cols, o.rows) {
                    write_error(&w, "bad_frame", &format!("the screen's subscribe: {e}"));
                    break;
                }
                // Typing: an input session of the view's own (a take first,
                // for an owner). Explicit `if_vacant: true` refused `owned`
                // returns a structured refusal without subscribing; otherwise
                // a failed take leaves the view as `attach`, or `watch` when
                // input couldn't open.
                let mut role = role;
                let (mut cols, mut rows) = (o.cols, o.rows);
                let mut reply_transient: Option<bool> = None;
                let mut reply_gen: u64 = o.generation;
                let mut reply_lease = String::new();
                if role != "watch"
                    && let Some(t) = &typing
                {
                    match ViewInput::start(t, &w, o.handle, o.generation, viewport, own_spec) {
                        Ok((None, Some(StartOwn::Owned(owned)))) => {
                            drop(stream);
                            if write_json(
                                &w,
                                ty::REPLY,
                                &owned_reply_json(id, &owned.message, owned.owner.as_ref()),
                            )
                            .is_err()
                            {
                                break;
                            }
                            continue;
                        }
                        Ok((Some(i), start_own)) => {
                            input = Some(i);
                            role = match start_own {
                                Some(StartOwn::Taken(s)) => {
                                    if check_geometry(o.handle, s.cols, s.rows).is_ok() {
                                        (cols, rows) = (s.cols, s.rows);
                                    }
                                    reply_transient = s.transient;
                                    if s.generation > 0 {
                                        reply_gen = s.generation;
                                    }
                                    reply_lease = s.lease;
                                    "own"
                                }
                                _ => "attach",
                            };
                        }
                        Ok((None, _)) | Err(_) => role = "watch",
                    }
                }
                let mut ok = serde_json::Map::new();
                ok.insert("req".into(), json!(id));
                ok.insert("ok".into(), json!(true));
                ok.insert("handle".into(), json!(o.handle));
                ok.insert("role".into(), json!(role));
                ok.insert("seq".into(), json!(o.seq));
                ok.insert("cols".into(), json!(cols));
                ok.insert("rows".into(), json!(rows));
                if !o.instance.is_empty() {
                    ok.insert("instance".into(), json!(o.instance));
                }
                if reply_gen > 0 {
                    ok.insert("generation".into(), json!(reply_gen));
                }
                if let Some(tr) = reply_transient {
                    ok.insert("transient".into(), json!(tr));
                }
                if !reply_lease.is_empty() {
                    ok.insert("lease".into(), json!(reply_lease));
                }
                let link_target = source.target();
                let mut init_frames = frame::encode_json(ty::REPLY, 0, &Value::Object(ok));
                init_frames.extend_from_slice(&encode_link_live(
                    o.handle,
                    &link_target,
                    &o.instance,
                    o.generation,
                ));
                let init_write_res = {
                    let role_cl = input.as_ref().map(ViewInput::role_state);
                    let _wg = role_cl.as_ref().map(|rs| rs.role_write.lock().unwrap());
                    write_frame(&w, &init_frames)
                };
                if init_write_res.is_err() {
                    break;
                }
                cancel = Some(stream.canceller());
                let (w_cl, gone_cl) = (Arc::clone(&w), Arc::clone(&gone));
                let role_cl = input.as_ref().map(ViewInput::role_state);
                match std::thread::Builder::new()
                    .name("screen-forward".into())
                    .spawn(move || forward(stream, &link_target, &w_cl, &gone_cl, role_cl))
                {
                    Ok(h) => forwarder = Some(h),
                    Err(e) => {
                        write_error(
                            &w,
                            "unavailable",
                            &format!("agent screen: no thread for the stream: {e}"),
                        );
                        break;
                    }
                }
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
    // Its input session closes, letting go of a take (its size put back).
    drop(input);
    let _ = w.lock().unwrap().shutdown(std::net::Shutdown::Both);
    if let Some(f) = forwarder {
        let _ = f.join();
    }
}

/// What a request the view's typing doesn't take gets: read-only refusals
/// for what would write (on a view that can't type), and unsupported for
/// the rest.
fn refusal(op: &str, types: bool) -> (&'static str, String) {
    match op {
        "key" | "paste" | "mouse" | "resize" | "take" | "release" if !types => (
            "read_only",
            format!("{op}: this is a read-only view of an agent's screen (agent screen)"),
        ),
        "mouse" => (
            "unsupported",
            "mouse: agent screen relays keys and pastes, not pointer events".into(),
        ),
        _ => (
            "unsupported",
            format!(
                "{}: agent screen serves only subscribe{}",
                if op.is_empty() { "a request" } else { op },
                if types {
                    ", key, paste, take, release, resize and viewport"
                } else {
                    ""
                }
            ),
        ),
    }
}

/// A subscribe this serves: raw output, as a watcher, or (when views may
/// type) as `attach` or `own`. Returns the role asked for.
fn check_subscribe(req: &Value, types: bool) -> Result<&'static str, String> {
    let field = |k: &str| req.get(k).and_then(Value::as_str).unwrap_or_default();
    if field("mode") != "raw" {
        return Err("agent screen serves mode \"raw\" only".into());
    }
    match field("role") {
        "watch" => Ok("watch"),
        "attach" if types => Ok("attach"),
        "own" if types => Ok("own"),
        _ if types => Err("subscribe with role \"watch\", \"attach\" or \"own\"".into()),
        _ => Err(
            "this is a read-only view of an agent's screen: subscribe with role \"watch\"".into(),
        ),
    }
}

/// Writes a stream's frames to the view until the stream ends, fails, or
/// the view goes; then closes the view's connection.
fn forward(
    stream: Box<dyn Stream>,
    target: &LinkTarget,
    w: &Writer,
    gone: &AtomicBool,
    role: Option<Arc<ViewRole>>,
) {
    forward_frames(stream, target, w, gone, role);
    let _ = w.lock().unwrap().shutdown(std::net::Shutdown::Both);
}

/// The least time between two pulls that bring nothing: a host that answers
/// at once with no frames can't make this spin.
const EMPTY_PULL_GAP: Duration = Duration::from_secs(1);

fn forward_frames(
    mut stream: Box<dyn Stream>,
    target: &LinkTarget,
    w: &Writer,
    gone: &AtomicBool,
    role: Option<Arc<ViewRole>>,
) {
    let handle = stream.opened().handle;
    let instance = stream.opened().instance.clone();
    let mut generation = stream.opened().generation;
    let mut last_exit: Option<LinkExit> = None;
    let mut sent_ended = false;
    loop {
        let started = std::time::Instant::now();
        let got = stream.next();
        if gone.load(Ordering::SeqCst) {
            return;
        }
        if got.as_ref().is_ok_and(|g| g.frames.is_empty() && !g.closed) {
            let until = started + EMPTY_PULL_GAP;
            while std::time::Instant::now() < until {
                if gone.load(Ordering::SeqCst) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        let got = match got {
            Ok(g) => g,
            Err(e) => {
                // Emit structured `EVENT link` on the handle before ending with
                // termd's `restart` error so `TermdView` ignores unknown events
                // and reconnects while `link_state`-aware clients see the state.
                let raw = format!("{e:#}");
                let link_ev = if raw.contains(g3d_wire::code::BRAIN_FAILED) {
                    encode_link_lost(handle, target, "brain_failed", Some(&raw))
                } else if raw.contains("started over as a new one")
                    || raw.contains("came back as handle")
                {
                    encode_link_lost(handle, target, "namespace_reset", None)
                } else if raw.contains("refused:") {
                    encode_link_lost(handle, target, "refused", Some(&raw))
                } else if raw.contains("is gone:") || raw.contains(g3d_wire::code::NO_TERMINAL) {
                    encode_link_ended(handle, target, now_unix_ms(), true, last_exit.as_ref())
                } else if agent_bus::is_no_bus(&e) {
                    encode_link_reconnecting(handle, target, "bus_down")
                } else if agent_bus::is_unanswered(&e) || raw.contains("is offline") {
                    encode_link_reconnecting(handle, target, "host_offline")
                } else {
                    encode_link_reconnecting(handle, target, "termd_restart")
                };
                let _ = write_frame(w, &link_ev);
                return write_error(w, "restart", &raw);
            }
        };
        if let Err(e) = check_frames(&got.frames, handle) {
            return write_error(w, "bad_frame", &format!("the screen's frames: {e}"));
        }
        if let Some(ev) =
            generation_changed(handle, target, &instance, &mut generation, got.generation)
        {
            if let Some(role_state) = &role {
                let _wg = role_state.role_write.lock().unwrap();
                let mut frames = ev;
                if let Some(em) = role_state
                    .tracker
                    .lock()
                    .unwrap()
                    .on_generation_change(generation)
                {
                    frames.extend_from_slice(&encode_role_event(
                        handle,
                        em.role_str(),
                        em.reason.as_deref(),
                    ));
                }
                if write_frame(w, &frames).is_err() {
                    return;
                }
            } else if write_frame(w, &ev).is_err() {
                return;
            }
        }
        if !got.frames.is_empty() {
            let SingleViewFrames {
                frames: out,
                owner_obs,
                saw_closed,
            } = inject_single_view_ended(
                &got.frames,
                handle,
                target,
                generation,
                &mut last_exit,
                &mut sent_ended,
            );
            let write_res = if let Some(role_state) = &role
                && !owner_obs.is_empty()
            {
                let _wg = role_state.role_write.lock().unwrap();
                let inserts = {
                    let mut t = role_state.tracker.lock().unwrap();
                    let mut ins = Vec::new();
                    for (offset, obs) in owner_obs {
                        if let Some(em) = t.on_screen_owner(obs) {
                            ins.push((
                                offset,
                                encode_role_event(handle, em.role_str(), em.reason.as_deref()),
                            ));
                        }
                    }
                    if saw_closed {
                        t.reset_instance();
                    }
                    ins
                };
                let final_out = splice_role_events(out, inserts);
                write_frame(w, &final_out)
            } else {
                if saw_closed
                    && let Some(role_state) = &role
                {
                    role_state.tracker.lock().unwrap().reset_instance();
                }
                write_frame(w, &out)
            };
            if write_res.is_err() {
                return;
            }
        }
        if got.closed {
            if let Some(role_state) = &role {
                role_state.tracker.lock().unwrap().reset_instance();
            }
            if !sent_ended {
                let _ = write_frame(
                    w,
                    &encode_link_ended(handle, target, now_unix_ms(), false, last_exit.as_ref()),
                );
            }
            return;
        }
    }
}

struct SingleViewFrames {
    frames: Vec<u8>,
    owner_obs: Vec<(usize, ScreenOwnerObs)>,
    saw_closed: bool,
}

/// Scans already-validated single-view frames: captures `exit`, injects
/// `EVENT link { state: "ended" }` right before `EVENT closed`, preserves
/// `EVENT closed` itself so clients like `TermdView` keep working unchanged,
/// and records byte offsets of `EVENT owner` frames carrying `owner_seq > 0`.
fn inject_single_view_ended(
    frames: &[u8],
    handle: u32,
    target: &LinkTarget,
    generation: u64,
    last_exit: &mut Option<LinkExit>,
    sent_ended: &mut bool,
) -> SingleViewFrames {
    let mut dec = FrameDecoder::new(frame::DEFAULT_MAX_FRAME);
    dec.feed(frames);
    let mut out = Vec::with_capacity(frames.len() + 160);
    let mut owner_obs = Vec::new();
    let mut saw_closed = false;
    while let Ok(Some(f)) = dec.next_frame() {
        let mut obs_for_frame = None;
        let payload = if f.ty == ty::EVENT {
            if let Some(ex) = parse_exit_event(&f.payload) {
                *last_exit = Some(ex);
            } else if matches!(
                serde_json::from_slice::<g3d_wire::Event>(&f.payload),
                Ok(g3d_wire::Event::Closed { .. })
            ) {
                saw_closed = true;
                if !*sent_ended {
                    *sent_ended = true;
                    out.extend_from_slice(&encode_link_ended(
                        handle,
                        target,
                        now_unix_ms(),
                        false,
                        last_exit.as_ref(),
                    ));
                }
            }
            let clean = match check_event(&f.payload, handle) {
                Ok(p) => p,
                Err(_) => std::borrow::Cow::Borrowed(f.payload.as_slice()),
            };
            if let Some(obs) = parse_owner_event(&clean, generation) {
                obs_for_frame = Some(obs);
            }
            clean
        } else {
            std::borrow::Cow::Borrowed(f.payload.as_slice())
        };
        if let Some(obs) = obs_for_frame {
            owner_obs.push((out.len(), obs));
        }
        let mut raw = frame::encode(f.ty, f.stream, &payload);
        raw[5] = f.flags;
        out.extend_from_slice(&raw);
    }
    SingleViewFrames {
        frames: out,
        owner_obs,
        saw_closed,
    }
}

/// The sizes a view is given: termd states no bound, and a host could send
/// any u16.
pub(crate) const MAX_SIDE: u16 = 1000;

/// The largest event a view is passed: termd's are a few hundred bytes.
pub(crate) const MAX_EVENT: usize = 64 << 10;

/// Checks a terminal's handle and size, from another host, before a view
/// sees them: a handle (never 0), and each side in 1..=[`MAX_SIDE`].
pub(crate) fn check_geometry(handle: u32, cols: u16, rows: u16) -> anyhow::Result<()> {
    if handle == 0 {
        anyhow::bail!("handle 0 names no terminal");
    }
    if !(1..=MAX_SIDE).contains(&cols) || !(1..=MAX_SIDE).contains(&rows) {
        anyhow::bail!("a size of {cols}x{rows} (each side must be 1 to {MAX_SIDE})");
    }
    Ok(())
}

/// The parts of an event a view's checks need, read from a JSON object (and
/// nothing else) without building the rest.
struct EventHead {
    ev: String,
    cols: Option<Value>,
    rows: Option<Value>,
}

impl<'de> serde::Deserialize<'de> for EventHead {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = EventHead;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an event object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<EventHead, A::Error> {
                let mut head = EventHead {
                    ev: String::new(),
                    cols: None,
                    rows: None,
                };
                while let Some(k) = map.next_key::<std::borrow::Cow<'de, str>>()? {
                    match &*k {
                        "ev" => head.ev = map.next_value()?,
                        "cols" => head.cols = Some(map.next_value()?),
                        "rows" => head.rows = Some(map.next_value()?),
                        _ => {
                            map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(head)
            }
        }
        d.deserialize_map(V)
    }
}

/// Checks an event's payload: at most [`MAX_EVENT`] bytes, a JSON object
/// naming its `ev`, a `size` event's size in range, and defensive sanitization
/// of `owner`, `writer`, and `role` (`reason`) metadata strings from remote
/// hosts. Returns the payload to forward (borrowed when untouched, re-encoded
/// when sanitized).
pub(crate) fn check_event(
    payload: &[u8],
    handle: u32,
) -> anyhow::Result<std::borrow::Cow<'_, [u8]>> {
    if payload.len() > MAX_EVENT {
        anyhow::bail!("an event of {} bytes (most {MAX_EVENT})", payload.len());
    }
    let head: EventHead =
        serde_json::from_slice(payload).map_err(|e| anyhow::anyhow!("an event: {e}"))?;
    match head.ev.as_str() {
        "size" => {
            let side = |v: &Option<Value>| {
                v.as_ref()
                    .and_then(Value::as_u64)
                    .and_then(|n| u16::try_from(n).ok())
                    .unwrap_or(0)
            };
            check_geometry(handle, side(&head.cols), side(&head.rows))?;
            Ok(std::borrow::Cow::Borrowed(payload))
        }
        "owner" => {
            let v: Value = serde_json::from_slice(payload)
                .map_err(|e| anyhow::anyhow!("an owner event: {e}"))?;
            let sanitized = match v.get("owner") {
                None | Some(Value::Null) => Value::Null,
                Some(Value::Object(o)) => {
                    let Some(conn) = o.get("conn").and_then(Value::as_u64) else {
                        anyhow::bail!("owner event's conn must be an integer");
                    };
                    let Some(client) = o.get("client").and_then(Value::as_str) else {
                        anyhow::bail!("owner event's client must be a string");
                    };
                    let Some(transient) = o.get("transient").and_then(Value::as_bool) else {
                        anyhow::bail!("owner event's transient must be a boolean");
                    };
                    json!({
                        "conn": conn,
                        "client": agent_termd::sanitize_client(client),
                        "transient": transient,
                    })
                }
                Some(_) => anyhow::bail!("owner event's owner must be an object or null"),
            };
            let owner_seq = match v.get("owner_seq") {
                None | Some(Value::Null) => None,
                Some(n) => Some(
                    n.as_u64()
                        .ok_or_else(|| anyhow::anyhow!("owner event's owner_seq must be an integer"))?,
                ),
            };
            let clean_reason = match v.get("reason") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => {
                    let c = agent_termd::sanitize_client(s);
                    (!c.is_empty()).then_some(c)
                }
                Some(_) => anyhow::bail!("owner event's reason must be a string or null"),
            };
            let mut obj = serde_json::Map::new();
            obj.insert("ev".into(), json!("owner"));
            obj.insert("owner".into(), sanitized);
            if let Some(seq) = owner_seq {
                obj.insert("owner_seq".into(), json!(seq));
            }
            if let Some(r) = clean_reason {
                obj.insert("reason".into(), json!(r));
            }
            let out = serde_json::to_vec(&Value::Object(obj))
                .map_err(|e| anyhow::anyhow!("encoding owner event: {e}"))?;
            Ok(std::borrow::Cow::Owned(out))
        }
        "writer" => {
            let v: Value = serde_json::from_slice(payload)
                .map_err(|e| anyhow::anyhow!("a writer event: {e}"))?;
            let sanitized = match v.get("writer") {
                None | Some(Value::Null) => Value::Null,
                Some(Value::Object(o)) => {
                    let Some(conn) = o.get("conn").and_then(Value::as_u64) else {
                        anyhow::bail!("writer event's conn must be an integer");
                    };
                    let Some(client) = o.get("client").and_then(Value::as_str) else {
                        anyhow::bail!("writer event's client must be a string");
                    };
                    json!({
                        "conn": conn,
                        "client": agent_termd::sanitize_client(client),
                    })
                }
                Some(_) => anyhow::bail!("writer event's writer must be an object or null"),
            };
            let out = serde_json::to_vec(&json!({"ev": "writer", "writer": sanitized}))
                .map_err(|e| anyhow::anyhow!("encoding writer event: {e}"))?;
            Ok(std::borrow::Cow::Owned(out))
        }
        "role" => {
            let v: Value = serde_json::from_slice(payload)
                .map_err(|e| anyhow::anyhow!("a role event: {e}"))?;
            let Some(role) = v.get("role").and_then(Value::as_str) else {
                anyhow::bail!("role event's role must be a string");
            };
            if !matches!(role, "own" | "attach" | "watch") {
                anyhow::bail!("role event's role must be own, attach or watch");
            }
            let clean_reason = match v.get("reason") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => {
                    let c = agent_termd::sanitize_client(s);
                    (!c.is_empty()).then_some(c)
                }
                Some(_) => anyhow::bail!("role event's reason must be a string or null"),
            };
            let obj = match clean_reason {
                Some(r) => json!({"ev": "role", "role": role, "reason": r}),
                None => json!({"ev": "role", "role": role}),
            };
            let out = serde_json::to_vec(&obj)
                .map_err(|e| anyhow::anyhow!("encoding role event: {e}"))?;
            Ok(std::borrow::Cow::Owned(out))
        }
        _ => Ok(std::borrow::Cow::Borrowed(payload)),
    }
}

/// Checks `frames` is whole termd frames a view may get from a watcher's
/// subscription: output, repaints and events (each a JSON object), all for
/// `handle`, with sizes a view can draw. Another host sent them, so nothing
/// else goes to the view.
pub(crate) fn check_frames(frames: &[u8], handle: u32) -> anyhow::Result<()> {
    let mut dec = FrameDecoder::new(frame::DEFAULT_MAX_FRAME);
    dec.feed(frames);
    while let Some(f) = dec.next_frame().map_err(|e| anyhow::anyhow!("{e}"))? {
        match f.ty {
            ty::OUTPUT if f.payload.len() >= frame::OUTPUT_PREFIX => {}
            ty::REPAINT => {
                let Some((head, _)) = frame::parse_repaint(&f.payload) else {
                    anyhow::bail!("a repaint shorter than its prefix");
                };
                check_geometry(handle, head.cols, head.rows)
                    .map_err(|e| anyhow::anyhow!("a repaint: {e}"))?;
            }
            ty::EVENT => {
                check_event(&f.payload, handle)?;
            }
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

    // A pull's generation is announced only when it differs from the one last
    // announced and both are known; the event names the new one.
    #[test]
    fn generation_changed_announces_only_a_known_change() {
        let t = LinkTarget {
            host: "h".into(),
            ns: "n".into(),
            terminal: "t1".into(),
        };
        let mut announced = 0;
        assert!(generation_changed(5, &t, "i", &mut announced, 0).is_none());
        assert!(generation_changed(5, &t, "i", &mut announced, 1).is_none());
        assert_eq!(announced, 1, "an older host's 0, then the first known one");
        assert!(generation_changed(5, &t, "i", &mut announced, 1).is_none());
        assert!(generation_changed(5, &t, "i", &mut announced, 0).is_none());
        let ev = generation_changed(5, &t, "i", &mut announced, 2).expect("a change");
        assert_eq!(announced, 2);
        let mut dec = FrameDecoder::new(frame::DEFAULT_MAX_FRAME);
        dec.feed(&ev);
        let f = dec.next_frame().unwrap().unwrap();
        assert_eq!((f.ty, f.stream), (ty::EVENT, 5));
        let v: Value = serde_json::from_slice(&f.payload).unwrap();
        assert_eq!(
            v,
            json!({"ev": "link", "state": "live", "host": "h", "ns": "n",
                   "terminal": "t1", "instance": "i", "generation": 2})
        );
    }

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

    /// Serves `source` read-only on a socket in `dir` until the returned flag
    /// is set.
    fn serve_local(
        dir: &SockDir,
        source: Arc<dyn Source>,
    ) -> (Arc<AtomicBool>, std::thread::JoinHandle<anyhow::Result<()>>) {
        serve_typing(dir, source, None)
    }

    /// [`serve_local`], views typing through `typing`.
    fn serve_typing(
        dir: &SockDir,
        source: Arc<dyn Source>,
        typing: Option<Arc<Typing>>,
    ) -> (Arc<AtomicBool>, std::thread::JoinHandle<anyhow::Result<()>>) {
        let (listener, file) = bind_socket(&dir.sock()).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let s = Arc::clone(&stop);
        let h = std::thread::spawn(move || {
            let _file = file;
            serve(listener, source, typing, &|| s.load(Ordering::SeqCst), &|_| {})
        });
        (stop, h)
    }

    fn local_source(env: &TestEnv) -> Arc<dyn Source> {
        let svc = Arc::clone(env.service());
        let (ns, terminal) = svc.screen_target("worker").unwrap();
        Arc::new(LocalSource {
            svc,
            host: env.ctx.cfg().host.clone(),
            ns,
            terminal,
            name: "worker".into(),
            relay: Relay::new(agent_service::screen_limits()),
        })
    }

    // A view subscribes as TermdView does and gets EVENT link live, termd's
    // repaint, then the agent's output; it is told of no "key" feature, its
    // key request is refused, its INPUT goes nowhere, and a subscribe as
    // anything but a watcher is refused.
    #[test]
    fn a_view_watches_an_agent_here() {
        let env = TestEnv::setup_cli();
        let dir = SockDir::new();
        let source = local_source(&env);
        let (stop, h) = serve_local(&dir, source);

        let mut v = View::connect(&dir.sock());
        let welcome = v.hello();
        let features: Vec<&str> = welcome["features"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(features, ["raw", "link_state", "owner_meta", "writer_meta"]);
        assert!(welcome["max_frame"].as_u64().unwrap() > 0);

        let refused = v.subscribe(1, "own");
        assert_eq!(refused["ok"], false, "{refused}");
        assert_eq!(refused["error"]["code"], "read_only");

        let reply = v.subscribe(2, "watch");
        assert_eq!(reply["ok"], true, "{reply}");
        assert_eq!(reply["role"], "watch");
        let handle = reply["handle"].as_u64().unwrap() as u32;
        assert!(reply["cols"].as_u64().unwrap() > 0 && reply["rows"].as_u64().unwrap() > 0);
        let link_ev = v.read().unwrap();
        assert_eq!(link_ev.ty, ty::EVENT);
        assert_eq!(link_ev.stream, handle);
        let link_json: Value = serde_json::from_slice(&link_ev.payload).unwrap();
        assert_eq!(link_json["ev"], "link");
        assert_eq!(link_json["state"], "live");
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
                "Serving worker@h1's screen on {} (views may type; Ctrl-C stops)\n",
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
        let link_ev = v.read().unwrap();
        assert_eq!(link_ev.ty, ty::EVENT);
        assert_eq!(link_ev.stream, handle);
        let link_json: Value = serde_json::from_slice(&link_ev.payload).unwrap();
        assert_eq!(link_json["ev"], "link");
        assert_eq!(link_json["state"], "live");
        assert_eq!(link_json["host"], "h1");
        assert_eq!(link_json["ns"], "agents");
        assert_eq!(link_json["terminal"], "agent-worker");
        assert_eq!(v.read().unwrap().ty, ty::REPAINT);
        type_in(&env, "printf 'over-the-%s\\n' bus");
        let got = v.read_until_output("over-the-bus");
        assert!(got.iter().all(|f| f.stream == handle));

        // The bus stops answering: the view hears EVENT link reconnecting,
        // then restart, and the end.
        env.stop_serving();
        type_in(&env, "printf 'more-%s\\n' output");
        let got = v.read_until(|f| f.ty == ty::ERROR);
        assert!(
            got.iter().any(|f| {
                f.ty == ty::EVENT
                    && f.stream == handle
                    && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|v| {
                        v["ev"] == "link" && v["state"] == "reconnecting" && v["host"] == "h1"
                    })
            }),
            "single-view remote screen did not emit EVENT link reconnecting"
        );
        let e: Value = serde_json::from_slice(&got.last().unwrap().payload).unwrap();
        assert_eq!(e["code"], "restart", "{e}");
        assert!(v.read().is_none(), "the connection stayed open");

        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("screen's result");
        assert!(!sock.exists(), "the socket outlived the command");
        assert_eq!(out.contents(), "");
    }

    // The socket's directory must be closed to group and others; something
    // already serving there is refused, a stale socket replaced. An instance
    // whose socket another replaced leaves that one's file when it ends.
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

        let (live, old_file) = bind_socket(&dir.sock()).unwrap();
        let err = bind_socket(&dir.sock()).unwrap_err();
        assert!(format!("{err:#}").contains("already serves"), "{err:#}");
        // Nothing listens now, the file stays: a stale socket, which bind
        // replaces.
        drop(live);
        let (_new, new_file) = bind_socket(&dir.sock()).unwrap();
        drop(old_file);
        assert!(dir.sock().exists(), "the old instance removed the new socket");
        drop(new_file);
        assert!(!dir.sock().exists(), "the socket outlived its instance");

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
        let source = local_source(&env);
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
        let size = frame::encode_json(
            ty::EVENT,
            7,
            &json!({"ev": "size", "cols": 120, "rows": 40, "seq": 3}),
        );
        let repaint = |cols, rows| {
            frame::encode_repaint(
                7,
                frame::RepaintHead {
                    seq: 1,
                    cols,
                    rows,
                    flags: 0,
                },
                b"\x1b[H",
            )
        };
        let mut ok = out.clone();
        ok.extend(&ev);
        ok.extend(&size);
        ok.extend(repaint(80, 24));
        check_frames(&ok, 7).unwrap();
        check_frames(&[], 7).unwrap();

        let big = json!({"ev": "title", "title": "x".repeat(MAX_EVENT)});
        for (bad, why) in [
            (frame::encode_json(ty::WELCOME, 0, &json!({})), "type 0x81"),
            (frame::encode_json(ty::ERROR, 0, &json!({"code": "x"})), "type 0xff"),
            (frame::encode_json(ty::REPLY, 0, &json!({"req": 1})), "type 0x82"),
            (frame::encode(ty::EVENT, 7, b"not json"), "an event"),
            (frame::encode(ty::EVENT, 7, b"[1, 2]"), "an event"),
            (frame::encode_json(ty::EVENT, 7, &big), "an event of"),
            (
                frame::encode_json(
                    ty::EVENT,
                    7,
                    &json!({"ev": "size", "cols": 65535, "rows": 24}),
                ),
                "65535x24",
            ),
            (
                frame::encode_json(ty::EVENT, 7, &json!({"ev": "size", "cols": "80"})),
                "0x0",
            ),
            (repaint(0, 0), "a repaint: a size of 0x0"),
            (repaint(80, 1001), "80x1001"),
            (frame::encode(ty::REPAINT, 7, b"short"), "shorter than"),
            (frame::encode(ty::OUTPUT, 7, b"short"), "type 0x83"),
            (frame::encode_output(8, 0, b"x"), "stream 8"),
            (out[..out.len() - 1].to_vec(), "after the last whole frame"),
        ] {
            let err = check_frames(&bad, 7).unwrap_err();
            assert!(err.to_string().contains(why), "{why}: {err}");
        }
        assert_eq!(clip(&"é".repeat(MAX_MESSAGE)).len(), MAX_MESSAGE);
    }

    /// A source of the test's own: what open answers, and streams whose
    /// pulls answer at once with no frames (counted).
    struct FakeSource {
        open: Box<dyn Fn() -> anyhow::Result<ScreenOpened> + Send + Sync>,
        pulls: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct FakeStream {
        opened: ScreenOpened,
        pulls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Source for FakeSource {
        fn target(&self) -> LinkTarget {
            LinkTarget {
                host: "fake-host".into(),
                ns: "agents".into(),
                terminal: "agent-fake".into(),
            }
        }

        fn open(&self, _history_rows: u32) -> anyhow::Result<Box<dyn Stream>> {
            Ok(Box::new(FakeStream {
                opened: (self.open)()?,
                pulls: Arc::clone(&self.pulls),
            }))
        }
    }

    impl Stream for FakeStream {
        fn opened(&self) -> &ScreenOpened {
            &self.opened
        }
        fn next(&mut self) -> anyhow::Result<ScreenFrames> {
            self.pulls.fetch_add(1, Ordering::SeqCst);
            Ok(ScreenFrames::default())
        }
        fn canceller(&self) -> Box<dyn Fn() + Send + Sync> {
            Box::new(|| {})
        }
    }

    fn fake(
        open: impl Fn() -> anyhow::Result<ScreenOpened> + Send + Sync + 'static,
    ) -> (Arc<dyn Source>, Arc<std::sync::atomic::AtomicUsize>) {
        let pulls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = FakeSource {
            open: Box::new(open),
            pulls: Arc::clone(&pulls),
        };
        (Arc::new(source), pulls)
    }

    fn opened(handle: u32, cols: u16, rows: u16) -> ScreenOpened {
        ScreenOpened {
            stream: "s1".into(),
            handle,
            cols,
            rows,
            seq: 0,
            instance: String::new(),
            generation: 0,
            watched: false,
        }
    }

    // A host that is busy, or serves its most streams, is "try again": after a
    // pause, the view is told unavailable (and retries), not refused for good.
    // A refusal's long text is cut before it reaches the view.
    #[test]
    fn a_busy_host_is_unavailable_and_a_refusal_is_clipped() {
        let dir = SockDir::new();
        let (source, _) = fake(|| anyhow::bail!("busy: 24 screen requests already in flight"));
        let (stop, h) = serve_local(&dir, source);
        let mut v = View::connect(&dir.sock());
        v.hello();
        let start = Instant::now();
        v.send_json(
            ty::REQUEST,
            json!({"req": 1, "op": "subscribe", "id": "a", "mode": "raw", "role": "watch"}),
        );
        let e = v.read_json(ty::ERROR);
        assert_eq!(e["code"], "unavailable", "{e}");
        assert!(start.elapsed() >= UNANSWERED_PAUSE, "no pause before retrying");
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();

        let dir = SockDir::new();
        let (source, _) = fake(|| anyhow::bail!("agent \"x\" not found {}", "y".repeat(5000)));
        let (stop, h) = serve_local(&dir, source);
        let mut v = View::connect(&dir.sock());
        v.hello();
        let r = v.subscribe(1, "watch");
        assert_eq!(r["error"]["code"], "no_terminal", "{r}");
        assert_eq!(
            r["error"]["message"].as_str().unwrap().len(),
            MAX_MESSAGE,
            "the refusal wasn't cut"
        );
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    // A host that answers every pull at once with nothing can't make the
    // viewer spin; one that names handle 0 or a size a view can't draw is
    // refused before the view sees it.
    #[test]
    fn a_hostile_host_cannot_spin_the_viewer_or_size_its_view() {
        let dir = SockDir::new();
        let (source, pulls) = fake(|| Ok(opened(7, 80, 24)));
        let (stop, h) = serve_local(&dir, source);
        let mut v = View::connect(&dir.sock());
        v.hello();
        assert_eq!(v.subscribe(1, "watch")["ok"], true);
        std::thread::sleep(Duration::from_millis(2500));
        let n = pulls.load(Ordering::SeqCst);
        assert!((1..=4).contains(&n), "{n} pulls in 2.5s");
        drop(v);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();

        for (o, why) in [
            (opened(0, 80, 24), "handle 0"),
            (opened(7, 0, 24), "0x24"),
            (opened(7, 80, 65535), "80x65535"),
        ] {
            let dir = SockDir::new();
            let (source, _) = fake(move || Ok(o.clone()));
            let (stop, h) = serve_local(&dir, source);
            let mut v = View::connect(&dir.sock());
            v.hello();
            v.send_json(
                ty::REQUEST,
                json!({"req": 1, "op": "subscribe", "id": "a", "mode": "raw", "role": "watch"}),
            );
            let e = v.read_json(ty::ERROR);
            assert_eq!(e["code"], "bad_frame", "{e}");
            assert!(e["message"].as_str().unwrap().contains(why), "{e}");
            stop.store(true, Ordering::SeqCst);
            h.join().unwrap().unwrap();
        }
    }

    // At most MAX_VIEWS views at once: one more is told unavailable at once.
    #[test]
    fn views_past_the_most_are_refused() {
        let dir = SockDir::new();
        let (source, _) = fake(|| Ok(opened(7, 80, 24)));
        let (stop, h) = serve_local(&dir, source);
        let held: Vec<View> = (0..MAX_VIEWS).map(|_| View::connect(&dir.sock())).collect();
        let mut extra = View::connect(&dir.sock());
        let e = extra.read_json(ty::ERROR);
        assert_eq!(e["code"], "unavailable", "{e}");
        assert!(extra.read().is_none());
        drop(held);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    /// Runs `agent screen` with `words` on a thread until it says it serves;
    /// returns the thread, and its stdout and stderr.
    fn run_screen(
        env: &TestEnv,
        words: &[&str],
    ) -> (
        std::thread::JoinHandle<anyhow::Result<()>>,
        SharedBuf,
        SharedBuf,
    ) {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        let share = env.ctx.share().unwrap();
        let (o, e) = (out.clone(), err.clone());
        let words: Vec<String> = words.iter().map(|w| w.to_string()).collect();
        let h = std::thread::spawn(move || {
            let mut ctx = share.ctx(o.writer(), e.writer());
            let words: Vec<&str> = words.iter().map(String::as_str).collect();
            crate::cli::root::run_words(&mut ctx, &words)
        });
        let deadline = Instant::now() + Duration::from_secs(30);
        while !err.contents().contains("Ctrl-C stops") {
            assert!(!h.is_finished(), "screen returned early: {}", err.contents());
            assert!(Instant::now() < deadline, "no notice: {:?}", err.contents());
            std::thread::sleep(Duration::from_millis(10));
        }
        (h, out, err)
    }

    /// The agent's terminal as termd lists it.
    fn term(env: &TestEnv) -> g3d_wire::TermInfo {
        let (ns, id) = env.service().screen_target("worker").unwrap();
        let mut c = g3d::Client::connect(&agent_termd::socket_path(&ns), "screen-test").unwrap();
        let list: g3d_wire::ListReply = c.request(g3d_wire::Op::List).unwrap();
        list.terminals.into_iter().find(|t| t.id == id).unwrap()
    }

    /// Waits up to 10s for `done` to hold.
    fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < deadline, "never: {what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn reply_to(frames: &[frame::Frame], req: u64) -> Option<Value> {
        frames
            .iter()
            .filter(|f| f.ty == ty::REPLY)
            .filter_map(|f| serde_json::from_slice::<Value>(&f.payload).ok())
            .find(|v| v["req"] == req)
    }

    /// Types a burst as a view would: bytes, a key, a paste, bytes, making
    /// `echo <word>-$((1+1))`; returns the frames up to the output's
    /// `<word>-2`, the key's and paste's replies among them (reqs 10, 11).
    fn type_burst(v: &mut View, handle: u32, word: &str) -> Vec<frame::Frame> {
        let (first, rest) = word.split_at(1);
        let (mid, last) = rest.split_at(1);
        v.send(ty::INPUT, handle, format!("echo {first}").as_bytes());
        v.send_json(
            ty::REQUEST,
            json!({"req": 10, "op": "key", "handle": handle, "code": "", "key": mid, "text": mid}),
        );
        v.send_json(
            ty::REQUEST,
            json!({"req": 11, "op": "paste", "handle": handle, "text": format!("{last}-$((1+")}),
        );
        v.send(ty::INPUT, handle, b"1))\r");
        let mut got = v.read_until_output(&format!("{word}-2"));
        while reply_to(&got, 10).is_none() || reply_to(&got, 11).is_none() {
            got.push(v.read().expect("the view's connection ended"));
        }
        got
    }

    /// Typing into this env's agent "worker", in this process.
    fn local_typing(env: &TestEnv) -> Arc<Typing> {
        let svc = Arc::clone(env.service());
        Arc::new(Typing {
            input: Arc::new(LocalInput {
                svc: Arc::clone(&svc),
                name: "worker".into(),
                from: "user@laptop-2".into(),
                relay: agent_service::input_relay(&svc),
            }),
            force_take: false,
        })
    }

    /// What the fake host does with a batch.
    #[derive(Clone, Copy, Debug)]
    enum Outcome {
        Applied,
        /// The bus never answered: it may have been typed.
        Unknown,
        /// The host has no such session (it idled out, its bus restarted).
        Gone,
        /// The host refused item 0 of the batch (e.g. bad_request).
        Refused,
    }

    /// A host of the test's own for a view's typing: sessions for handle 7,
    /// batches answered by `script` (Applied once it runs out), each waiting
    /// while `gate` is shut.
    #[derive(Default)]
    struct FakeHost {
        opens: std::sync::atomic::AtomicUsize,
        sends: Mutex<Vec<(u64, usize)>>,
        script: Mutex<std::collections::VecDeque<Outcome>>,
        shut: Mutex<bool>,
        gate: std::sync::Condvar,
        waiting: AtomicBool,
    }

    impl FakeHost {
        fn open_gate(&self) {
            *self.shut.lock().unwrap() = false;
            self.gate.notify_all();
        }
    }

    struct FakeInput(Arc<FakeHost>);
    struct FakeSession(Arc<FakeHost>);

    impl Input for FakeInput {
        fn open(
            &self,
            _viewport: Option<agent_bus::InputDims>,
        ) -> anyhow::Result<Box<dyn super::super::screen_input::InputSession>> {
            self.0.opens.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(FakeSession(Arc::clone(&self.0))))
        }
    }

    impl super::super::screen_input::InputSession for FakeSession {
        fn handle(&self) -> u32 {
            7
        }
        fn send(
            &mut self,
            seq: u64,
            items: Vec<agent_bus::InputItem>,
        ) -> anyhow::Result<agent_bus::InputSent> {
            let host = &self.0;
            if items.is_empty() {
                return Ok(agent_bus::InputSent {
                    seq,
                    ..Default::default()
                });
            }
            let mut shut = host.shut.lock().unwrap();
            host.waiting.store(true, Ordering::SeqCst);
            while *shut {
                shut = host.gate.wait(shut).unwrap();
            }
            drop(shut);
            host.sends.lock().unwrap().push((seq, items.len()));
            let outcome = host
                .script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Outcome::Applied);
            match outcome {
                Outcome::Applied => Ok(agent_bus::InputSent {
                    seq,
                    written: vec![1; items.len()],
                    ..Default::default()
                }),
                Outcome::Unknown => Err(anyhow::Error::new(
                    super::super::screen_input::Ambiguous("no bus answered".into()),
                )),
                Outcome::Gone => anyhow::bail!("no input session \"i1\": it closed"),
                Outcome::Refused => Ok(agent_bus::InputSent {
                    seq,
                    failed: Some(agent_bus::InputFailed {
                        item: 0,
                        code: "bad_request".into(),
                        message: "bad key".into(),
                    }),
                    ..Default::default()
                }),
            }
        }
        fn take(&mut self, opts: agent_bus::InputTake) -> anyhow::Result<agent_bus::InputSize> {
            Ok(agent_bus::InputSize {
                cols: opts.cols.unwrap_or(80),
                rows: opts.rows.unwrap_or(24),
                ..Default::default()
            })
        }
        fn resize(&mut self, cols: u16, rows: u16) -> anyhow::Result<agent_bus::InputSize> {
            Ok(agent_bus::InputSize {
                cols,
                rows,
                ..Default::default()
            })
        }
        fn release(
            &mut self,
            restore: Option<agent_bus::InputDims>,
        ) -> anyhow::Result<agent_bus::InputSize> {
            let d = restore.unwrap_or(agent_bus::InputDims { cols: 80, rows: 24 });
            Ok(agent_bus::InputSize {
                cols: d.cols,
                rows: d.rows,
                ..Default::default()
            })
        }
        fn viewport(&mut self, _cols: u16, _rows: u16) -> anyhow::Result<()> {
            Ok(())
        }
    }

    /// A view typing into `host`, subscribed as attach to handle 7.
    fn fake_typing_view(
        host: &Arc<FakeHost>,
    ) -> (
        SockDir,
        Arc<AtomicBool>,
        std::thread::JoinHandle<anyhow::Result<()>>,
        View,
    ) {
        let dir = SockDir::new();
        let (source, _) = fake(|| Ok(opened(7, 80, 24)));
        let typing = Arc::new(Typing {
            input: Arc::new(FakeInput(Arc::clone(host))),
            force_take: false,
        });
        let (stop, h) = serve_typing(&dir, source, Some(typing));
        let mut v = View::connect(&dir.sock());
        v.hello();
        let reply = v.subscribe(1, "attach");
        assert_eq!(reply["role"], "attach", "{reply}");
        let link = v.read_json(ty::EVENT);
        assert_eq!((link["ev"].as_str(), link["state"].as_str()), (Some("link"), Some("live")), "{link}");
        (dir, stop, h, v)
    }

    fn key_req(v: &mut View, req: u64, text: &str) {
        v.send_json(
            ty::REQUEST,
            json!({"req": req, "op": "key", "handle": 7, "key": text, "text": text}),
        );
    }

    /// Reads until `reqs` are all answered and `events` error events came;
    /// returns the frames.
    fn read_answers(v: &mut View, reqs: &[u64], events: usize) -> Vec<frame::Frame> {
        let mut got = Vec::new();
        let errors = |got: &[frame::Frame]| {
            got.iter()
                .filter(|f| f.ty == ty::EVENT && f.payload.windows(5).any(|w| w == b"error"))
                .count()
        };
        while reqs.iter().any(|r| reply_to(&got, *r).is_none()) || errors(&got) < events {
            got.push(v.read().expect("the view's connection ended"));
        }
        got
    }

    fn error_event(got: &[frame::Frame]) -> Value {
        got.iter()
            .filter(|f| f.ty == ty::EVENT)
            .filter_map(|f| serde_json::from_slice::<Value>(&f.payload).ok())
            .find(|v| v["ev"] == "error")
            .expect("an error event")
    }

    /// Waits until the fake host's next send is waiting at its gate.
    fn until_waiting(host: &FakeHost) {
        eventually("a send at the gate", || host.waiting.load(Ordering::SeqCst));
    }

    // A batch the bus never answered may have been typed: it is reported so
    // and never sent again (not even in a new session), and what the view
    // typed behind it is dropped, answered not_sent, rather than typed after
    // the gap.
    #[test]
    fn a_batch_that_may_have_been_typed_is_never_sent_again() {
        let host = Arc::new(FakeHost::default());
        *host.shut.lock().unwrap() = true;
        host.script.lock().unwrap().push_back(Outcome::Unknown);
        let (_dir, stop, h, mut v) = fake_typing_view(&host);
        key_req(&mut v, 20, "g");
        until_waiting(&host);
        key_req(&mut v, 21, "i");
        v.send(ty::INPUT, 7, b"t push origin x\r");
        std::thread::sleep(Duration::from_millis(200));
        host.open_gate();
        let got = read_answers(&mut v, &[20, 21], 1);
        let first = reply_to(&got, 20).unwrap();
        assert_eq!(first["error"]["code"], "unavailable", "{first}");
        assert!(
            first["error"]["message"]
                .as_str()
                .unwrap()
                .contains("may have been typed"),
            "{first}"
        );
        assert_eq!(reply_to(&got, 21).unwrap()["error"]["code"], "not_sent");
        assert_eq!(error_event(&got)["code"], "not_sent");
        assert_eq!(*host.sends.lock().unwrap(), vec![(1, 1)]);
        assert_eq!(host.opens.load(Ordering::SeqCst), 1);
        drop(v);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    // A failing batch drains what was queued behind it BEFORE writing its own
    // error reply, so a request pushed after the drain (as soon as the view
    // can receive the refusal) is never poisoned with `not_sent` (friction #85).
    #[test]
    fn a_request_after_a_refused_batch_reply_is_not_dropped() {
        let host = Arc::new(FakeHost::default());
        *host.shut.lock().unwrap() = true;
        host.script.lock().unwrap().push_back(Outcome::Refused);
        let (server, client) = UnixStream::pair().unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let w: Writer = Arc::new(Mutex::new(server));
        let mut v = View {
            sock: client,
            dec: FrameDecoder::default(),
        };
        let typing = Typing {
            input: Arc::new(FakeInput(Arc::clone(&host))),
            force_take: false,
        };
        let (vi, _) = ViewInput::start(&typing, &w, 7, 0, None, None).unwrap();
        let vi = vi.unwrap();

        // Send the bad key and wait until the pump holds it at FakeHost's gate,
        // then queue a second key behind it while the bad batch is in flight.
        assert!(vi.request(
            &w,
            12,
            "key",
            &json!({"req": 12, "op": "key", "handle": 7, "code": "", "key": "a", "text": "a"})
        ));
        until_waiting(&host);
        assert!(vi.request(
            &w,
            13,
            "key",
            &json!({"req": 13, "op": "key", "handle": 7, "code": "", "key": "b", "text": "b"})
        ));

        // Hold the view's writer lock so the pump blocks when it tries to write
        // req 12's refusal. With the fix, the pump drains req 13 first, so the
        // queue empties while the writer lock is still held; pushing `take`
        // (req 15) then and releasing the writer must NOT drop req 15.
        let writer_guard = w.lock().unwrap();
        host.open_gate();
        eventually("queue drained before answering req 12", || {
            vi.queue_is_empty()
        });
        assert!(vi.request(
            &w,
            15,
            "take",
            &json!({"req": 15, "op": "take", "handle": 7, "cols": 101, "rows": 31})
        ));
        drop(writer_guard);

        let got = read_answers(&mut v, &[12, 13, 15], 0);
        assert_eq!(reply_to(&got, 12).unwrap()["error"]["code"], "bad_request");
        assert_eq!(reply_to(&got, 13).unwrap()["error"]["code"], "not_sent");
        let take = reply_to(&got, 15).unwrap();
        assert_eq!(
            (take["ok"].as_bool(), take["role"].as_str()),
            (Some(true), Some("own")),
            "{take}"
        );
        drop(vi);
    }

    // A host that says, at the first try, it no longer has the session gets
    // a new one, and the batch is sent there, once.
    #[test]
    fn a_session_the_host_lost_is_opened_again() {
        let host = Arc::new(FakeHost::default());
        host.script.lock().unwrap().push_back(Outcome::Gone);
        let (_dir, stop, h, mut v) = fake_typing_view(&host);
        key_req(&mut v, 30, "a");
        let got = read_answers(&mut v, &[30], 0);
        assert_eq!(reply_to(&got, 30).unwrap()["ok"], true);
        assert_eq!(host.opens.load(Ordering::SeqCst), 2);
        assert_eq!(*host.sends.lock().unwrap(), vec![(1, 1), (1, 1)]);
        drop(v);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    // A view whose input piles up (the host slow or gone) is refused past
    // the queue's caps: input_full, as termd says it.
    #[test]
    fn a_views_queue_is_capped() {
        let host = Arc::new(FakeHost::default());
        *host.shut.lock().unwrap() = true;
        let (_dir, stop, h, mut v) = fake_typing_view(&host);
        key_req(&mut v, 40, "a");
        until_waiting(&host);
        let chunk = vec![b'x'; MAX_INPUT_BATCH_FOR_TEST];
        for _ in 0..=(super::super::screen_input::MAX_QUEUE_BYTES / MAX_INPUT_BATCH_FOR_TEST) {
            v.send(ty::INPUT, 7, &chunk);
        }
        let got = v.read_until(|f| f.ty == ty::EVENT);
        assert_eq!(error_event(&got)["code"], "input_full");
        host.open_gate();
        let got = read_answers(&mut v, &[40], 0);
        assert_eq!(reply_to(&got, 40).unwrap()["ok"], true);
        drop(v);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    const MAX_INPUT_BATCH_FOR_TEST: usize = agent_bus::MAX_INPUT_BATCH;

    // A view that subscribes as attach types into the agent's terminal: its
    // bytes, key events and pastes arrive in the order sent, each key and
    // paste answered with what termd wrote. A refused key is told with
    // termd's code. Its take makes it the owner and resizes; when the view
    // goes, the size from before comes back, and the session's open and
    // close are in the command log.
    #[test]
    fn a_view_types_into_an_agent_here() {
        let env = TestEnv::setup_cli();
        let dir = SockDir::new();
        let source = local_source(&env);
        let typing = local_typing(&env);
        let (stop, h) = serve_typing(&dir, source, Some(typing));
        let before = term(&env);

        let mut v = View::connect(&dir.sock());
        let welcome = v.hello();
        assert_eq!(
            welcome["features"],
            json!([
                "raw",
                "key",
                "paste",
                "link_state",
                "take_if_vacant",
                "release",
                "transient_take",
                "lease_recall",
                "viewport",
                "owner_meta",
                "writer_meta"
            ])
        );
        let reply = v.subscribe(1, "attach");
        assert_eq!((reply["ok"].as_bool(), reply["role"].as_str()), (Some(true), Some("attach")), "{reply}");
        let handle = reply["handle"].as_u64().unwrap() as u32;
        assert_eq!(v.read().unwrap().ty, ty::EVENT);
        assert_eq!(v.read().unwrap().ty, ty::REPAINT);

        let got = type_burst(&mut v, handle, "typed");
        let (k, p) = (reply_to(&got, 10).unwrap(), reply_to(&got, 11).unwrap());
        assert_eq!((k["ok"].as_bool(), k["written"].as_u64()), (Some(true), Some(1)), "{k}");
        assert_eq!(p["ok"], true, "{p}");

        // A key termd refuses, a key for another handle, a pointer event.
        v.send_json(
            ty::REQUEST,
            json!({"req": 12, "op": "key", "handle": handle, "key": "a", "mods": ["Bogus"]}),
        );
        v.send_json(
            ty::REQUEST,
            json!({"req": 13, "op": "key", "handle": handle + 1, "key": "a"}),
        );
        v.send_json(ty::REQUEST, json!({"req": 14, "op": "mouse", "handle": handle}));
        let mut got = Vec::new();
        while [12, 13, 14].iter().any(|r| reply_to(&got, *r).is_none()) {
            got.push(v.read().unwrap());
        }
        assert_eq!(reply_to(&got, 12).unwrap()["error"]["code"], "bad_request");
        assert_eq!(reply_to(&got, 13).unwrap()["error"]["code"], "not_subscribed");
        assert_eq!(reply_to(&got, 14).unwrap()["error"]["code"], "unsupported");

        // Take, resize; the view goes: the size from before, no owner.
        v.send_json(
            ty::REQUEST,
            json!({"req": 15, "op": "take", "handle": handle, "cols": 101, "rows": 31}),
        );
        let got = v.read_until(|f| f.ty == ty::REPLY);
        let r = reply_to(&got, 15).unwrap();
        assert_eq!((r["ok"].as_bool(), r["role"].as_str()), (Some(true), Some("own")), "{r}");
        let t = term(&env);
        assert_eq!((t.cols, t.rows, t.subscribers.own), (101, 31, 1));
        v.send_json(
            ty::REQUEST,
            json!({"req": 16, "op": "resize", "handle": handle, "cols": 99, "rows": 29}),
        );
        let got = v.read_until(|f| f.ty == ty::REPLY && reply_to(std::slice::from_ref(f), 16).is_some());
        assert_eq!(reply_to(&got, 16).unwrap()["ok"], true);
        assert_eq!((term(&env).cols, term(&env).rows), (99, 29));
        drop(v);
        eventually("the size from before the take", || {
            let t = term(&env);
            (t.cols, t.rows, t.subscribers.own) == (before.cols, before.rows, 0)
        });

        let input = || -> Vec<Vec<String>> {
            env.store()
                .list_commands(&agent_store::CommandFilter::default())
                .unwrap()
                .into_iter()
                .map(|c| c.args)
                .filter(|a| a.first().is_some_and(|w| w == "input"))
                .collect()
        };
        let closed = |a: &Vec<String>| {
            a[..2] == ["input", "close"] && a.ends_with(&["--why".to_string(), "closed".to_string()])
        };
        // The relay's hook writes the close row once it has let go of the terminal: after
        // termd shows the size back and no owner.
        eventually("the close row", || input().iter().any(closed));
        let input = input();
        assert!(
            input.iter().any(|a| a[..5] == ["input", "open", "worker", "--from", "user@laptop-2"]),
            "{input:?}"
        );
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    // A host whose bus doesn't serve "input" gets read-only views: agent
    // screen says so, offers no key feature, refuses a subscribe as attach
    // and every key, and drops typed text: the terminal gets nothing.
    #[test]
    fn a_host_without_input_serves_views_read_only() {
        let _serial = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let mut env = TestEnv::setup_cli();
        crate::require_bus!(env.serve_as_h1_with(&TestEnv::ops_without(&[agent_bus::OP_INPUT])));
        let dir = SockDir::new();
        let sock = dir.sock();
        let path = sock.to_string_lossy().into_owned();
        let (h, _out, err) = run_screen(&env, &["screen", "worker@h1", "--socket", &path]);
        let said = err.contents();
        assert!(said.contains("h1's bus doesn't serve \"input\""), "{said}");
        assert!(said.contains("(read-only; Ctrl-C stops)"), "{said}");

        let mut v = View::connect(&sock);
        assert_eq!(
            v.hello()["features"],
            json!(["raw", "link_state", "owner_meta", "writer_meta"])
        );
        let refused = v.subscribe(1, "attach");
        assert_eq!(refused["error"]["code"], "read_only", "{refused}");
        let reply = v.subscribe(2, "watch");
        assert_eq!(reply["ok"], true, "{reply}");
        let handle = reply["handle"].as_u64().unwrap() as u32;
        v.send(ty::INPUT, handle, b"echo leaked-$((1+1))\r");
        v.send_json(
            ty::REQUEST,
            json!({"req": 3, "op": "key", "handle": handle, "key": "Enter", "code": "Enter"}),
        );
        let got = v.read_until(|f| f.ty == ty::REPLY);
        assert_eq!(reply_to(&got, 3).unwrap()["error"]["code"], "read_only");
        type_in(&env, "printf 'watched-%s\\n' only");
        v.read_until_output("watched-only");
        let screen = env.termd_ops().capture("rpc-cli-worker", 50).unwrap();
        assert!(!screen.contains("leaked-2"), "typed text reached the terminal:\n{screen}");

        drop(v);
        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("screen's result");
    }

    // Over the bus, the way the phone types into another host's agent: the
    // host's input op applies a view's burst in order, its take resizes, and
    // closing the view puts the size back.
    #[test]
    fn a_view_types_into_another_hosts_agent_over_the_bus() {
        let _serial = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let mut env = TestEnv::setup_cli();
        crate::require_bus!(env.serve_as_h1());
        let dir = SockDir::new();
        let sock = dir.sock();
        let path = sock.to_string_lossy().into_owned();
        let before = term(&env);
        let (h, out, _err) = run_screen(&env, &["screen", "worker@h1", "--socket", &path]);

        let mut v = View::connect(&sock);
        assert_eq!(
            v.hello()["features"],
            json!([
                "raw",
                "key",
                "paste",
                "link_state",
                "take_if_vacant",
                "release",
                "transient_take",
                "lease_recall",
                "viewport",
                "owner_meta",
                "writer_meta"
            ])
        );
        // As own, with a size: a take, at once.
        v.send_json(
            ty::REQUEST,
            json!({"req": 1, "op": "subscribe", "id": "agent", "mode": "raw",
                "role": "own", "cols": 97, "rows": 27}),
        );
        let reply = v.read_json(ty::REPLY);
        assert_eq!((reply["ok"].as_bool(), reply["role"].as_str()), (Some(true), Some("own")), "{reply}");
        let handle = reply["handle"].as_u64().unwrap() as u32;
        let t = term(&env);
        assert_eq!((t.cols, t.rows, t.subscribers.own), (97, 27, 1));

        let got = type_burst(&mut v, handle, "remote");
        assert_eq!(reply_to(&got, 10).unwrap()["ok"], true);
        assert_eq!(reply_to(&got, 11).unwrap()["ok"], true);

        drop(v);
        eventually("the size from before the take", || {
            let t = term(&env);
            (t.cols, t.rows, t.subscribers.own) == (before.cols, before.rows, 0)
        });
        interrupt_until(|| h.is_finished());
        h.join().unwrap().expect("screen's result");
        assert_eq!(out.contents(), "");
    }

    // Defensive sanitization of remote `owner`, `writer`, and `role` (`reason`)
    // events in `check_event`: strips C0/DEL/C1/format/bidi, clips client names
    // to 128 UTF-8 bytes, preserves clean fields unchanged, rejects bad shapes.
    #[test]
    fn check_event_sanitizes_owner_writer_and_role_events() {
        let long_client = format!("rmuxai-input/\x1b]52;c;evil\x07\u{202e}{}", "a".repeat(200));
        let owner_raw = json!({
            "ev": "owner",
            "owner": {"conn": 4, "client": long_client, "transient": true, "extra": "drop"}
        })
        .to_string();
        let owner_clean = check_event(owner_raw.as_bytes(), 7).unwrap();
        let owner_v: Value = serde_json::from_slice(&owner_clean).unwrap();
        assert_eq!(owner_v["ev"], "owner");
        assert_eq!(owner_v["owner"]["conn"], 4);
        assert_eq!(owner_v["owner"]["transient"], true);
        assert!(owner_v["owner"].get("extra").is_none());
        let client = owner_v["owner"]["client"].as_str().unwrap();
        assert!(client.len() <= agent_termd::MAX_CLIENT_BYTES, "len={}", client.len());
        assert!(!client.contains('\x1b') && !client.contains('\x07') && !client.contains('\u{202e}'));

        let owner_null = check_event(br#"{"ev":"owner","owner":null}"#, 7).unwrap();
        let v: Value = serde_json::from_slice(&owner_null).unwrap();
        assert_eq!(v, json!({"ev": "owner", "owner": null}));
        assert!(parse_owner_event(&owner_null, 2).is_none());

        let owner_seq_raw = json!({
            "ev": "owner",
            "owner": {"conn": 12, "client": "rmuxai-input/laptop-2", "transient": false},
            "owner_seq": 5,
            "reason": "upgrade\x1b\u{202e}"
        })
        .to_string();
        let owner_seq_clean = check_event(owner_seq_raw.as_bytes(), 7).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&owner_seq_clean).unwrap(),
            json!({
                "ev": "owner",
                "owner": {"conn": 12, "client": "rmuxai-input/laptop-2", "transient": false},
                "owner_seq": 5,
                "reason": "upgrade"
            })
        );
        let parsed = parse_owner_event(&owner_seq_clean, 3).unwrap();
        assert_eq!(
            parsed,
            crate::cli::screen_input::ScreenOwnerObs {
                generation: 3,
                owner_seq: 5,
                conn: Some(12),
                transient: false,
                reason: Some("upgrade".into()),
            }
        );

        let writer_raw = json!({
            "ev": "writer",
            "writer": {"conn": 9, "client": "rmuxai-auto/send\n\r\u{0085}\u{2066}"}
        })
        .to_string();
        let writer_clean = check_event(writer_raw.as_bytes(), 7).unwrap();
        let writer_v: Value = serde_json::from_slice(&writer_clean).unwrap();
        assert_eq!(
            writer_v,
            json!({"ev": "writer", "writer": {"conn": 9, "client": "rmuxai-auto/send"}})
        );

        let role_upgrade =
            check_event(br#"{"ev":"role","role":"attach","reason":"upgrade"}"#, 7).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&role_upgrade).unwrap(),
            json!({"ev": "role", "role": "attach", "reason": "upgrade"})
        );
        let role_hostile_raw =
            json!({"ev": "role", "role": "attach", "reason": "take\x1b\u{202e}"}).to_string();
        let role_hostile = check_event(role_hostile_raw.as_bytes(), 7).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&role_hostile).unwrap(),
            json!({"ev": "role", "role": "attach", "reason": "take"})
        );
        let role_plain = check_event(br#"{"ev":"role","role":"own"}"#, 7).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&role_plain).unwrap(),
            json!({"ev": "role", "role": "own"})
        );

        // Malformed shapes are rejected.
        for bad in [
            r#"{"ev":"owner","owner":42}"#,
            r#"{"ev":"owner","owner":{"conn":"bad","client":"x","transient":true}}"#,
            r#"{"ev":"owner","owner":{"conn":1,"client":"x","transient":"yes"}}"#,
            r#"{"ev":"owner","owner":null,"owner_seq":"nope"}"#,
            r#"{"ev":"owner","owner":null,"reason":99}"#,
            r#"{"ev":"writer","writer":{"conn":1,"client":123}}"#,
            r#"{"ev":"role","role":"bogus"}"#,
            r#"{"ev":"role","role":"attach","reason":99}"#,
        ] {
            assert!(
                check_event(bad.as_bytes(), 7).is_err(),
                "expected rejection for {bad}"
            );
        }
    }

    // Single-view mode keeps legacy defaults on omitted `transient` (`true`)
    // and omitted `if_vacant` (`!force_take`), exposes `release` and `viewport`,
    // and returns structured `owned` with `owner` on explicit `if_vacant: true`.
    #[test]
    fn single_view_1_9_defaults_release_and_viewport() {
        let env = TestEnv::setup_cli();
        let dir = SockDir::new();
        let source = local_source(&env);
        let typing = local_typing(&env);
        let (stop, h) = serve_typing(&dir, source, Some(typing));
        let before = term(&env);
        let is_1_9 = {
            let (ns, _) = env.service().screen_target("worker").unwrap();
            let conn = g3d::Client::connect(&agent_termd::socket_path(&ns), "probe-sv").unwrap();
            conn.welcome.features.iter().any(|f| f == "transient_take")
        };

        let mut v1 = View::connect(&dir.sock());
        v1.hello();
        let rep1 = v1.subscribe(1, "attach");
        let handle = rep1["handle"].as_u64().unwrap() as u32;
        assert_eq!(v1.read().unwrap().ty, ty::EVENT);
        assert_eq!(v1.read().unwrap().ty, ty::REPAINT);

        // Omitted `transient` defaults to true in single-view!
        v1.send_json(
            ty::REQUEST,
            json!({"req": 2, "op": "take", "handle": handle, "cols": 96, "rows": 26}),
        );
        let got = v1.read_until(|f| f.ty == ty::REPLY && reply_to(std::slice::from_ref(f), 2).is_some());
        let r2 = reply_to(&got, 2).unwrap();
        assert_eq!((r2["ok"].as_bool(), r2["role"].as_str()), (Some(true), Some("own")), "{r2}");
        if is_1_9 {
            assert_eq!(r2["transient"], true, "{r2}");
            assert!(!r2["lease"].as_str().unwrap_or("").is_empty(), "{r2}");
        }

        // Second view calling `subscribe { role: "own", if_vacant: true }` gets
        // structured `owned` refusal (not silent downgrade).
        let mut v2 = View::connect(&dir.sock());
        v2.hello();
        v2.send_json(
            ty::REQUEST,
            json!({"req": 1, "op": "subscribe", "id": "agent", "mode": "raw",
                "role": "own", "if_vacant": true, "cols": 70, "rows": 20}),
        );
        let r_owned = v2.read_json(ty::REPLY);
        assert_eq!(r_owned["ok"], false, "{r_owned}");
        assert_eq!(r_owned["error"]["code"], "owned", "{r_owned}");
        if is_1_9 {
            assert_eq!(r_owned["error"]["owner"]["transient"], true, "{r_owned}");
            assert!(
                r_owned["error"]["owner"]["client"]
                    .as_str()
                    .unwrap_or("")
                    .starts_with("rmuxai-input/"),
                "{r_owned}"
            );
        }
        assert_eq!((term(&env).cols, term(&env).rows), (96, 26));
        drop(v2);

        // `viewport`: ok on 1.9, unsupported on 1.8.
        v1.send_json(
            ty::REQUEST,
            json!({"req": 3, "op": "viewport", "handle": handle, "cols": 120, "rows": 36}),
        );
        let got = v1.read_until(|f| f.ty == ty::REPLY && reply_to(std::slice::from_ref(f), 3).is_some());
        let r3 = reply_to(&got, 3).unwrap();
        if is_1_9 {
            assert_eq!(r3["ok"], true, "{r3}");
        } else {
            assert_eq!(r3["error"]["code"], "unsupported", "{r3}");
        }

        // `release` puts the previous size back in place.
        v1.send_json(
            ty::REQUEST,
            json!({"req": 4, "op": "release", "handle": handle}),
        );
        let got = v1.read_until(|f| f.ty == ty::REPLY && reply_to(std::slice::from_ref(f), 4).is_some());
        let r4 = reply_to(&got, 4).unwrap();
        assert_eq!(
            (r4["ok"].as_bool(), r4["role"].as_str(), r4["cols"].as_u64(), r4["rows"].as_u64()),
            (Some(true), Some("attach"), Some(u64::from(before.cols)), Some(u64::from(before.rows))),
            "{r4}"
        );
        assert_eq!((term(&env).cols, term(&env).rows, term(&env).subscribers.own), (before.cols, before.rows, 0));

        drop(v1);
        stop.store(true, Ordering::SeqCst);
        h.join().unwrap().unwrap();
    }

    // Single-view `agent screen --socket` (both local in-process relay and
    // remote over the bus) pushes `EVENT role` immediately from screen-stream
    // `EVENT owner` while the view is completely idle, keeps `watch` quiet,
    // and emits no duplicate `EVENT role` on client `take`/`send`/`release`.
    #[test]
    fn single_view_pushes_role_changes_while_idle_local_and_remote() {
        let _serial = INTERRUPT_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let mut env = TestEnv::setup_cli();
        let (ns, tid) = env.service().screen_target("worker").unwrap();
        let before = term(&env);

        fn run_scenario(sock: &Path, ns: &str, tid: &str, before: (u16, u16), label: &str) {
            let mut v = View::connect(sock);
            v.hello();
            let rep = v.subscribe(1, "attach");
            let handle = rep["handle"].as_u64().unwrap() as u32;
            assert_eq!(v.read().unwrap().ty, ty::EVENT); // link live
            assert_eq!(v.read().unwrap().ty, ty::REPAINT);

            // Concurrent watch view must never receive `EVENT role`.
            let mut vw = View::connect(sock);
            vw.hello();
            let _ = vw.subscribe(1, "watch");
            assert_eq!(vw.read().unwrap().ty, ty::EVENT);
            assert_eq!(vw.read().unwrap().ty, ty::REPAINT);

            let read_events_until_size = |view: &mut View, cols: u16, rows: u16| -> Vec<Value> {
                let mut evs = Vec::new();
                let frames = view.read_until(|f| {
                    f.ty == ty::EVENT
                        && serde_json::from_slice::<Value>(&f.payload).is_ok_and(|val| {
                            val["ev"] == "size"
                                && val["cols"].as_u64() == Some(u64::from(cols))
                                && val["rows"].as_u64() == Some(u64::from(rows))
                        })
                });
                for f in frames {
                    if f.ty == ty::EVENT
                        && let Ok(val) = serde_json::from_slice::<Value>(&f.payload)
                    {
                        evs.push(val);
                    }
                }
                evs
            };

            // Take durable ownership at 95x25, then stay completely idle.
            v.send_json(
                ty::REQUEST,
                json!({
                    "req": 2, "op": "take", "handle": handle,
                    "cols": 95, "rows": 25, "if_vacant": false, "transient": false
                }),
            );
            let got_take = v.read_until(|f| {
                f.ty == ty::REPLY && reply_to(std::slice::from_ref(f), 2).is_some()
            });
            assert_eq!(reply_to(&got_take, 2).unwrap()["ok"], true);
            let mut saw_size_95 = false;
            for f in &got_take {
                if f.ty == ty::EVENT
                    && let Ok(val) = serde_json::from_slice::<Value>(&f.payload)
                {
                    if val["ev"] == "size"
                        && val["cols"].as_u64() == Some(95)
                        && val["rows"].as_u64() == Some(25)
                    {
                        saw_size_95 = true;
                    }
                    assert_ne!(val["ev"], "role", "{label}: duplicate role on take: {val}");
                }
            }
            if !saw_size_95 {
                let evs = read_events_until_size(&mut v, 95, 25);
                assert!(
                    evs.iter().all(|e| e["ev"] != "role"),
                    "{label}: duplicate role after take: {evs:?}"
                );
            }

            // Foreign peer directly on termd takes transient ownership (100x30).
            let mut peer =
                g3d::Client::connect(&agent_termd::socket_path(ns), "sv-foreign").unwrap();
            let peer_conn = peer.welcome.conn.expect("t138 termd WELCOME.conn");
            let sub: g3d_wire::SubscribeReply = peer
                .request(g3d_wire::Op::Subscribe(g3d_wire::Subscribe {
                    id: tid.into(),
                    mode: g3d_wire::Mode::None,
                    role: g3d_wire::Role::Attach,
                    cols: None,
                    rows: None,
                    if_vacant: None,
                    transient: None,
                    lease: None,
                    flow: Some(g3d_wire::Flow::Lossy),
                    history_rows: Some(0),
                    viewport: None,
                    state_events: None,
                    suspended: None,
                    last_created_at: None,
                }))
                .unwrap();
            let _: g3d_wire::TakeReply = peer
                .request(g3d_wire::Op::Take(g3d_wire::Take {
                    handle: sub.handle,
                    cols: Some(100),
                    rows: Some(30),
                    if_vacant: Some(false),
                    transient: Some(true),
                    lease: None,
                    recall: Some(false),
                }))
                .unwrap();

            // Idle view receives `EVENT role attach` strictly BEFORE `EVENT owner(peer)` & `EVENT size`.
            let displaced = read_events_until_size(&mut v, 100, 30);
            let r_idx = displaced
                .iter()
                .position(|e| e["ev"] == "role" && e["role"] == "attach")
                .unwrap_or_else(|| panic!("{label}: missing EVENT role attach: {displaced:?}"));
            let o_idx = displaced
                .iter()
                .position(|e| {
                    e["ev"] == "owner" && e["owner"]["conn"].as_u64() == Some(peer_conn)
                })
                .unwrap_or_else(|| panic!("{label}: missing EVENT owner(peer): {displaced:?}"));
            assert!(
                r_idx < o_idx,
                "{label}: EVENT role attach must precede EVENT owner: {displaced:?}"
            );

            // Foreign peer leaves -> idle view immediately gets `EVENT role own` before `EVENT owner`.
            drop(peer);
            let reinstated = read_events_until_size(&mut v, 95, 25);
            let r_own = reinstated
                .iter()
                .position(|e| e["ev"] == "role" && e["role"] == "own")
                .unwrap_or_else(|| panic!("{label}: missing EVENT role own: {reinstated:?}"));
            let o_back = reinstated
                .iter()
                .position(|e| {
                    e["ev"] == "owner"
                        && e["owner"].is_object()
                        && e["owner"]["conn"].as_u64() != Some(peer_conn)
                })
                .unwrap_or_else(|| panic!("{label}: missing EVENT owner(us): {reinstated:?}"));
            assert!(
                r_own < o_back,
                "{label}: EVENT role own must precede EVENT owner: {reinstated:?}"
            );

            // Release restores `before` size cleanly with no duplicate `EVENT role`.
            v.send_json(
                ty::REQUEST,
                json!({
                    "req": 3, "op": "release", "handle": handle,
                    "restore": {"cols": before.0, "rows": before.1}
                }),
            );
            let got_rel =
                v.read_until(|f| f.ty == ty::REPLY && reply_to(std::slice::from_ref(f), 3).is_some());
            assert_eq!(reply_to(&got_rel, 3).unwrap()["ok"], true);
            for f in &got_rel {
                if f.ty == ty::EVENT
                    && let Ok(val) = serde_json::from_slice::<Value>(&f.payload)
                {
                    assert_ne!(val["ev"], "role", "{label}: duplicate role on release: {val}");
                }
            }

            // Watch view saw the same size changes and zero `EVENT role` frames.
            let w_evs = read_events_until_size(&mut vw, before.0, before.1);
            assert!(
                w_evs.iter().all(|e| e["ev"] != "role"),
                "{label}: watch view must not receive EVENT role: {w_evs:?}"
            );
            drop(vw);
            drop(v);
        }

        // 1. Local in-process relay (`LocalSource` + `LocalInput`).
        {
            let dir = SockDir::new();
            let (stop, h) = serve_typing(&dir, local_source(&env), Some(local_typing(&env)));
            run_scenario(&dir.sock(), &ns, &tid, (before.cols, before.rows), "local");
            stop.store(true, Ordering::SeqCst);
            h.join().unwrap().unwrap();
        }

        // 2. Remote over the bus (`RemoteSource` + `RemoteInput`).
        crate::require_bus!(env.serve_as_h1());
        {
            let dir = SockDir::new();
            let sock = dir.sock();
            let path = sock.to_string_lossy().into_owned();
            let (h, out, _err) = run_screen(&env, &["screen", "worker@h1", "--socket", &path]);
            run_scenario(&sock, &ns, &tid, (before.cols, before.rows), "remote");
            interrupt_until(|| h.is_finished());
            h.join().unwrap().expect("remote screen result");
            assert_eq!(out.contents(), "");
        }
    }
}
