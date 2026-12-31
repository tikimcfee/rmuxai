//! `agent task watch` and `agent wait --task` — zero-polling wait/stream for
//! fleet task transitions (`docs/TASKS.md`).
//!
//! Transport preference (zero polling, zero timers):
//! 1. Local `<bus_dir>/control.sock`: `events_subscribe` + `rpc` (`OP_TASKS`)
//!    multiplexed over one Unix socket driven by `poll(2)` + interrupt self-pipe.
//! 2. Fallback to `bus.sock`: `SubscribeKey::Put(subject_changed)` +
//!    `SubscribeKey::Alive(subject_alive)` with `Subscription::next_msg_ctx`
//!    (Condvar-backed) + `call_task_op`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::io::{Read as _, Write as _};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::str::FromStr as _;
use std::time::{Duration, Instant};

use agent_bus::{
    CHANGED_TASKS, Context, OP_TASKS, SubscribeKey, TaskAction, TaskItem, TaskListRequest,
    TaskReply, TaskRequest, TaskState, decode_changed_event, host_of_key, is_canceled,
    is_deadline_exceeded, is_no_bus, subject_alive, subject_changed, validate_host,
};
use agent_wire::{
    ControlClosingEvent, ControlEvent, ControlLine, ControlOp, ControlRequest, ControlResponse,
    KindedEvent, parse_control_line_bytes,
};
use anyhow::Context as _;
use clap::ArgAction;
use serde::{Deserialize, Serialize};

use super::bus_control::control_socket_path;
use super::command::{ArgRule, Def, Doc};
use super::exit::{self, ExitError};
use super::flags;
use super::remote::canonical_host;
use super::root::Ctx;
use super::signals::Interrupts;
use super::task_route::{call_task_list_timeout, call_task_op_timeout, clean_line};
use super::wait::WAIT_TIMEOUT_EXIT_CODE;

/// Bounds initial `bus.sock` subscription flush before taking the initial
/// snapshot so no event between subscribe and snapshot can be missed.
const SUBSCRIBE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Bounds each `control.sock` handshake / RPC reply when no shorter user
/// `--timeout` applies.
const CONTROL_RPC_TIMEOUT: Duration = Duration::from_secs(15);

/// Maximum incoming line length accepted from `control.sock` (matches server
/// 16 MiB frame cap).
const MAX_CONTROL_LINE_BYTES: usize = 16 * 1024 * 1024;

// `agent task watch`

pub const WATCH: Doc = Doc {
    use_line: "watch [id...]",
    short: "Block until a task transitions (or stream transitions with --follow)",
    long: r#"Watch subscribes to task-store change events over the bus (reusing
control.sock's events_subscribe when available, with no polling) and prints
matching task transitions.

Without --follow, watch exits 0 on the first matching transition (or
immediately if a matching task is already in one of the --state values,
unless --next is set). With --follow, it prints every matching transition
until Ctrl-C or --timeout.

Without --state, watch snapshots matching tasks at startup and waits for any
state transition (or newly created matching task). With --timeout, watch
exits 2 on timeout (matching `agent wait`).

--json prints one compact JSON object per matching transition (NDJSON)."#,
    example: r#"  agent task watch --source rmuxai --state done
  agent task watch --source rmuxai --state done,cancelled --follow
  agent task watch t1 --state done --timeout 30m
  agent task watch --parent t10 --state blocked --json"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct WatchArgs {
    #[arg(
        long = "id",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Watch only these task ID(s) (comma-separated or repeatable; may also be positional)"
    )]
    pub id: Vec<String>,
    #[arg(
        long = "source",
        alias = "repo",
        value_name = "string",
        default_value = "",
        help = "Filter by task source name"
    )]
    pub source: String,
    #[arg(
        long = "state",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Target state(s) to wait for, comma-separated (default: any state transition)"
    )]
    pub state: Vec<String>,
    #[arg(
        long = "parent",
        value_name = "string",
        default_value = "",
        help = "Filter by parent batch task ID"
    )]
    pub parent: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: auto-resolved)"
    )]
    pub store: String,
    #[arg(
        long = "next",
        help = "Ignore tasks already in --state at startup; wait for a new transition"
    )]
    pub next: bool,
    #[arg(
        long = "follow",
        help = "Keep printing matching transitions until Ctrl-C or --timeout"
    )]
    pub follow: bool,
    #[arg(
        long = "timeout",
        value_name = "duration",
        default_value = "0s",
        value_parser = flags::parse_duration,
        help = "Give up after this long and exit 2 (default: wait forever)"
    )]
    pub timeout: Duration,
    #[arg(long = "json", help = "Print each matching transition as compact JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn watch_def() -> Def {
    leaf!(WATCH, WatchArgs, run_watch)
}

/// Shared options executed by both `agent task watch` and `agent wait --task`.
#[derive(Debug, Clone, Default)]
pub(crate) struct TaskWatchOptions {
    pub ids: Vec<String>,
    pub source: String,
    pub parent_id: String,
    pub states: Vec<TaskState>,
    pub store: String,
    pub next: bool,
    pub follow: bool,
    /// When `ids.len() > 1` and `!follow`: wait until every named task ID
    /// reaches a target state (used by `agent wait --task A --task B` without `--any`).
    pub wait_all: bool,
    pub timeout: Duration,
    pub json: bool,
}

/// One emitted task transition printed by `agent task watch --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskWatchEvent {
    pub at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_state: Option<TaskState>,
    pub item: TaskItem,
}

pub fn run_watch(ctx: &Ctx, args: &WatchArgs) -> anyhow::Result<()> {
    let mut ids = Vec::new();
    for raw in args.args.iter().chain(args.id.iter()) {
        for part in raw.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() && !ids.iter().any(|x: &String| x.eq_ignore_ascii_case(trimmed))
            {
                ids.push(trimmed.to_string());
            }
        }
    }
    let states = parse_task_states(&args.state)?;
    if args.next && states.is_empty() {
        anyhow::bail!("--next requires --state <state[,state...]>");
    }
    let store = args.store.trim().to_string();
    if !store.is_empty() {
        validate_host(&store)?;
    }
    let opts = TaskWatchOptions {
        ids,
        source: args.source.trim().to_string(),
        parent_id: args.parent.trim().to_string(),
        states,
        store,
        next: args.next,
        follow: args.follow,
        wait_all: false,
        timeout: args.timeout,
        json: args.json,
    };
    run_task_watch(ctx, &opts)
}

/// Parses comma-separated `TaskState` values for `task watch --state` and `wait --task --for`.
pub(crate) fn parse_task_states(raw_list: &[String]) -> anyhow::Result<Vec<TaskState>> {
    let mut out = Vec::new();
    for raw in raw_list {
        for part in raw.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            let st = TaskState::from_str(trimmed)?;
            if !out.contains(&st) {
                out.push(st);
            }
        }
    }
    Ok(out)
}

/// Runs the zero-polling task transition watcher.
pub(crate) fn run_task_watch(ctx: &Ctx, opts: &TaskWatchOptions) -> anyhow::Result<()> {
    run_task_watch_inner(ctx, opts, None)
}

#[cfg(test)]
pub(crate) fn run_task_watch_with_ready(
    ctx: &Ctx,
    opts: &TaskWatchOptions,
    ready: std::sync::mpsc::Sender<()>,
) -> anyhow::Result<()> {
    run_task_watch_inner(ctx, opts, Some(ready))
}

pub(crate) fn connect_verified_control_sock(
    sock_path: &std::path::Path,
) -> std::io::Result<UnixStream> {
    rmux_ipc::check_socket_parent(sock_path, rmux_ipc::current_euid())?;
    let stream = UnixStream::connect(sock_path)?;
    if let Err(err) = rmux_ipc::verify_peer_euid(&stream) {
        let _ = stream.shutdown(std::net::Shutdown::Both);
        return Err(err);
    }
    Ok(stream)
}

fn log_control_sock_fallback_if_unexpected(sock_path: &std::path::Path, err: &std::io::Error) {
    if !matches!(
        err.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
    ) {
        eprintln!(
            "warning: skipping {} ({err}); falling back to bus.sock",
            sock_path.display()
        );
    }
}

fn run_task_watch_inner(
    ctx: &Ctx,
    opts: &TaskWatchOptions,
    ready: Option<std::sync::mpsc::Sender<()>>,
) -> anyhow::Result<()> {
    let deadline = (!opts.timeout.is_zero()).then(|| Instant::now() + opts.timeout);
    let interrupts = Interrupts::with_wake().context("installing interrupt wake pipe")?;
    let mut state = WatchState::new(opts);

    // Prefer local `control.sock` when available; otherwise fall back to `bus.sock`.
    let sock_path = control_socket_path(std::path::Path::new(&ctx.cfg().bus_dir()));
    match connect_verified_control_sock(&sock_path) {
        Ok(stream) => {
            return run_over_control_sock(
                ctx,
                opts,
                stream,
                &interrupts,
                deadline,
                &mut state,
                ready,
            );
        }
        Err(err) => log_control_sock_fallback_if_unexpected(&sock_path, &err),
    }

    run_over_bus_sock(ctx, opts, &interrupts, deadline, &mut state, ready)
}

enum WatchOutcome {
    Continue,
    Done,
}

struct WatchState<'a> {
    opts: &'a TaskWatchOptions,
    /// Last seen `(state, version)` per task ID.
    seen: HashMap<String, (TaskState, i64)>,
    /// Satisfied task IDs (lowercased) when `opts.wait_all && !opts.follow`.
    satisfied: HashSet<String>,
}

impl<'a> WatchState<'a> {
    fn new(opts: &'a TaskWatchOptions) -> Self {
        Self {
            opts,
            seen: HashMap::new(),
            satisfied: HashSet::new(),
        }
    }

    fn matches_filter(&self, item: &TaskItem) -> bool {
        if !self.opts.ids.is_empty()
            && !self
                .opts
                .ids
                .iter()
                .any(|id| id.eq_ignore_ascii_case(&item.id))
        {
            return false;
        }
        if !self.opts.source.is_empty() && !item.source.eq_ignore_ascii_case(&self.opts.source) {
            return false;
        }
        if !self.opts.parent_id.is_empty()
            && !item.parent_id.eq_ignore_ascii_case(&self.opts.parent_id)
        {
            return false;
        }
        true
    }

    fn wants_id(&self, id: &str) -> bool {
        self.opts.ids.is_empty()
            || self
                .opts
                .ids
                .iter()
                .any(|want| want.eq_ignore_ascii_case(id))
    }

    fn apply_initial(&mut self, ctx: &Ctx, items: Vec<TaskItem>) -> anyhow::Result<WatchOutcome> {
        for item in items {
            if !self.matches_filter(&item) {
                continue;
            }
            self.seen
                .insert(item.id.clone(), (item.state, item.version));
            if !self.opts.states.is_empty()
                && !self.opts.next
                && self.opts.states.contains(&item.state)
            {
                emit_event(ctx, self.opts.json, None, &item)?;
                if self.record_match(&item.id) {
                    return Ok(WatchOutcome::Done);
                }
            }
        }
        Ok(WatchOutcome::Continue)
    }

    fn apply_update(&mut self, ctx: &Ctx, item: TaskItem) -> anyhow::Result<WatchOutcome> {
        if !self.matches_filter(&item) {
            return Ok(WatchOutcome::Continue);
        }
        let prev = self.seen.get(&item.id).copied();
        self.seen
            .insert(item.id.clone(), (item.state, item.version));

        let transitioned = match prev {
            None => true,
            Some((prev_state, _)) => prev_state != item.state,
        };
        if !transitioned {
            return Ok(WatchOutcome::Continue);
        }
        if !self.opts.states.is_empty() && !self.opts.states.contains(&item.state) {
            return Ok(WatchOutcome::Continue);
        }
        let from_state = prev.map(|(s, _)| s);
        emit_event(ctx, self.opts.json, from_state, &item)?;
        if self.record_match(&item.id) {
            return Ok(WatchOutcome::Done);
        }
        Ok(WatchOutcome::Continue)
    }

    fn record_match(&mut self, id: &str) -> bool {
        if self.opts.follow {
            return false;
        }
        if self.opts.wait_all && self.opts.ids.len() > 1 {
            self.satisfied.insert(id.to_ascii_lowercase());
            self.satisfied.len() >= self.opts.ids.len()
        } else {
            true
        }
    }

    fn timeout_error(&self) -> anyhow::Error {
        let msg = if self.opts.ids.is_empty() {
            "timed out waiting for a matching task transition".to_string()
        } else {
            let remaining: Vec<&str> = self
                .opts
                .ids
                .iter()
                .filter(|id| !self.satisfied.contains(&id.to_ascii_lowercase()))
                .map(String::as_str)
                .collect();
            format!(
                "timed out waiting for task(s): {}",
                if remaining.is_empty() {
                    self.opts.ids.join(", ")
                } else {
                    remaining.join(", ")
                }
            )
        };
        ExitError::new(WAIT_TIMEOUT_EXIT_CODE, anyhow::anyhow!(msg)).into()
    }
}

fn emit_event(
    ctx: &Ctx,
    json: bool,
    from_state: Option<TaskState>,
    item: &TaskItem,
) -> anyhow::Result<()> {
    let at = agent_bus::time_now().format_rfc3339_nano();
    let line = if json {
        let ev = TaskWatchEvent {
            at,
            from_state,
            item: item.clone(),
        };
        serde_json::to_string(&ev).context("encoding task watch event")?
    } else {
        format_watch_line(from_state, item)
    };
    let mut out = ctx.out();
    writeln!(out, "{line}")?;
    out.flush()?;
    Ok(())
}

fn format_watch_line(from_state: Option<TaskState>, item: &TaskItem) -> String {
    let state_part = match from_state {
        Some(prev) if prev != item.state => format!("{} -> {}", prev.as_str(), item.state.as_str()),
        _ => item.state.as_str().to_string(),
    };
    let mut meta = Vec::new();
    if !item.source.trim().is_empty() {
        meta.push(clean_line(&item.source));
    }
    meta.push(format!("v{}", item.version));
    if !item.landed_rev.is_empty() {
        let short: String = item.landed_rev.chars().take(12).collect();
        meta.push(format!("landed {short}"));
    } else if !item.check_rev.is_empty() {
        let short: String = item.check_rev.chars().take(12).collect();
        meta.push(format!("check {short}"));
    }
    if !item.landed_rev.is_empty() && !item.target_hosts.is_empty() {
        meta.push(format!(
            "installs {}/{}",
            item.installed_hosts.len(),
            item.target_hosts.len()
        ));
    }
    let mut line = format!(
        "{}: {} ({})",
        clean_line(&item.id),
        state_part,
        meta.join(", ")
    );
    if !item.title.trim().is_empty() {
        let _ = write!(line, " {}", clean_line(&item.title));
    }
    line
}

fn list_request_for(opts: &TaskWatchOptions) -> TaskListRequest {
    let include_terminal = opts.states.is_empty()
        || opts
            .states
            .iter()
            .any(|s| matches!(s, TaskState::Done | TaskState::Cancelled));
    TaskListRequest {
        source: opts.source.clone(),
        parent_id: opts.parent_id.clone(),
        all: include_terminal,
        ..Default::default()
    }
}

// --- Primary transport: local `control.sock` (`events_subscribe` + `rpc`) ---

enum ControlFrame {
    Response(ControlResponse),
    Event(Box<ControlEvent>),
    Closing(ControlClosingEvent),
    UnknownEvent,
}

enum WriteOutcome {
    Done,
    TimedOut,
    Interrupted,
}

enum ReadOutcome {
    Frame(Box<ControlFrame>),
    TimedOut,
    Interrupted,
    Eof,
}

struct ControlClient {
    stream: UnixStream,
    read_buf: Vec<u8>,
    queued_events: VecDeque<ControlEvent>,
    next_id: u64,
}

impl ControlClient {
    fn new(stream: UnixStream) -> anyhow::Result<Self> {
        stream
            .set_nonblocking(true)
            .context("setting control.sock non-blocking")?;
        Ok(Self {
            stream,
            read_buf: Vec::new(),
            queued_events: VecDeque::new(),
            next_id: 1,
        })
    }

    fn write_all_until(
        &mut self,
        data: &[u8],
        deadline: Option<Instant>,
        interrupts: &Interrupts,
    ) -> anyhow::Result<WriteOutcome> {
        let sock_fd = self.stream.as_raw_fd();
        let mut written = 0usize;
        while written < data.len() {
            if interrupts.fired() {
                return Ok(WriteOutcome::Interrupted);
            }
            match self.stream.write(&data[written..]) {
                Ok(0) => anyhow::bail!("control.sock closed while writing request"),
                Ok(n) => written += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    match poll_two_fds(sock_fd, libc::POLLOUT, deadline, interrupts)? {
                        PollReady::Sock => continue,
                        PollReady::TimedOut => return Ok(WriteOutcome::TimedOut),
                        PollReady::Wake => return Ok(WriteOutcome::Interrupted),
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e).context("writing control.sock request"),
            }
        }
        Ok(WriteOutcome::Done)
    }

    fn read_frame_until(
        &mut self,
        deadline: Option<Instant>,
        interrupts: &Interrupts,
    ) -> anyhow::Result<ReadOutcome> {
        let sock_fd = self.stream.as_raw_fd();
        loop {
            if let Some(pos) = self.read_buf.iter().position(|&b| b == b'\n') {
                let mut line: Vec<u8> = self.read_buf.drain(..=pos).collect();
                if line.last() == Some(&b'\n') {
                    line.pop();
                }
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                if line.is_empty() {
                    continue;
                }
                return Ok(ReadOutcome::Frame(Box::new(parse_control_frame(&line)?)));
            }
            if interrupts.fired() {
                return Ok(ReadOutcome::Interrupted);
            }
            let mut chunk = [0u8; 8192];
            match self.stream.read(&mut chunk) {
                Ok(0) => {
                    if !self.read_buf.is_empty() {
                        let line = std::mem::take(&mut self.read_buf);
                        return Ok(ReadOutcome::Frame(Box::new(parse_control_frame(&line)?)));
                    }
                    return Ok(ReadOutcome::Eof);
                }
                Ok(n) => {
                    if self.read_buf.len() + n > MAX_CONTROL_LINE_BYTES {
                        anyhow::bail!("control.sock frame exceeded {MAX_CONTROL_LINE_BYTES} bytes");
                    }
                    self.read_buf.extend_from_slice(&chunk[..n]);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    match poll_two_fds(sock_fd, libc::POLLIN, deadline, interrupts)? {
                        PollReady::Sock => continue,
                        PollReady::Wake => return Ok(ReadOutcome::Interrupted),
                        PollReady::TimedOut => return Ok(ReadOutcome::TimedOut),
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e).context("reading from control.sock"),
            }
        }
    }

    fn send_op(
        &mut self,
        op: ControlOp,
        deadline: Option<Instant>,
        interrupts: &Interrupts,
    ) -> anyhow::Result<ControlResponse> {
        let id = self.next_id;
        self.next_id += 1;
        let req = ControlRequest { id, op };
        let mut wire = serde_json::to_vec(&req).context("encoding control.sock request")?;
        wire.push(b'\n');
        let rpc_deadline = match deadline {
            Some(d) => Some(d.min(Instant::now() + CONTROL_RPC_TIMEOUT)),
            None => Some(Instant::now() + CONTROL_RPC_TIMEOUT),
        };
        match self.write_all_until(&wire, rpc_deadline, interrupts)? {
            WriteOutcome::Done => {}
            WriteOutcome::TimedOut => {
                if let Some(d) = deadline
                    && Instant::now() >= d
                {
                    return Err(ExitError::new(
                        WAIT_TIMEOUT_EXIT_CODE,
                        anyhow::anyhow!("timed out writing request to control.sock"),
                    )
                    .into());
                }
                anyhow::bail!("timed out writing request to control.sock");
            }
            WriteOutcome::Interrupted => anyhow::bail!("interrupted"),
        }
        loop {
            match self.read_frame_until(rpc_deadline, interrupts)? {
                ReadOutcome::Frame(frame) => match *frame {
                    ControlFrame::Response(resp) if resp.id == id => return Ok(resp),
                    ControlFrame::Response(_) => continue,
                    ControlFrame::Event(ev) => self.queued_events.push_back(*ev),
                    ControlFrame::Closing(c) => {
                        anyhow::bail!(
                            "control.sock closed ({}): {}",
                            clean_line(&c.reason),
                            clean_line(&c.message)
                        );
                    }
                    ControlFrame::UnknownEvent => continue,
                },
                ReadOutcome::TimedOut => {
                    if let Some(d) = deadline
                        && Instant::now() >= d
                    {
                        return Err(ExitError::new(
                            WAIT_TIMEOUT_EXIT_CODE,
                            anyhow::anyhow!("timed out waiting for control.sock response"),
                        )
                        .into());
                    }
                    anyhow::bail!("timed out waiting for control.sock response");
                }
                ReadOutcome::Interrupted => anyhow::bail!("interrupted"),
                ReadOutcome::Eof => anyhow::bail!("control.sock closed unexpectedly"),
            }
        }
    }

    fn call_tasks(
        &mut self,
        target: &str,
        action: TaskAction,
        deadline: Option<Instant>,
        interrupts: &Interrupts,
    ) -> anyhow::Result<TaskReply> {
        let payload =
            serde_json::to_value(TaskRequest::new(action)).context("encoding tasks RPC payload")?;
        let resp = self.send_op(
            ControlOp::Rpc {
                target: target.to_string(),
                rpc: OP_TASKS.to_string(),
                payload: Some(payload),
            },
            deadline,
            interrupts,
        )?;
        if !resp.ok {
            anyhow::bail!("{}", clean_line(&resp.error));
        }
        let Some(raw) = resp.data else {
            anyhow::bail!("empty reply from control.sock tasks RPC");
        };
        serde_json::from_str::<TaskReply>(raw.get()).context("decoding tasks RPC reply")
    }

    fn next_event(
        &mut self,
        deadline: Option<Instant>,
        interrupts: &Interrupts,
    ) -> anyhow::Result<EventOutcome> {
        if let Some(ev) = self.queued_events.pop_front() {
            return Ok(EventOutcome::Event(Box::new(ev.event)));
        }
        loop {
            match self.read_frame_until(deadline, interrupts)? {
                ReadOutcome::Frame(frame) => match *frame {
                    ControlFrame::Event(ev) => return Ok(EventOutcome::Event(Box::new(ev.event))),
                    ControlFrame::Response(_) => continue,
                    ControlFrame::Closing(c) => {
                        return Err(anyhow::anyhow!(
                            "control.sock closed ({}): {}",
                            clean_line(&c.reason),
                            clean_line(&c.message)
                        ));
                    }
                    ControlFrame::UnknownEvent => continue,
                },
                ReadOutcome::TimedOut => return Ok(EventOutcome::TimedOut),
                ReadOutcome::Interrupted => return Ok(EventOutcome::Interrupted),
                ReadOutcome::Eof => {
                    return Err(anyhow::anyhow!("control.sock closed while watching tasks"));
                }
            }
        }
    }
}

enum EventOutcome {
    Event(Box<KindedEvent>),
    TimedOut,
    Interrupted,
}

fn parse_control_frame(line: &[u8]) -> anyhow::Result<ControlFrame> {
    match parse_control_line_bytes(line) {
        ControlLine::Reply(resp) => Ok(ControlFrame::Response(resp)),
        ControlLine::Event(ce) => Ok(ControlFrame::Event(ce)),
        ControlLine::Closing(c) => Ok(ControlFrame::Closing(c)),
        ControlLine::UnknownEvent(_) => Ok(ControlFrame::UnknownEvent),
        ControlLine::Other(why) => anyhow::bail!("parsing control.sock JSON line: {why}"),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PollReady {
    Sock,
    Wake,
    TimedOut,
}

fn poll_timeout_ms(deadline: Option<Instant>) -> libc::c_int {
    let Some(d) = deadline else {
        return -1;
    };
    let Some(rem) = d.checked_duration_since(Instant::now()) else {
        return 0;
    };
    let ms = rem.as_millis();
    if ms == 0 {
        1
    } else if ms > i32::MAX as u128 {
        i32::MAX
    } else {
        ms as libc::c_int
    }
}

/// Blocks in `poll(2)` until `fd` is readable/closed/errored, retrying on
/// `EINTR` (e.g. `SIGWINCH`) so terminal resizes never cancel a bus watch.
fn poll_fd_until_ready(fd: libc::c_int) {
    let mut pfd = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        pfd.revents = 0;
        // SAFETY: single valid pollfd entry.
        let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
        if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        break;
    }
}

fn poll_two_fds(
    sock_fd: libc::c_int,
    sock_events: libc::c_short,
    deadline: Option<Instant>,
    interrupts: &Interrupts,
) -> anyhow::Result<PollReady> {
    let wake_fd = interrupts.wake_fd();
    let mut fds = [
        libc::pollfd {
            fd: sock_fd,
            events: sock_events,
            revents: 0,
        },
        libc::pollfd {
            fd: wake_fd.unwrap_or(-1),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let nfds: libc::nfds_t = if wake_fd.is_some() { 2 } else { 1 };
    loop {
        if interrupts.fired() {
            return Ok(PollReady::Wake);
        }
        let timeout_ms = poll_timeout_ms(deadline);
        if timeout_ms == 0 {
            return Ok(PollReady::TimedOut);
        }
        fds[0].revents = 0;
        fds[1].revents = 0;
        // SAFETY: `fds` points to `nfds` valid `pollfd` entries.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), nfds, timeout_ms) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                if interrupts.fired() {
                    return Ok(PollReady::Wake);
                }
                continue;
            }
            return Err(err).context("poll(2) on control.sock");
        }
        if rc == 0 {
            return Ok(PollReady::TimedOut);
        }
        if nfds == 2 && (fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
            return Ok(PollReady::Wake);
        }
        if (fds[0].revents & (sock_events | libc::POLLHUP | libc::POLLERR)) != 0 {
            return Ok(PollReady::Sock);
        }
    }
}

fn fetch_items_control(
    client: &mut ControlClient,
    target: &str,
    opts: &TaskWatchOptions,
    deadline: Option<Instant>,
    interrupts: &Interrupts,
) -> anyhow::Result<Vec<TaskItem>> {
    if !opts.ids.is_empty() {
        let mut items = Vec::with_capacity(opts.ids.len());
        for id in &opts.ids {
            match client.call_tasks(
                target,
                TaskAction::Show { id: id.clone() },
                deadline,
                interrupts,
            )? {
                TaskReply::Detail(d) => items.push(d.item),
                other => anyhow::bail!("unexpected task show reply for {id}: {other:?}"),
            }
        }
        return Ok(items);
    }
    match client.call_tasks(
        target,
        TaskAction::List(list_request_for(opts)),
        deadline,
        interrupts,
    )? {
        TaskReply::Items(items) => Ok(items),
        other => anyhow::bail!("unexpected task list reply: {other:?}"),
    }
}

fn run_over_control_sock(
    ctx: &Ctx,
    opts: &TaskWatchOptions,
    stream: UnixStream,
    interrupts: &Interrupts,
    deadline: Option<Instant>,
    state: &mut WatchState<'_>,
    ready: Option<std::sync::mpsc::Sender<()>>,
) -> anyhow::Result<()> {
    let mut client = ControlClient::new(stream)?;
    let hello = client.send_op(
        ControlOp::Hello {
            client: "agent-task-watch".to_string(),
        },
        deadline,
        interrupts,
    )?;
    if !hello.ok {
        anyhow::bail!("control.sock hello failed: {}", clean_line(&hello.error));
    }

    let (rpc_target, sub_hosts) = if opts.store.is_empty() {
        ("tasks".to_string(), Vec::new())
    } else {
        let canon = canonical_host(ctx, &opts.store);
        (canon.clone(), vec![canon])
    };

    // Subscribe BEFORE taking the initial snapshot so zero transitions are lost.
    let sub_resp = client.send_op(
        ControlOp::EventsSubscribe { hosts: sub_hosts },
        deadline,
        interrupts,
    )?;
    if !sub_resp.ok {
        anyhow::bail!(
            "control.sock events_subscribe failed: {}",
            clean_line(&sub_resp.error)
        );
    }

    let initial = fetch_items_control(&mut client, &rpc_target, opts, deadline, interrupts)?;
    if matches!(state.apply_initial(ctx, initial)?, WatchOutcome::Done) {
        if let Some(tx) = ready {
            let _ = tx.send(());
        }
        return Ok(());
    }
    if let Some(tx) = ready {
        let _ = tx.send(());
    }

    loop {
        if interrupts.fired() {
            return Ok(());
        }
        match client.next_event(deadline, interrupts)? {
            EventOutcome::Interrupted => return Ok(()),
            EventOutcome::TimedOut => return Err(state.timeout_error()),
            EventOutcome::Event(ev) => match *ev {
                KindedEvent::Changed(c) if c.what == CHANGED_TASKS => {
                    if !c.id.is_empty() {
                        if !state.wants_id(&c.id) {
                            continue;
                        }
                        match client.call_tasks(
                            &rpc_target,
                            TaskAction::Show { id: c.id.clone() },
                            deadline,
                            interrupts,
                        ) {
                            Ok(TaskReply::Detail(d)) => {
                                if matches!(state.apply_update(ctx, d.item)?, WatchOutcome::Done) {
                                    return Ok(());
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                if interrupts.fired() {
                                    return Ok(());
                                }
                                if exit::exit_code(&e) == WAIT_TIMEOUT_EXIT_CODE {
                                    return Err(e);
                                }
                            }
                        }
                    } else {
                        let items = match fetch_items_control(
                            &mut client,
                            &rpc_target,
                            opts,
                            deadline,
                            interrupts,
                        ) {
                            Ok(items) => items,
                            Err(_) if interrupts.fired() => return Ok(()),
                            Err(e) => return Err(e),
                        };
                        for item in items {
                            if matches!(state.apply_update(ctx, item)?, WatchOutcome::Done) {
                                return Ok(());
                            }
                        }
                    }
                }
                KindedEvent::Connected { reason, .. }
                    if matches!(reason.as_str(), "reconnected" | "dropped") =>
                {
                    match fetch_items_control(&mut client, &rpc_target, opts, deadline, interrupts)
                    {
                        Ok(items) => {
                            for item in items {
                                if matches!(state.apply_update(ctx, item)?, WatchOutcome::Done) {
                                    return Ok(());
                                }
                            }
                        }
                        Err(e) => {
                            if interrupts.fired() {
                                return Ok(());
                            }
                            if exit::exit_code(&e) == WAIT_TIMEOUT_EXIT_CODE {
                                return Err(e);
                            }
                            // On reconnect, `serves/tasks` liveliness may not have propagated
                            // yet; wait for the subsequent `KindedEvent::Alive { up: true }` resync.
                        }
                    }
                }
                KindedEvent::Alive { up: true, .. } => {
                    match fetch_items_control(&mut client, &rpc_target, opts, deadline, interrupts)
                    {
                        Ok(items) => {
                            for item in items {
                                if matches!(state.apply_update(ctx, item)?, WatchOutcome::Done) {
                                    return Ok(());
                                }
                            }
                        }
                        Err(e) => {
                            if interrupts.fired() {
                                return Ok(());
                            }
                            if exit::exit_code(&e) == WAIT_TIMEOUT_EXIT_CODE {
                                return Err(e);
                            }
                        }
                    }
                }
                _ => {}
            },
        }
    }
}

// --- Fallback transport: `bus.sock` (`SubscribeKey::Put(changed)` + `call_task_op`) ---

fn bus_rpc_timeout(deadline: Option<Instant>) -> Result<Duration, ExitError> {
    match deadline {
        Some(d) => match d.checked_duration_since(Instant::now()) {
            Some(rem) if !rem.is_zero() => Ok(rem.min(CONTROL_RPC_TIMEOUT)),
            _ => Err(ExitError::new(
                WAIT_TIMEOUT_EXIT_CODE,
                anyhow::anyhow!("timed out waiting for task store reply"),
            )),
        },
        None => Ok(CONTROL_RPC_TIMEOUT),
    }
}

fn fetch_items_bus(
    ctx: &Ctx,
    opts: &TaskWatchOptions,
    deadline: Option<Instant>,
) -> anyhow::Result<Vec<TaskItem>> {
    let map_timeout = |e: anyhow::Error| -> anyhow::Error {
        if deadline.is_some_and(|d| Instant::now() >= d) {
            ExitError::new(WAIT_TIMEOUT_EXIT_CODE, e).into()
        } else {
            e
        }
    };
    if !opts.ids.is_empty() {
        let mut items = Vec::with_capacity(opts.ids.len());
        for id in &opts.ids {
            let timeout = bus_rpc_timeout(deadline)?;
            match call_task_op_timeout(
                ctx,
                &opts.store,
                Some(id),
                TaskAction::Show { id: id.clone() },
                None,
                timeout,
            )
            .map_err(map_timeout)?
            {
                TaskReply::Detail(d) => items.push(d.item),
                other => anyhow::bail!("unexpected task show reply for {id}: {other:?}"),
            }
        }
        return Ok(items);
    }
    let timeout = bus_rpc_timeout(deadline)?;
    call_task_list_timeout(ctx, &opts.store, list_request_for(opts), timeout).map_err(map_timeout)
}

fn run_over_bus_sock(
    ctx: &Ctx,
    opts: &TaskWatchOptions,
    interrupts: &Interrupts,
    deadline: Option<Instant>,
    state: &mut WatchState<'_>,
    ready: Option<std::sync::mpsc::Sender<()>>,
) -> anyhow::Result<()> {
    let nc = ctx.bus_connect().map_err(|e| {
        if is_no_bus(&e) {
            anyhow::anyhow!(
                "watching tasks needs a running agent bus (start one with `agent bus start`)"
            )
        } else {
            e.context("connecting to the agent bus for task watch")
        }
    })?;

    let host_pat = if opts.store.is_empty() {
        "*".to_string()
    } else {
        canonical_host(ctx, &opts.store)
    };
    let keys = [
        SubscribeKey::Put(subject_changed(&host_pat)),
        SubscribeKey::Alive(subject_alive(&host_pat)),
    ];
    let mut sub = nc
        .subscribe_keys(&keys)
        .context("subscribing to task change events on the bus")?;
    let flush_timeout = match deadline {
        Some(d) => match d.checked_duration_since(Instant::now()) {
            Some(rem) if !rem.is_zero() => rem.min(SUBSCRIBE_FLUSH_TIMEOUT),
            _ => {
                let _ = sub.unsubscribe();
                nc.close();
                return Err(state.timeout_error());
            }
        },
        None => SUBSCRIBE_FLUSH_TIMEOUT,
    };
    let _ = nc.flush_timeout(flush_timeout);

    // Subscribe BEFORE taking the initial snapshot so zero transitions are lost.
    let initial = fetch_items_bus(ctx, opts, deadline)?;
    if matches!(state.apply_initial(ctx, initial)?, WatchOutcome::Done) {
        if let Some(tx) = ready {
            let _ = tx.send(());
        }
        let _ = sub.unsubscribe();
        nc.close();
        return Ok(());
    }
    if let Some(tx) = ready {
        let _ = tx.send(());
    }

    let (watch_ctx, cancel) = match deadline {
        Some(d) => {
            let rem = d.saturating_duration_since(Instant::now());
            Context::with_timeout(&Context::background(), rem)
        }
        None => Context::with_cancel(&Context::background()),
    };

    // Bridge interrupt self-pipe into `watch_ctx` cancellation with zero polling.
    let cancel_thread = interrupts.wake_fd().map(|wake_rd| {
        let cancel_cl = cancel.clone();
        std::thread::spawn(move || {
            poll_fd_until_ready(wake_rd);
            cancel_cl.cancel();
        })
    });

    let res = (|| -> anyhow::Result<()> {
        loop {
            if interrupts.fired() {
                return Ok(());
            }
            let msg = match sub.next_msg_ctx(&watch_ctx) {
                Ok(m) => m,
                Err(e) if is_deadline_exceeded(&e) => {
                    return Err(state.timeout_error());
                }
                Err(e) if is_canceled(&e) => {
                    if interrupts.fired() {
                        return Ok(());
                    }
                    if let Some(d) = deadline
                        && Instant::now() >= d
                    {
                        return Err(state.timeout_error());
                    }
                    return Ok(());
                }
                Err(e) => {
                    return Err(e.context("bus task watch subscription closed"));
                }
            };

            if sub.take_dropped() {
                match fetch_items_bus(ctx, opts, deadline) {
                    Ok(items) => {
                        for item in items {
                            if matches!(state.apply_update(ctx, item)?, WatchOutcome::Done) {
                                return Ok(());
                            }
                        }
                    }
                    Err(e) if exit::exit_code(&e) == WAIT_TIMEOUT_EXIT_CODE => return Err(e),
                    Err(_) => {}
                }
            }

            if !host_of_key(&msg.subject, "alive").is_empty() {
                if !msg.is_delete() {
                    match fetch_items_bus(ctx, opts, deadline) {
                        Ok(items) => {
                            for item in items {
                                if matches!(state.apply_update(ctx, item)?, WatchOutcome::Done) {
                                    return Ok(());
                                }
                            }
                        }
                        Err(e) if exit::exit_code(&e) == WAIT_TIMEOUT_EXIT_CODE => return Err(e),
                        Err(_) => {}
                    }
                }
                continue;
            }
            if msg.is_delete() || host_of_key(&msg.subject, "changed").is_empty() {
                continue;
            }
            let Ok(ev) = decode_changed_event(&msg) else {
                continue;
            };
            if ev.what != CHANGED_TASKS {
                continue;
            }
            if !ev.id.is_empty() {
                if !state.wants_id(&ev.id) {
                    continue;
                }
                let timeout = bus_rpc_timeout(deadline)?;
                match call_task_op_timeout(
                    ctx,
                    &opts.store,
                    Some(&ev.id),
                    TaskAction::Show { id: ev.id.clone() },
                    None,
                    timeout,
                ) {
                    Ok(TaskReply::Detail(d)) => {
                        if matches!(state.apply_update(ctx, d.item)?, WatchOutcome::Done) {
                            return Ok(());
                        }
                    }
                    Ok(_) => {}
                    Err(e) if deadline.is_some_and(|d| Instant::now() >= d) => {
                        return Err(ExitError::new(WAIT_TIMEOUT_EXIT_CODE, e).into());
                    }
                    Err(_) => {}
                }
            } else {
                let items = fetch_items_bus(ctx, opts, deadline)?;
                for item in items {
                    if matches!(state.apply_update(ctx, item)?, WatchOutcome::Done) {
                        return Ok(());
                    }
                }
            }
        }
    })();

    cancel.cancel();
    if let Some(wr) = interrupts.wake_write_fd() {
        let byte: u8 = 1;
        // SAFETY: wakes the helper poll thread cleanly so join never blocks.
        let _ = unsafe { libc::write(wr, (&byte as *const u8).cast(), 1) };
    }
    if let Some(t) = cancel_thread {
        let _ = t.join();
    }
    let _ = sub.unsubscribe();
    nc.close();
    res
}

/// What a task event says changed, for a subscriber that reads the items
/// again itself (the index watcher's work feed).
#[cfg(any(target_os = "linux", target_os = "macos", test))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TaskChange {
    /// This item changed.
    Id(String),
    /// Any item may have changed: the subscription just started, the bus
    /// reconnected or dropped events, a host came back, or an event named
    /// no item.
    All,
}

/// Follows task-store change events on the same transport as `agent task
/// watch` (control.sock's `events_subscribe`, else bus.sock's subscription;
/// no polling, no timers), handing each to `on`: [`TaskChange::All`] first,
/// once subscribed. Returns when the transport ends or `on` says to stop
/// (false), or `cancel` (a descriptor the caller keeps open) becomes
/// readable; an error when it can't subscribe or the link breaks. It never
/// installs signal handlers: Ctrl-C still ends the process that runs it.
#[cfg(any(target_os = "linux", target_os = "macos", test))]
pub(crate) fn follow_task_changes(
    control_sock: &std::path::Path,
    connect: &super::root::BusConnector,
    cancel: libc::c_int,
    on: &mut dyn FnMut(TaskChange) -> bool,
) -> anyhow::Result<()> {
    match connect_verified_control_sock(control_sock) {
        Ok(stream) => return follow_over_control_sock(stream, cancel, on),
        Err(err) => log_control_sock_fallback_if_unexpected(control_sock, &err),
    }
    follow_over_bus_sock(connect, cancel, on)
}

#[cfg(any(target_os = "linux", target_os = "macos", test))]
fn follow_over_control_sock(
    stream: UnixStream,
    cancel: libc::c_int,
    on: &mut dyn FnMut(TaskChange) -> bool,
) -> anyhow::Result<()> {
    let interrupts = Interrupts::inert(Some(cancel));
    let mut client = ControlClient::new(stream)?;
    let hello = client.send_op(
        ControlOp::Hello {
            client: "agent-index-watch".to_string(),
        },
        None,
        &interrupts,
    )?;
    if !hello.ok {
        anyhow::bail!("control.sock hello failed: {}", clean_line(&hello.error));
    }
    let sub = client.send_op(
        ControlOp::EventsSubscribe { hosts: Vec::new() },
        None,
        &interrupts,
    )?;
    if !sub.ok {
        anyhow::bail!(
            "control.sock events_subscribe failed: {}",
            clean_line(&sub.error)
        );
    }
    if !on(TaskChange::All) {
        return Ok(());
    }
    loop {
        let ev = match client.next_event(None, &interrupts)? {
            EventOutcome::Event(ev) => ev,
            EventOutcome::Interrupted | EventOutcome::TimedOut => return Ok(()),
        };
        let change = match *ev {
            KindedEvent::Changed(c) if c.what == CHANGED_TASKS => {
                if c.id.is_empty() {
                    TaskChange::All
                } else {
                    TaskChange::Id(c.id)
                }
            }
            KindedEvent::Connected { reason, .. }
                if matches!(reason.as_str(), "reconnected" | "dropped") =>
            {
                TaskChange::All
            }
            KindedEvent::Alive { up: true, .. } => TaskChange::All,
            _ => continue,
        };
        if !on(change) {
            return Ok(());
        }
    }
}

/// Cancels `cancel_fn` once `cancel` is readable, on a thread that ends then
/// or when the returned descriptor is dropped (its pipe closes); join it
/// after dropping that.
#[cfg(any(target_os = "linux", target_os = "macos", test))]
fn cancel_when_readable(
    cancel: libc::c_int,
    cancel_fn: agent_bus::CancelFn,
) -> anyhow::Result<(std::os::fd::OwnedFd, std::thread::JoinHandle<()>)> {
    let (done_rd, done_wr) =
        super::signals::nonblocking_pipe().context("making the feed's cancel pipe")?;
    let handle = std::thread::spawn(move || {
        let mut fds = [
            libc::pollfd {
                fd: cancel,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: done_rd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        loop {
            fds[0].revents = 0;
            fds[1].revents = 0;
            // SAFETY: two valid pollfd entries; both descriptors outlive the call.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) };
            if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if fds[0].revents != 0 {
            cancel_fn.cancel();
        }
    });
    Ok((done_wr, handle))
}

#[cfg(any(target_os = "linux", target_os = "macos", test))]
fn follow_over_bus_sock(
    connect: &super::root::BusConnector,
    cancel: libc::c_int,
    on: &mut dyn FnMut(TaskChange) -> bool,
) -> anyhow::Result<()> {
    let nc = connect().context("connecting to the agent bus for task events")?;
    let keys = [
        SubscribeKey::Put(subject_changed("*")),
        SubscribeKey::Alive(subject_alive("*")),
    ];
    let mut sub = match nc.subscribe_keys(&keys) {
        Ok(s) => s,
        Err(e) => {
            nc.close();
            return Err(e.context("subscribing to task change events on the bus"));
        }
    };
    let _ = nc.flush_timeout(SUBSCRIBE_FLUSH_TIMEOUT);
    let (watch_ctx, cancel_fn) = Context::with_cancel(&Context::background());
    let (done, canceller) = match cancel_when_readable(cancel, cancel_fn) {
        Ok(c) => c,
        Err(e) => {
            let _ = sub.unsubscribe();
            nc.close();
            return Err(e);
        }
    };
    let res = (|| -> anyhow::Result<()> {
        if !on(TaskChange::All) {
            return Ok(());
        }
        loop {
            let msg = match sub.next_msg_ctx(&watch_ctx) {
                Ok(m) => m,
                // Cancelled: the watcher is stopping.
                Err(e) if is_canceled(&e) => return Ok(()),
                Err(e) => return Err(e.context("the bus's task event subscription closed")),
            };
            if sub.take_dropped() && !on(TaskChange::All) {
                return Ok(());
            }
            if !host_of_key(&msg.subject, "alive").is_empty() {
                if !msg.is_delete() && !on(TaskChange::All) {
                    return Ok(());
                }
                continue;
            }
            if msg.is_delete() || host_of_key(&msg.subject, "changed").is_empty() {
                continue;
            }
            let Ok(ev) = decode_changed_event(&msg) else {
                continue;
            };
            if ev.what != CHANGED_TASKS {
                continue;
            }
            let change = if ev.id.is_empty() {
                TaskChange::All
            } else {
                TaskChange::Id(ev.id)
            };
            if !on(change) {
                return Ok(());
            }
        }
    })();
    drop(done);
    let _ = canceller.join();
    let _ = sub.unsubscribe();
    nc.close();
    res
}

#[cfg(test)]
#[path = "task_watch_test.rs"]
mod task_watch_test;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_task_states_deduplicates_and_validates() {
        let parsed = parse_task_states(&["done,active".to_string(), "done".to_string()]).unwrap();
        assert_eq!(parsed, vec![TaskState::Done, TaskState::Active]);
        assert!(parse_task_states(&["idle".to_string()]).is_err());
    }

    #[test]
    fn format_watch_line_shows_transition_and_metadata() {
        let item = TaskItem {
            id: "hub-t5".into(),
            title: "Ship batch".into(),
            source: "rmuxai".into(),
            state: TaskState::Active,
            version: 4,
            check_rev: "abcdef0123456789abcdef0123456789abcdef01".into(),
            ..Default::default()
        };
        let line = format_watch_line(Some(TaskState::Open), &item);
        assert_eq!(
            line,
            "hub-t5: open -> active (rmuxai, v4, check abcdef012345) Ship batch"
        );
        let initial = format_watch_line(None, &item);
        assert_eq!(
            initial,
            "hub-t5: active (rmuxai, v4, check abcdef012345) Ship batch"
        );
    }

    #[test]
    fn format_watch_line_shows_landed_rev_and_installs() {
        let item = TaskItem {
            id: "hub-t6".into(),
            source: "rmuxai".into(),
            state: TaskState::Done,
            version: 7,
            check_rev: "1111111111111111111111111111111111111111".into(),
            landed_rev: "abcdef0123456789abcdef0123456789abcdef01".into(),
            target_hosts: vec!["alpha".into(), "beta".into()],
            installed_hosts: vec!["alpha".into()],
            ..Default::default()
        };
        let line = format_watch_line(Some(TaskState::Active), &item);
        assert_eq!(
            line,
            "hub-t6: active -> done (rmuxai, v7, landed abcdef012345, installs 1/2)"
        );
    }

    #[test]
    fn connect_verified_control_sock_rejects_unsafe_parent_dir() {
        use std::os::unix::fs::PermissionsExt as _;
        use std::os::unix::net::UnixListener;

        let dir = tempfile::tempdir().expect("tempdir");
        let unsafe_bus = dir.path().join("bus");
        std::fs::create_dir(&unsafe_bus).expect("mkdir");
        let sock = unsafe_bus.join("control.sock");
        let _listener = UnixListener::bind(&sock).expect("bind");
        std::fs::set_permissions(&unsafe_bus, std::fs::Permissions::from_mode(0o755))
            .expect("chmod 0755");

        let err = connect_verified_control_sock(&sock)
            .expect_err("0755 control.sock parent must be rejected");
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied, "{err}");

        // Tightening to 0700 lets same-UID peer verification succeed.
        std::fs::set_permissions(&unsafe_bus, std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
        assert!(connect_verified_control_sock(&sock).is_ok());
    }
}
