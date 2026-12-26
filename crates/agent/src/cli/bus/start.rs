//! `agent bus start`, session launch helpers, [`BusLogMark`], and `run_bus_in`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use agent_base::gostd::filepath;
use agent_base::util::shell_quote;
use clap::ArgAction;

use crate::cli::bus_control;
use crate::cli::bus_identity::{
    BusOpsSource, BusSettings, bus_settings_path, check_bus_settings_from,
    clean_parsed_remote_ops, load_bus_settings, parse_dp_gso_value,
    parse_non_agent_namespaces_value, parse_task_store_value, save_bus_settings, validate_dp_port,
    warn_practice_store_missing_op, warn_task_store_missing_op,
};
use crate::cli::bus_service;
use crate::cli::bus_stream;
use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

use super::bus_session;
use super::connect::query_bus;
use super::proc::bus_runs_in;
use super::status::bus_status;
use super::waiter::{
    BUS_EXITED_ECHO, BusStartWaiter, BusWait, BusWaitTiming, bus_exited_markers, look_for_bus,
    wait_for_bus,
};

// `agent bus start`

pub const BUS_START: Doc = Doc {
    use_line: "start",
    short: "Start the bus in the background (session rmux-bus)",
    long: r#"Start runs the bus in background session rmux-bus.

It saves the --listen, --remote-ops, --task-store and
--non-agent-namespaces it starts with (in bus/settings.json), and a
later start without them uses the saved ones: on the hub, agent bus
start after a reboot listens for peers again, and peers may call the
same ops. The task store role (--task-store on|off) defaults to on when
--listen is set (the hub) and off on leaves. Non-agent termd namespaces
(--non-agent-namespaces on|off: rs-stage, default, etc. over
stream) default to on; agents is always served. A flag given
changes just that setting, and is saved. agent bus restart takes the
same flags."#,
    example: r#"  agent bus start
  agent bus start --listen 0.0.0.0:7422   # on the hub, once; saved after
  agent bus start --task-store on         # serve the fleet task store on this host
  agent bus start --non-agent-namespaces off  # serve only the agents namespace over stream
  agent bus start --remote-ops status,capture,send,respond,logs,fleet,manage,roster,state   # narrowed: no keys, spawn, resume or cleanup"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus start`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusStartArgs {
    #[arg(
        long = "listen",
        value_name = "string",
        default_value = "",
        help = "Accept peer links on this address (makes this host the hub), e.g. 0.0.0.0:7422"
    )]
    pub listen: String,
    #[arg(
        long = "remote-ops",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        default_values = [agent_bus::REMOTE_OPS_DEFAULT],
        help = "Ops peers may call on this host: default, all, or an explicit list",
    )]
    pub remote_ops: Vec<String>,
    #[arg(
        long = "task-store",
        value_name = "string",
        default_value = "",
        help = "Serve the fleet task store role: on or off (default: on when --listen is set, off otherwise)"
    )]
    pub task_store: String,
    #[arg(
        long = "non-agent-namespaces",
        value_name = "string",
        default_value = "",
        help = "Serve non-agent termd namespaces (rs-stage, default, etc.) over stream: on or off (default: on)"
    )]
    pub non_agent_namespaces: String,
    #[arg(
        long = "dp-listen",
        value_name = "string",
        default_value = "",
        help = "Accept Data Plane QUIC links on this UDP address (hub), e.g. 0.0.0.0:7423"
    )]
    pub dp_listen: String,
    #[arg(
        long = "dp-port",
        value_name = "int",
        default_value_t = agent_bus::dp::DEFAULT_DP_PORT,
        help = "Default Data Plane UDP port for dialing the hub"
    )]
    pub dp_port: u16,
    #[arg(
        long = "dp-edge",
        help = "Use tight-RAM Data Plane flow-control budgets for edge devices"
    )]
    pub dp_edge: bool,
    #[arg(
        long = "dp-gso",
        value_name = "string",
        default_value = "auto",
        help = "Data Plane UDP GSO mode: auto, on, or off"
    )]
    pub dp_gso: String,
    #[arg(
        long = "dp-disabled",
        help = "Disable the QUIC Data Plane (use Zenoh BusStream only)"
    )]
    pub dp_disabled: bool,
    /// The positional arguments, checked against BUS_START.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

impl Default for BusStartArgs {
    fn default() -> Self {
        Self {
            listen: String::new(),
            remote_ops: Vec::new(),
            task_store: String::new(),
            non_agent_namespaces: String::new(),
            dp_listen: String::new(),
            dp_port: agent_bus::dp::DEFAULT_DP_PORT,
            dp_edge: false,
            dp_gso: "auto".to_string(),
            dp_disabled: false,
            args: Vec::new(),
        }
    }
}

pub fn bus_start_def() -> Def {
    leaf!(BUS_START, BusStartArgs, run_bus_start)
}

pub fn run_bus_start(ctx: &Ctx, args: &BusStartArgs) -> anyhow::Result<()> {
    bus_start(ctx, args, &|f| ctx.changed(f), &start_bus_session)
}

/// agent bus start, with changed saying which flags were given (`ctx.changed`)
/// and `start_session` starting the non-systemd bus session.
pub fn bus_start(
    ctx: &Ctx,
    args: &BusStartArgs,
    changed: &dyn Fn(&str) -> bool,
    start_session: &dyn Fn(&Ctx, &BusSettings) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let session = bus_session();
    if ctx.termd()?.session_exists(&session).unwrap_or(false) {
        check_own_bus_session(ctx)?;
        anyhow::bail!(
            "the bus is already running in session {session} (agent bus status shows it; agent bus restart restarts it)"
        );
    }
    let (s, from) = start_settings(ctx, args, changed)?;
    // With the bus service installed, the unit runs it, not a session.
    if let Some(unit) = bus_service::own_unit(ctx) {
        if query_bus(ctx, Duration::from_secs(1)).is_ok() {
            anyhow::bail!(
                "the bus is already running (agent bus status shows it; agent bus restart restarts it)"
            );
        }
        let host = ctx.cfg().host.clone();
        bus_run_command(ctx, &host, &s)?;
        bus_service::start(ctx, &unit, &host, &s)?;
        ctx.write_out(&format!(
            "Bus started under systemd unit {unit} ({s}{from})\n"
        ))?;
        warn_task_store_missing_op(ctx, &s);
        warn_practice_store_missing_op(ctx, &s);
        return bus_status(ctx, false);
    }
    start_session(ctx, &s)?;
    if let Err(e) = save_bus_settings(ctx, &s) {
        return Err(e.context(format!(
            "the bus started ({s}), but saving its settings failed"
        )));
    }
    ctx.write_out(&format!(
        "Bus started in session {} ({s}{from})\n",
        agent_base::gostd::strconv::quote(&session)
    ))?;
    warn_task_store_missing_op(ctx, &s);
    warn_practice_store_missing_op(ctx, &s);
    bus_status(ctx, false)
}

/// What agent bus start runs with: the flags given, and for the rest the
/// saved settings, or the defaults if none were saved. The second value says
/// where they came from, for start's output. changed says which flags were
/// given (ctx.changed).
pub fn start_settings(
    ctx: &Ctx,
    args: &BusStartArgs,
    changed: &dyn Fn(&str) -> bool,
) -> anyhow::Result<(BusSettings, String)> {
    let task_store = if changed("task-store") || !args.task_store.is_empty() {
        Some(parse_task_store_value(&args.task_store)?)
    } else {
        None
    };
    let non_agent_namespaces =
        if changed("non-agent-namespaces") || !args.non_agent_namespaces.is_empty() {
            Some(parse_non_agent_namespaces_value(
                &args.non_agent_namespaces,
            )?)
        } else {
            None
        };
    let dp_port = if changed("dp-port") {
        validate_dp_port(args.dp_port)?;
        Some(args.dp_port)
    } else if args.dp_port != 0 && args.dp_port != agent_bus::dp::DEFAULT_DP_PORT {
        Some(args.dp_port)
    } else {
        None
    };
    let dp_gso = if changed("dp-gso") || (!args.dp_gso.is_empty() && args.dp_gso != "auto") {
        let parsed = parse_dp_gso_value(&args.dp_gso)?;
        if parsed == "auto" {
            String::new()
        } else {
            parsed
        }
    } else {
        String::new()
    };
    let mut s = BusSettings {
        listen: args.listen.clone(),
        remote_ops: args.remote_ops.clone(),
        task_store,
        non_agent_namespaces,
        dp_listen: args.dp_listen.clone(),
        dp_port,
        dp_edge: args.dp_edge,
        dp_gso,
        dp_disabled: args.dp_disabled,
    };
    clean_parsed_remote_ops(&mut s.remote_ops);
    let mut from = String::new();
    let mut ops_from_saved = false;
    if let Some(saved) = load_bus_settings(ctx)? {
        if !changed("listen") {
            s.listen = saved.listen;
        }
        if !changed("remote-ops") {
            s.remote_ops = saved.remote_ops;
            ops_from_saved = true;
        }
        if !changed("task-store") {
            s.task_store = saved.task_store;
        }
        if !changed("non-agent-namespaces") {
            s.non_agent_namespaces = saved.non_agent_namespaces;
        }
        if !changed("dp-listen") {
            s.dp_listen = saved.dp_listen;
        }
        if !changed("dp-port") {
            s.dp_port = saved.dp_port;
        }
        if !changed("dp-edge") {
            s.dp_edge = saved.dp_edge;
        }
        if !changed("dp-gso") {
            s.dp_gso = saved.dp_gso;
        }
        if !changed("dp-disabled") {
            s.dp_disabled = saved.dp_disabled;
        }
        from = "; saved settings".to_string();
        if changed("listen")
            || changed("remote-ops")
            || changed("task-store")
            || changed("non-agent-namespaces")
            || changed("dp-listen")
            || changed("dp-port")
            || changed("dp-edge")
            || changed("dp-gso")
            || changed("dp-disabled")
        {
            from = "; saved settings, with the flags given".to_string();
        }
    }
    let settings_path = bus_settings_path(ctx);
    let ops_source = if ops_from_saved {
        BusOpsSource::SavedFile(&settings_path)
    } else {
        BusOpsSource::Flag
    };
    check_bus_settings_from(&s, ops_source)?;
    Ok((s, from))
}

/// Explicit per-session env passed when creating or respawning the `rmux-bus`
/// terminal so `agent bus run` keeps its configured namespaces and termd
/// binaries even though `caller_env` scrubs `RMUXAI_*` and `G3D_*` prefixes
/// (friction #72).
pub(crate) fn bus_session_env(ctx: &Ctx) -> HashMap<String, String> {
    let cfg = ctx.cfg();
    let mut env = HashMap::new();
    if !cfg.termd_namespace.is_empty() {
        env.insert("RMUXAI_TERMD_NS".into(), cfg.termd_namespace.clone());
    }
    if !cfg.termd_binary.is_empty() {
        env.insert("G3D_TERMD_BIN".into(), cfg.termd_binary.clone());
    }
    if !cfg.g3d_binary.is_empty() {
        env.insert("G3D_BIN".into(), cfg.g3d_binary.clone());
    }
    env
}

/// Non-rc, non-history interactive shell argv for `rmux-bus` so starting or
/// restarting the bus never stalls on user shell rc files or `~/.zsh_history`
/// lock contention (e.g. zsh `sharehistory` 10 s lock waits on macOS), while
/// keeping `rmux-bus` attachable with its preserved environment/cwd and
/// retaining screen output if the bus exits immediately on startup.
pub(crate) fn bus_shell_argv() -> Vec<String> {
    let prefix = std::env::var("PREFIX").ok();
    bus_shell_argv_for(cfg!(target_os = "macos"), prefix.as_deref(), |p| {
        is_executable_file(Path::new(p))
    })
}

pub(super) fn bus_shell_argv_for(
    prefer_zsh: bool,
    prefix: Option<&str>,
    mut is_exec: impl FnMut(&str) -> bool,
) -> Vec<String> {
    if prefer_zsh {
        for zsh in ["/bin/zsh", "/usr/bin/zsh"] {
            if is_exec(zsh) {
                return vec![zsh.to_string(), "-f".to_string(), "-d".to_string()];
            }
        }
    }
    if let Some(pfx) = prefix.filter(|s| !s.is_empty()) {
        let p = PathBuf::from(pfx).join("bin/bash");
        let s = p.to_string_lossy().into_owned();
        if is_exec(&s) {
            return vec![
                s,
                "--noprofile".to_string(),
                "--norc".to_string(),
                "+o".to_string(),
                "history".to_string(),
            ];
        }
    }
    for bash in ["/bin/bash", "/usr/bin/bash"] {
        if is_exec(bash) {
            return vec![
                bash.to_string(),
                "--noprofile".to_string(),
                "--norc".to_string(),
                "+o".to_string(),
                "history".to_string(),
            ];
        }
    }
    if !prefer_zsh {
        for zsh in ["/bin/zsh", "/usr/bin/zsh"] {
            if is_exec(zsh) {
                return vec![zsh.to_string(), "-f".to_string(), "-d".to_string()];
            }
        }
    }
    if is_exec("/bin/sh") {
        return vec!["/bin/sh".to_string()];
    }
    vec!["sh".to_string()]
}

fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111) != 0)
}

/// Starts the bus in a new session with s, and waits for it to answer.
/// If the bus exits without coming up (or typing into the new session fails),
/// removes the empty session so `agent bus start` never leaves a stranded shell.
pub(super) fn start_bus_session(ctx: &Ctx, s: &BusSettings) -> anyhow::Result<()> {
    let host = ctx.cfg().host.clone();
    let run = bus_run_command(ctx, &host, s)?;
    let log = BusLogMark::now(ctx);
    ctx.termd()?.create_session_with_argv(
        &bus_session(),
        &bus_shell_argv(),
        &bus_session_env(ctx),
    )?;
    if let Err(err) = run_bus_in(ctx, &host, &run, &log) {
        cleanup_empty_bus_session_on_exit(ctx, &err);
        return Err(err);
    }
    Ok(())
}

/// Checks every Unix socket placed under `bus_dir` (`bus.sock`,
/// `stream.sock`, `control.sock`) against `sockaddr_un.sun_path` up front so
/// `bus start`, `bus restart`, and `bus run` fail before spawning sessions or
/// hitting Zenoh's bare SUN_LEN error (frictions #80, #101).
pub(crate) fn check_bus_dir_socket_paths(
    bus_dir: &std::path::Path,
) -> anyhow::Result<(std::path::PathBuf, std::path::PathBuf)> {
    agent_bus::check_bus_socket_path_len(bus_dir)?;
    agent_bus::check_socket_path_len(&agent_bus::dp::dp_socket_path(bus_dir))?;
    agent_bus::check_socket_path_len(&agent_bus::dp::data_socket_path(bus_dir))?;
    let stream_path = bus_stream::stream_socket_path(bus_dir);
    agent_bus::check_socket_path_len(&stream_path)?;
    let control_path = bus_control::control_socket_path(bus_dir);
    agent_bus::check_socket_path_len(&control_path)?;
    Ok((stream_path, control_path))
}

/// The command line that runs the bus as host with s, checking first that
/// it can (Go: busRunCommand).
pub fn bus_run_command(ctx: &Ctx, host: &str, s: &BusSettings) -> anyhow::Result<String> {
    let cfg = ctx.cfg();
    check_bus_dir_socket_paths(std::path::Path::new(&cfg.bus_dir()))?;
    agent_bus::load_identity(cfg.bus_dir(), host)?;
    if cfg.agent_binary.is_empty() {
        anyhow::bail!("can't locate the agent binary to run the bus");
    }
    // Pin the host, so the bus runs as the identity that started it even if
    // AGENT_HOST isn't set in the session's shell.
    let mut run = vec![
        "env".to_string(),
        format!("AGENT_HOST={}", shell_quote(host)),
        shell_quote(&cfg.agent_binary),
        "bus".to_string(),
        "run".to_string(),
        "--remote-ops".to_string(),
        shell_quote(&s.remote_ops.join(",")),
    ];
    if !s.listen.is_empty() {
        run.push("--listen".to_string());
        run.push(shell_quote(&s.listen));
    }
    if let Some(on) = s.task_store {
        run.push("--task-store".to_string());
        run.push(if on { "on" } else { "off" }.to_string());
    }
    if let Some(on) = s.non_agent_namespaces {
        run.push("--non-agent-namespaces".to_string());
        run.push(if on { "on" } else { "off" }.to_string());
    }
    if !s.dp_listen.is_empty() {
        run.push("--dp-listen".to_string());
        run.push(shell_quote(&s.dp_listen));
    }
    if let Some(port) = s.dp_port
        && port != agent_bus::dp::DEFAULT_DP_PORT
    {
        run.push("--dp-port".to_string());
        run.push(port.to_string());
    }
    if s.dp_edge {
        run.push("--dp-edge".to_string());
    }
    if !s.dp_gso.is_empty() && s.dp_gso != "auto" {
        run.push("--dp-gso".to_string());
        run.push(shell_quote(&s.dp_gso));
    }
    if s.dp_disabled {
        run.push("--dp-disabled".to_string());
    }
    Ok(run.join(" "))
}

/// How much of bus.log a failed start shows: its last lines written since
/// the start began, at most this many.
const BUS_LOG_TAIL_LINES: usize = 20;

/// The most of bus.log a failed start reads, from its end.
const BUS_LOG_TAIL_BYTES: u64 = 16 * 1024;

/// Where this host's bus.log (agent-busd's log) ended when a start, restart
/// or rename began, so a failure can show what was written since.
#[derive(Debug, Clone)]
pub struct BusLogMark {
    path: String,
    at: u64,
    /// The file marked (device, inode), None if there was none.
    file: Option<(u64, u64)>,
}

impl BusLogMark {
    /// Marks where bus.log ends now (0 if there is none yet).
    pub fn now(ctx: &Ctx) -> BusLogMark {
        use std::os::unix::fs::MetadataExt;
        let path = filepath::join(&[&ctx.cfg().bus_dir(), agent_bus::BUS_LOG_FILE]);
        let m = std::fs::metadata(&path).ok();
        BusLogMark {
            path,
            at: m.as_ref().map_or(0, |m| m.len()),
            file: m.map(|m| (m.dev(), m.ino())),
        }
    }

    /// The last lines written to bus.log since the mark, control characters
    /// removed; empty if none were. A log replaced since (another file), or
    /// now shorter than the mark, is read from its start; one cut in place
    /// and grown past the mark again is read from the mark, missing what came
    /// before it.
    pub fn tail(&self) -> String {
        use std::io::{Read, Seek, SeekFrom};
        use std::os::unix::fs::MetadataExt;
        let Ok(mut f) = std::fs::File::open(&self.path) else {
            return String::new();
        };
        let Ok(m) = f.metadata() else {
            return String::new();
        };
        let len = m.len();
        let same = self.file.is_some_and(|id| id == (m.dev(), m.ino()));
        let from = if !same || len < self.at { 0 } else { self.at };
        let start = from.max(len.saturating_sub(BUS_LOG_TAIL_BYTES));
        if f.seek(SeekFrom::Start(start)).is_err() {
            return String::new();
        }
        let mut buf = Vec::new();
        if f.take(len - start).read_to_end(&mut buf).is_err() {
            return String::new();
        }
        let text = String::from_utf8_lossy(&buf);
        let mut lines: Vec<&str> = text.lines().collect();
        // Started inside a line: drop that line's end.
        if start > from && !lines.is_empty() {
            lines.remove(0);
        }
        lines.retain(|l| !l.contains(agent_bus::WAKE_TIMELINE_PREFIX));
        let keep = lines.len().saturating_sub(BUS_LOG_TAIL_LINES);
        let tail = lines[keep..]
            .iter()
            .map(|l| {
                agent_base::util::sanitize_terminal(&agent_base::util::strip_terminal_escapes(l))
            })
            .collect::<Vec<_>>()
            .join("\n");
        tail.trim().to_string()
    }

    /// The tail, labeled for an error message.
    fn report(&self) -> String {
        match self.tail() {
            t if t.is_empty() => format!("\n(nothing new in {})", self.path),
            t => format!("\n{} since this start:\n{t}", self.path),
        }
    }
}

/// Types run into the bus session's shell and waits for the bus to answer:
/// it returns once it does, says once on stderr that it's still starting
/// past BUS_START_NOTE_AFTER, and gives up when the bus exits or after
/// BUS_START_TIMEOUT, saying which, with the session's screen and what
/// bus.log got since log was marked.
pub fn run_bus_in(ctx: &Ctx, host: &str, run: &str, log: &BusLogMark) -> anyhow::Result<()> {
    run_bus_in_with(ctx, host, run, log, BusWaitTiming::default())
}

/// Typed error returned by [`run_bus_in_with`] when the bus exited in its
/// session without coming up (`BusWait::Exited`), allowing higher-level start
/// and restart flows to remove the stranded empty session while keeping it on
/// `StillStarting` / `NoAnswer` / `NotSeen`.
#[derive(Debug)]
struct BusExitedError(String);

impl std::fmt::Display for BusExitedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BusExitedError {}

/// Removes the bus session when `err` came from `BusWait::Exited`, so a failed
/// start or restart never leaves an empty `rmux-bus` shell behind.
pub(in crate::cli) fn cleanup_empty_bus_session_on_exit(ctx: &Ctx, err: &anyhow::Error) {
    if err.chain().any(|e| e.is::<BusExitedError>())
        && let Ok(termd) = ctx.termd()
    {
        let _ = termd.kill_session(&bus_session());
    }
}

/// Removes the bus session when it exists with no bus process running inside.
pub(in crate::cli) fn cleanup_empty_bus_session_if_idle(ctx: &Ctx) {
    let session = bus_session();
    if let Ok(termd) = ctx.termd()
        && bus_runs_in(termd.as_ref(), &session) == Some(false)
    {
        let _ = termd.kill_session(&session);
    }
}

/// run_bus_in with its timing (tests shorten it).
pub fn run_bus_in_with(
    ctx: &Ctx,
    host: &str,
    run: &str,
    log: &BusLogMark,
    timing: BusWaitTiming,
) -> anyhow::Result<()> {
    let session = bus_session();
    let termd = ctx.termd()?;
    let before = bus_exited_markers(&termd.capture(&session, 0).unwrap_or_default());
    let overall_deadline = Instant::now() + timing.timeout;
    let waiter = std::cell::RefCell::new(BusStartWaiter::open(
        ctx,
        host,
        termd.as_ref(),
        &session,
        overall_deadline,
    ));
    if let Err(err) = termd
        .send_keys(&session, &format!("{run}{BUS_EXITED_ECHO}"))
        .and_then(|()| termd.send_special_key(&session, "Enter"))
    {
        cleanup_empty_bus_session_if_idle(ctx);
        return Err(err);
    }
    let answers = || waiter.borrow_mut().probe_bus(ctx, overall_deadline);
    let look = || look_for_bus(termd.as_ref(), &session, before);
    let mut note = || {
        use std::io::Write;
        let _ = ctx.err().write_all(b"still starting...\n");
    };
    let output = || {
        let screen = termd
            .capture(&session, 20)
            .map(|o| o.trim().to_string())
            .unwrap_or_else(|e| format!("(can't read it: {e:#})"));
        format!("session output:\n{screen}{}", log.report())
    };
    let secs = timing.timeout.as_secs();
    let wait_res = wait_for_bus(timing, &answers, &look, &mut note, &mut |deadline| {
        waiter.borrow_mut().wait_until(ctx, deadline);
    });
    match wait_res {
        BusWait::Up => Ok(()),
        BusWait::Exited => Err(anyhow::Error::new(BusExitedError(format!(
            "the bus exited in session {session} without coming up; {}",
            output()
        )))),
        BusWait::StillStarting => anyhow::bail!(
            "the bus hasn't answered within {secs}s, but it is still starting in session {session}: it may yet come up (agent bus status shows whether it has); {}",
            output()
        ),
        BusWait::NoAnswer => anyhow::bail!(
            "the bus hasn't answered within {secs}s, and whether it still runs in session {session} can't be read: agent bus status shows whether it came up; {}",
            output()
        ),
        BusWait::NotSeen => anyhow::bail!(
            "the bus hasn't answered within {secs}s, and agent bus run is neither seen running in session {session} nor exited there (has its shell read the command?): agent bus status shows whether it came up; {}",
            output()
        ),
    }
}

/// Fails if this data dir's bus isn't running while the bus session exists.
/// The session name is the same for every data dir on the termd server, while
/// each bus records its address in its own data dir: the session then runs
/// another agent binary's bus (or a dead one), which isn't this binary's to
/// stop.
pub fn check_own_bus_session(ctx: &Ctx) -> anyhow::Result<()> {
    match ctx.bus_connect() {
        Ok(nc) => {
            nc.close();
            Ok(())
        }
        Err(e) if !agent_bus::is_no_bus(&e) => Err(e),
        Err(_) => {
            let session = bus_session();
            anyhow::bail!(
                "session {session} exists, but this data dir's bus ({}) isn't running: the session likely runs the bus of another agent binary with its own data dir, so it's left alone. If it's a dead bus of this one, `g3d --ns {} kill {session}`",
                ctx.cfg().bus_dir(),
                ctx.cfg().termd_namespace
            )
        }
    }
}
