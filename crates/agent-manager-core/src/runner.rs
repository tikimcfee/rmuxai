//! Running the `agent` binary, never on the UI thread, and reading the view.
//!
//! The host builds [`AgentCli`] explicitly (a binary path, or a fixture file with an
//! optional binary for actions). `agent-manager-core` never guesses a binary from
//! environment variables, `PATH`, or the directory beside the current executable, and starts
//! no background process until the host calls [`Follower::start_follow`] or [`follow_bus`].

use std::ffi::{OsStr, OsString};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command as Process, Stdio};
use std::time::Instant;

use agent_manage::{
    DecisionDetail, Slice, TaskDetail, View, canonical_slices, host_slices, is_all_slices,
};

use crate::commands::Command;
use crate::follow::{BusLine, HostRead, ItemKind, ItemRead, ViewRead, is_valid_item_id};

/// The arguments that read the whole view: this host and every linked peer, untracked
/// sessions included, at most 2s spent counting tokens.
pub const VIEW_ARGS: &[&str] = &[
    "manage",
    "view",
    "--json",
    "--untracked",
    "--usage-budget",
    "2s",
];

/// The arguments that follow the bus: every kind of line, every host.
/// `-q` keeps its start notice off stderr, so stderr holds only what went wrong.
pub const FOLLOW_ARGS: &[&str] = &["-q", "events", "--all-hosts", "--json", "--all-kinds"];

/// Splits comma-separated host entries, trims whitespace, drops empty entries,
/// and deduplicates while preserving order.
pub(crate) fn normalize_hosts<I, S>(hosts: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut out = Vec::new();
    for h in hosts {
        for part in h.as_ref().split(',') {
            let name = part.trim();
            if !name.is_empty() && !out.iter().any(|x| x == name) {
                out.push(name.to_string());
            }
        }
    }
    out
}

/// Builds `agent events` arguments for following the bus: `--all-hosts` when `hosts` is
/// empty, or `--hosts h1,h2` when the host restricts the stream to specific hosts.
pub fn follow_args(hosts: &[String]) -> Vec<String> {
    let mut args = vec!["-q".to_string(), "events".to_string()];
    if hosts.is_empty() {
        args.push("--all-hosts".to_string());
    } else {
        args.push("--hosts".to_string());
        args.push(hosts.join(","));
    }
    args.push("--json".to_string());
    args.push("--all-kinds".to_string());
    args
}

/// Builds `agent manage view` arguments for the requested `slices` (empty means all slices),
/// optional target `host`, and whether to bypass peers' reply cache (`fresh`).
///
/// Session-only options (`--untracked`, `--usage-budget 2s`) are included only when the
/// `sessions` slice is requested, and `--only` is omitted when every slice is wanted so
/// older `agent` binaries without `--only` continue to work for full reads.
pub fn view_args(slices: &[Slice], host: Option<&str>, fresh: bool) -> Vec<String> {
    view_args_with(slices, host, &[], fresh, false)
}

/// Like [`view_args`], also supporting a host list (`--hosts h1,h2`, used when `host` is
/// `None`) and departed agents (`--departed`, included whenever the `agents` slice is
/// requested).
pub fn view_args_with(
    slices: &[Slice],
    host: Option<&str>,
    hosts: &[String],
    fresh: bool,
    departed: bool,
) -> Vec<String> {
    let mut args = vec![
        "manage".to_string(),
        "view".to_string(),
        "--json".to_string(),
    ];
    let all = is_all_slices(slices);
    if all || slices.contains(&Slice::Sessions) {
        args.push("--untracked".to_string());
        args.push("--usage-budget".to_string());
        args.push("2s".to_string());
    }
    if !all {
        let csv = canonical_slices(slices.iter().copied())
            .into_iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(",");
        args.push("--only".to_string());
        args.push(csv);
    }
    if departed && (all || slices.contains(&Slice::Agents)) {
        args.push("--departed".to_string());
    }
    if fresh {
        args.push("--fresh".to_string());
    }
    if let Some(h) = host {
        args.push("--host".to_string());
        args.push(h.to_string());
    } else if !hosts.is_empty() {
        args.push("--hosts".to_string());
        args.push(hosts.join(","));
    }
    args
}

/// How the host runs `agent` (or reads a fixture).
///
/// Built explicitly by the host — `agent-manager-core` has no env-var or `PATH` default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentCli {
    pub fixture: Option<PathBuf>,
    /// `None` in fixture mode without a binary: actions are only described.
    pub agent: Option<PathBuf>,
    /// Leading arguments passed before the subcommand in every invocation (`run_cli`,
    /// `read_view*`, `read_host_view*`, `follow_bus`). For example, `--backend-config <path>`,
    /// or a script path when `agent` is `/bin/sh`.
    pub prefix_args: Vec<OsString>,
    /// Include departed (cleaned up) agents in `manage view` reads (`--departed`).
    pub departed: bool,
    /// Optional host list passed as `--hosts h1,h2` to `manage view` and `events --all-kinds`.
    /// Empty means every host (this host and every trusted peer; `--all-hosts` for `events`).
    pub hosts: Vec<String>,
}

impl AgentCli {
    /// Runs `agent` at `path` directly.
    pub fn binary(path: impl Into<PathBuf>) -> AgentCli {
        AgentCli {
            fixture: None,
            agent: Some(path.into()),
            prefix_args: Vec::new(),
            departed: false,
            hosts: Vec::new(),
        }
    }

    /// Reads views from `fixture`; actions run `agent` when provided, else are only described.
    pub fn fixture(path: impl Into<PathBuf>, agent: Option<PathBuf>) -> AgentCli {
        AgentCli {
            fixture: Some(path.into()),
            agent,
            prefix_args: Vec::new(),
            departed: false,
            hosts: Vec::new(),
        }
    }

    /// Appends leading arguments passed before the subcommand and before [`FOLLOW_ARGS`]
    /// in every invocation (`run_cli`, `read_view*`, `read_host_view*`, `follow_bus`).
    pub fn with_prefix_args<I, S>(mut self, args: I) -> AgentCli
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.prefix_args
            .extend(args.into_iter().map(|s| s.as_ref().to_os_string()));
        self
    }

    /// Sets whether `manage view` reads ask for departed (cleaned up) agents (`--departed`).
    pub fn with_departed(mut self, departed: bool) -> AgentCli {
        self.departed = departed;
        self
    }

    /// Restricts `manage view` and `events` to the listed hosts (`--hosts h1,h2`).
    /// Accepts individual host names or comma-separated strings; empty resets to all hosts.
    pub fn with_hosts<I, S>(mut self, hosts: I) -> AgentCli
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.hosts = normalize_hosts(hosts);
        self
    }

    pub fn describe(&self) -> String {
        match (&self.fixture, &self.agent) {
            (Some(f), Some(a)) => format!("fixture {} · actions run {}", f.display(), a.display()),
            (Some(f), None) => format!("fixture {} · actions not run", f.display()),
            (None, Some(a)) => a.display().to_string(),
            (None, None) => String::new(),
        }
    }
}

/// The note of a live build: `AGENT_MANAGER_LIVE` names a file whose first line says what
/// is on screen but not approved (`tools/live` writes it). `None` for an installed build.
pub fn live_note() -> Option<String> {
    let path = std::env::var_os("AGENT_MANAGER_LIVE").filter(|v| !v.is_empty())?;
    Some(live_note_of(std::fs::read_to_string(path).ok().as_deref()))
}

fn live_note_of(file: Option<&str>) -> String {
    match file.and_then(|t| t.lines().next()).map(str::trim) {
        Some(l) if !l.is_empty() => format!("live build · {l}"),
        _ => "live build".to_string(),
    }
}

/// What a command did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    pub command: Command,
    /// `None` if it didn't run or was killed by a signal.
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub elapsed_ms: u128,
    /// Why it couldn't start, or that it wasn't run (fixture mode).
    pub error: String,
}

impl Output {
    pub fn ok(&self) -> bool {
        self.code == Some(0)
    }

    /// One line: the command and how it ended.
    pub fn summary(&self) -> String {
        let end = match (self.code, self.error.is_empty()) {
            (_, false) => self.error.clone(),
            (Some(c), true) => format!("exit {c}"),
            (None, true) => "killed".to_string(),
        };
        format!("{} → {end} ({}ms)", self.command.line(), self.elapsed_ms)
    }

    /// A short title: how it ended, and the start of the command.
    pub fn headline(&self) -> String {
        let end = match (self.code, self.error.is_empty()) {
            (_, false) if self.error.starts_with("not run") => "not run".to_string(),
            (_, false) => "couldn't run".to_string(),
            (Some(0), true) => "done".to_string(),
            (Some(c), true) => format!("failed (exit {c})"),
            (None, true) => "killed".to_string(),
        };
        format!("{end}: {}", crate::clip(&self.command.line(), 56))
    }

    /// Everything it printed, for a person.
    pub fn text(&self) -> String {
        let mut s = String::new();
        if !self.error.is_empty() {
            s.push_str(&self.error);
            s.push('\n');
        }
        if !self.stdout.trim().is_empty() {
            s.push_str(self.stdout.trim_end());
            s.push('\n');
        }
        if !self.stderr.trim().is_empty() {
            if !s.is_empty() {
                s.push('\n');
            }
            s.push_str(self.stderr.trim_end());
            s.push('\n');
        }
        if s.is_empty() {
            s.push_str("(no output)\n");
        }
        s
    }
}

/// Runs `agent` with `prefix_args` before `command`'s arguments, waiting for it.
pub fn run_with_prefix(
    agent: Option<&Path>,
    prefix_args: &[OsString],
    command: &Command,
) -> Output {
    let start = Instant::now();
    let mut out = Output {
        command: command.clone(),
        code: None,
        stdout: String::new(),
        stderr: String::new(),
        elapsed_ms: 0,
        error: String::new(),
    };
    let Some(agent) = agent else {
        out.error = format!(
            "not run: the view is a fixture (no agent binary configured): {}",
            command.line()
        );
        return out;
    };
    match Process::new(agent)
        .args(prefix_args)
        .args(&command.args)
        .env("NO_COLOR", "1")
        .stdin(std::process::Stdio::null())
        .output()
    {
        Ok(o) => {
            out.code = o.status.code();
            out.stdout = String::from_utf8_lossy(&o.stdout).into_owned();
            out.stderr = String::from_utf8_lossy(&o.stderr).into_owned();
        }
        Err(e) => out.error = format!("couldn't run {}: {e}", agent.display()),
    }
    out.elapsed_ms = start.elapsed().as_millis();
    out
}

/// Runs `cli`'s `agent` binary with `cli.prefix_args` before `command`'s arguments, waiting
/// for it.
pub fn run_cli(cli: &AgentCli, command: &Command) -> Output {
    run_with_prefix(cli.agent.as_deref(), &cli.prefix_args, command)
}

/// Runs `agent` with the command's arguments, waiting for it.
pub fn run(agent: Option<&Path>, command: &Command) -> Output {
    run_with_prefix(agent, &[], command)
}

fn is_unknown_flag(out: &Output) -> bool {
    out.stderr.contains("unknown flag")
        || out.stdout.contains("unknown flag")
        || out.error.contains("unknown flag")
}

fn unknown_flag_other_than_hosts(out: &Output) -> bool {
    is_unknown_flag(out)
        && !out.stderr.contains("--hosts")
        && !out.stdout.contains("--hosts")
        && !out.error.contains("--hosts")
}

fn run_view_cmd(
    cli: &AgentCli,
    slices: &[Slice],
    host: Option<&str>,
    fresh: bool,
    departed: bool,
) -> Result<View, String> {
    let args = view_args_with(slices, host, &cli.hosts, fresh, departed);
    let mut out = run_cli(cli, &Command::new(&args));
    // An older local `agent` binary may not know `--only`, `--fresh`, or `--departed`:
    // fall back once to a classic full read (never dropping an explicit `--hosts` filter).
    if !out.ok()
        && unknown_flag_other_than_hosts(&out)
        && (!is_all_slices(slices) || fresh || departed)
    {
        let fallback = view_args_with(&[], host, &cli.hosts, false, false);
        out = run_cli(cli, &Command::new(&fallback));
    }
    if !out.ok() {
        let mut why = out.text();
        why.truncate(why.trim_end().len());
        return Err(format!("{}: {why}", out.command.line()));
    }
    serde_json::from_str(&out.stdout).map_err(|e| format!("{}: bad JSON: {e}", out.command.line()))
}

/// Reads the whole view from the fixture, or by running `agent manage view`.
pub fn read_view(cli: &AgentCli) -> Result<View, String> {
    read_view_opts(cli, &[], false)
}

/// Reads the requested `slices` of the view (empty means all slices) from the fixture or
/// by running `agent manage view`.
pub fn read_view_slices(cli: &AgentCli, slices: &[Slice]) -> Result<View, String> {
    read_view_opts(cli, slices, false)
}

/// Executes a [`ViewRead`] produced by [`crate::Model::begin_refresh`] /
/// [`crate::Model::begin_refresh_with`].
pub fn read_view_for(cli: &AgentCli, read: &ViewRead) -> Result<View, String> {
    read_view_opts(cli, &read.slices, read.fresh)
}

/// Reads the requested `slices` of the view, passing `--fresh` when `fresh` is `true`
/// (falling back to a full read if an older local `agent` rejects `--only` or `--fresh`).
pub fn read_view_opts(cli: &AgentCli, slices: &[Slice], fresh: bool) -> Result<View, String> {
    if let Some(f) = &cli.fixture {
        let text = std::fs::read_to_string(f).map_err(|e| format!("{}: {e}", f.display()))?;
        let mut view: View =
            serde_json::from_str(&text).map_err(|e| format!("{}: {e}", f.display()))?;
        if !cli.hosts.is_empty() {
            view.hosts
                .retain(|hv| cli.hosts.iter().any(|want| want == &hv.host));
        }
        if !cli.departed {
            for hv in &mut view.hosts {
                hv.agents.retain(|a| a.live);
            }
        }
        if !is_all_slices(slices) {
            let h_slices = host_slices(slices);
            if h_slices.is_empty() {
                view.hosts.clear();
            } else {
                for hv in &mut view.hosts {
                    hv.retain_slices(&h_slices);
                }
            }
            if !slices.contains(&Slice::Tasks) {
                view.tasks.clear();
                view.tasks_error.clear();
            }
            if !slices.contains(&Slice::Decisions) {
                view.decisions.clear();
                view.decisions_error.clear();
            }
            if !slices.contains(&Slice::Tasks) && !slices.contains(&Slice::Decisions) {
                view.tasks_host.clear();
            }
        }
        return Ok(view);
    }
    run_view_cmd(cli, slices, None, fresh, cli.departed)
}

/// What a single-item read (`agent task show <id> --json` or `agent decide show <id> --json`)
/// returns to [`crate::Model::item_read_done`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ItemAnswer {
    Task(Box<TaskDetail>),
    Decision(Box<DecisionDetail>),
}

/// Builds the CLI arguments for a single-item [`ItemRead`].
pub fn item_args(read: &ItemRead) -> Vec<String> {
    match read.kind {
        ItemKind::Task => vec![
            "task".to_string(),
            "show".to_string(),
            "--json".to_string(),
            "--".to_string(),
            read.id.clone(),
        ],
        ItemKind::Decision => vec![
            "decide".to_string(),
            "show".to_string(),
            "--json".to_string(),
            "--".to_string(),
            read.id.clone(),
        ],
    }
}

/// Executes a single-item [`ItemRead`] against the fixture or via `agent task/decide show --json`.
pub fn read_item_for(cli: &AgentCli, read: &ItemRead) -> Result<ItemAnswer, String> {
    if !is_valid_item_id(read.kind, &read.id) {
        return Err(format!("invalid {:?} id {:?}", read.kind, read.id));
    }
    if let Some(f) = &cli.fixture {
        let text = std::fs::read_to_string(f).map_err(|e| format!("{}: {e}", f.display()))?;
        let view: View =
            serde_json::from_str(&text).map_err(|e| format!("{}: {e}", f.display()))?;
        return match read.kind {
            ItemKind::Task => view
                .tasks
                .into_iter()
                .find(|t| t.id == read.id)
                .map(|t| ItemAnswer::Task(Box::new(TaskDetail::from_row(t))))
                .ok_or_else(|| format!("task {} not found in {}", read.id, f.display())),
            ItemKind::Decision => view
                .decisions
                .into_iter()
                .find(|d| d.id == read.id)
                .map(|d| ItemAnswer::Decision(Box::new(DecisionDetail::from_row(d))))
                .ok_or_else(|| format!("decision {} not found in {}", read.id, f.display())),
        };
    }
    let args = item_args(read);
    let out = run(cli.agent.as_deref(), &Command::new(&args));
    if !out.ok() {
        let mut why = out.text();
        why.truncate(why.trim_end().len());
        return Err(format!("{}: {why}", out.command.line()));
    }
    match read.kind {
        ItemKind::Task => serde_json::from_str::<TaskDetail>(&out.stdout)
            .map(|d| ItemAnswer::Task(Box::new(d)))
            .map_err(|e| format!("{}: bad JSON: {e}", out.command.line())),
        ItemKind::Decision => serde_json::from_str::<DecisionDetail>(&out.stdout)
            .map(|d| ItemAnswer::Decision(Box::new(d)))
            .map_err(|e| format!("{}: bad JSON: {e}", out.command.line())),
    }
}

/// Reads one host's view (`agent manage view --host`); a fixture gives that host's part.
pub fn read_host_view(cli: &AgentCli, host: &str) -> Result<View, String> {
    read_host_view_opts(cli, host, &[], false)
}

/// Reads the requested `slices` of one host's view (`agent manage view --host`).
pub fn read_host_view_slices(cli: &AgentCli, host: &str, slices: &[Slice]) -> Result<View, String> {
    read_host_view_opts(cli, host, slices, false)
}

/// Executes a [`HostRead`] produced by [`crate::Model`]. Only passes `--departed` when
/// both `cli.departed` and `read.departed` are true (i.e. on `agent removed` or a host
/// coming up, not on routine `Status`/`Stop`/`SessionStart` reads).
pub fn read_host_view_for(cli: &AgentCli, read: &HostRead) -> Result<View, String> {
    read_host_view_opts_with(
        cli,
        &read.host,
        &read.slices,
        read.fresh,
        cli.departed && read.departed,
    )
}

/// Reads the requested `slices` of one host's view, passing `--fresh` when `fresh` is `true`
/// (falling back to a full host read if an older local `agent` rejects `--only` or `--fresh`).
pub fn read_host_view_opts(
    cli: &AgentCli,
    host: &str,
    slices: &[Slice],
    fresh: bool,
) -> Result<View, String> {
    read_host_view_opts_with(cli, host, slices, fresh, cli.departed)
}

fn read_host_view_opts_with(
    cli: &AgentCli,
    host: &str,
    slices: &[Slice],
    fresh: bool,
    departed: bool,
) -> Result<View, String> {
    if cli.fixture.is_some() {
        let mut eff = cli.clone();
        eff.departed = departed;
        let mut v = read_view_opts(&eff, slices, fresh)?;
        v.hosts.retain(|h| h.host == host);
        return Ok(v);
    }
    run_view_cmd(cli, slices, Some(host), fresh, departed)
}

/// How a bus stream ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ended {
    pub why: String,
    /// It had connected: its subscription closed, so starting it again is worth it. One
    /// that never connected (an `agent` without `--all-kinds`, no bus) would only fail again.
    pub connected: bool,
}

/// The running bus stream (`agent events … --all-kinds`); dropping it kills and reaps the child.
pub struct BusStream {
    child: Child,
}

impl BusStream {
    /// The child process's OS pid while running.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }
}

impl Drop for BusStream {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Host-controlled owner of the `agent events` child process.
///
/// Starts nothing on its own: no child process exists until [`Follower::start_follow`] is
/// called. [`Follower::stop_follow`] (and dropping the `Follower`) kills and reaps the child
/// synchronously and advances the generation so late callbacks from a stopped stream are
/// ignored.
#[derive(Default)]
pub struct Follower {
    stream: Option<BusStream>,
    generation: u64,
}

impl Follower {
    pub fn new() -> Follower {
        Follower::default()
    }

    pub fn is_running(&self) -> bool {
        self.stream.is_some()
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn pid(&self) -> Option<u32> {
        self.stream.as_ref().map(BusStream::pid)
    }

    /// Starts following the bus using `cli.hosts`, stopping any earlier stream first.
    /// Returns the new stream's generation (`None` when `cli` is a fixture with no stream).
    pub fn start_follow<L, E>(
        &mut self,
        cli: &AgentCli,
        line: L,
        ended: E,
    ) -> Result<Option<u64>, String>
    where
        L: Fn(u64, BusLine) + Send + 'static,
        E: FnOnce(u64, Ended) + Send + 'static,
    {
        self.start_follow_hosts(cli, &cli.hosts, line, ended)
    }

    /// Starts following the bus with an explicit `hosts` list (typically
    /// [`crate::Model::follow_hosts`] or the `hosts` carried by
    /// [`crate::Effect::RestartFollow`], which adds `view.tasks_host` when fleet slices
    /// are wanted without widening `cli.hosts` for `manage view`), stopping any earlier
    /// stream first.
    pub fn start_follow_hosts<L, E>(
        &mut self,
        cli: &AgentCli,
        hosts: &[String],
        line: L,
        ended: E,
    ) -> Result<Option<u64>, String>
    where
        L: Fn(u64, BusLine) + Send + 'static,
        E: FnOnce(u64, Ended) + Send + 'static,
    {
        self.stop_follow();
        let stream_gen = self.generation;
        let stream = follow_bus_hosts(
            cli,
            hosts,
            move |b| line(stream_gen, b),
            move |e| ended(stream_gen, e),
        )?;
        let started = stream.is_some();
        self.stream = stream;
        Ok(started.then_some(stream_gen))
    }

    /// Stops following the bus: kills and reaps the long-lived `agent events` child
    /// synchronously.
    ///
    /// Note: any short-lived `agent manage view` subprocess already spawned on a worker
    /// thread finishes on its own (and calling [`crate::Model::stop_follow`] ensures its
    /// result triggers no further reads). Callers asserting zero child processes at idle
    /// should wait for those in-flight `manage view` tasks to finish after calling
    /// `stop_follow`.
    pub fn stop_follow(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.stream = None;
    }

    /// Clears the stream handle after the child exited on its own; returns `true` if
    /// `stream_gen` is still the active generation.
    pub fn on_ended(&mut self, stream_gen: u64) -> bool {
        if self.generation == stream_gen {
            self.stream = None;
            true
        } else {
            false
        }
    }
}

/// Starts following the bus using `cli.hosts`: `line` gets each line it understands, on
/// the stream's own thread, and `ended` once, with why and whether it had connected, when
/// the stream stops. `None` with no `agent` to run (a fixture), or why it couldn't start.
pub fn follow_bus<L, E>(cli: &AgentCli, line: L, ended: E) -> Result<Option<BusStream>, String>
where
    L: Fn(BusLine) + Send + 'static,
    E: FnOnce(Ended) + Send + 'static,
{
    follow_bus_hosts(cli, &cli.hosts, line, ended)
}

/// Like [`follow_bus`], passing an explicit `hosts` list (empty means `--all-hosts`) so a
/// host using `--hosts` can include `view.tasks_host` for fleet events without widening
/// `cli.hosts` for `manage view`.
pub fn follow_bus_hosts<L, E>(
    cli: &AgentCli,
    hosts: &[String],
    line: L,
    ended: E,
) -> Result<Option<BusStream>, String>
where
    L: Fn(BusLine) + Send + 'static,
    E: FnOnce(Ended) + Send + 'static,
{
    let (Some(agent), None) = (&cli.agent, &cli.fixture) else {
        return Ok(None);
    };
    let args = follow_args(hosts);
    let mut child = Process::new(agent)
        .args(&cli.prefix_args)
        .args(&args)
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("couldn't run {}: {e}", agent.display()))?;
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    // stderr is read as it comes, so a chatty stream never fills the pipe; what it said
    // last goes with the news that the stream stopped.
    let last_err = std::thread::spawn(move || {
        let mut last = String::new();
        each_line(stderr, |l| {
            if !l.trim().is_empty() {
                last = l.trim().to_string();
            }
        });
        last
    });
    std::thread::spawn(move || {
        let mut connected = false;
        each_line(stdout, |l| {
            if let Some(b) = BusLine::parse(&l) {
                connected |= b == BusLine::Connected;
                line(b);
            }
        });
        let said = last_err.join().unwrap_or_default();
        ended(Ended {
            why: if said.is_empty() {
                "the stream ended".to_string()
            } else {
                format!("the stream ended; it last said: {said}")
            },
            connected,
        });
    });
    Ok(Some(BusStream { child }))
}

/// Calls `f` with each line `r` gives until it ends, a line that isn't UTF-8 included
/// (made lossy, never a reason to stop reading).
fn each_line(r: impl std::io::Read, mut f: impl FnMut(String)) {
    let mut r = BufReader::new(r);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match r.read_until(b'\n', &mut buf) {
            Ok(0) | Err(_) => return,
            Ok(_) => f(String::from_utf8_lossy(&buf)
                .trim_end_matches(['\n', '\r'])
                .to_string()),
        }
    }
}

/// Runs `job` on its own thread and hands its result to `done` there; the UI wakes itself
/// from `done` (Makepad: `Cx::post_action`).
pub fn spawn<R, J, D>(job: J, done: D)
where
    R: Send + 'static,
    J: FnOnce() -> R + Send + 'static,
    D: FnOnce(R) + Send + 'static,
{
    std::thread::spawn(move || done(job()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_manage::MessageLine;
    use std::sync::mpsc;

    fn scratch(name: &str) -> PathBuf {
        let d =
            std::env::temp_dir().join(format!("agent-manager-core-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[cfg(unix)]
    fn fake_agent(dir: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join("agent");
        std::fs::write(
            &p,
            "#!/bin/sh\nprintf '%s\\n' \"$@\" >> \"$(dirname \"$0\")/calls\"\necho \"ran $1\"\necho oops >&2\n[ \"$1\" = fail ] && exit 3\nexit 0\n",
        )
        .unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }

    #[test]
    fn view_args_adds_only_fresh_and_session_flags_as_needed() {
        assert_eq!(
            view_args(&[], None, false),
            vec![
                "manage",
                "view",
                "--json",
                "--untracked",
                "--usage-budget",
                "2s"
            ]
        );
        assert_eq!(
            view_args(&Slice::ALL, None, true),
            vec![
                "manage",
                "view",
                "--json",
                "--untracked",
                "--usage-budget",
                "2s",
                "--fresh"
            ]
        );
        assert_eq!(
            view_args(&[Slice::Agents], None, false),
            vec!["manage", "view", "--json", "--only", "agents"]
        );
        assert_eq!(
            view_args(&[Slice::Sessions, Slice::Agents], Some("phone"), true),
            vec![
                "manage",
                "view",
                "--json",
                "--untracked",
                "--usage-budget",
                "2s",
                "--only",
                "agents,sessions",
                "--fresh",
                "--host",
                "phone"
            ]
        );
        assert_eq!(
            view_args(&[Slice::Friction], Some("hub"), false),
            vec![
                "manage", "view", "--json", "--only", "friction", "--host", "hub"
            ]
        );
    }

    // The only test that writes and runs a script: two doing it at once race (a fork in
    // one inherits the other's open write and exec fails with "Text file busy").
    #[cfg(unix)]
    #[test]
    fn runs_the_binary_and_reports() {
        let d = scratch("run");
        let agent = fake_agent(&d);
        let out = run(Some(&agent), &Command::new(&["cleanup", "x y"]));
        assert!(out.ok(), "{out:?}");
        assert_eq!(out.stdout, "ran cleanup\n");
        assert!(out.text().contains("oops"));
        let calls = std::fs::read_to_string(d.join("calls")).unwrap();
        assert_eq!(calls, "cleanup\nx y\n", "arguments go through unsplit");
        let out = run(Some(&agent), &Command::new(&["fail"]));
        assert_eq!(out.code, Some(3));
        assert!(out.summary().contains("exit 3"));
        assert_eq!(out.headline(), "failed (exit 3): agent fail");
        let out = run(Some(&d.join("nope")), &Command::new(&["list"]));
        assert!(out.summary().contains("couldn't run"));

        // A view that isn't JSON says which command printed it.
        let cli = AgentCli::binary(agent);
        let e = read_view(&cli).unwrap_err();
        assert!(
            e.contains("agent manage view --json") && e.contains("bad JSON"),
            "{e}"
        );

        // One host's view with a single slice omits --untracked/--usage-budget and passes --only.
        std::fs::remove_file(d.join("calls")).ok();
        let e = read_host_view_opts(&cli, "phone", &[Slice::Friction], true).unwrap_err();
        assert!(
            e.contains("--only friction")
                && e.contains("--fresh")
                && e.contains("--host phone")
                && e.contains("bad JSON"),
            "{e}"
        );
        let calls = std::fs::read_to_string(d.join("calls")).unwrap();
        assert_eq!(
            calls,
            "manage\nview\n--json\n--only\nfriction\n--fresh\n--host\nphone\n"
        );

        // Older local `agent` rejecting `--only` or `--fresh` with "unknown flag" falls back
        // to a full view read automatically.
        {
            use std::os::unix::fs::PermissionsExt;
            let old = d.join("agent-old-manage");
            std::fs::write(
                &old,
                "#!/bin/sh\n\
                 for a in \"$@\"; do\n\
                   case \"$a\" in\n\
                     --only|--fresh) echo \"Error: unknown flag: $a\" >&2; exit 1 ;;\n\
                   esac\n\
                 done\n\
                 echo '{\"at\":\"2026-12-04T00:00:00Z\",\"host\":\"hub\",\"hosts\":[{\"host\":\"hub\",\"reachable\":true}]}'\n",
            )
            .unwrap();
            std::fs::set_permissions(&old, std::fs::Permissions::from_mode(0o755)).unwrap();
            let old_cli = AgentCli::binary(old);
            let v = read_view_opts(&old_cli, &[Slice::Agents], true)
                .expect("fallback on unknown --only/--fresh");
            assert_eq!(v.host, "hub");
            assert_eq!(v.hosts.len(), 1);
            let hv = read_host_view_opts(&old_cli, "hub", &[Slice::Friction], true)
                .expect("host fallback on unknown --only/--fresh");
            assert_eq!(hv.hosts.len(), 1);
        }

        follows_the_bus(&d);
        std::fs::remove_dir_all(d).ok();
    }

    /// Runs inside the test above, for the same reason: it writes and runs scripts.
    #[cfg(unix)]
    fn follows_the_bus(d: &Path) {
        use std::os::unix::fs::PermissionsExt;
        use std::time::Duration;
        let script = |name: &str, body: &str| {
            let p = d.join(name);
            std::fs::write(&p, format!("#!/bin/sh\n{body}")).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
            AgentCli::binary(p)
        };
        let follow = |cli: &AgentCli| {
            let (tx, rx) = mpsc::channel();
            let tx2 = tx.clone();
            let stream = follow_bus(
                cli,
                move |l| tx.send(Ok(l)).unwrap(),
                move |why| tx2.send(Err(why)).unwrap(),
            )
            .unwrap()
            .expect("a stream");
            (stream, rx)
        };

        // Every line it understands, in order (a bad byte doesn't stop it), then why it ended.
        let cli = script(
            "agent-events",
            "printf '%s\\n' \"$@\" > \"$(dirname \"$0\")/events-args\"\n\
             echo '{\"kind\":\"connected\"}'\n\
             printf 'not json \\377\\n'\n\
             echo '{\"kind\":\"changed\",\"host\":\"hub\",\"what\":\"roster\"}'\n\
             echo '{\"kind\":\"message\",\"type\":\"message\",\"id\":5,\"msg\":\"hub:1\",\"origin\":\"hub\",\"from\":\"lead@hub\",\"to\":\"api@hub\",\"at\":\"2026-12-04T12:00:00Z\",\"state\":\"typed\",\"via\":\"local\",\"preview\":\"hi\"}'\n\
             echo 'agent events: a bad line' >&2\n\
             echo 'Error: bus: not running' >&2\n\
             exit 1\n",
        );
        let (_stream, rx) = follow(&cli);
        let got: Vec<_> = (0..4)
            .map(|_| rx.recv_timeout(Duration::from_secs(10)).unwrap())
            .collect();
        assert_eq!(
            got,
            vec![
                Ok(BusLine::Connected),
                Ok(BusLine::Changed {
                    host: "hub".into(),
                    what: "roster".into(),
                    id: String::new(),
                }),
                Ok(BusLine::Message(MessageLine {
                    id: 5,
                    msg: "hub:1".into(),
                    origin: "hub".into(),
                    from: "lead@hub".into(),
                    to: "api@hub".into(),
                    at: "2026-12-04T12:00:00Z".into(),
                    state: "typed".into(),
                    via: "local".into(),
                    preview: "hi".into(),
                })),
                Err(Ended {
                    why: "the stream ended; it last said: Error: bus: not running".into(),
                    connected: true,
                }),
            ]
        );
        let args = std::fs::read_to_string(d.join("events-args")).unwrap();
        assert_eq!(args, "-q\nevents\n--all-hosts\n--json\n--all-kinds\n");

        // Follower starts no process on its own, spawns on start_follow, and kills+reaps on
        // stop_follow so no process (nor zombie) remains running.
        let cli = script(
            "agent-quiet",
            "echo '{\"kind\":\"connected\"}'\nexec sleep 30\n",
        );
        let mut follower = Follower::new();
        assert!(!follower.is_running());
        assert_eq!(follower.pid(), None);
        let (tx, rx) = mpsc::channel();
        let tx2 = tx.clone();
        let gen1 = follower
            .start_follow(
                &cli,
                move |g, l| tx.send((g, Ok(l))).unwrap(),
                move |g, why| tx2.send((g, Err(why))).unwrap(),
            )
            .unwrap()
            .expect("started");
        assert!(follower.is_running());
        let pid = follower.pid().expect("child pid");
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(10)).unwrap(),
            (gen1, Ok(BusLine::Connected))
        );
        // The child process is alive while following.
        assert!(
            Process::new("kill")
                .args(["-0", &pid.to_string()])
                .status()
                .unwrap()
                .success(),
            "child pid {pid} should be alive while following"
        );
        follower.stop_follow();
        assert!(!follower.is_running());
        assert_eq!(follower.pid(), None);
        assert_ne!(follower.generation(), gen1);
        // kill -0 fails once the child is killed AND reaped (even a zombie returns 0).
        assert!(
            !Process::new("kill")
                .args(["-0", &pid.to_string()])
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success(),
            "child pid {pid} must be killed and reaped after stop_follow"
        );
        let (ended_gen, ended_res) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(ended_gen, gen1);
        assert_eq!(
            ended_res,
            Err(Ended {
                why: "the stream ended".into(),
                connected: true,
            })
        );
        assert!(
            !follower.on_ended(ended_gen),
            "late ended callback from stopped generation is ignored"
        );

        // One that never connected (an `agent` without --all-kinds) isn't worth restarting.
        let cli = script(
            "agent-old",
            "echo 'Error: unknown flag: --all-kinds' >&2\nexit 1\n",
        );
        let (_stream, rx) = follow(&cli);
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(10)).unwrap(),
            Err(Ended {
                why: "the stream ended; it last said: Error: unknown flag: --all-kinds".into(),
                connected: false,
            })
        );

        // A fixture follows nothing.
        let fixture = AgentCli::fixture(d.join("view.json"), None);
        assert!(follow_bus(&fixture, |_| {}, |_| {}).unwrap().is_none());
        assert_eq!(
            follower
                .start_follow(&fixture, |_, _| {}, |_, _| {})
                .unwrap(),
            None
        );
        assert!(!follower.is_running());
    }

    #[test]
    fn fixture_mode_without_an_agent_runs_nothing() {
        let out = run(None, &Command::new(&["cleanup", "builder"]));
        assert!(!out.ok());
        assert!(out.error.contains("not run"));
    }

    #[test]
    fn reads_a_fixture_and_trims_requested_slices() {
        let d = scratch("fixture");
        let f = d.join("view.json");
        let v = crate::fixture::view(crate::fixture::default_now());
        std::fs::write(&f, serde_json::to_string(&v).unwrap()).unwrap();
        let cli = AgentCli::fixture(f.clone(), None);
        assert_eq!(read_view(&cli).unwrap(), v);

        let partial = read_view_slices(&cli, &[Slice::Agents]).unwrap();
        for hv in &partial.hosts {
            assert_eq!(hv.slices, vec![Slice::Agents]);
            assert!(hv.sessions.is_empty());
            assert!(hv.friction.is_empty());
            assert!(hv.history.is_empty());
            assert!(hv.llm_usage.is_none());
        }
        assert!(!partial.hosts[0].agents.is_empty());
        assert!(partial.tasks.is_empty() && partial.decisions.is_empty());

        // Fleet-only slice drops host views and returns only the requested fleet slice.
        let tasks_only = read_view_slices(&cli, &[Slice::Tasks]).unwrap();
        assert!(tasks_only.hosts.is_empty());
        assert!(!tasks_only.tasks.is_empty());
        assert!(tasks_only.decisions.is_empty());

        // Single-item reads use `agent task show` / `agent decide show` args and read from fixture.
        let tr = ItemRead {
            seq: 1,
            kind: ItemKind::Task,
            id: "hub-t2".into(),
        };
        assert_eq!(
            item_args(&tr),
            vec!["task", "show", "--json", "--", "hub-t2"]
        );
        let Ok(ItemAnswer::Task(td)) = read_item_for(&cli, &tr) else {
            panic!("expected task detail");
        };
        assert_eq!(td.item.id, "hub-t2");

        let dr = ItemRead {
            seq: 2,
            kind: ItemKind::Decision,
            id: "hub-d1".into(),
        };
        assert_eq!(
            item_args(&dr),
            vec!["decide", "show", "--json", "--", "hub-d1"]
        );
        let Ok(ItemAnswer::Decision(dd)) = read_item_for(&cli, &dr) else {
            panic!("expected decision detail");
        };
        assert_eq!(dd.decision.id, "hub-d1");

        // Invalid item ids are rejected before touching the fixture or binary.
        assert!(
            read_item_for(
                &cli,
                &ItemRead {
                    seq: 3,
                    kind: ItemKind::Task,
                    id: "--help".into(),
                },
            )
            .unwrap_err()
            .contains("invalid")
        );

        std::fs::write(&f, "{").unwrap();
        assert!(read_view(&cli).unwrap_err().contains("view.json"));
        std::fs::remove_dir_all(d).ok();
    }

    #[test]
    fn spawn_hands_back_the_result() {
        let (tx, rx) = mpsc::channel();
        spawn(|| 6 * 7, move |r| tx.send(r).unwrap());
        assert_eq!(rx.recv().unwrap(), 42);
    }

    #[test]
    fn live_note_is_the_files_first_line() {
        assert_eq!(live_note_of(None), "live build");
        assert_eq!(live_note_of(Some("\n")), "live build");
        assert_eq!(
            live_note_of(Some("2 unapproved: wider held column\nmore")),
            "live build · 2 unapproved: wider held column"
        );
    }

    #[cfg(unix)]
    #[test]
    fn prefix_args_come_first_in_run_and_follow_and_empty_is_unchanged() {
        use std::time::Duration;

        let d = scratch("prefix");
        let empty = AgentCli::binary("/bin/sh");
        assert!(empty.prefix_args.is_empty());
        assert!(
            AgentCli::fixture(d.join("view.json"), None)
                .prefix_args
                .is_empty()
        );
        // Fixture without agent ignores prefix_args and reports not run.
        let no_agent = AgentCli::fixture(d.join("view.json"), None)
            .with_prefix_args(["--backend-config", "/tmp/cfg.json"]);
        let out = run_cli(&no_agent, &Command::new(&["list"]));
        assert!(!out.ok());
        assert!(out.error.contains("not run"));

        // Non-executable script run through `/bin/sh <script>` (no exec of freshly written
        // file: avoids Linux ETXTBSY and macOS syspolicyd stalls).
        let run_script = d.join("fake-run.sh");
        let run_log = d.join("run-args");
        std::fs::write(
            &run_script,
            format!(
                "printf '%s\\n' \"$@\" > '{}'\n\
                 for a in \"$@\"; do\n\
                   case \"$a\" in\n\
                     --only|--fresh) echo \"Error: unknown flag: $a\" >&2; exit 1 ;;\n\
                   esac\n\
                 done\n\
                 echo '{{\"at\":\"2026-12-04T00:00:00Z\",\"host\":\"hub\",\"hosts\":[{{\"host\":\"hub\",\"reachable\":true}}]}}'\n",
                run_log.display()
            ),
        )
        .unwrap();

        // 1. Prefix args precede the subcommand in run_cli (and chaining appends in order).
        let cli = AgentCli::binary("/bin/sh")
            .with_prefix_args([&run_script])
            .with_prefix_args(["--backend-config", "/cfg/backends.json"]);
        let out = run_cli(&cli, &Command::new(&["status", "builder"]));
        assert!(out.ok(), "{out:?}");
        assert_eq!(
            std::fs::read_to_string(&run_log).unwrap(),
            "--backend-config\n/cfg/backends.json\nstatus\nbuilder\n"
        );

        // 2. Prefix args precede `manage view` in read_view_opts (including fallback on
        // unknown `--only`/`--fresh`).
        let v = read_view_opts(&cli, &[Slice::Agents], true).expect("fallback view");
        assert_eq!(v.host, "hub");
        assert_eq!(
            std::fs::read_to_string(&run_log).unwrap(),
            "--backend-config\n/cfg/backends.json\nmanage\nview\n--json\n--untracked\n--usage-budget\n2s\n"
        );

        // 3. Empty extra prefix (only the `/bin/sh <script>` trampoline, plus an empty
        // prefix_args check on a plain command) passes subcommand arguments unchanged.
        let sh_only = AgentCli::binary("/bin/sh").with_prefix_args([&run_script]);
        let out = run_cli(&sh_only, &Command::new(&["list", "--json"]));
        assert!(out.ok(), "{out:?}");
        assert_eq!(std::fs::read_to_string(&run_log).unwrap(), "list\n--json\n");
        let plain = AgentCli::binary("/bin/echo");
        assert!(plain.prefix_args.is_empty());
        let out = run_cli(&plain, &Command::new(&["hello", "world"]));
        assert!(out.ok(), "{out:?}");
        assert_eq!(out.stdout, "hello world\n");

        // 4. Prefix args precede FOLLOW_ARGS in follow_bus and Follower::start_follow.
        let follow_script = d.join("fake-follow.sh");
        let follow_log = d.join("follow-args");
        std::fs::write(
            &follow_script,
            format!(
                "printf '%s\\n' \"$@\" > '{}'\n\
                 echo '{{\"kind\":\"connected\"}}'\n",
                follow_log.display()
            ),
        )
        .unwrap();
        let follow_cli = AgentCli::binary("/bin/sh").with_prefix_args([
            follow_script.as_os_str(),
            OsStr::new("--backend-config"),
            OsStr::new("/cfg/backends.json"),
        ]);
        let mut follower = Follower::new();
        let (tx, rx) = mpsc::channel();
        let tx2 = tx.clone();
        let stream_gen = follower
            .start_follow(
                &follow_cli,
                move |g, l| tx.send((g, Ok(l))).unwrap(),
                move |g, e| tx2.send((g, Err(e))).unwrap(),
            )
            .unwrap()
            .expect("started");
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(10)).unwrap(),
            (stream_gen, Ok(BusLine::Connected))
        );
        let (end_gen, end_res) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(end_gen, stream_gen);
        assert!(end_res.is_err());
        assert_eq!(
            std::fs::read_to_string(&follow_log).unwrap(),
            "--backend-config\n/cfg/backends.json\n-q\nevents\n--all-hosts\n--json\n--all-kinds\n"
        );

        // 5. Follow without extra prefix args passes FOLLOW_ARGS unchanged.
        let follow_plain = AgentCli::binary("/bin/sh").with_prefix_args([&follow_script]);
        let (tx, rx) = mpsc::channel();
        let tx2 = tx.clone();
        let _stream = follow_bus(
            &follow_plain,
            move |l| tx.send(Ok(l)).unwrap(),
            move |e| tx2.send(Err(e)).unwrap(),
        )
        .unwrap()
        .expect("stream");
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(10)).unwrap(),
            Ok(BusLine::Connected)
        );
        let _ = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            std::fs::read_to_string(&follow_log).unwrap(),
            "-q\nevents\n--all-hosts\n--json\n--all-kinds\n"
        );

        std::fs::remove_dir_all(d).ok();
    }

    #[test]
    fn view_and_follow_args_pass_departed_and_hosts() {
        assert_eq!(
            follow_args(&[]),
            vec!["-q", "events", "--all-hosts", "--json", "--all-kinds"]
        );
        assert_eq!(
            follow_args(&["hub".into(), "laptop".into()]),
            vec![
                "-q",
                "events",
                "--hosts",
                "hub,laptop",
                "--json",
                "--all-kinds"
            ]
        );
        // --departed is added when agents slice is requested (or all slices), not for non-agent slices.
        assert_eq!(
            view_args_with(
                &[Slice::Agents],
                None,
                &["hub".into(), "phone".into()],
                true,
                true
            ),
            vec![
                "manage",
                "view",
                "--json",
                "--only",
                "agents",
                "--departed",
                "--fresh",
                "--hosts",
                "hub,phone"
            ]
        );
        assert_eq!(
            view_args_with(&[Slice::Friction], None, &["hub".into()], false, true),
            vec![
                "manage", "view", "--json", "--only", "friction", "--hosts", "hub"
            ]
        );
        // Explicit single host uses --host (not --hosts) while keeping --departed.
        assert_eq!(
            view_args_with(
                &[Slice::Agents],
                Some("phone"),
                &["hub".into(), "phone".into()],
                true,
                true
            ),
            vec![
                "manage",
                "view",
                "--json",
                "--only",
                "agents",
                "--departed",
                "--fresh",
                "--host",
                "phone"
            ]
        );
        // AgentCli::with_hosts splits CSV, trims, and deduplicates preserving order.
        let cli = AgentCli::binary("agent").with_departed(true).with_hosts([
            "hub, laptop",
            "hub",
            " phone ",
        ]);
        assert!(cli.departed);
        assert_eq!(cli.hosts, vec!["hub", "laptop", "phone"]);
    }

    #[cfg(unix)]
    #[test]
    fn departed_and_hosts_cli_and_fixture_options() {
        use std::time::Duration;

        let d = scratch("departed-hosts");
        let args_log = d.join("args.log");
        let run_script = d.join("run.sh");
        std::fs::write(
            &run_script,
            format!(
                "printf '%s\\n' \"$@\" > '{}'\n\
                 echo '{{\"at\":\"2026-12-05T00:00:00Z\",\"host\":\"hub\",\"hosts\":[{{\"host\":\"hub\",\"reachable\":true}}]}}'\n",
                args_log.display()
            ),
        )
        .unwrap();

        let cli = AgentCli::binary("/bin/sh")
            .with_prefix_args([&run_script])
            .with_departed(true)
            .with_hosts(["hub", "phone"]);

        // 1. read_view_opts passes --departed and --hosts hub,phone.
        let v = read_view_opts(&cli, &[Slice::Agents], true).unwrap();
        assert_eq!(v.host, "hub");
        assert_eq!(
            std::fs::read_to_string(&args_log).unwrap(),
            "manage\nview\n--json\n--only\nagents\n--departed\n--fresh\n--hosts\nhub,phone\n"
        );

        // 2. read_host_view_for passes --departed ONLY when read.departed is true (not on
        //    routine Status/Stop/SessionStart reads).
        let routine_read = HostRead {
            host: "phone".into(),
            seq: 1,
            slices: vec![Slice::Agents],
            fresh: true,
            departed: false,
        };
        let _ = read_host_view_for(&cli, &routine_read).unwrap();
        assert_eq!(
            std::fs::read_to_string(&args_log).unwrap(),
            "manage\nview\n--json\n--only\nagents\n--fresh\n--host\nphone\n"
        );
        let removed_read = HostRead {
            departed: true,
            ..routine_read
        };
        let _ = read_host_view_for(&cli, &removed_read).unwrap();
        assert_eq!(
            std::fs::read_to_string(&args_log).unwrap(),
            "manage\nview\n--json\n--only\nagents\n--departed\n--fresh\n--host\nphone\n"
        );

        // 3. follow_bus_hosts overrides cli.hosts (e.g. adding tasks_host without widening cli.hosts).
        let follow_log = d.join("follow.log");
        let follow_script = d.join("follow.sh");
        std::fs::write(
            &follow_script,
            format!(
                "printf '%s\\n' \"$@\" > '{}'\n\
                 echo '{{\"kind\":\"connected\",\"reason\":\"start\",\"at\":\"t\"}}'\n",
                follow_log.display()
            ),
        )
        .unwrap();
        let follow_cli = AgentCli::binary("/bin/sh")
            .with_prefix_args([&follow_script])
            .with_hosts(["laptop"]);
        let (tx, rx) = mpsc::channel();
        let tx2 = tx.clone();
        let _stream = follow_bus_hosts(
            &follow_cli,
            &["laptop".into(), "hub".into()],
            move |l| tx.send(Ok(l)).unwrap(),
            move |e| tx2.send(Err(e)).unwrap(),
        )
        .unwrap()
        .expect("stream");
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(10)).unwrap(),
            Ok(BusLine::Connected)
        );
        let _ = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            std::fs::read_to_string(&follow_log).unwrap(),
            "-q\nevents\n--hosts\nlaptop,hub\n--json\n--all-kinds\n"
        );

        // 4. Older local agent rejecting --departed falls back while keeping --hosts;
        //    rejecting --hosts must NOT silently drop --hosts.
        let no_dep_script = d.join("no-dep.sh");
        std::fs::write(
            &no_dep_script,
            format!(
                "printf '%s\\n' \"$@\" > '{}'\n\
                 for a in \"$@\"; do\n\
                   if [ \"$a\" = \"--departed\" ]; then echo 'Error: unknown flag: --departed' >&2; exit 1; fi\n\
                 done\n\
                 echo '{{\"at\":\"2026-12-05T00:00:00Z\",\"host\":\"hub\",\"hosts\":[{{\"host\":\"hub\",\"reachable\":true}}]}}'\n",
                args_log.display()
            ),
        )
        .unwrap();
        let no_dep_cli = AgentCli::binary("/bin/sh")
            .with_prefix_args([&no_dep_script])
            .with_departed(true)
            .with_hosts(["hub"]);
        let v = read_view_opts(&no_dep_cli, &[Slice::Agents], false).unwrap();
        assert_eq!(v.host, "hub");
        assert_eq!(
            std::fs::read_to_string(&args_log).unwrap(),
            "manage\nview\n--json\n--untracked\n--usage-budget\n2s\n--hosts\nhub\n"
        );

        let no_hosts_script = d.join("no-hosts.sh");
        std::fs::write(
            &no_hosts_script,
            "for a in \"$@\"; do\n\
               if [ \"$a\" = \"--hosts\" ]; then echo 'Error: unknown flag: --hosts' >&2; exit 1; fi\n\
             done\n\
             echo '{\"at\":\"2026-12-05T00:00:00Z\",\"host\":\"hub\",\"hosts\":[]}'\n",
        )
        .unwrap();
        let no_hosts_cli = AgentCli::binary("/bin/sh")
            .with_prefix_args([&no_hosts_script])
            .with_departed(true)
            .with_hosts(["hub"]);
        let err = read_view_opts(&no_hosts_cli, &[Slice::Agents], false).unwrap_err();
        assert!(err.contains("unknown flag: --hosts"), "{err}");

        // 5. Fixture mode respects hosts and departed filters.
        let mut fix_view = crate::fixture::view(crate::fixture::default_now());
        fix_view.hosts[0].agents.push(crate::AgentRow {
            name: "gone".into(),
            backend: "claude".into(),
            status: "ended".into(),
            end_reason: "closed".into(),
            ended_at: "2026-12-04T00:00:00Z".into(),
            live: false,
            attached: Some(false),
            resumable: false,
            ..Default::default()
        });
        let fix_path = d.join("view.json");
        std::fs::write(&fix_path, serde_json::to_vec(&fix_view).unwrap()).unwrap();
        let fix_default = AgentCli::fixture(&fix_path, None).with_hosts(["hub"]);
        let got = read_view(&fix_default).unwrap();
        assert_eq!(got.hosts.len(), 1);
        assert_eq!(got.hosts[0].host, "hub");
        assert!(!got.hosts[0].agents.iter().any(|a| a.name == "gone"));

        let fix_dep = fix_default.with_departed(true);
        let got_dep = read_view(&fix_dep).unwrap();
        assert!(
            got_dep.hosts[0]
                .agents
                .iter()
                .any(|a| a.name == "gone" && !a.live)
        );

        std::fs::remove_dir_all(d).ok();
    }
}
