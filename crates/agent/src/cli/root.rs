//! The root command, `agent help`, the global flags, and running a command line
//! (Go: internal/cli/root.go).

use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::time::SystemTime;

use agent_backend::Registry;
use agent_base::config::{self, Config};
use agent_base::gostd::filepath;
use agent_bus::{Conn, Publisher};
use agent_service::{AgentService, EventPublisher};
use agent_store::Store;
use agent_termd::Ops;
use anyhow::Context as _;
use clap::parser::ValueSource;
use clap::{ArgMatches, FromArgMatches as _};

use super::command::{ArgRule, Cmd, Def, Doc, Run};
use super::output::{flag_error, root_args, run_group, unknown_command, usage_error};
use super::{flags, help, history, orient, version};

pub const ROOT: Doc = Doc {
    use_line: "agent",
    short: "Coordinate AI agents running in g3d-termd sessions",
    long: r#"agent spawns AI agents (claude, agy) in g3d-termd sessions and
coordinates them: messages, status, permission prompts, and shared state, on
this host or across hosts linked by the agent bus.

Run "agent" alone for a short orientation (who you are, your agents, the bus);
"agent help <command>" has each command's details and examples.

Results go to stdout; a hint about what to do next may follow on stderr
(-q drops it). Exit codes: 0 done, 1 failed; wait exits 2 when it times out,
and friction add exits 3 when it finds a similar entry instead of filing.

If agent gets in your way, "agent friction add" tells the people who fix it."#,
    example: r#"  agent spawn helper --backend claude
  agent send helper "summarize README.md" && agent wait helper --for idle --next
  agent state get helper _result"#,
    args: ArgRule::Custom(root_args),
    ..Doc::DEFAULT
};

/// The global flags (Go: the root's persistent flags), on every command.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct Globals {
    #[arg(
        long = "backend",
        value_name = "string",
        default_value = "",
        help = "Backend for spawn: claude, agy, or shell (spawn requires it or --backend-config)"
    )]
    pub backend: String,
    #[arg(
        long = "backend-config",
        value_name = "string",
        default_value = "",
        help = "JSON file defining a custom backend (or app settings); pass it again to status/wait for agents spawned with it"
    )]
    pub backend_config: String,
    #[arg(
        long = "quiet",
        short = 'q',
        help = "Don't print hints (results and errors still print; config: quiet; --quiet=false overrides)"
    )]
    pub quiet: bool,
    #[arg(
        long = "termd-ns",
        value_name = "string",
        default_value = "",
        help = "g3d-termd namespace (default: agents; never default)"
    )]
    pub termd_ns: String,
}

/// The root command's own flags.
#[derive(clap::Args, Debug, Clone)]
pub struct RootArgs {
    // cobra's own --version flag would take -v, which status uses for verbose.
    #[arg(long = "version", help = "Print which build of agent this is")]
    pub version: bool,
    #[arg(long = "json", help = "With --version, print build info as JSON")]
    pub json: bool,
    /// Words that aren't a command: refused by ROOT.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

// `agent help` replaces cobra's help command, which takes a word the root's Args
// accept for an unknown command and prints the root's help for it.
pub const HELP: Doc = Doc {
    use_line: "help [command]",
    short: "Help about any command",
    long: "Help prints a command's details and examples, or with no command, the list of commands.",
    example: r#"  agent help
  agent help wait
  agent help friction add"#,
    args: ArgRule::Any,
    skip_setup: true,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct HelpArgs {
    /// The command to explain, as its path of words.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn help_def() -> Def {
    leaf!(HELP, HelpArgs, run_help)
}

/// Prints a command's help, found by its words as the command line would find
/// it.
pub fn run_help(ctx: &Ctx, args: &HelpArgs) -> anyhow::Result<()> {
    let (cmd, rest) = find(tree(), &args.args);
    if let Some(word) = rest.first() {
        return Err(unknown_command(&cmd, word));
    }
    ctx.write_out(&help::render(&cmd))
}

/// The whole command tree: the root, its grouped commands in `agent help`'s
/// order, then help, then cobra's hidden completion command.
pub fn root_def() -> Def {
    // `agent` alone orients (orient.rs).
    let mut root = leaf!(ROOT, RootArgs, orient::run_orient);
    for group in super::command_groups() {
        root.groups.push((group.id, group.title));
        for mut def in group.defs {
            def.group_id = group.id;
            root.subs.push(def);
        }
    }
    root.subs.push(help_def());
    root.subs.push(super::completion::def());
    root
}

/// The tree, built once per process.
pub fn tree() -> &'static Def {
    static TREE: OnceLock<Def> = OnceLock::new();
    TREE.get_or_init(root_def)
}

/// The command at this path below `agent` ("brief set"), for a run fn that
/// words an error with its usage (Go: the *cobra.Command a RunE gets).
pub fn command(path: &str) -> Cmd<'static> {
    Cmd::root(tree())
        .lookup(path)
        .unwrap_or_else(|| panic!("no command {path:?} in the tree"))
}

/// Runs the command line this process was started with, printing an error as
/// cobra does ("Error: ..." on stderr). The exit code for its error is
/// exit::exit_code(err).
pub fn execute() -> anyhow::Result<()> {
    let argv: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let mut ctx = Ctx::new(
        Box::new(super::output::GoStdio::Stdout),
        Box::new(super::output::GoStdio::Stderr),
    );
    ctx.err_is_stderr = true;
    execute_ctx(&mut ctx, &argv)
}

/// Runs a command line (the words after "agent") with these stdout and stderr,
/// and records the run in the command log (Go: Execute).
pub fn execute_with(argv: &[String], out: Writer, err: Writer) -> anyhow::Result<()> {
    execute_ctx(&mut Ctx::new(out, err), argv)
}

/// execute_with on a Ctx the caller made: a test's, with its own config.
pub fn execute_ctx(ctx: &mut Ctx, argv: &[String]) -> anyhow::Result<()> {
    ctx.argv = Some(argv.to_vec());
    let result = run_line(ctx, tree(), argv);
    if let Err(e) = &result {
        if !super::exit::is_silent(e) {
            let _ = writeln!(ctx.err(), "Error: {e:#}");
        }
        if let Some(hint) = super::exit::error_hint(e) {
            ctx.hint(hint);
        }
    }
    if !ctx.run_recorded.load(Ordering::Relaxed) {
        history::record_command(ctx, argv, ctx.start, result.as_ref().err());
    }
    ctx.close_bus_publisher();
    result
}

/// Runs a command line on a test's Ctx as the CLI would, but writes no
/// command-log row and keeps the bus publisher open: a test runs several
/// lines on one Ctx. Each starts with no hint printed, as a new process does.
#[cfg(test)]
pub(crate) fn run_words(ctx: &mut Ctx, argv: &[&str]) -> anyhow::Result<()> {
    let argv: Vec<String> = argv.iter().map(|s| s.to_string()).collect();
    ctx.hinted.store(false, Ordering::Relaxed);
    run_line(ctx, tree(), &argv)
}

/// Finds the command for a line, parses its flags and arguments, and runs it, in
/// cobra's order: flags, --help, --version, the argument rule, setup, required
/// and exclusive flags, then the command.
fn run_line(ctx: &mut Ctx, root: &Def, argv: &[String]) -> anyhow::Result<()> {
    let (cmd, rest) = find(root, argv);
    ctx.path = cmd.path_below_root();
    let matches = parse_flags(&cmd, &rest)?;
    ctx.parsed(&cmd, matches.clone())?;
    let def = cmd.def();
    if matches.get_one::<bool>("help") == Some(&true) {
        return ctx.write_out(&help::render(&cmd));
    }
    if !cmd.has_parent() && matches.get_one::<bool>("version") == Some(&true) {
        if matches.get_one::<bool>("json") == Some(&true) {
            return ctx.write_out(&format!("{}\n", version::version_json()?));
        }
        return ctx.write_out(&format!("{}\n", version::version_line()));
    }
    if !cmd.has_parent() && matches.get_one::<bool>("json") == Some(&true) {
        anyhow::bail!("--json on root agent requires --version");
    }
    if !def.runnable() {
        return ctx.write_out(&help::render(&cmd));
    }
    let args = positionals(&matches);
    check_args(&cmd, &matches, &args)?;
    if !def.doc.skip_setup {
        ctx.setup(&cmd)?;
    }
    check_flag_rules(&cmd, &matches)?;
    match def.run {
        Run::Leaf(run) => run(ctx, &matches),
        Run::Group => run_group(ctx, &cmd, &args),
        Run::Topic => ctx.write_out(&help::render(&cmd)),
    }
}

/// Parses a command's flags and arguments: the words of the line but the ones
/// that named the command.
pub fn parse_flags(cmd: &Cmd, rest: &[String]) -> anyhow::Result<ArgMatches> {
    let parser = cmd.def().clap_command();
    parser.try_get_matches_from(rest).map_err(|e| {
        flag_error(
            cmd,
            &flags::pflag_message(&e, &cmd.def().clap_command(), rest),
        )
    })
}

/// A command's positional arguments.
pub fn positionals(m: &ArgMatches) -> Vec<String> {
    m.get_many::<String>("args")
        .map(|v| v.cloned().collect())
        .unwrap_or_default()
}

/// Checks the positional arguments against the command's rule; a command's own
/// rule (not the root's) says its usage and first example when it refuses them.
pub fn check_args(cmd: &Cmd, m: &ArgMatches, args: &[String]) -> anyhow::Result<()> {
    let rule = cmd.def().doc.args;
    rule.check(cmd, m, args).map_err(|err| {
        if cmd.has_parent() && !matches!(rule, ArgRule::Any) {
            usage_error(cmd, err)
        } else {
            err
        }
    })
}

/// cobra's ValidateRequiredFlags and ValidateFlagGroups (mutually exclusive).
fn check_flag_rules(cmd: &Cmd, m: &ArgMatches) -> anyhow::Result<()> {
    let doc = cmd.def().doc;
    let changed = changed_flags(cmd, m);
    let missing: Vec<&str> = doc
        .required
        .iter()
        .copied()
        .filter(|f| !changed.contains(*f))
        .collect();
    if !missing.is_empty() {
        anyhow::bail!("required flag(s) \"{}\" not set", missing.join("\", \""));
    }
    for group in doc.exclusive {
        let mut set: Vec<&str> = group
            .iter()
            .copied()
            .filter(|f| changed.contains(*f))
            .collect();
        if set.len() > 1 {
            set.sort();
            anyhow::bail!(
                "if any flags in the group [{}] are set none of the others can be; [{}] were all set",
                group.join(" "),
                set.join(" ")
            );
        }
    }
    Ok(())
}

/// The long names of the flags given on the command line.
fn changed_flags(cmd: &Cmd, m: &ArgMatches) -> HashSet<String> {
    let parser = cmd.def().clap_command();
    parser
        .get_arguments()
        .filter(|a| !a.is_positional())
        .filter(|a| m.value_source(a.get_id().as_str()) == Some(ValueSource::CommandLine))
        .filter_map(|a| a.get_long().map(str::to_string))
        .collect()
}

/// cobra's Find: follows the words of the line that aren't flags (nor the values
/// of flags that take one) down the tree, and returns the command they lead to
/// and the line without those words.
pub fn find<'a>(root: &'a Def, args: &[String]) -> (Cmd<'a>, Vec<String>) {
    let mut cmd = Cmd::root(root);
    let mut args = args.to_vec();
    loop {
        let words = strip_flags(&args, &cmd);
        let Some(next) = words.first() else { break };
        let Some(sub) = cmd.def().find_sub(next) else {
            break;
        };
        args = args_minus_first(&args, next, &cmd);
        cmd = cmd.child(sub);
    }
    (cmd, args)
}

/// Whether the flag a word names (by long name, or one short letter) is a bool
/// flag of cmd, which takes no separate value (pflag's NoOptDefVal). Not -h: cobra
/// only adds it to the command it found, so while finding it, -h and --help are
/// unknown flags that take the next word ("agent -h send" prints agent's help).
fn takes_no_value(cmd: &Cmd, word: &str) -> bool {
    let parser = cmd.def().clap_command();
    let mut flags = parser.get_arguments().filter(|a| a.get_id() != "help");
    let arg = if let Some(long) = word.strip_prefix("--") {
        flags.find(|a| {
            a.get_long() == Some(long) || a.get_all_aliases().is_some_and(|al| al.contains(&long))
        })
    } else {
        let short = word[1..].chars().next();
        flags.find(|a| a.get_short().is_some() && a.get_short() == short)
    };
    arg.is_some_and(flags::is_bool)
}

/// Whether a word is a flag that takes the next word as its value: a flag that
/// isn't cmd's bool flag (an unknown one too), without "=", either long or a
/// single short letter.
fn flag_with_value(cmd: &Cmd, s: &str) -> bool {
    if s.contains('=') {
        return false;
    }
    (s.starts_with("--") || (s.starts_with('-') && s.len() == 2)) && !takes_no_value(cmd, s)
}

/// cobra's stripFlags: the words of args that aren't flags or their values.
fn strip_flags(args: &[String], cmd: &Cmd) -> Vec<String> {
    let mut words = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let s = &args[i];
        i += 1;
        if s == "--" {
            break;
        }
        if flag_with_value(cmd, s) {
            // "--flag value": skip the value, or stop if it is the last word.
            if args.len() - i <= 1 {
                break;
            }
            i += 1;
        } else if !s.is_empty() && !s.starts_with('-') {
            words.push(s.clone());
        }
    }
    words
}

/// cobra's argsMinusFirstX: args without the first word x that isn't a flag or a
/// flag's value.
fn args_minus_first(args: &[String], x: &str, cmd: &Cmd) -> Vec<String> {
    let mut pos = 0;
    while pos < args.len() {
        let s = &args[pos];
        if s == "--" {
            break;
        }
        if flag_with_value(cmd, s) {
            pos += 2;
            continue;
        }
        if !s.starts_with('-') && s == x {
            let mut out = args.to_vec();
            out.remove(pos);
            return out;
        }
        pos += 1;
    }
    args.to_vec()
}

/// Where a command writes: stdout or stderr, or a buffer in tests.
pub type Writer = Box<dyn Write + Send>;

/// A buffer to hand a command as its stdout or stderr, and read back after.
#[derive(Clone, Default)]
pub struct SharedBuf(Arc<(Mutex<Vec<u8>>, Condvar)>);

impl SharedBuf {
    pub fn contents(&self) -> String {
        String::from_utf8_lossy(&self.lock()).into_owned()
    }

    pub fn clear(&self) {
        self.lock().clear();
    }

    /// Waits, woken by each write, until the contents satisfy cond, and
    /// returns them: as Err if they still don't after timeout.
    #[cfg(test)]
    pub fn wait_for(
        &self,
        timeout: std::time::Duration,
        cond: impl Fn(&str) -> bool,
    ) -> Result<String, String> {
        let (b, res) = self
            .0
            .1
            .wait_timeout_while(self.lock(), timeout, |b| !cond(&String::from_utf8_lossy(b)))
            .unwrap_or_else(|e| e.into_inner());
        let s = String::from_utf8_lossy(&b).into_owned();
        if res.timed_out() { Err(s) } else { Ok(s) }
    }

    fn lock(&self) -> MutexGuard<'_, Vec<u8>> {
        self.0.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn writer(&self) -> Writer {
        Box::new(self.clone())
    }
}

impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.lock().write(buf)?;
        self.0.1.notify_all();
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What a running command has to work with: the global flags, which flags were
/// given, its stdout and stderr, and what setup opens (Go: the package's shared
/// state: cfg, store, tmuxClient, backends, agentService, quiet, hinted). It is
/// built before the line is parsed and opens nothing. Setup builds the config
/// and opens the store, for every command but help and version, which must
/// work even when nothing else does (and --help, which runs no setup); the
/// termd client and the service are made the first time a command asks for
/// them ([`Ctx::termd`], [`Ctx::service`]).
///
/// Tests put in what Go's tests put in its package variables: a config for
/// setup to start from (`base_cfg`), or the config, store and termd client
/// themselves (`set_cfg`, `set_store`, `set_termd`) before calling a run fn.
pub struct Ctx {
    pub globals: Globals,
    /// The command below `agent`: "send", "state set"; "" for `agent` itself.
    pub path: String,
    /// When this run began (Go: runStart).
    pub start: SystemTime,
    changed: HashSet<String>,
    matches: Option<ArgMatches>,
    out: Mutex<Writer>,
    err: Mutex<Writer>,
    err_is_stderr: bool,
    /// Whether a hint was printed: at most one per command.
    pub(crate) hinted: AtomicBool,
    /// Whether the run's command-log row is written: a run that execs another
    /// program (exec::exec_into) writes it first.
    pub(crate) run_recorded: AtomicBool,
    /// The config setup starts from instead of the default one (the data dir
    /// beside the binary): a test's.
    pub base_cfg: Option<Config>,
    /// Go: cfg. Set by setup.
    cfg: OnceLock<Config>,
    /// Provenance metadata and unknown-key warnings from loading `<data dir>/config.json`.
    pub(crate) config_meta: config::ConfigMeta,
    /// Go: store. Opened by store().
    store: OnceLock<Arc<Store>>,
    /// Go: tmuxClient. Opened by termd().
    termd: OnceLock<Arc<dyn Ops>>,
    /// Go: backends. Built by setup (setup_backends), or by backends() for a
    /// test that skipped setup.
    backends: OnceLock<Arc<Registry>>,
    /// Go: backendConfigErr: why --backend-config didn't load as a custom
    /// backend, for spawn's errors (the file may be an app config instead).
    backend_config_err: Option<String>,
    /// Go: agentService. Opened by service().
    service: OnceLock<Arc<AgentService>>,
    /// Go: busConnect's replacement in tests: a connector to a test bus. None
    /// connects to this host's bus (agent_bus::connect_local).
    bus_connector: Arc<Mutex<Option<BusConnector>>>,
    /// Go: busPublisher. Made by bus_publisher(), closed when the run ends.
    publisher: OnceLock<Arc<Publisher>>,
    /// Go: callerChain's replacement in tests.
    caller_chain: Mutex<Option<CallerChain>>,
    /// Go: cachedCaller*: what the walk found, for this AGENT_NAME.
    cached_caller: Mutex<Option<(String, Walk)>>,
    /// Tests: the terminals the caller walk looks in (walk_panes).
    walk_panes: Mutex<Option<WalkPanes>>,
    /// Tests: a pid's termd cgroup leaf (set_cgroup_leaf).
    cgroup_leaf: Mutex<Option<CgroupLeaf>>,
    /// Tests: exec_into records its execs here instead of making them, and
    /// finds every program named without a path at /usr/bin/<name> (Go:
    /// stubExec's execProcess and lookPath).
    pub exec_calls: Option<Arc<Mutex<Vec<super::exec::ExecCall>>>>,
    /// Tests: a dream's workers are recorded here (with a shell agent record
    /// in the store) instead of spawned, so a dream's steps run without a
    /// Claude CLI.
    pub dream_spawns: Option<Arc<Mutex<Vec<agent_service::SpawnOptions>>>>,
    /// Tests: whether stdin is a terminal (Go: attachTerminal); None asks stdin.
    pub attach_terminal: Option<bool>,
    /// Test override for `agent run`'s caller working directory (None reads
    /// `os::getwd()`), so parallel tests never mutate process-global cwd.
    pub(crate) run_cwd: Option<String>,
    /// Test override for `agent run`'s `systemd_run` binary (None uses
    /// `"systemd-run"`; `Some("")` runs plainly without touching host systemd).
    pub(crate) run_systemd: Option<String>,
    /// The command line's words after "agent", as execute_ctx ran it, for the
    /// command-log row exec_into writes (Go: os.Args[1:]); None outside a run.
    pub(crate) argv: Option<Vec<String>>,
    /// What the command reads as its stdin (Go: os.Stdin): None reads the
    /// process's, except in unit tests, which read nothing (set_stdin).
    stdin: Mutex<Option<Box<dyn std::io::Read + Send>>>,
}

/// A Ctx's opened parts, to make Ctxs from on other threads (Ctx::share).
#[derive(Clone)]
pub struct CtxShare {
    globals: Globals,
    store: Arc<Store>,
    termd: Arc<dyn Ops>,
    backends: Arc<Registry>,
    service: Arc<AgentService>,
    bus_connector: Arc<Mutex<Option<BusConnector>>>,
    publisher: Arc<Publisher>,
}

impl CtxShare {
    /// A Ctx over the shared parts, writing to out and err.
    pub fn ctx(&self, out: Writer, err: Writer) -> Ctx {
        let live_cfg = self.service.live_config();
        let mut ctx = Ctx::new(out, err);
        ctx.globals = self.globals.clone();
        ctx.base_cfg = Some(live_cfg.clone());
        ctx.set_cfg(live_cfg);
        ctx.set_store(Arc::clone(&self.store));
        ctx.set_termd(Arc::clone(&self.termd));
        ctx.set_backends(Arc::clone(&self.backends));
        ctx.set_service(Arc::clone(&self.service));
        ctx.bus_connector = Arc::clone(&self.bus_connector);
        let _ = ctx.publisher.set(Arc::clone(&self.publisher));
        // The command's run records itself; this one never does.
        ctx.run_recorded.store(true, Ordering::Relaxed);
        ctx
    }

    /// A Ctx whose stdout and stderr go nowhere.
    pub fn quiet_ctx(&self) -> Ctx {
        self.ctx(Box::new(std::io::sink()), Box::new(std::io::sink()))
    }

    /// A quiet Ctx bound to a specific `AgentService` and its config (for
    /// `bus_handler_with`, where the served service may have its own host).
    pub fn quiet_ctx_with_service(&self, svc: Arc<AgentService>) -> Ctx {
        let cfg = svc.live_config();
        let mut ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
        ctx.globals = self.globals.clone();
        ctx.base_cfg = Some(cfg.clone());
        ctx.set_cfg(cfg);
        ctx.set_store(Arc::clone(svc.storage()));
        ctx.set_termd(Arc::clone(svc.tmux()));
        ctx.set_backends(Arc::clone(svc.backends()));
        ctx.set_service(svc);
        ctx.bus_connector = Arc::clone(&self.bus_connector);
        let _ = ctx.publisher.set(Arc::clone(&self.publisher));
        ctx.run_recorded.store(true, Ordering::Relaxed);
        ctx
    }
}

impl Ctx {
    /// Builds a quiet `Ctx` directly from an `AgentService` when no `CtxShare`
    /// is available (e.g. unit-test `BusServiceResolver` instances).
    pub(crate) fn quiet_from_service(svc: Arc<AgentService>) -> Ctx {
        let cfg = svc.live_config();
        let mut ctx = Ctx::new(Box::new(std::io::sink()), Box::new(std::io::sink()));
        ctx.base_cfg = Some(cfg.clone());
        ctx.set_cfg(cfg);
        ctx.set_store(Arc::clone(svc.storage()));
        ctx.set_termd(Arc::clone(svc.tmux()));
        ctx.set_backends(Arc::clone(svc.backends()));
        ctx.set_service(svc);
        ctx.run_recorded.store(true, Ordering::Relaxed);
        ctx
    }
}

/// What opens a connection to the bus (Go: busConnect's type,
/// natsbus.LocalConnector), shareable with the publisher.
pub type BusConnector = Arc<dyn Fn() -> anyhow::Result<Conn> + Send + Sync>;

/// This process and its ancestors, nearest first (Go: callerChain's type).
pub type CallerChain = Box<dyn Fn() -> anyhow::Result<Vec<i32>> + Send + Sync>;

/// The termd namespaces the caller walk reads: the default agents one,
/// whatever `--termd-ns` or RMUXAI_TERMD_NS say, and the `configured` one
/// too: one more namespace can only find more agents.
pub(crate) fn walk_namespaces(configured: &str) -> Vec<&str> {
    let mut namespaces = vec![config::DEFAULT_TERMD_NAMESPACE];
    if configured != config::DEFAULT_TERMD_NAMESPACE {
        namespaces.push(configured);
    }
    namespaces
}

/// A pid's termd terminal cgroup leaf (set_cgroup_leaf's type).
pub type CgroupLeaf = Box<dyn Fn(i32) -> Option<String> + Send + Sync>;

/// The terminals' root pids, mapped to their sessions (walk_panes' type).
pub type WalkPanes = Box<dyn Fn() -> anyhow::Result<HashMap<i32, String>> + Send + Sync>;

/// What the processes say about who runs a command (Ctx::caller_walk).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Walk {
    /// Under that agent's pane, or a Claude Code background session whose
    /// conversation it carries on ("" for a background session no agent
    /// owns).
    Named(String),
    /// The walk finished and found no agent: outside every agent pane (a
    /// terminal termd doesn't run, or one no agent is recorded for).
    Silent,
    /// The walk couldn't tell, and why: the caller is unverified.
    Failed(String),
}

/// Reports publish failures on stderr, except for the common case of no bus
/// running. Hook mode allows stderr; stdout stays clean (Go: warnPublisher).
pub struct WarnPublisher(pub Arc<Publisher>);

impl EventPublisher for WarnPublisher {
    fn publish_status(&self, ev: &agent_bus::StatusEvent) -> anyhow::Result<()> {
        let res = self.0.publish_status(ev);
        if let Err(e) = &res
            && !agent_bus::is_no_bus(e)
        {
            // On stderr as Go's os.Stderr is: eprintln! would panic on a
            // closed pipe.
            let _ = writeln!(
                super::output::GoStdio::Stderr,
                "agent: publishing status event: {e:#}"
            );
        }
        res
    }

    fn publish_message_line(&self, line: &agent_bus::MessageLine) -> anyhow::Result<()> {
        warn_unless_no_bus(self.0.publish_message_line(line), "message line")
    }

    fn publish_agent_change(&self, ev: &agent_bus::AgentChangeEvent) -> anyhow::Result<()> {
        warn_unless_no_bus(self.0.publish_agent_change(ev), "agent change")
    }

    fn publish_session(&self, ev: &agent_bus::SessionEvent) -> anyhow::Result<()> {
        warn_unless_no_bus(self.0.publish_session(ev), "session event")
    }

    fn publish_changed(&self, ev: &agent_bus::ChangedEvent) -> anyhow::Result<()> {
        warn_unless_no_bus(self.0.publish_changed(ev), "changed event")
    }
}

/// Says on stderr why publishing `what` failed, unless no bus runs (the usual
/// case, and nothing to say), and hands the result back.
fn warn_unless_no_bus(res: anyhow::Result<()>, what: &str) -> anyhow::Result<()> {
    if let Err(e) = &res
        && !agent_bus::is_no_bus(e)
    {
        // On stderr as Go's os.Stderr is: eprintln! would panic on a closed pipe.
        let _ = writeln!(
            super::output::GoStdio::Stderr,
            "agent: publishing {what}: {e:#}"
        );
    }
    res
}

impl Ctx {
    pub fn new(out: Writer, err: Writer) -> Ctx {
        Ctx {
            globals: Globals::default(),
            path: String::new(),
            start: SystemTime::now(),
            changed: HashSet::new(),
            matches: None,
            out: Mutex::new(out),
            err: Mutex::new(err),
            err_is_stderr: false,
            hinted: AtomicBool::new(false),
            run_recorded: AtomicBool::new(false),
            base_cfg: None,
            cfg: OnceLock::new(),
            config_meta: config::ConfigMeta::default(),
            store: OnceLock::new(),
            termd: OnceLock::new(),
            backends: OnceLock::new(),
            backend_config_err: None,
            service: OnceLock::new(),
            bus_connector: Arc::new(Mutex::new(None)),
            publisher: OnceLock::new(),
            caller_chain: Mutex::new(None),
            cached_caller: Mutex::new(None),
            walk_panes: Mutex::new(None),
            cgroup_leaf: Mutex::new(None),
            exec_calls: None,
            dream_spawns: None,
            attach_terminal: None,
            run_cwd: None,
            run_systemd: None,
            argv: None,
            stdin: Mutex::new(None),
        }
    }

    /// Writes `msg` to stderr without blocking if the process's real stderr is
    /// a full pipe (used on `agent run` signal-stop exit paths). For in-process
    /// test writers, writes directly to `self.err()`.
    pub fn write_err_best_effort(&self, msg: &str) {
        if self.err_is_stderr {
            agent_fleet::run::write_stderr_best_effort(msg);
        } else {
            let _ = self.err().write_all(msg.as_bytes());
        }
    }

    /// Reads the command's stdin to its end (Go: io.ReadAll(os.Stdin)): the
    /// process's, or what set_stdin put in. A unit test that put in nothing
    /// reads nothing, so it never waits on the test runner's terminal.
    pub fn read_stdin(&self) -> std::io::Result<Vec<u8>> {
        let mut buf = Vec::new();
        let mut stdin = self.stdin.lock().unwrap_or_else(|e| e.into_inner());
        match stdin.as_mut() {
            Some(r) => {
                r.read_to_end(&mut buf)?;
            }
            None if cfg!(test) => {}
            None => {
                std::io::Read::read_to_end(&mut std::io::stdin(), &mut buf)?;
            }
        }
        Ok(buf)
    }

    /// Like [`Self::read_stdin`], reading at most `max_bytes + 1` bytes so a
    /// runaway stream (e.g. `/dev/zero`) cannot exhaust memory.
    pub fn read_stdin_bounded(&self, max_bytes: usize) -> std::io::Result<Vec<u8>> {
        use std::io::Read as _;
        let limit = (max_bytes as u64).saturating_add(1);
        let mut buf = Vec::new();
        let mut stdin = self.stdin.lock().unwrap_or_else(|e| e.into_inner());
        match stdin.as_mut() {
            Some(r) => {
                r.take(limit).read_to_end(&mut buf)?;
            }
            None if cfg!(test) => {}
            None => {
                std::io::stdin().take(limit).read_to_end(&mut buf)?;
            }
        }
        Ok(buf)
    }

    /// True when a test has installed a synthetic stdin reader via [`Self::set_stdin`].
    pub fn has_stdin_override(&self) -> bool {
        self.stdin
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    /// Puts in what the command reads as its stdin (for tests: a payload).
    pub fn set_stdin(&self, r: impl std::io::Read + Send + 'static) {
        *self.stdin.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(r));
    }

    /// A Ctx writing to buffers, for tests: (ctx, stdout, stderr).
    pub fn for_test() -> (Ctx, SharedBuf, SharedBuf) {
        let (out, err) = (SharedBuf::default(), SharedBuf::default());
        (Ctx::new(out.writer(), err.writer()), out, err)
    }

    /// Takes in what parsing the line found: the global flags, and which flags
    /// were given.
    fn parsed(&mut self, cmd: &Cmd, m: ArgMatches) -> anyhow::Result<()> {
        self.globals = Globals::from_arg_matches(&m)?;
        self.changed = changed_flags(cmd, &m);
        self.matches = Some(m);
        Ok(())
    }

    /// The value of the command's bool flag of this id, false if it has none
    /// (for the command log, which runs whatever the command).
    pub(crate) fn bool_flag(&self, id: &str) -> bool {
        let Some(m) = &self.matches else { return false };
        m.try_get_one::<bool>(id)
            .ok()
            .flatten()
            .copied()
            .unwrap_or(false)
    }

    /// The command's positional arguments, as parsed (none before parsing).
    pub(crate) fn positional_args(&self) -> Vec<String> {
        self.matches.as_ref().map(positionals).unwrap_or_default()
    }

    /// Whether the flag of this long name was given on the command line (Go:
    /// cmd.Flags().Changed).
    pub fn changed(&self, long: &str) -> bool {
        self.changed.contains(long)
    }

    /// -q / config `quiet`: don't print hints (`--quiet=false` overrides config).
    pub fn quiet(&self) -> bool {
        if self.changed("quiet") {
            return self.globals.quiet;
        }
        self.cfg.get().map_or(self.globals.quiet, |c| c.quiet)
    }

    /// The command's stdout (Go: os.Stdout, cmd.OutOrStdout()).
    pub fn out(&self) -> MutexGuard<'_, Writer> {
        self.out.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The command's stderr, where hints and notices go (Go: hintOut).
    pub fn err(&self) -> MutexGuard<'_, Writer> {
        self.err.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn write_out(&self, s: &str) -> anyhow::Result<()> {
        self.out().write_all(s.as_bytes())?;
        Ok(())
    }

    /// What Go's setup (the root's PersistentPreRunE) does before every command
    /// but help and version: the config, from the flags, then the data
    /// directories and the store. Every other command opens them, even one that
    /// never reads them (statuses, hooks, one addressed to another host): a bad
    /// data dir fails every command alike, and a fresh install's first commands
    /// find the database there to record them in. The termd client and the
    /// service, which Go's setup makes here too, are made by the first command
    /// that asks (termd(), service()): making them connects to nothing and can't
    /// fail once the namespace is valid.
    pub fn setup(&mut self, cmd: &Cmd) -> anyhow::Result<()> {
        let mut emit_unknown_warnings = false;
        let (mut cfg, meta) = if !self.globals.backend_config.is_empty() {
            // `--backend-config` may be a custom backend definition file whose
            // schema includes backend fields (`command`, `args`, etc.), so
            // unknown app-config keys are cleared and never warned here.
            let mut loaded = config::load_from_file_with_meta(&self.globals.backend_config)
                .with_context(|| format!("loading config {}", self.globals.backend_config))?;
            loaded.meta.unknown_keys.clear();
            (loaded.config, loaded.meta)
        } else if let Some(c) = &self.base_cfg {
            let mut cfg = c.clone();
            let data_dir = filepath::dir(&cfg.database_path);
            let path = config::data_dir_config_path(&data_dir);
            let mut meta = config::ConfigMeta {
                path: path.clone(),
                ..Default::default()
            };
            if std::path::Path::new(&path).exists() {
                let data = std::fs::read(&path).with_context(|| format!("loading {path}"))?;
                meta.exists = true;
                cfg.unmarshal_json_with_meta(&data, Some(&mut meta))
                    .with_context(|| format!("loading {path}"))?;
                emit_unknown_warnings = true;
            }
            (cfg, meta)
        } else {
            let loaded = config::load_default_config_with_meta()?;
            emit_unknown_warnings = true;
            (loaded.config, loaded.meta)
        };
        if emit_unknown_warnings {
            // Warn on unknown keys in `<data dir>/config.json` even when
            // `quiet: true` so typos in config stay visible.
            for key in &meta.unknown_keys {
                let _ = writeln!(
                    self.err(),
                    "agent: warning: {}: unknown config key {:?} (ignored)",
                    meta.path,
                    key
                );
            }
        }
        self.config_meta = meta;
        if self.changed("quiet") {
            cfg.quiet = self.globals.quiet;
        }
        if !self.globals.backend.is_empty() {
            cfg.backend = self.globals.backend.clone();
        }
        if !self.globals.termd_ns.is_empty() {
            cfg.termd_namespace = self.globals.termd_ns.clone();
        }
        cfg.validate_termd()?;
        self.setup_backends(&mut cfg);

        // Only spawn needs a backend, and not with --pick, which lets the
        // roster choose it.
        if cmd.name() == "spawn" && !self.changed("pick") {
            cfg.validate()
                .map_err(|e| self.with_backend_config_err(e))?;
        }
        self.cfg = OnceLock::from(cfg);
        self.store()?;
        Ok(())
    }

    /// Creates the backend registry, with the custom backend --backend-config
    /// configures, if it does. The file may be an app config instead (or
    /// both), so one that isn't a backend config is no error here; a custom
    /// backend is the default for spawn when neither the app config nor
    /// --backend names one (Go: setupBackends).
    pub fn setup_backends(&mut self, cfg: &mut Config) {
        // A test's registry (set_backends) stays, as its store and termd do.
        let backends = self
            .backends
            .get()
            .cloned()
            .unwrap_or_else(|| Arc::new(Registry::new()));
        self.backend_config_err = None;
        if !self.globals.backend_config.is_empty() {
            match backends.load_from_file(&self.globals.backend_config) {
                Err(e) => self.backend_config_err = Some(format!("{e:#}")),
                Ok(b) => {
                    if cfg.backend.is_empty() {
                        cfg.backend = b.name().to_string();
                    }
                }
            }
        }
        self.backends = OnceLock::from(backends);
    }

    /// Adds why --backend-config didn't load as a custom backend, if it
    /// didn't, to err, an error about spawn's backend (Go:
    /// withBackendConfigErr).
    pub fn with_backend_config_err(&self, err: anyhow::Error) -> anyhow::Error {
        match &self.backend_config_err {
            None => err,
            Some(why) => anyhow::anyhow!(
                "{err:#} ({} didn't load as a backend config: {why})",
                self.globals.backend_config
            ),
        }
    }

    /// The backend registry (Go: backends): setup's, or the built-in
    /// backends for a test that put in no registry.
    pub fn backends(&self) -> &Arc<Registry> {
        self.backends.get_or_init(|| Arc::new(Registry::new()))
    }

    /// Puts in a backend registry (for tests: one with fakes registered).
    pub fn set_backends(&self, backends: Arc<Registry>) {
        let _ = self.backends.set(backends);
    }

    /// The agent service (Go: agentService), made the first time a command
    /// asks, over store() and termd(), its status events published on the bus
    /// (Go: setup's NewAgentService and SetEventPublisher(warnPublisher)).
    pub fn service(&self) -> anyhow::Result<&Arc<AgentService>> {
        if let Some(s) = self.service.get() {
            return Ok(s);
        }
        let mut svc = AgentService::new(
            self.cfg().clone(),
            Arc::clone(self.store()?),
            Arc::clone(self.termd()?),
            Arc::clone(self.backends()),
            agent_buildinfo::id(),
        );
        svc.set_event_publisher(Some(Box::new(WarnPublisher(Arc::clone(
            self.bus_publisher(),
        )))));
        let _ = self.service.set(Arc::new(svc));
        Ok(self.service.get().expect("set above"))
    }

    /// Puts in an agent service (for tests: one with a recording deliverer
    /// starter, say).
    pub fn set_service(&self, svc: Arc<AgentService>) {
        let _ = self.service.set(svc);
    }

    /// Opens a client connection to this host's agent bus (Go: busConnect).
    /// It returns agent_bus::ErrNoBus (agent_bus::is_no_bus) when no bus is
    /// running, so callers can fall back to local-only behavior. It must fail
    /// fast in that case: hooks call the CLI on every agent event. Tests
    /// point it at a test bus with set_bus_connect.
    pub fn bus_connect(&self) -> anyhow::Result<Conn> {
        self.bus_connect_timeout(agent_bus::LOCAL_CONNECT_TIMEOUT)
    }

    /// Like [`Ctx::bus_connect`], bounding local Zenoh session open by
    /// `timeout` (custom test connectors run directly).
    pub fn bus_connect_timeout(&self, timeout: std::time::Duration) -> anyhow::Result<Conn> {
        let custom = self
            .bus_connector
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        match custom {
            Some(f) => f(),
            None => {
                let cfg = self.cfg();
                agent_bus::connect_local_timeout(cfg.bus_dir(), &cfg.host, timeout)
            }
        }
    }

    /// What bus_connect does, as a function another thread can call.
    pub fn bus_connector(&self) -> BusConnector {
        let custom = self
            .bus_connector
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        match custom {
            Some(f) => f,
            None => {
                let dir = self.cfg().bus_dir();
                let host = self.cfg().host.clone();
                Arc::new(move || agent_bus::connect_local(&dir, &host))
            }
        }
    }

    /// Replaces what bus_connect (and the publisher) connect with (Go: tests
    /// assigning busConnect).
    pub fn set_bus_connect(&self, f: impl Fn() -> anyhow::Result<Conn> + Send + Sync + 'static) {
        *self.bus_connector.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(f));
    }

    /// The publisher of this process's status events (Go: busPublisher). It
    /// connects (through bus_connect) on the first recorded report, so
    /// commands that never report never try the bus, and the run flushes it
    /// before the process exits (close_bus_publisher).
    pub fn bus_publisher(&self) -> &Arc<Publisher> {
        self.publisher.get_or_init(|| {
            let custom = Arc::clone(&self.bus_connector);
            let (dir, host) = self
                .cfg
                .get()
                .map(|c| (c.bus_dir(), c.host.clone()))
                .unwrap_or_default();
            Arc::new(Publisher::new(move || {
                let f = custom.lock().unwrap_or_else(|e| e.into_inner()).clone();
                match f {
                    Some(f) => f(),
                    None => agent_bus::connect_local(&dir, &host),
                }
            }))
        })
    }

    /// Announces a store/host-state change on `rmux/<host>/changed`, best-effort
    /// (lazy connect on first publish; flushed when the command exits).
    pub fn publish_changed(&self, what: &str, id: &str) {
        let Some(cfg) = self.cfg.get() else { return };
        let publisher = WarnPublisher(Arc::clone(self.bus_publisher()));
        let _ = agent_service::EventPublisher::publish_changed(
            &publisher,
            &agent_bus::ChangedEvent {
                host: cfg.host.clone(),
                what: what.to_string(),
                id: id.to_string(),
                at: agent_bus::time_now(),
            },
        );
    }

    /// What a Ctx for work off this command's thread needs: the bus's RPC
    /// handler, which serves each request with a Ctx of its own (Go: the
    /// package's shared state, which every goroutine reads). It opens the
    /// store, the termd client and the service now.
    pub fn share(&self) -> anyhow::Result<CtxShare> {
        Ok(CtxShare {
            globals: self.globals.clone(),
            store: Arc::clone(self.store()?),
            termd: Arc::clone(self.termd()?),
            backends: Arc::clone(self.backends()),
            service: Arc::clone(self.service()?),
            bus_connector: Arc::clone(&self.bus_connector),
            publisher: Arc::clone(self.bus_publisher()),
        })
    }

    /// Flushes buffered events, bounded by agent_bus::DEFAULT_FLUSH_TIMEOUT,
    /// so they aren't lost when the process exits (Go: closeBusPublisher). A
    /// run that made no publisher has nothing to close.
    pub fn close_bus_publisher(&self) {
        if let Some(p) = self.publisher.get()
            && let Err(e) = p.close()
        {
            let _ = writeln!(self.err(), "agent: {e:#}");
        }
    }

    /// The config setup built (Go: cfg). Every command but help and version
    /// has one; asking for it in those is a bug.
    pub fn cfg(&self) -> &Config {
        self.cfg
            .get()
            .expect("Ctx::cfg: setup didn't run (help and version have no config)")
    }

    /// Puts in the config, as setup does (for tests, which call run fns
    /// directly).
    pub fn set_cfg(&self, cfg: Config) {
        let _ = self.cfg.set(cfg);
    }

    /// Replaces the config (tests: Go's `cfg.Backend = ...` after setupCLI).
    /// A service already made keeps the config it was made with.
    pub fn replace_cfg(&mut self, cfg: Config) {
        self.cfg = OnceLock::from(cfg);
    }

    /// The data dir: the directory the database is in (`.rmuxai` beside the
    /// binary, unless an app config moves it), where the bus dir and promoted
    /// scripts live too.
    pub fn data_dir(&self) -> String {
        filepath::dir(&self.cfg().database_path)
    }

    /// This host's store, opened (and its directories created) the first time
    /// a command asks (Go: setup's EnsureDirs and NewSQLiteStorage).
    pub fn store(&self) -> anyhow::Result<&Arc<Store>> {
        if let Some(s) = self.store.get() {
            return Ok(s);
        }
        let cfg = self.cfg();
        refuse_default_data_dir_in_tests(cfg)?;
        cfg.ensure_dirs().context("creating directories")?;
        let s = Store::open(&cfg.database_path).context("initializing storage")?;
        let _ = self.store.set(Arc::new(s));
        Ok(self.store.get().expect("set above"))
    }

    /// Puts in an open store (for tests).
    pub fn set_store(&self, store: Arc<Store>) {
        let _ = self.store.set(store);
    }

    /// The store, if a command opened it.
    pub(crate) fn opened_store(&self) -> Option<&Arc<Store>> {
        self.store.get()
    }

    /// The g3d-termd client for the configured namespace, made the first time a
    /// command asks (Go: setup's termd.NewClient). Making it connects to
    /// nothing: each call does.
    pub fn termd(&self) -> anyhow::Result<&Arc<dyn Ops>> {
        if let Some(t) = self.termd.get() {
            return Ok(t);
        }
        let cfg = self.cfg();
        let client = agent_termd::Client::new(agent_termd::Options {
            namespace: cfg.termd_namespace.clone(),
            daemon_bin: cfg.termd_binary.clone(),
            attach_bin: cfg.g3d_binary.clone(),
            ..Default::default()
        })
        .context("initializing termd")?;
        let _ = self.termd.set(Arc::new(client));
        Ok(self.termd.get().expect("set above"))
    }

    /// Puts in a termd client (for tests). In this crate's unit tests the
    /// caller walk then reads that termd's terminals too (unless a test set
    /// its own, set_walk_panes): a test's termd is its whole world.
    pub fn set_termd(&self, termd: Arc<dyn Ops>) {
        let _ = self.termd.set(termd);
        if cfg!(test) {
            let mut walk = self.walk_panes.lock().unwrap_or_else(|e| e.into_inner());
            if walk.is_none() {
                let t = Arc::clone(self.termd.get().expect("set above"));
                *walk = Some(Box::new(move || t.pane_pids()));
            }
        }
    }

    /// The config the command log records with: setup's, else (help, or a line
    /// that failed before setup) a test's base config, else the default one.
    /// None in unit tests that gave neither: they must not write beside the
    /// test binary.
    pub(crate) fn record_cfg(&self) -> Option<Config> {
        if let Some(c) = self.cfg.get() {
            return Some(c.clone());
        }
        if let Some(c) = &self.base_cfg {
            return Some(c.clone());
        }
        if cfg!(test) {
            return None;
        }
        Some(config::default_config())
    }

    /// The name of the agent running this command (Go: callerAgent): as the
    /// processes show it, the agent whose pane it runs under, or whose
    /// conversation the Claude Code background session it runs in carries on.
    /// AGENT_NAME is inherited by everything an agent starts, so it counts only
    /// where the processes say nothing.
    ///
    /// A background session can run under another agent's pane with that
    /// one's AGENT_NAME (friction #48), so AGENT_NAME counts only for a
    /// process outside this termd's agent panes (detached from its session, or
    /// under a pane another agent binary's store records). Cached per
    /// AGENT_NAME (Go: cachedCaller*; a Ctx has one store).
    pub fn caller_agent(&self) -> String {
        let env = getenv("AGENT_NAME");
        // Go: tmuxClient, store or agentService nil (help, or before setup).
        if self.cfg.get().is_none() {
            return env;
        }
        match self.caller_walk() {
            Walk::Named(name) => name,
            Walk::Silent | Walk::Failed(_) => env,
        }
    }

    /// What the processes say about who runs this command (caller_agent's
    /// walk), cached per AGENT_NAME.
    pub fn caller_walk(&self) -> Walk {
        let env = getenv("AGENT_NAME");
        let mut cached = self.cached_caller.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((e, walk)) = &*cached
            && *e == env
        {
            return walk.clone();
        }
        let walk = self.walk_caller();
        *cached = Some((env, walk.clone()));
        walk
    }

    /// The walk (Go: resolveCaller), over the panes walk_panes reads. Any
    /// error is Failed, never Silent: a caller that can make the walk fail
    /// (no HOME, a socket directory or namespace of its own) must not pass
    /// for one the processes cleared.
    fn walk_caller(&self) -> Walk {
        if self.cfg.get().is_none() {
            return Walk::Failed("no config (help or version)".into());
        }
        let chain = match self.caller_chain() {
            Ok(c) => c,
            Err(e) => return Walk::Failed(format!("reading this process's ancestors: {e:#}")),
        };
        let panes = match self.walk_panes() {
            Ok(p) => p,
            Err(e) => return Walk::Failed(format!("reading termd's terminals: {e:#}")),
        };
        let svc = match self.service() {
            Ok(s) => s,
            Err(e) => return Walk::Failed(format!("opening the agent service: {e:#}")),
        };
        // The process itself, whose ancestry an orphan's loses: its cgroup
        // still places it (caller_chain holds its parents only).
        let me = std::process::id() as i32;
        let leaf = self.cgroup_leaf.lock().unwrap_or_else(|e| e.into_inner());
        let leaf_of = |pid: i32| match &*leaf {
            Some(f) => f(pid),
            // This crate's unit tests stand fake pids in: never read their
            // real /proc for them.
            None if cfg!(test) => None,
            None => agent_service::termd_cgroup_leaf(pid),
        };
        match svc.caller_in(me, &chain, &panes, &leaf_of) {
            Ok((name, true)) => Walk::Named(name),
            Ok((_, false)) => Walk::Silent,
            Err(e) => Walk::Failed(format!("{e:#}")),
        }
    }

    /// The terminals the walk looks in: the default agents namespace, the
    /// configured one, and every validated non-default namespace recorded on a
    /// stored agent, in the user's own termd socket directory and the one the
    /// environment names (agent_termd::walk_pane_pids), read once each, never
    /// retried. Tests replace it (set_walk_panes; set_termd in unit tests,
    /// which then reads that termd).
    fn walk_panes(&self) -> anyhow::Result<HashMap<i32, String>> {
        if let Some(f) = &*self.walk_panes.lock().unwrap_or_else(|e| e.into_inner()) {
            return f();
        }
        let mut owned: Vec<String> = walk_namespaces(&self.cfg().termd_namespace)
            .into_iter()
            .map(str::to_owned)
            .collect();
        if let Ok(store) = self.store()
            && let Ok(agents) = store.list_agents()
        {
            for a in agents {
                if !a.namespace.is_empty()
                    && config::validate_termd_namespace(&a.namespace).is_ok()
                    && !owned.iter().any(|n| n == &a.namespace)
                {
                    owned.push(a.namespace);
                }
            }
        }
        let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
        agent_termd::walk_pane_pids(&refs)
    }

    /// Replaces walk_panes (for tests), and forgets the cached caller.
    pub fn set_walk_panes(
        &self,
        f: impl Fn() -> anyhow::Result<HashMap<i32, String>> + Send + Sync + 'static,
    ) {
        *self.walk_panes.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(f));
        *self.cached_caller.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Replaces the cgroup leaf reader the walk uses (for tests: production
    /// reads /proc, this crate's unit tests none), and forgets the cached
    /// caller.
    pub fn set_cgroup_leaf(&self, f: impl Fn(i32) -> Option<String> + Send + Sync + 'static) {
        *self.cgroup_leaf.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(f));
        *self.cached_caller.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Why the walk couldn't tell who runs this command, when it couldn't
    /// and AGENT_NAME doesn't say either: the caller is unverified.
    pub fn caller_unverified(&self) -> Option<String> {
        if !getenv("AGENT_NAME").is_empty() || self.cfg.get().is_none() {
            return None;
        }
        match self.caller_walk() {
            Walk::Failed(why) => Some(why),
            _ => None,
        }
    }

    /// This process and its ancestors, nearest first (Go: callerChain); tests
    /// replace it (set_caller_chain) to stand a process somewhere in the tree.
    pub fn caller_chain(&self) -> anyhow::Result<Vec<i32>> {
        if let Some(f) = &*self.caller_chain.lock().unwrap_or_else(|e| e.into_inner()) {
            return f();
        }
        agent_base::util::proc_ancestors(std::process::id() as i32)
    }

    /// Replaces caller_chain (for tests), and forgets the cached caller.
    pub fn set_caller_chain(
        &self,
        f: impl Fn() -> anyhow::Result<Vec<i32>> + Send + Sync + 'static,
    ) {
        *self.caller_chain.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(f));
        *self.cached_caller.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    /// Whether stdin is a terminal, honoring `attach_terminal` when injected by a test.
    pub fn stdin_is_terminal(&self) -> bool {
        self.attach_terminal.unwrap_or_else(stdin_is_terminal)
    }

    /// Whether a person runs this command: the one check behind everything
    /// only a person may do (`send --force`, `--refresh`). Stdin is a terminal, the walk finished and
    /// found no agent (caller_walk is Silent: not under an agent's pane, by
    /// cgroup or ancestry, nor in a Claude Code background session), and no
    /// agent or AI CLI environment is set (AGENT_NAME, AI_AGENT, CLAUDECODE,
    /// ANTIGRAVITY_AGENT: a Claude Code or agy session a person started has no
    /// record but is no person). A walk that failed is never a person.
    ///
    /// A terminal alone proves nothing: agy runs each command on a terminal
    /// of its own (friction #88), and any agent may clear its environment.
    /// The walk reads termd where the environment can't move it. This is
    /// goodwill, not a sandbox: what leaves the pane's cgroup (systemd-run
    /// --user), or runs on macOS or without a systemd user manager and
    /// leaves the pane's process tree (an orphan), goes by its environment
    /// alone. And a person typing at the shell of an adopted agent's pane is
    /// taken for that agent.
    pub fn is_person(&self) -> bool {
        self.stdin_is_terminal()
            && self.cfg.get().is_some()
            && self.caller_walk() == Walk::Silent
            && getenv("AGENT_NAME").is_empty()
            && AiSession::from_current_env().is_none()
    }
}

/// Unrecorded AI CLI session kind derived from `AI_AGENT`, `CLAUDECODE`, and
/// `ANTIGRAVITY_AGENT`.
///
/// Any non-empty raw value (including whitespace or lossily decoded non-UTF-8
/// bytes) counts as set so every identity boundary (`Ctx::is_person`,
/// `is_agent_or_ai_caller`, `unrecorded_sender`, `caller_actor`, and
/// `control.sock` peer caller resolution) agrees and never falls open to
/// "person".
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AiSession {
    /// Claude Code (`CLAUDECODE` or `AI_AGENT=claude...`).
    Claude,
    /// Antigravity CLI (`ANTIGRAVITY_AGENT`).
    Agy,
    /// Another validated tool from `AI_AGENT` (`^[A-Za-z][A-Za-z0-9-]{0,23}$`).
    Named(String),
    /// `AI_AGENT` set to a non-empty value without a valid tool token.
    Generic,
}

impl AiSession {
    /// Classifies an unrecorded AI CLI session from raw environment values.
    /// Precedence: `AI_AGENT` > `CLAUDECODE` > `ANTIGRAVITY_AGENT`.
    pub(crate) fn from_env_values(
        ai_agent: Option<&str>,
        claudecode: Option<&str>,
        antigravity_agent: Option<&str>,
    ) -> Option<Self> {
        if let Some(raw) = ai_agent.filter(|s| !s.is_empty()) {
            let tool = raw.trim().split('_').next().unwrap_or_default();
            if tool.to_ascii_lowercase().starts_with("claude") {
                return Some(Self::Claude);
            }
            if is_ai_tool_name(tool) {
                return Some(Self::Named(tool.to_string()));
            }
            return Some(Self::Generic);
        }
        if claudecode.is_some_and(|s| !s.is_empty()) {
            return Some(Self::Claude);
        }
        if antigravity_agent.is_some_and(|s| !s.is_empty()) {
            return Some(Self::Agy);
        }
        None
    }

    /// Classifies the current process's environment.
    pub(crate) fn from_current_env() -> Option<Self> {
        let ai = getenv("AI_AGENT");
        let cc = getenv("CLAUDECODE");
        let agy = getenv("ANTIGRAVITY_AGENT");
        Self::from_env_values(
            (!ai.is_empty()).then_some(ai.as_str()),
            (!cc.is_empty()).then_some(cc.as_str()),
            (!agy.is_empty()).then_some(agy.as_str()),
        )
    }

    /// Valid agent-name token for task attribution and `control.sock` peer
    /// caller identity (`claude-session`, `agy-session`, `<tool>-session`,
    /// `ai-session`).
    pub(crate) fn label(&self) -> String {
        match self {
            Self::Claude => "claude-session".to_string(),
            Self::Agy => "agy-session".to_string(),
            Self::Named(tool) => format!("{tool}-session"),
            Self::Generic => "ai-session".to_string(),
        }
    }

    /// Prose phrase used in `[from <phrase> on <host>]` message tags.
    pub(crate) fn sender_phrase(&self) -> String {
        match self {
            Self::Claude => "a Claude session".to_string(),
            Self::Agy => "an agy session".to_string(),
            Self::Named(tool) => format!("a {tool} session"),
            Self::Generic => "an AI session".to_string(),
        }
    }
}

/// Whether `tool` is a usable tool name: the part of `AI_AGENT` before its
/// first `_` (e.g. `"claude-code"` in `"claude-code_2-1-310_agent"`), matching
/// Go's `^[A-Za-z][A-Za-z0-9-]{0,23}$`.
fn is_ai_tool_name(tool: &str) -> bool {
    let b = tool.as_bytes();
    !b.is_empty()
        && b.len() <= 24
        && b[0].is_ascii_alphabetic()
        && b[1..]
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || *c == b'-')
}

/// Best-effort `ChangedEvent` publish directly on an already-connected bus
/// `Conn`, flushed with a short timeout so subscribers observe the bump
/// promptly (used by in-process `control.sock` handlers).
pub(crate) fn publish_changed_on(nc: &agent_bus::Conn, host: &str, what: &str, id: &str) {
    let _ = agent_bus::publish_changed(
        nc,
        &agent_bus::ChangedEvent {
            host: host.to_string(),
            what: what.to_string(),
            id: id.to_string(),
            at: agent_bus::time_now(),
        },
    );
    let _ = nc.flush_timeout(std::time::Duration::from_secs(1));
}

/// An environment variable as Go's os.Getenv reads it: "" only if it is unset
/// or empty. A value that isn't UTF-8 is still set (its bad bytes made
/// U+FFFD), never "": an AGENT_NAME of stray bytes is still an agent's.
pub fn getenv(key: &str) -> String {
    std::env::var_os(key)
        .map(|v| v.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// A real isatty check: /dev/null, which agents' commands often have on stdin,
/// is also a character device (Go: stdinIsTerminal, in send.go).
pub fn stdin_is_terminal() -> bool {
    use std::io::IsTerminal;
    std::io::stdin().is_terminal()
}

/// In this crate's unit tests, refuses the data dir beside the test binary: a
/// test that reaches the store without its own config would otherwise create
/// one there.
fn refuse_default_data_dir_in_tests(cfg: &Config) -> anyhow::Result<()> {
    if cfg!(test) && cfg.database_path == config::default_config().database_path {
        anyhow::bail!(
            "a test opened the store beside the test binary ({}): give the Ctx a config (base_cfg or set_cfg)",
            cfg.database_path
        );
    }
    Ok(())
}
