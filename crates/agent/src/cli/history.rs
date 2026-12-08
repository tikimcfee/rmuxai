//! `agent history` (Go: internal/cli/history.go), and the command log every run
//! writes to.

use std::fmt::Write as _;
use std::sync::{Arc, mpsc};
use std::time::{Duration, SystemTime};

use agent_base::gostd::os;
use agent_base::util::shell_join;
use agent_buildinfo as buildinfo;
use agent_store::{CommandFilter, CommandRecord, Store, Time, gojson};
use chrono::{DateTime, Local};

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;
use super::{exit, flags};

// `agent history`

pub const DOC: Doc = Doc {
    use_line: "history",
    short: "List recent agent commands run on this host",
    long: r##"History lists the agent commands run on this host, newest last, one per
line: time, who ran it (an agent's name, or "-" for a person), exit code, the
command line, and for a failure, its error after "#".

Every run is recorded, help included, except hook reports, the bus daemon
and agent bus announce.
The newest 20000 are kept."##,
    example: r#"  agent history
  agent history --agent lead --failed
  agent history --agent - -n 50      # a person's commands
  agent history --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent history`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "agent",
        value_name = "string",
        default_value = "",
        help = "Only this agent's commands (\"-\" for a person's)",
    )]
    pub agent: String,
    #[arg(long = "failed", help = "Only commands that failed")]
    pub failed: bool,
    #[arg(long = "json", help = "Print the commands as a JSON array")]
    pub json: bool,
    #[arg(
        long = "lines",
        alias = "limit",
        short = 'n',
        value_name = "int",
        default_value = "20",
        value_parser = flags::parse_int,
        help = "Number of commands to list",
    )]
    pub lines: i64,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.lines < 1 {
        anyhow::bail!("--lines must be at least 1");
    }
    let mut f = CommandFilter {
        failed: args.failed,
        limit: args.lines,
        ..Default::default()
    };
    if ctx.changed("agent") {
        f.by_agent = true;
        f.agent = if args.agent == "-" {
            String::new()
        } else {
            args.agent.clone()
        };
    }
    let mut recs = ctx.store()?.list_commands(&f)?;
    recs.reverse();
    if super::logs::in_dream(ctx) {
        // A command's words can hold a secret: a dream's agent reads them
        // redacted, as it reads transcripts.
        for r in &mut recs {
            r.args.iter_mut().for_each(|a| *a = super::logs::redact_line(a));
            r.error = super::logs::redact_line(&r.error);
        }
    }

    if args.json {
        // json.NewEncoder(out).Encode: one line, with Go's HTML escaping.
        return ctx.write_out(&format!("{}\n", gojson::marshal(&recs)?));
    }
    if recs.is_empty() {
        if f.by_agent || f.failed {
            return ctx.write_out(
                "No recorded commands match (agent history without --agent or --failed lists them all).\n",
            );
        }
        return ctx.write_out(&format!(
            "No commands recorded on host {} yet.\n",
            ctx.cfg().host
        ));
    }
    ctx.write_out(&format_history(&recs))
}

// History lines are cut to keep a long message from flooding the screen.
const HISTORY_COMMAND_WIDTH: usize = 100;
const HISTORY_ERROR_WIDTH: usize = 80;

/// Renders recs one per line, e.g.
/// "10-24 14:03:11 lead   1 wait helper --for idel  # invalid status".
pub fn format_history(recs: &[CommandRecord]) -> String {
    let width = recs.iter().map(|r| r.agent.len()).fold(1, usize::max);
    let mut b = String::new();
    for r in recs {
        let who = if r.agent.is_empty() { "-" } else { &r.agent };
        let _ = write!(
            b,
            "{} {who:<width$} {:>3} {}",
            r.started_at.local().0.format("%m-%d %H:%M:%S"),
            r.exit_code,
            clip(&shell_join(&r.args), HISTORY_COMMAND_WIDTH)
        );
        if !r.error.is_empty() {
            let _ = write!(b, "  # {}", clip(&r.error, HISTORY_ERROR_WIDTH));
        }
        b.push('\n');
    }
    b
}

// The command log.

/// Caps on what the command log stores: messages can be long.
const COMMAND_ARG_CAP: usize = 300;
const COMMAND_ERROR_CAP: usize = 300;

/// Bounds how long recording can hold up the process exit when the database
/// is busy.
const RECORD_WAIT: Duration = Duration::from_millis(500);

/// Writes a run's row in the command log: every run, help and failed parses
/// included, except those `recorded` leaves out (Go: recordCommand, called by
/// Execute, or by exec_into before the process is replaced). It is best
/// effort: if the database can't be opened or written, the run goes
/// unrecorded and nothing is said. Help, and commands that never asked for the
/// store, didn't open it: it opens it itself.
pub fn record_command(ctx: &Ctx, args: &[String], start: SystemTime, run_err: Option<&anyhow::Error>) {
    if !recorded(&ctx.path, ctx.bool_flag("hook")) {
        return;
    }
    let duration = start.elapsed().unwrap_or_default();
    let Some(cfg) = ctx.record_cfg() else { return };
    let store = match ctx.opened_store() {
        Some(s) => Arc::clone(s),
        None => match Store::open(&cfg.database_path) {
            Ok(s) => Arc::new(s),
            Err(_) => return,
        },
    };
    let mut rec = new_command_record(ctx, &cfg.host, args, start, duration, run_err);
    // The write waits at most RECORD_WAIT (Go: a context with that timeout);
    // a write still waiting on a busy database then ends with the process.
    let (done, wait) = mpsc::channel();
    std::thread::spawn(move || {
        let logged = store.log_command(&mut rec).is_ok();
        let _ = done.send(logged);
    });
    let logged = wait.recv_timeout(RECORD_WAIT).unwrap_or(false);
    publish_store_changes(ctx, &cfg.host, logged);
}

/// Announces on the bus (`rmux/<host>/changed`) what this run changed in the
/// store, best-effort, for readers that redraw on events (the manager):
/// friction and roster after a run of a command that writes them, and
/// history when the run's command log row was written and its command
/// changes something (not a read: run_reads). The run's publisher
/// connects only if there is something to say, and the run flushes it as it
/// exits.
fn publish_store_changes(ctx: &Ctx, host: &str, logged: bool) {
    let path = ctx.path.as_str();
    if path.is_empty() {
        return; // a line that didn't parse ran nothing
    }
    let save = path == "roster pick" && ctx.changed("save");
    let mut whats = Vec::new();
    if FRICTION_WRITES.contains(&path) {
        whats.push(agent_bus::CHANGED_FRICTION);
    }
    if ROSTER_WRITES.contains(&path) || save {
        whats.push(agent_bus::CHANGED_ROSTER);
    }
    if logged && !run_reads(ctx, path) {
        whats.push(agent_bus::CHANGED_HISTORY);
    }
    if whats.is_empty() {
        return;
    }
    let publisher = super::root::WarnPublisher(Arc::clone(ctx.bus_publisher()));
    let at = agent_bus::Time::now();
    for what in whats {
        let _ = agent_service::EventPublisher::publish_changed(
            &publisher,
            &agent_bus::ChangedEvent {
                host: host.to_string(),
                what: what.to_string(),
                id: String::new(),
                at,
            },
        );
    }
}

/// The commands that write friction (entries, votes, links): the remote
/// halves of link, unlink and resolve publish from the bus's handler.
pub const FRICTION_WRITES: &[&str] = &[
    "friction add",
    "friction +1",
    "friction accept",
    "friction resolve",
    "friction link",
    "friction unlink",
    "dream friction accept",
    "dream friction dup",
    "dream friction link",
    // A dream's own limitations are filed as friction.
    "dream limitation",
];

/// The commands that write the roster ("roster pick" too, with --save).
pub const ROSTER_WRITES: &[&str] = &[
    "roster set",
    "roster note",
    "roster enable",
    "roster disable",
    "roster remove",
    "dream roster note",
];

// Every command is classified here, for history's changed events: READS,
// WRITES, or DEPENDS (its flags or arguments decide: run_reads). A group that
// only prints its help is a read without being listed. A test walks every
// command path (testdata/help/paths.txt) and fails on one that isn't
// classified, so a new command has to choose.

/// Commands that only read: their command log row is no change worth
/// announcing. Every one of DREAM_READ_COMMANDS (a dream's agent's read-only
/// commands) is here.
pub const READS: &[&str] = &[
    "help",
    "version",
    "list",
    "status",
    "statuses",
    "wait",
    "events",
    "capture",
    "screen",
    "attach",
    "logs",
    "transcript",
    "sessions",
    "export",
    "history",
    "fleet",
    "state get",
    "state list",
    "brief get",
    "brief list",
    "task list",
    "task ready",
    "task show",
    "task export",
    "task config show",
    "task config sources show",
    "decide list",
    "decide show",
    "bus status",
    "session list",
    "template list",
    "skill show",
    "manage view",
    "friction list",
    "friction show",
    "friction export",
    "friction links",
    "findings list",
    "findings show",
    "roster",
    "roster list",
    "roster show",
    "roster picks",
    "index root list",
    "index skip list",
    "index search",
    "index show",
    "index tree",
    "index related",
    "index stale",
    "index config",
    "index usage",
    "index misses",
    "index eval show",
    "index eval compare",
    "dream state",
    "dream claims",
    "dream list",
    "dream show",
    "dream read",
    "dream ideas",
    "dream scope list",
    "dream proposals list",
    "dream memory get",
    "dream memory check",
    "dream act list",
    "dream act show",
    "dream act check",
    "practice status",
    "practice check",
    "practice render",
    "practice hook",
    "snapshot list",
    "completion bash",
    "completion fish",
    "completion powershell",
    "completion zsh",
];

/// Commands that change something (a store, a terminal, a file, a process).
pub const WRITES: &[&str] = &[
    "spawn",
    "adopt",
    "resume",
    "revive",
    "restart",
    "handoff",
    "compact",
    "snapshot save",
    "snapshot restore",
    "cleanup",
    "send",
    "queue",
    "deliver",
    "watch",
    "approve",
    "deny",
    "report",
    "hook",
    "keys",
    "key",
    "state set",
    "state clear",
    "brief set",
    "brief clear",
    "task create",
    "task claim",
    "task update",
    "task check",
    "task land-check",
    "task install-check",
    "task record-install",
    "task block",
    "task done",
    "task import",
    "task config checks set",
    "task config checks rm",
    "task config sources set",
    "task config sources rm",
    "task config floors set",
    "decide ask",
    "decide set-needs",
    "decide answer",
    "decide record",
    "decide note",
    "bus init",
    "bus export",
    "bus trust",
    "bus run",
    "bus start",
    "bus stop",
    "bus untrust",
    "bus rename",
    "bus reissue",
    "bus restart",
    "bus probe",
    // It changes no store, but it publishes an event readers act on; it is never
    // recorded (see `recorded`), so this class never makes it publish history.
    "bus announce",
    "session new",
    "session kill",
    "template start",
    "template resume",
    "template add",
    "template remove",
    "skill install",
    "manage untrack",
    "manage track",
    "manage backup",
    "manage prune",
    "friction add",
    "friction +1",
    "friction accept",
    "friction resolve",
    "friction link",
    "friction unlink",
    "findings add",
    "findings resolve",
    "roster note",
    "roster set",
    "roster enable",
    "roster disable",
    "roster remove",
    "index root add",
    "index root remove",
    "index skip add",
    "index skip remove",
    "index project add",
    "index crawl",
    "index sync",
    "index summarize",
    "index serve",
    "index embed",
    "index eval run",
    "index watch",
    "index touch",
    "index alias add",
    "index lexicon import",
    "dream scope add",
    "dream scope remove",
    "dream gather",
    "dream run",
    "dream note",
    "dream commit",
    "dream abandon",
    "dream friction dup",
    "dream friction link",
    "dream friction accept",
    "dream limitation",
    "dream finding",
    "dream idea",
    "dream judge",
    "dream done",
    "dream roster note",
    "dream propose",
    "dream proposals accept",
    "dream proposals reject",
    "dream memory put",
    "dream memory remove",
    "dream act start",
    "dream act stop",
    "dream act note",
    "dream act ask",
    "dream act done",
    "dream act give-up",
    "dream act commit",
    "dream act land",
    "dream act rebase",
    "dream act remove-worktree",
    "dream act delete-branch",
    "dream act cleanup-agent",
    "dream act crawl",
    "practice publish",
    "practice sync",
    "practice set-source",
];

/// Commands that read or write by their flags and arguments: see run_reads.
pub const DEPENDS: &[&str] = &[
    "focus",
    "stage",
    "run",
    "roster pick",
    "hooks",
    "bus service",
    "bus ssh",
    "findings owner",
    "task artifacts",
    "dream schedule",
    "dream config",
    "practice apply",
];

/// How a command is classified, None for one that isn't (the test refuses it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Read,
    Write,
    Depends,
}

/// path's class: listed, or a group or topic that only prints its help.
pub fn class_of(path: &str) -> Option<Class> {
    if READS.contains(&path) {
        return Some(Class::Read);
    }
    if WRITES.contains(&path) {
        return Some(Class::Write);
    }
    if DEPENDS.contains(&path) {
        return Some(Class::Depends);
    }
    let cmd = super::command::Cmd::root(super::root::tree()).lookup(path)?;
    match cmd.def().run {
        super::command::Run::Group | super::command::Run::Topic => Some(Class::Read),
        super::command::Run::Leaf(_) => None,
    }
}

/// Whether this run of the command at path only read: its class, or for one
/// that depends, its flags and arguments. --help is always a read; a command
/// that isn't classified counts as a change.
pub fn run_reads(ctx: &Ctx, path: &str) -> bool {
    if path.is_empty() || ctx.bool_flag("help") {
        return true;
    }
    match class_of(path) {
        Some(Class::Read) => true,
        Some(Class::Write) | None => false,
        Some(Class::Depends) => {
            let args = ctx.positional_args();
            let first = args.first().map(String::as_str);
            match path {
                // Bare, --host, --follow, --json show; a name, --terminal or --clear sets.
                "focus" => args.is_empty() && !ctx.changed("clear") && !ctx.changed("terminal"),
                "stage" => ctx.changed("list"),
                "run" => ctx.changed("list") || ctx.changed("show"),
                "roster pick" => !ctx.changed("save"),
                "hooks" | "bus service" | "dream schedule" => first == Some("status"),
                // A host alone shows where ssh goes; a destination sets it.
                "bus ssh" => args.len() < 2,
                "findings owner" => args.is_empty(),
                "task artifacts" => !ctx.changed("mark-cleaned"),
                "dream config" => args.is_empty() || first == Some("get"),
                "practice apply" => !ctx.bool_flag("apply"),
                _ => false,
            }
        }
    }
}

fn new_command_record(
    ctx: &Ctx,
    host: &str,
    args: &[String],
    start: SystemTime,
    duration: Duration,
    run_err: Option<&anyhow::Error>,
) -> CommandRecord {
    let mut rec = CommandRecord {
        started_at: Time(DateTime::<Local>::from(start).fixed_offset()),
        duration_ms: duration.as_millis() as i64,
        host: host.to_string(),
        agent: ctx.caller_agent(),
        cwd: os::getwd().unwrap_or_default(),
        args: args.iter().map(|a| cap_bytes(a, COMMAND_ARG_CAP)).collect(),
        exit_code: run_err.map_or(0, |e| exit::exit_code(e) as i64),
        build: buildinfo::id(),
        ..Default::default()
    };
    if let Some(e) = run_err {
        let text = format!("{e:#}");
        let first = text.split('\n').next().unwrap_or_default();
        rec.error = cap_bytes(first, COMMAND_ERROR_CAP);
    }
    rec
}

/// Cuts s to at most n bytes, at a character boundary, and marks how much it
/// cut.
pub fn cap_bytes(s: &str, n: usize) -> String {
    if s.len() <= n {
        return s.to_string();
    }
    let mut cut = n;
    while cut > 0 && !s.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}…[+{} bytes]", &s[..cut], s.len() - cut)
}

/// Cuts s to at most n characters, ending in "…" if it cut.
pub fn clip(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        return s.to_string();
    }
    let mut out: String = s.chars().take(n - 1).collect();
    out.push('…');
    out
}

/// Whether runs of a command go in the command log. Hook reports run on every
/// tool call of every agent, bus run is a daemon, and bus announce runs every
/// minute from a publisher (llm-exp's usage widget): none is worth a row.
/// `report_hook` is report's --hook.
pub fn recorded(path: &str, report_hook: bool) -> bool {
    match path {
        "bus run" | "hook" | "practice hook" | "bus announce" => false,
        // every hook event of every session would crowd out the commands people ran
        "report" => !report_hook,
        _ => true,
    }
}
