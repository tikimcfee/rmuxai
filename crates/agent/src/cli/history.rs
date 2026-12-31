//! The command log every `agent` run writes to (Go: internal/cli/history.go).

use std::sync::{Arc, mpsc};
use std::time::{Duration, SystemTime};

use agent_base::gostd::os;
use agent_buildinfo as buildinfo;
use agent_store::{CommandRecord, Store, Time};
use jiff::{Timestamp, tz::TimeZone};

use super::exit;
use super::root::Ctx;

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
pub fn record_command(
    ctx: &Ctx,
    args: &[String],
    start: SystemTime,
    run_err: Option<&anyhow::Error>,
) {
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

/// Announces on the bus (`rmux/<host>/changed`) when this run wrote a
/// command-log row for a command that changes something (not a read:
/// `run_reads`). Store mutations for friction, roster, sessions, data, jobs,
/// state, practice, and tasks publish directly at their
/// write sites so each write emits once regardless of how it was invoked.
fn publish_store_changes(ctx: &Ctx, host: &str, logged: bool) {
    let path = ctx.path.as_str();
    if path.is_empty() || !logged || run_reads(ctx, path) {
        return;
    }
    let publisher = super::root::WarnPublisher(Arc::clone(ctx.bus_publisher()));
    let _ = agent_service::EventPublisher::publish_changed(
        &publisher,
        &agent_bus::ChangedEvent {
            host: host.to_string(),
            what: agent_bus::CHANGED_HISTORY.to_string(),
            id: String::new(),
            at: agent_bus::time_now(),
        },
    );
}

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
    "status",
    "wait",
    "events",
    "attach",
    "logs",
    "transcript",
    "sessions",
    "fleet",
    "state get",
    "state list",
    "task list",
    "task show",
    "task watch",
    "task export",
    "task outbox",
    "task preflight",
    "task config show",
    "task config sources show",
    "practice status",
    "bus ops",
    "config",
    "config check",
    "doctor",
    "ground",
    "bus status",
    "friction list",
    "friction show",
    "friction export",
    "roster",
    "roster list",
    "roster show",
    "roster pick",
    "index root list",
    "index skip list",
    "index search",
    "index brief",
    "index show",
    "index tree",
    "index related",
    "index stale",
    "index config",
    "index usage",
    "index misses",
    "index gaps",
    "index eval show",
    "index eval compare",
    "code inspect",
    "code outline",
    "code slice",
    "code refs",
    "code diag",
    "code mcp",
    "code parity",
    "code sprawl",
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
    "practice check",
    "practice render",
    "completion bash",
    "completion fish",
    "completion powershell",
    "completion zsh",
];

/// Commands that change something (a store, a terminal, a file, a process).
pub const WRITES: &[&str] = &[
    "spawn",
    "resume",
    "restart",
    "compact",
    "cleanup",
    "send",
    "deliver",
    "respond",
    "report",
    "hook",
    "keys",
    "state set",
    "state clear",
    "task create",
    "task claim",
    "task update",
    "task review",
    "task note",
    "task check",
    "task land-check",
    "task install-check",
    "task record-install",
    "task block",
    "task done",
    "task requeue",
    "task import",
    "task config checks set",
    "task config checks rm",
    "task config sources set",
    "task config sources rm",
    "bus init",
    "bus export",
    "bus trust",
    "bus run",
    "bus start",
    "bus stop",
    "bus untrust",
    "bus one-way",
    "bus rename",
    "bus reissue",
    "bus restart",
    "bus probe",
    // It changes no store, but it publishes an event readers act on; it is never
    // recorded (see `recorded`), so this class never makes it publish history.
    "bus announce",
    "friction add",
    "friction +1",
    "friction resolve",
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
    "index push",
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
    "hooks",
    "bus service",
    "bus ssh",
    "doctor termd-service",
    "task artifacts",
    "task reconcile",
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
                "hooks" | "bus service" | "dream schedule" => first == Some("status"),
                "doctor termd-service" => {
                    first.is_none() || first == Some("status") || ctx.bool_flag("dry-run")
                }
                // A host alone shows where ssh goes; a destination sets it.
                "bus ssh" => args.len() < 2,
                "task artifacts" => !ctx.changed("mark-cleaned"),
                "task reconcile" => ctx.bool_flag("dry-run"),
                "dream config" => args.is_empty() || first == Some("get"),
                "practice apply" => ctx.bool_flag("dry-run"),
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
    let start_ts = Timestamp::try_from(start).unwrap_or(Timestamp::UNIX_EPOCH);
    let start_offset = start_ts.to_zoned_datetime(TimeZone::system()).offset();
    let mut rec = CommandRecord {
        started_at: Time::from_timestamp_offset(start_ts, start_offset),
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
        "bus run" | "hook" | "bus announce" => false,
        // every hook event of every session would crowd out the commands people ran
        "report" => !report_hook,
        _ => true,
    }
}
