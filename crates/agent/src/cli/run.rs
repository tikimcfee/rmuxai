//! `agent run`: heavy jobs (no Go file: new in the Rust build; design in
//! docs/FLEET.md, "`agent run`: heavy jobs"; the work is agent_fleet::run).

use std::fmt::Write as _;
use std::path::PathBuf;
use std::time::Duration;

use agent_base::gostd::strconv::quote;
use agent_base::gostd::{filepath, os, time};
use agent_base::util::shell_join;
use agent_bus::{
    TaskAction, TaskCheckScriptReply, TaskRecordCheckRequest, TaskRef, TaskReply,
};
use agent_source::Source as _;
use agent_fleet::run as job;
use agent_store::Job;
use clap::parser::ValueSource;
use clap::{ArgMatches, FromArgMatches as _};

use super::command::{ArgRule, Cmd, Def, Doc};
use super::exit::ExitError;
use super::flags;
use super::root::{Ctx, command, positionals};
use super::task_source;
use super::task_route::{call_task_op, clean_line, is_store_unavailable, local_verified_host};

// `agent run`

pub const DOC: Doc = Doc {
    use_line: "run <file|name> [args...]",
    short: "Run a script as a job in its own memory-limited scope, and keep its record",
    long: r#"Run runs a script on disk as a job and waits for it, its output in this
terminal, then exits with the script's exit code. It takes a file, not a
command line, so every job leaves a record: the script's path, sha256 and
content as it was read, who started it (an agent's name, or "user"), the
host, the directory, its arguments, when it started and ended, and its exit
code. Everything after the script goes to it as its arguments, flags
included.

A local file script runs in place in the directory run was started in, so $0
and dirname "$0" resolve siblings inside its checkout; the pre-run snapshot
saved at <data dir>/jobs/<id>/script (with its sha256) is the record, so a
local script edited while it runs can misbehave. A promoted script or --task
run executes its immutable <data dir>/jobs/<id>/script copy so the verified
sha256 cannot change before exec. AGENT_RUN_SCRIPT holds the original's path,
AGENT_JOB_ID the job's id, and AGENT_RUN_SLOTS any held --slot name(s). A script with a #! line runs
with the interpreter it names, an executable binary as itself, anything else
with sh. Combined stdout and stderr are captured via pipes (so isatty is false,
block-buffered runtimes like C/Python flush in chunks, stdout/stderr are
interleaved in arrival order, and closing a downstream pipe like `| head`
does not stop the job), streamed live, and saved to
<data dir>/jobs/<id>/output.log (up to 4 MiB verbatim; larger outputs keep
the start and tail once the job ends; output written later by a detached
background child after the main job exits is not awaited).

On Linux the job runs in its own systemd user scope
(agent-job-<store>-<id>.scope, <store> naming this data dir) with
MemoryHigh and MemoryMax (by default 75% and 85% of RAM) and MemorySwapMax
0, so when memory runs out the job is what gets killed, not the terminal
that started it. Sizes are as systemd takes them: bytes, a K, M, G or T
suffix (24G), a percentage of RAM (80%), or infinity. The limits shown and
recorded are the ones systemd reports for the scope, checked before the
script starts. A limit given with --memory-high, --memory-max or
--memory-swap-max that can't be applied (no scope, or systemd or the
kernel not holding it) is an error, and nothing runs, unless
--no-limit-ok; the default limits that can't be applied are said, and
where no scope can be created the job runs without limits, its record
saying so. On macOS it always runs that way: only the record is kept. A
job runs once, non-interactively (null stdin). It gets CARGO_BUILD_JOBS=12
unless set (even to empty), and inherits TMPDIR as set by the caller (or the
OS default). Jobs run in parallel unless --slot NAME is given.

--slot NAME acquires one of N host-wide flock slots configured under
run.slots.<name> in <data dir>/config.json (lock files live in
<data dir>/run-slots/ and need no cleanup beyond the lock files; the fd is
O_CLOEXEC so detached children cannot hold the slot). When all N slots are busy,
run prints who it waits behind and blocks on one slot (the oldest holder) with
no polling; it may wait while another slot frees, which is acceptable for small
N. Nested re-acquisition of an already-held slot (tracked via AGENT_RUN_SLOTS)
is refused immediately to avoid self-deadlock. Works with --task checks too.

Ctrl-C reaches the job, which decides what to do with it. SIGTERM or SIGHUP
to run stops the job (its scope, or its process) and records the end.

Before each run it also asks systemd to kill g3d-termd's units last
(ManagedOOMPreference=avoid), and says once if it can't; --no-protect skips
that.

--promote copies a script to <data dir>/scripts/<name> (--as names it, else
the file's name does) and records its sha256, so "agent run <name>" runs it
from any directory. A different script than the one recorded under that
name replaces it only with --force, and a promoted script whose file has
changed since is refused until it is promoted again. With --from-store <source>,
--promote fetches the source's pinned registered check script from the task
store over the bus, verifies its sha256 against the pin, and promotes it locally
under its registered name (no --force needed when already current).

--unpromote <name> removes a promoted script (its file and record; jobs
that ran it keep their copy), unless the task store has it as a source's
registered check (agent task config checks rm first). If the store can't be
reached it refuses too, unless --force.

--task <id> [--dir DIR] <check-script> is the normal way to verify a fleet task
and stamp its check badge: an open task is claimed for you and becomes active
first (a blocked or closed one refuses); the registered promoted check script runs
with no arguments in DIR (defaulting to the current directory only when it is
inside a source directory whose source URL matches the task's head revision
source URL), sampling its revision and local changes before and after. On exit 0
with no local changes matching the head revision for the task's source from the
registered promoted check (configured with `agent task config checks set` on the
store host, optionally pinned by `sha256`), the store stamps the task's check
badge (`check_rev` = the head revision); either way it records a `check` note,
and a check never moves the task's state. If the store is unreachable when the job ends, the job row
stays local and `agent task check <id> --job <n>` records it later.

--list shows the running jobs (--all: finished ones too), and --show <id>
one job's record, with the script as it ran and the tail of its saved output
log (<data dir>/jobs/<id>/output.log). A job whose runner was killed
shows as ended at a time not known, its exit code unknown."#,
    example: r#"  agent run build.sh
  agent run build.sh --release -j 4     # everything after the script is its own
  agent run --slot heavy build.sh       # wait for one of config run.slots.heavy
  agent run --slot heavy --task hub-t1 --dir /srv/repo repo-check
  agent run --task hub-t1 --dir /srv/repo repo-check
  agent run --memory-max 24G --memory-high 20G build.sh
  agent run --memory-max 24G --no-limit-ok build.sh   # run even where 24G can't be applied
  agent run --list --all
  agent run --show 17
  agent run --promote build.sh --as nightly
  agent run --promote --from-store rmuxai
  agent run nightly
  agent run --unpromote nightly"#,
    args: ArgRule::Custom(run_args),
    exclusive: &[&["list", "show", "promote", "unpromote"]],
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent run`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "all",
        help = "With --list: finished jobs too"
    )]
    pub all: bool,
    #[arg(
        id = "as",
        long = "as",
        value_name = "string",
        default_value = "",
        help = "With --promote: the name to run it by (default: the file's name)"
    )]
    pub as_name: String,
    #[arg(
        long = "dir",
        alias = "cwd",
        value_name = "string",
        default_value = "",
        help = "With --task: source directory to sample and run the script in"
    )]
    pub dir: String,
    #[arg(
        long = "force",
        help = "With --promote: replace a different script promoted under that name; with --unpromote: go ahead when the task store can't be reached"
    )]
    pub force: bool,
    #[arg(
        long = "from-store",
        value_name = "string",
        default_value = "",
        help = "With --promote: fetch and promote the pinned registered check for <source> from the task store"
    )]
    pub from_store: String,
    #[arg(long = "json", help = "With --list or --show: print as JSON")]
    pub json: bool,
    #[arg(long = "list", help = "List the running jobs")]
    pub list: bool,
    #[arg(
        long = "memory-high",
        value_name = "string",
        default_value = "",
        help = "MemoryHigh for the job's scope: throttled above it (default: 75% of RAM; config: run.memory_high)"
    )]
    pub memory_high: String,
    #[arg(
        long = "memory-max",
        value_name = "string",
        default_value = "",
        help = "MemoryMax for the job's scope: killed above it (default: 85% of RAM; config: run.memory_max)"
    )]
    pub memory_max: String,
    #[arg(
        long = "memory-swap-max",
        value_name = "string",
        default_value = "",
        help = "MemorySwapMax for the job's scope (default: 0, no swap; config: run.memory_swap_max)"
    )]
    pub memory_swap_max: String,
    #[arg(
        long = "no-limit-ok",
        help = "Run the job even where a limit given can't be applied (saying so)"
    )]
    pub no_limit_ok: bool,
    #[arg(
        long = "no-protect",
        help = "Don't ask systemd to kill g3d-termd's units last"
    )]
    pub no_protect: bool,
    #[arg(
        long = "promote",
        help = "Copy the script to the shared scripts dir, to run by name"
    )]
    pub promote: bool,
    #[arg(
        long = "show",
        value_name = "int",
        value_parser = flags::parse_int,
        help = "Print one job's record, with the script as it ran and saved output tail"
    )]
    pub show: Option<i64>,
    #[arg(
        long = "slot",
        value_name = "string",
        default_value = "",
        help = "Acquire one of the host-wide flock slots configured under run.slots.<name> before running"
    )]
    pub slot: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "With --task or --promote --from-store: target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(
        long = "task",
        value_name = "string",
        default_value = "",
        help = "Fleet task ID to record this check against (on exit 0 with no local changes, stamps its check badge; an open task is claimed first)"
    )]
    pub task: String,
    #[arg(
        long = "unpromote",
        value_name = "string",
        default_value = "",
        help = "Remove the script promoted under this name (its file and record; past jobs keep theirs)"
    )]
    pub unpromote: String,
    /// The script, then its arguments: everything after the script is the
    /// script's, flags included.
    #[arg(hide = true, trailing_var_arg = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

/// run's argument rule: a script to run (and its arguments); --list, --show
/// <id> and their flags, and nothing else; or --promote and one file.
fn run_args(_cmd: &Cmd, m: &ArgMatches, args: &[String]) -> anyhow::Result<()> {
    let mut f = Args::from_arg_matches(m)?;
    let given = |id: &str| m.value_source(id) == Some(ValueSource::CommandLine);
    if f.promote {
        f = promote_args(f)?;
    }
    if f.all && !f.list {
        anyhow::bail!("--all goes with --list: agent run --list --all");
    }
    if f.json && !f.list && f.show.is_none() {
        anyhow::bail!("--json goes with --list or --show: agent run --list --json");
    }
    if (given("as") || given("from_store")) && !f.promote {
        anyhow::bail!(
            "--as and --from-store go with --promote: agent run --promote <file> --as <name>"
        );
    }
    if f.force && !f.promote && !given("unpromote") {
        anyhow::bail!(
            "--force goes with --promote or --unpromote: agent run --promote <file> --force"
        );
    }
    let promote_from_store = f.promote && given("from_store");
    if promote_from_store && f.from_store.trim().is_empty() {
        anyhow::bail!("--from-store requires a source name: agent run --promote --from-store <source>");
    }
    if promote_from_store && given("as") {
        anyhow::bail!(
            "--as cannot be used with --from-store: the check script is promoted under its registered name"
        );
    }
    if given("dir") && f.task.trim().is_empty() {
        anyhow::bail!("--dir goes with --task: agent run --task <id> --dir DIR <script>");
    }
    if given("store") && f.task.trim().is_empty() && !promote_from_store {
        anyhow::bail!(
            "--store goes with --task or --promote --from-store: agent run --task <id> --store HOST <script>"
        );
    }
    if given("slot") && f.slot.trim().is_empty() {
        anyhow::bail!("--slot requires a slot name: agent run --slot <name> <file>");
    }
    // (id, flag): the flags that go with running a script.
    let run_flags = [
        ("dir", "dir"),
        ("memory_high", "memory-high"),
        ("memory_max", "memory-max"),
        ("memory_swap_max", "memory-swap-max"),
        ("no_limit_ok", "no-limit-ok"),
        ("no_protect", "no-protect"),
        ("slot", "slot"),
        ("store", "store"),
        ("task", "task"),
    ];
    let unpromote = given("unpromote");
    if unpromote && (f.unpromote.trim().is_empty() || !args.is_empty()) {
        anyhow::bail!("--unpromote takes the promoted script's name, and nothing else: agent run --unpromote <name>");
    }
    if (f.list || f.show.is_some() || f.promote || unpromote)
        && let Some((_, flag)) = run_flags
            .iter()
            .find(|(id, _)| given(id) && !(*id == "store" && promote_from_store))
    {
        anyhow::bail!("--{flag} goes with running a script: agent run --{flag} ... <file>");
    }
    if f.list && !args.is_empty() {
        anyhow::bail!("--list takes no script: agent run --list [--all]");
    }
    if f.show.is_some() && !args.is_empty() {
        anyhow::bail!("--show takes a job's id, not a script: agent run --show <id>");
    }
    if promote_from_store && !f.args.is_empty() {
        anyhow::bail!(
            "--promote --from-store takes no file argument: agent run --promote --from-store <source> [--force]"
        );
    }
    if f.promote && !promote_from_store && f.args.len() != 1 {
        anyhow::bail!("--promote takes one file: agent run --promote <file> [--as <name>]");
    }
    if !f.list && f.show.is_none() && !f.promote && !unpromote && args.is_empty() {
        anyhow::bail!("requires at least 1 arg(s), only received 0");
    }
    if !f.task.trim().is_empty() && f.args.len() > 1 {
        anyhow::bail!(
            "--task does not allow script arguments ({:?}): the registered check runs as promoted with no arguments",
            &f.args[1..]
        );
    }
    Ok(())
}

/// With --promote there is no job to give the words after the file to, so
/// they are run's own flags (agent run --promote build.sh --as nightly): the
/// flags parsed again from them, the file the only argument left. Only --as
/// and --force go there; any other flag of run's is refused, not dropped.
fn promote_args(mut f: Args) -> anyhow::Result<Args> {
    if f.args.len() <= 1 {
        return Ok(f);
    }
    // As parse_flags, without the usage it adds: the argument rule adds its own.
    let rest = &f.args[1..];
    let parser = command("run").def().clap_command();
    let m = parser
        .clone()
        .try_get_matches_from(rest)
        .map_err(|e| anyhow::anyhow!(flags::pflag_message(&e, &parser, rest)))?;
    for id in m.ids() {
        let id = id.as_str();
        // Only flags: ids that aren't an argument (the derive's group) are
        // left out.
        let Some(flag) = parser
            .get_arguments()
            .find(|a| a.get_id().as_str() == id)
            .and_then(|a| a.get_long())
        else {
            continue;
        };
        if matches!(id, "as" | "force") || m.value_source(id) != Some(ValueSource::CommandLine) {
            continue;
        }
        anyhow::bail!(
            "--{flag} doesn't go with --promote: agent run --promote <file> [--as <name>] [--force]"
        );
    }
    let more = Args::from_arg_matches(&m)?;
    let mut rest = vec![f.args[0].clone()];
    rest.extend(positionals(&m));
    if m.value_source("as") == Some(ValueSource::CommandLine) {
        f.as_name = more.as_name;
    }
    f.force |= more.force;
    f.args = rest;
    Ok(f)
}

/// Who starts a job or promotes a script: the agent running this command, or
/// "user" for a person.
fn by(ctx: &Ctx) -> String {
    let name = ctx.caller_agent();
    if name.is_empty() {
        "user".to_string()
    } else {
        name
    }
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.list {
        return run_list(ctx, args);
    }
    if let Some(id) = args.show {
        return run_show(ctx, args, id);
    }
    if args.promote {
        return run_promote(ctx, &promote_args(args.clone())?);
    }
    if !args.unpromote.is_empty() {
        return run_unpromote(ctx, &args.unpromote, args.force);
    }
    run_job(ctx, args)
}

/// Resolved source directory context for `agent run --task`.
struct TaskSourceDir {
    /// Absolute directory recorded in `jobs.source_dir` and sampled before/after.
    source_dir: String,
    /// Working directory the script runs in (`Some(dir)` when `--dir` was
    /// given, `None` to keep the caller's cwd inside the matched source).
    exec_cwd: Option<String>,
    /// Canonical source name recorded in `jobs.source`.
    source: String,
}

fn source_url_matches_ref(cwd_source_url: &str, r: &TaskRef) -> bool {
    !cwd_source_url.is_empty()
        && !r.source_url.is_empty()
        && cwd_source_url.eq_ignore_ascii_case(&r.source_url)
}

fn resolve_task_source_dir(
    ctx: &Ctx,
    task_id: &str,
    dir_flag: &str,
    store_flag: &str,
    caller_cwd: &str,
) -> anyhow::Result<TaskSourceDir> {
    let dir_raw = dir_flag.trim();
    let detail = match call_task_op(
        ctx,
        store_flag,
        Some(task_id),
        TaskAction::Show {
            id: task_id.to_string(),
        },
        None,
    ) {
        Ok(TaskReply::Detail(d)) => Some(d),
        Ok(other) => anyhow::bail!("unexpected task show reply for {task_id}: {other:?}"),
        Err(e) if !dir_raw.is_empty() && is_store_unavailable(&e) => None,
        Err(e) if dir_raw.is_empty() && is_store_unavailable(&e) => {
            anyhow::bail!(
                "cannot verify default source directory for task {task_id} while the task store is unreachable ({e:#}): pass --dir DIR to run locally and record later with `agent task check`"
            );
        }
        Err(e) => return Err(e),
    };

    if !dir_raw.is_empty() {
        let abs = if filepath::is_abs(dir_raw) {
            PathBuf::from(filepath::clean(dir_raw))
        } else {
            PathBuf::from(filepath::join(&[caller_cwd, dir_raw]))
        };
        let abs_str = abs.to_string_lossy().into_owned();
        let src = task_source::open_source(&abs_str)?;
        let top = src.root().to_path_buf();
        let exec_dir = std::fs::canonicalize(&abs)
            .unwrap_or(abs)
            .to_string_lossy()
            .into_owned();
        let source_url = task_source::source_url(&top)?;
        let source = detail
            .as_ref()
            .and_then(|d| {
                let item_source = d.item.source.trim();
                d.refs
                    .iter()
                    .find(|r| {
                        r.is_head
                            && (item_source.is_empty()
                                || r.source.eq_ignore_ascii_case(item_source))
                            && source_url_matches_ref(&source_url, r)
                    })
                    .or_else(|| {
                        d.refs
                            .iter()
                            .find(|r| r.is_head && source_url_matches_ref(&source_url, r))
                    })
                    .map(|r| r.source.clone())
            })
            .unwrap_or_else(|| {
                let preferred = detail
                    .as_ref()
                    .map(|d| d.item.source.trim())
                    .filter(|s| !s.is_empty());
                resolve_worktree_source_name(&top, &source_url, preferred)
            });
        return Ok(TaskSourceDir {
            source_dir: exec_dir.clone(),
            exec_cwd: Some(exec_dir),
            source,
        });
    }

    let detail = detail.expect("detail fetched when --dir omitted");
    // git's own reason stays in the chain: a timeout or a broken checkout
    // never reads as only "not inside a source directory".
    let src = anyhow::Context::with_context(task_source::open_source(caller_cwd), || {
        format!(
            "current directory {} is not inside a source directory for task {task_id}: pass --dir DIR",
            quote(caller_cwd)
        )
    })?;
    let top = src.root().to_path_buf();
    let item_source = detail.item.source.trim();
    if item_source.is_empty() {
        anyhow::bail!(
            "task {task_id} has no source set to match against current directory {}: set --source or pass --dir DIR",
            quote(caller_cwd)
        );
    }
    let head_refs: Vec<&TaskRef> = detail.refs.iter().filter(|r| r.is_head).collect();
    let Some(target_ref) = head_refs
        .iter()
        .copied()
        .find(|r| r.source.eq_ignore_ascii_case(item_source))
    else {
        if head_refs.is_empty() {
            anyhow::bail!(
                "task {task_id} has no head revision for source {item_source:?} to match against current directory {}: attach a revision or pass --dir DIR",
                quote(caller_cwd)
            );
        }
        let seen: Vec<&str> = head_refs.iter().map(|r| r.source.as_str()).collect();
        anyhow::bail!(
            "task {task_id} has no head revision for source {item_source:?} (head revisions present for: {}): attach a revision for {item_source:?} or pass --dir DIR",
            seen.join(", ")
        );
    };
    if target_ref.source_url.is_empty() {
        anyhow::bail!(
            "task {task_id}'s head revision for source {item_source:?} has no source URL recorded, so default directory {} cannot be verified: pass --dir DIR",
            quote(caller_cwd)
        );
    }
    let cwd_source_url = task_source::source_url(&top)?;
    if !source_url_matches_ref(&cwd_source_url, target_ref) {
        let got_source = if cwd_source_url.is_empty() {
            "no source URL".to_string()
        } else {
            format!("source {}", quote(&cwd_source_url))
        };
        anyhow::bail!(
            "current directory {} ({got_source}) does not match task {task_id}'s head revision source {} ({}): pass --dir DIR",
            quote(caller_cwd),
            target_ref.source,
            target_ref.source_url
        );
    }
    let top_str = std::fs::canonicalize(&top)
        .unwrap_or(top)
        .to_string_lossy()
        .into_owned();
    Ok(TaskSourceDir {
        source_dir: top_str,
        exec_cwd: None,
        source: target_ref.source.clone(),
    })
}

/// Runs the script to its end, and exits with its code.
fn run_job(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let cwd = match &ctx.run_cwd {
        Some(dir) => dir.clone(),
        None => os::getwd()?,
    };
    let task_id = args.task.trim();
    if !task_id.is_empty() && args.args.len() > 1 {
        anyhow::bail!(
            "--task does not allow script arguments ({:?}): the registered check runs as promoted with no arguments",
            &args.args[1..]
        );
    }
    let host = if task_id.is_empty() {
        ctx.cfg().host.clone()
    } else {
        local_verified_host(ctx)
    };
    let mut opts = job::StartOptions::new(
        &args.args[0],
        &args.args[1..],
        &by(ctx),
        &host,
        &cwd,
        &ctx.data_dir(),
    );
    if let Some(systemd_run) = &ctx.run_systemd {
        opts.systemd_run = systemd_run.clone();
    }
    let run_cfg = &ctx.cfg().run;
    let size = |s: &str| (!s.is_empty()).then(|| s.to_string());
    let mut config_limit_keys: Vec<&'static str> = Vec::new();
    let pick_limit = |flag_name: &str,
                      flag_val: &str,
                      cfg_key: &'static str,
                      cfg_val: &str,
                      from_cfg: &mut Vec<&'static str>| {
        if ctx.changed(flag_name) || !flag_val.is_empty() {
            size(flag_val)
        } else {
            let v = size(cfg_val);
            if v.is_some() {
                from_cfg.push(cfg_key);
            }
            v
        }
    };
    opts.memory_high = pick_limit(
        "memory-high",
        &args.memory_high,
        "run.memory_high",
        &run_cfg.memory_high,
        &mut config_limit_keys,
    );
    opts.memory_max = pick_limit(
        "memory-max",
        &args.memory_max,
        "run.memory_max",
        &run_cfg.memory_max,
        &mut config_limit_keys,
    );
    opts.memory_swap_max = pick_limit(
        "memory-swap-max",
        &args.memory_swap_max,
        "run.memory_swap_max",
        &run_cfg.memory_swap_max,
        &mut config_limit_keys,
    );
    opts.no_limit_ok = args.no_limit_ok;
    opts.protect_termd = !args.no_protect;
    opts.quiet = ctx.quiet();
    let slot_name = args.slot.trim();
    if !slot_name.is_empty() {
        agent_base::config::validate_run_slot_name(slot_name)?;
        let inherited_slots = std::env::var(job::RUN_SLOTS_ENV).ok();
        job::check_reentrant_slot(slot_name, inherited_slots.as_deref())?;
        let count = match ctx.cfg().run.slot_count(slot_name) {
            Some(n) => n,
            None => {
                let cfg_path = agent_base::config::data_dir_config_path(&ctx.data_dir());
                if ctx.cfg().run.slots.is_empty() {
                    anyhow::bail!(
                        "unknown run slot {:?}: no slots are configured (set `run.slots.{}` in {}, e.g. `\"run\": {{\"slots\": {{\"{}\": 2}}}}`)",
                        slot_name,
                        slot_name,
                        cfg_path,
                        slot_name
                    );
                }
                let configured: Vec<String> = ctx
                    .cfg()
                    .run
                    .slots
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect();
                anyhow::bail!(
                    "unknown run slot {:?}: configured slots are {} (set `run.slots.{}` in {})",
                    slot_name,
                    configured.join(", "),
                    slot_name,
                    cfg_path
                );
            }
        };
        opts.slot = Some(job::SlotRequest {
            name: slot_name.to_string(),
            count,
        });
    }
    // The CLI is the one place that reads the enclosing run's slots from the
    // environment; the library only sees what it is given.
    opts.inherited_slots = std::env::var(job::RUN_SLOTS_ENV).ok();
    let job_pub = std::sync::Arc::clone(ctx.bus_publisher());
    let job_host = ctx.cfg().host.clone();
    opts.on_job_change = Some(std::sync::Arc::new(move |id| {
        let publisher = super::root::WarnPublisher(std::sync::Arc::clone(&job_pub));
        let _ = agent_service::EventPublisher::publish_changed(
            &publisher,
            &agent_bus::ChangedEvent {
                host: job_host.clone(),
                what: agent_bus::CHANGED_JOBS.to_string(),
                id: id.to_string(),
                at: agent_bus::time_now(),
            },
        );
        // Flush promptly so long-running jobs announce start immediately rather
        // than waiting until `agent run` exits.
        let _ = job_pub.flush(agent_bus::DEFAULT_FLUSH_TIMEOUT);
    }));

    let annotate_limit_err = |e: anyhow::Error| -> anyhow::Error {
        if config_limit_keys.is_empty() {
            e
        } else {
            anyhow::anyhow!(
                "{e:#} (limits from config.json: {}; override with --memory-* \"\" or --no-limit-ok)",
                config_limit_keys.join(", ")
            )
        }
    };
    let finished = if !task_id.is_empty() {
        match claim_task_for_run(ctx, task_id, &args.store) {
            Ok(()) => {}
            // With --dir the check still runs while the store is unreachable;
            // `agent task check <id> --job <n>` records it later.
            Err(e) if !args.dir.trim().is_empty() && is_store_unavailable(&e) => {}
            Err(e) => return Err(e),
        }
        let ts = resolve_task_source_dir(ctx, task_id, &args.dir, &args.store, &cwd)?;
        opts.source_dir = ts.source_dir;
        opts.exec_cwd = ts.exec_cwd;
        opts.source = ts.source;
        opts.task_item_id = task_id.to_string();
        let sampler = |dir: &std::path::Path| {
            let s = task_source::sample_worktree(dir)?;
            Ok(job::SourceSample {
                revision: s.revision,
                local_changes: s.has_local_changes,
            })
        };
        let finished = job::start_with_source_sampler(ctx.store()?, &opts, Some(&sampler))
            .map_err(&annotate_limit_err)?;
        report_task_check(ctx, task_id, &args.store, &finished.job);
        finished
    } else {
        job::start(ctx.store()?, &opts).map_err(&annotate_limit_err)?
    };
    let j = &finished.job;
    let why = if j.not_run {
        // The note says why; it starts "not run: ".
        if config_limit_keys.is_empty() {
            format!("job {} ({}) {}", j.id, j.script, j.note)
        } else {
            format!(
                "job {} ({}) {} (from config.json: {}; override with --memory-* \"\" or --no-limit-ok)",
                j.id,
                j.script,
                j.note,
                config_limit_keys.join(", ")
            )
        }
    } else if let Some(sig) = finished.stopped_by {
        format!(
            "job {} ({}) stopped: agent run got {}; it exited {}",
            j.id,
            j.script,
            job::signal_name(sig),
            finished.exit_code
        )
    } else if finished.exit_code != 0 {
        format!("job {} ({}) exited {}", j.id, j.script, finished.exit_code)
    } else {
        return Ok(());
    };
    let code = match finished.stopped_by {
        Some(sig) => 128 + sig,
        None if finished.exit_code == 0 => 1,
        None => finished.exit_code,
    };
    let err = anyhow::anyhow!("{why} (agent run --show {} has its record)", j.id);
    if finished.stopped_by.is_some() {
        ctx.write_err_best_effort(&format!("Error: {err:#}\n"));
        return Err(ExitError::silent(code, err).into());
    }
    Err(ExitError::new(code, err).into())
}

/// `agent run --task` runs from open or active (schema v3): an open task is
/// claimed for the caller and activated first; any other state refuses.
fn claim_task_for_run(ctx: &Ctx, task_id: &str, store_flag: &str) -> anyhow::Result<()> {
    let reply = call_task_op(
        ctx,
        store_flag,
        Some(task_id),
        TaskAction::Show {
            id: task_id.to_string(),
        },
        None,
    )?;
    let TaskReply::Detail(detail) = reply else {
        anyhow::bail!("unexpected task show reply: {reply:?}");
    };
    match detail.item.state {
        agent_bus::TaskState::Active => Ok(()),
        agent_bus::TaskState::Open => {
            let reply = call_task_op(
                ctx,
                store_flag,
                Some(task_id),
                TaskAction::Claim(agent_bus::TaskClaimRequest {
                    id: task_id.to_string(),
                    expected_version: Some(detail.item.version),
                    ..Default::default()
                }),
                None,
            )?;
            if let TaskReply::Item(it) = reply
                && !ctx.quiet()
            {
                ctx.write_err_best_effort(&format!(
                    "agent run: claimed task {} for {} (active)\n",
                    clean_line(&it.id),
                    clean_line(&it.owner),
                ));
            }
            Ok(())
        }
        other => anyhow::bail!(
            "agent run --task runs a check on an open or active task; {} is {} (agent task update {} --unblock or --state open first)",
            task_id,
            other.as_str(),
            task_id
        ),
    }
}

fn report_task_check(ctx: &Ctx, task_id: &str, store_flag: &str, j: &Job) {
    let batch_children = if !j.not_run
        && j.exit_code == Some(0)
        && j.local_changes == 0
        && !j.source_dir.trim().is_empty()
        && !j.revision.trim().is_empty()
    {
        super::task::collect_batch_child_proofs(
            ctx,
            store_flag,
            task_id,
            &j.source_dir,
            &j.revision,
        )
    } else {
        Vec::new()
    };
    let req = TaskRecordCheckRequest {
        item_id: task_id.to_string(),
        job_id: j.id,
        script: j.script.clone(),
        promoted_script: j.promoted.clone(),
        sha256: j.sha256.clone(),
        cwd: j.cwd.clone(),
        source_dir: j.source_dir.clone(),
        source: j.source.clone(),
        revision: j.revision.clone(),
        local_changes: j.local_changes,
        exit_code: j.exit_code,
        not_run: j.not_run,
        batch_children,
        ..Default::default()
    };
    match call_task_op(
        ctx,
        store_flag,
        Some(task_id),
        TaskAction::RecordCheck(req),
        None,
    ) {
        Ok(TaskReply::CheckRecorded(rep)) => {
            if !ctx.quiet() {
                if rep.passed {
                    let batch_summary = super::task::format_batch_check_summary(&rep);
                    ctx.write_err_best_effort(&format!(
                        "agent run: job {} passed the check on task {} at {}{batch_summary}\n",
                        j.id,
                        clean_line(&rep.item.id),
                        clean_line(&rep.item.check_rev.chars().take(12).collect::<String>()),
                    ));
                } else {
                    ctx.write_err_best_effort(&format!(
                        "agent run: job {} recorded check note on task {} ({})\n",
                        j.id,
                        clean_line(&rep.item.id),
                        clean_line(&rep.reason),
                    ));
                }
                if let Some(meter) =
                    agent_fleet::reconcile::format_task_meter(&rep.item, agent_bus::time_now())
                {
                    ctx.write_err_best_effort(&format!("{meter}\n"));
                }
            }
        }
        Ok(other) => {
            ctx.write_err_best_effort(&format!(
                "agent run: unexpected record_check reply for job {}: {other:?}\n",
                j.id
            ));
        }
        Err(e) => {
            let store_part = if store_flag.trim().is_empty() {
                String::new()
            } else {
                format!(" --store {}", store_flag.trim())
            };
            ctx.write_err_best_effort(&format!(
                "agent run: check for job {} was not recorded on task {task_id} ({e:#}); record it later with: agent task check {task_id} --job {}{store_part}\n",
                j.id,
                j.id,
            ));
        }
    }
}

fn run_list(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let on_gone = |id: i64| ctx.publish_changed(agent_bus::CHANGED_JOBS, &id.to_string());
    let jobs = job::list_with_hook(ctx.store()?, args.all, Some(&on_gone))?;
    if args.json {
        return ctx.print_json(&jobs);
    }
    if jobs.is_empty() {
        if args.all {
            return ctx.write_out("No jobs yet (agent run <file> runs one).\n");
        }
        return ctx.write_out(
            "No jobs running (agent run --list --all shows finished ones too).\n",
        );
    }
    let by_width = jobs.iter().map(|j| j.by.len()).fold(2, usize::max);
    let mut out = format!(
        "{:<6} {:<14} {:<10} {:<4} {:<by_width$} {}\n",
        "ID", "STARTED", "TOOK", "EXIT", "BY", "SCRIPT"
    );
    for j in &jobs {
        let _ = writeln!(
            out,
            "{:<6} {:<14} {:<10} {:<4} {:<by_width$} {}",
            j.id,
            j.started_at.local().offset().to_datetime(j.started_at.local().timestamp()).strftime("%m-%d %H:%M:%S"),
            took(j),
            exit_text(j),
            j.by,
            command_line(j)
        );
    }
    ctx.write_out(&out)
}

#[derive(serde::Serialize)]
struct ShowJobJson {
    #[serde(flatten)]
    job: Job,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_log: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_tail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_truncated: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_error: Option<String>,
}

fn run_show(ctx: &Ctx, args: &Args, id: i64) -> anyhow::Result<()> {
    let on_gone = |gid: i64| ctx.publish_changed(agent_bus::CHANGED_JOBS, &gid.to_string());
    let Some(j) = job::show_with_hook(ctx.store()?, id, Some(&on_gone))? else {
        anyhow::bail!("no job {id} (agent run --list --all lists them)");
    };
    let (output, output_err) = if j.not_run {
        (None, None)
    } else {
        match job::read_job_output_tail(
            &ctx.data_dir(),
            j.id,
            job::SHOW_DEFAULT_MAX_LINES,
            job::SHOW_DEFAULT_MAX_BYTES,
        ) {
            Ok(o) => (o, None),
            Err(e) => (None, Some(format!("{e:#}"))),
        }
    };
    if args.json {
        let payload = ShowJobJson {
            job: j,
            output_log: output.as_ref().map(|o| o.path.clone()),
            output_bytes: output.as_ref().map(|o| o.total_bytes),
            output_tail: output.as_ref().map(|o| o.text.clone()),
            output_truncated: output.as_ref().map(|o| o.truncated_for_display),
            output_error: output_err,
        };
        return ctx.print_json(&payload);
    }
    let mut out = format!("Job {}: {}\n", j.id, command_line(&j));
    let status = if j.running() {
        if j.pid > 0 {
            format!("running (pid {})", j.pid)
        } else {
            "running".to_string()
        }
    } else if j.not_run {
        match j.exit_code {
            Some(code) => format!("not run (exit code {code})"),
            None => "not run".to_string(),
        }
    } else if let Some(found) = &j.found_gone_at {
        format!(
            "ended, when and with what exit code unknown (its runner was killed; found no longer running at {})",
            found.local().offset().to_datetime(found.local().timestamp()).strftime("%Y-%m-%d %H:%M:%S")
        )
    } else {
        match j.exit_code {
            Some(code) => format!("exited {code} after {}", took(&j)),
            None => format!(
                "ended after {}, exit code unknown (its runner was killed)",
                took(&j)
            ),
        }
    };
    let _ = writeln!(out, "Status:   {status}");
    let _ = writeln!(
        out,
        "Started:  {} by {} on {}, in {}",
        j.started_at.local().offset().to_datetime(j.started_at.local().timestamp()).strftime("%Y-%m-%d %H:%M:%S"),
        j.by,
        j.host,
        j.cwd
    );
    if j.ran.is_empty() || j.ran == j.path {
        let _ = writeln!(out, "Ran:      {}", j.path);
    } else {
        let _ = writeln!(out, "Ran:      {} (a copy of {})", j.ran, j.path);
    }
    let _ = writeln!(out, "Sha256:   {}", j.sha256);
    if j.unit.is_empty() {
        let _ = writeln!(out, "Scope:    none (no memory limits)");
    } else {
        let _ = writeln!(
            out,
            "Scope:    {} ({})",
            j.unit,
            job::recorded_limits(&j)
        );
    }
    if !j.promoted.is_empty() {
        let _ = writeln!(out, "Promoted: {}", clean_line(&j.promoted));
    }
    if !j.task_item_id.is_empty() {
        let _ = writeln!(out, "Task:     {}", clean_line(&j.task_item_id));
    }
    if !j.source_dir.is_empty() && !j.source.is_empty() {
        let _ = writeln!(
            out,
            "Source:   {} ({})",
            clean_line(&j.source_dir),
            clean_line(&j.source),
        );
    } else if !j.source_dir.is_empty() {
        let _ = writeln!(out, "Source:   {}", clean_line(&j.source_dir));
    } else if !j.source.is_empty() {
        let _ = writeln!(out, "Source:   {}", clean_line(&j.source));
    }
    if !j.revision.is_empty() || j.local_changes >= 0 {
        let state = match j.local_changes {
            0 => "no local changes",
            1 => "local changes",
            _ => "unknown",
        };
        if !j.revision.is_empty() {
            let _ = writeln!(out, "Revision: {} ({state})", clean_line(&j.revision));
        } else {
            let _ = writeln!(out, "Changes:  {state}");
        }
    }
    if !j.note.is_empty() {
        let _ = writeln!(out, "Note:     {}", j.note);
    }
    if let Some(ref o) = output {
        if o.total_bytes == 0 {
            let _ = writeln!(out, "Output:   {} (empty)", o.path);
        } else {
            let _ = writeln!(out, "Output:   {} ({} bytes)", o.path, o.total_bytes);
        }
    } else if let Some(ref err) = output_err {
        let _ = writeln!(
            out,
            "Output:   {} (unreadable: {})",
            job::job_output_log(&ctx.data_dir(), j.id),
            clean_line(err)
        );
    }
    out.push_str("Script:\n");
    out.push_str(&j.content);
    if !j.content.is_empty() && !j.content.ends_with('\n') {
        out.push('\n');
    }
    if let Some(ref o) = output
        && !o.text.is_empty()
    {
        if o.truncated_for_display {
            let _ = writeln!(
                out,
                "Output (last {} lines of {} bytes; full log: {}):",
                o.shown_lines, o.total_bytes, o.path
            );
        } else {
            out.push_str("Output:\n");
        }
        out.push_str(&o.text);
        if !o.text.ends_with('\n') {
            out.push('\n');
        }
    }
    ctx.write_out(&out)
}

fn run_promote(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if !args.from_store.trim().is_empty() {
        return run_promote_from_store(ctx, args);
    }
    let cwd = os::getwd()?;
    let name = (!args.as_name.is_empty()).then_some(args.as_name.as_str());
    let p = job::promote(
        ctx.store()?,
        &ctx.data_dir(),
        &cwd,
        &args.args[0],
        name,
        &by(ctx),
        args.force,
    )?;
    let (name, sha) = (&p.script.name, short_sha(&p.script.sha256));
    if !matches!(p.outcome, job::PromoteOutcome::Unchanged) {
        ctx.publish_changed(agent_bus::CHANGED_DATA, name);
    }
    let line = match p.outcome {
        job::PromoteOutcome::New => format!(
            "Promoted {} as {name} (sha256 {sha}): agent run {name} runs it.\n",
            p.script.source
        ),
        job::PromoteOutcome::Unchanged => format!(
            "{name} is already this script (sha256 {sha}): agent run {name} runs it.\n"
        ),
        job::PromoteOutcome::Restored => format!(
            "{name} is this script (sha256 {sha}), but its file had changed since it was promoted: wrote it back. agent run {name} runs it.\n"
        ),
        job::PromoteOutcome::Replaced => format!(
            "Replaced the script promoted as {name} with {} (sha256 {sha}).\n",
            p.script.source
        ),
    };
    ctx.write_out(&line)
}

fn run_promote_from_store(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let source = args.from_store.trim();
    let store_flag = args.store.trim();
    let reply = call_task_op(
        ctx,
        store_flag,
        None,
        TaskAction::ConfigCheckScript {
            source: source.to_string(),
        },
        None,
    )?;
    let TaskReply::CheckScript(script) = reply else {
        anyhow::bail!("unexpected check script reply for source {source:?}: {reply:?}");
    };
    let expected_store = (!store_flag.is_empty()).then_some(store_flag);
    let line = promote_fetched_check_script(ctx, &script, source, expected_store, args.force)?;
    ctx.write_out(&line)
}

pub(crate) fn promote_fetched_check_script(
    ctx: &Ctx,
    script: &TaskCheckScriptReply,
    expected_source: &str,
    expected_store: Option<&str>,
    force: bool,
) -> anyhow::Result<String> {
    let got_source = script.source.trim();
    if !got_source.eq_ignore_ascii_case(expected_source.trim()) {
        anyhow::bail!(
            "store reply source {:?} does not match requested source {:?}",
            got_source,
            expected_source.trim(),
        );
    }
    let got_store = script.store_host.trim();
    if let Some(want_store) = expected_store.map(str::trim).filter(|s| !s.is_empty()) {
        let canon = super::remote::canonical_host(ctx, want_store);
        if !got_store.eq_ignore_ascii_case(want_store) && !got_store.eq_ignore_ascii_case(&canon) {
            anyhow::bail!(
                "store reply host {:?} does not match requested --store {:?}",
                got_store,
                want_store,
            );
        }
    }
    let name = script.name.trim();
    job::validate_name(name)?;
    let pinned_sha = script.sha256.trim().to_ascii_lowercase();
    if pinned_sha.len() != 64 || !pinned_sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        anyhow::bail!(
            "store reply for source {:?} carried invalid pinned sha256 {:?}",
            script.source,
            script.sha256
        );
    }
    let bytes = script.decode_content()?;
    let actual_sha = job::sha256_hex(&bytes);
    if actual_sha != pinned_sha {
        anyhow::bail!(
            "fetched check script {:?} for source {:?} failed sha256 verification (expected {}, got {})",
            name,
            script.source,
            short_sha(&pinned_sha),
            short_sha(&actual_sha),
        );
    }
    let source_label = format!(
        "store:{}/{}",
        clean_line(&script.store_host),
        clean_line(&script.source)
    );
    let p = job::promote_bytes(
        ctx.store()?,
        &ctx.data_dir(),
        &bytes,
        name,
        &source_label,
        &by(ctx),
        force,
    )?;
    let sha = short_sha(&p.script.sha256);
    if !matches!(p.outcome, job::PromoteOutcome::Unchanged) {
        ctx.publish_changed(agent_bus::CHANGED_DATA, &p.script.name);
    }
    let clean_name = clean_line(&p.script.name);
    let clean_store = clean_line(&script.store_host);
    let clean_source = clean_line(&script.source);
    let line = match p.outcome {
        job::PromoteOutcome::New => format!(
            "Promoted {clean_name} (sha256 {sha}) from {clean_store} for source {clean_source}: agent run {clean_name} runs it.\n"
        ),
        job::PromoteOutcome::Unchanged => format!(
            "{clean_name} is already current (sha256 {sha}, pinned for {clean_source} on {clean_store}): nothing changed.\n"
        ),
        job::PromoteOutcome::Restored => format!(
            "{clean_name} matches pinned sha256 {sha} (for {clean_source} on {clean_store}), but its file had changed since it was promoted: wrote it back. agent run {clean_name} runs it.\n"
        ),
        job::PromoteOutcome::Replaced => format!(
            "Replaced promoted script {clean_name} (sha256 {sha}) from {clean_store} for source {clean_source}: agent run {clean_name} runs it.\n"
        ),
    };
    Ok(line)
}

/// Removes the script promoted as name, unless a source's check is
/// registered under it in the task store (asked as `agent task config show`
/// asks, on this host or over the bus): `agent run --task` here would then
/// have no script to run. A store that can't be reached refuses it too,
/// unless force.
fn run_unpromote(ctx: &Ctx, name: &str, force: bool) -> anyhow::Result<()> {
    let registered: Vec<String> =
        match call_task_op(ctx, "", None, TaskAction::ConfigShow, None) {
            Ok(TaskReply::Config(cfg)) => cfg
                .checks
                .into_iter()
                .filter(|(_, c)| c.name == name)
                .map(|(source, _)| source)
                .collect(),
            Ok(reply) => anyhow::bail!("unexpected task config reply: {reply:?}"),
            Err(e) if is_store_unavailable(&e) && force => {
                ctx.hint(format!(
                    "the task store can't be reached ({}), so whether {} is a registered check is unknown: --force unpromotes it anyway",
                    format!("{e:#}").lines().next().unwrap_or_default(),
                    clean_line(name)
                ));
                Vec::new()
            }
            Err(e) if is_store_unavailable(&e) => {
                return Err(e.context(format!(
                    "the task store can't be reached to check that {} isn't a source's registered check; agent run --unpromote {} --force removes it anyway",
                    clean_line(name),
                    clean_line(name)
                )));
            }
            Err(e) => return Err(e.context("reading the task store's registered checks")),
        };
    if let Some(source) = registered.first() {
        anyhow::bail!(
            "{} is the registered check for source {}{}: agent task config checks rm {} first, then unpromote it",
            clean_line(name),
            quote(source),
            if registered.len() > 1 {
                format!(" (and {} more)", registered.len() - 1)
            } else {
                String::new()
            },
            clean_line(source)
        );
    }
    let u = job::unpromote(ctx.store()?, &ctx.data_dir(), name)?;
    ctx.publish_changed(agent_bus::CHANGED_DATA, name);
    let what = match (&u.record, &u.file) {
        (Some(r), Some(f)) => format!(
            "Removed the script promoted as {name} (sha256 {}) and its file {f}",
            short_sha(&r.sha256)
        ),
        (Some(r), None) => format!(
            "Removed the record of the script promoted as {name} (sha256 {}); its file was already gone",
            short_sha(&r.sha256)
        ),
        (None, Some(f)) => format!("Removed {f}, which was never promoted (no record)"),
        (None, None) => unreachable!("unpromote fails when there is nothing to remove"),
    };
    ctx.write_out(&format!("{what}. Past jobs keep their own copy.\n"))
}

/// The script and its arguments, as a shell would take them.
fn command_line(j: &Job) -> String {
    let mut words = vec![j.script.clone()];
    words.extend(j.args.iter().cloned());
    shell_join(&words)
}

/// How long a job ran, in whole seconds; "running" while it runs, "not run"
/// for one whose script never started, "?" when its end isn't known.
fn took(j: &Job) -> String {
    if j.running() {
        return "running".to_string();
    }
    if j.not_run {
        return "not run".to_string();
    }
    let Some(ended) = j.ended_at else {
        return "?".to_string();
    };
    let secs = (ended - j.started_at).as_secs().max(0) as u64;
    time::format_duration(Duration::from_secs(secs))
}

/// A job's exit code: "-" while it runs (or for one not run without one),
/// "?" when its runner was killed.
fn exit_text(j: &Job) -> String {
    match (j.running(), j.exit_code) {
        (true, _) => "-".to_string(),
        (false, Some(code)) => code.to_string(),
        (false, None) if j.not_run => "-".to_string(),
        (false, None) => "?".to_string(),
    }
}

/// A sha256's first 12 hex digits, for messages (as agent_fleet's own).
fn short_sha(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

/// Resolves the canonical repository source name for a checkout or linked git
/// worktree via `.git/commondir` (origin URL slug or main repo directory name),
/// never falling back to the linked worktree's temporary directory basename
/// (such as `sample-repo-w4s3` under `/var/tmp`).
pub(crate) fn resolve_worktree_source_name(
    top: &std::path::Path,
    source_url: &str,
    preferred_item_source: Option<&str>,
) -> String {
    if let Some(id) = agent_practice::repo_id::resolve_repo_identity(top) {
        if let Some(pref) = preferred_item_source.map(str::trim).filter(|s| !s.is_empty())
            && id.candidates.iter().any(|c| c.eq_ignore_ascii_case(pref))
        {
            return pref.to_string();
        }
        if id.git_common_dir.is_some() && !id.canonical_name.is_empty() {
            return id.canonical_name;
        }
    }
    let from_url = task_source::url_source_name(source_url);
    if !from_url.is_empty() {
        return from_url;
    }
    top.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

#[cfg(test)]
mod worktree_source_tests {
    use std::fs;
    use std::path::Path;
    use std::process::Command;

    use tempfile::TempDir;

    use super::*;

    fn git(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=noreply@example.com",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn linked_worktree_resolves_canonical_repo_via_commondir_not_worktree_basename() {
        let tmp = TempDir::new().unwrap();
        let main_repo = tmp.path().join("sample-termd");
        fs::create_dir_all(&main_repo).unwrap();
        git(&main_repo, &["init", "-q"]);
        fs::write(main_repo.join("README.md"), "seed\n").unwrap();
        git(&main_repo, &["add", "README.md"]);
        git(&main_repo, &["commit", "-q", "-m", "init"]);

        // Linked worktree with a slugged temporary directory name (like `/var/tmp/<repo>-w4s3`)
        // and NO origin remote: must resolve via `.git/commondir` to `"sample-termd"`.
        let wt_no_remote = tmp.path().join("sample-termd-w4s3");
        git(
            &main_repo,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "wt-no-remote",
                wt_no_remote.to_str().unwrap(),
            ],
        );
        assert_eq!(
            resolve_worktree_source_name(&wt_no_remote, "", None),
            "sample-termd"
        );

        // With an origin URL whose slug differs from a renamed checkout folder,
        // canonical name resolves to the origin slug and honors a matching task source.
        git(
            &main_repo,
            &[
                "remote",
                "add",
                "origin",
                "https://example.invalid/org/upstream-termd.git",
            ],
        );
        assert_eq!(
            resolve_worktree_source_name(&wt_no_remote, "", None),
            "upstream-termd"
        );
        assert_eq!(
            resolve_worktree_source_name(&wt_no_remote, "", Some("sample-termd")),
            "sample-termd"
        );

        // End-to-end `resolve_task_source_dir` with `--dir <linked-worktree>` on an
        // active task with no head ref yet must record canonical source `"sample-termd"`
        // rather than `"sample-termd-w4s3"`.
        let mut env = crate::cli::testenv::TestEnv::new();
        env.ctx
            .set_termd(std::sync::Arc::new(crate::cli::testenv::NoTerm));
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        env.no_bus();
        fs::create_dir_all(env.ctx.cfg().bus_dir()).unwrap();
        crate::cli::bus_identity::save_bus_settings(
            &env.ctx,
            &crate::cli::bus_identity::BusSettings {
                listen: "127.0.0.1:7422".into(),
                remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
                task_store: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
        let (out, res) = env.run(&[
            "task",
            "create",
            "Check in worktree",
            "--source",
            "sample-termd",
            "--claim",
            "--json",
        ]);
        res.unwrap();
        let task: agent_bus::TaskItem = serde_json::from_str(&out).unwrap();
        let resolved = resolve_task_source_dir(
            &env.ctx,
            &task.id,
            wt_no_remote.to_str().unwrap(),
            "",
            wt_no_remote.to_str().unwrap(),
        )
        .unwrap();
        assert_eq!(resolved.source, "sample-termd");
    }
}
