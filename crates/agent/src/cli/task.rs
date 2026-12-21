//! `agent task` — fleet work items backed by the store host (`docs/TASKS.md` section 3).

use std::fmt::Write as _;
use std::str::FromStr as _;
use std::sync::Arc;

use agent_base::config::{
    TaskCheckConfig, TasksConfig, format_duration_short, parse_task_budget,
    validate_task_check_entry,
};
use agent_base::gostd::os;
use agent_base::gostd::strconv::quote;
use agent_bus::{
    AnswerProof, BatchChildProof, DEFAULT_RPC_TIMEOUT, LAND_MATCH_BATCH, LAND_MATCH_PATCH_ID,
    LAND_MATCH_RECORD, LAND_MATCH_SQUASH_PATCH_ID, LAND_MATCH_TRAILER, RpcClient, TaskAction,
    TaskArtifact, TaskArtifactInput, TaskArtifactKind, TaskArtifactsRequest, TaskBlockRequest,
    TaskCheckReply, TaskClaimRequest, TaskConfigReply, TaskConfigSetCheckRequest,
    TaskConfigSetSourceRequest, TaskCreateRequest, TaskDetail, TaskDoneRequest, TaskImportRequest,
    TaskInstallSource, TaskItem, TaskKind, TaskLandCheck, TaskLandScanRequest, TaskListRequest, TaskOutcome,
    TaskRecordCheckRequest, TaskRecordInstallRequest, TaskReply, TaskState, TaskUpdateRequest,
};
use agent_fleet::run as job;
use agent_source::{PersonOnly, Source as _};
use anyhow::Context as _;
use clap::ArgAction;
use serde::Serialize;

use super::bus_installs::run_install_check_once;
use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::root::Ctx;
use super::task_route::{
    call_task_artifacts, call_task_list, call_task_op, call_task_op_as, caller_actor,
    clean_inline_multiline, clean_line, clean_multiline_indented, is_agent_or_ai_caller,
    local_holds_task_store, local_verified_host,
};
use super::task_source;

// `agent task`

pub const DOC: Doc = Doc {
    use_line: "task",
    short: "Track fleet work items, verified revision refs, and cleanup artifacts",
    long: r#"Task manages fleet work items stored on the task-store host (usually the
hub) and reached from any linked host over the agent bus.

States are open, active, blocked, done and cancelled: `claim` makes a task
active, `done` closes it with a resolution, and a report (`kind=report`, filed
by `agent friction add`) closes when the tasks that resolve it are done.
Checks, landings and installs are badges on a task, not states. Revision
references are optional; when attached via `task update --revision`, revisions
are verified locally against a checkout on the caller's host. Items on the
store's own host take short ids (`t12`).

`agent run --task <id> [--dir DIR] <check-script>` runs the source's registered
promoted check and, on a pass, stamps the task's check badge at the head
revision (`agent task check <id> --job <n>` re-sends from a local job record).
`agent task land-check` moves tasks to done when their commits land (a `Task:`
trailer, or a passing check whose head is on the published line)."#,
    example: r#"  agent task create "Wall edges phase 4" --source glyph3d-rs --targets laptop
  agent task list --state open --source glyph3d-rs
  agent task claim t1
  agent task update t1 --source glyph3d-rs --line feat --revision 60c8777e --note "ready"
  agent run --task t1 --dir /srv/glyph3d-rs glyph3d-check
  agent task done t1 --resolution "wall edges land in 60c8777e"
  agent task show t1"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            create_def(),
            claim_def(),
            update_def(),
            check_def(),
            land_check_def(),
            install_check_def(),
            reconcile_def(),
            record_install_def(),
            block_def(),
            done_def(),
            list_def(),
            show_def(),
            note_def(),
            super::task_watch::watch_def(),
            super::task_outbox::outbox_def(),
            super::task_outbox::requeue_def(),
            artifacts_def(),
            export_def(),
            import_def(),
            config_def(),
        ],
    )
}

// `agent task create`

pub const CREATE: Doc = Doc {
    use_line: "create <title>",
    short: "Create an open fleet work item",
    long: r#"Create adds a new work item in state `open` on the task store host
(`--claim`: `active`, owned by you, in one call).

`--resolves R` links it to report R (repeatable): R closes once every task that
resolves it is done. Dependencies (`--depends`) must already exist and may not
form a cycle. Priority ranges from 0 (highest) to 3 (lowest), defaulting to 2.
`agent task add` is the same command.

Once created, it lists up to three work items like it from this host's index
(its work corpus: reports and closed tasks) under "Seen before:"; -q and
--json leave it out."#,
    example: r#"  agent task create "Wall phase 4: edges" --source glyph3d-rs --targets laptop --json
  agent task create "Takeover fix" --parent hub-t1 --depends hub-t2 --priority 1
  agent task add "Fix the scan cap" --resolves hub-t31 --claim"#,
    aliases: &["add"],
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct CreateArgs {
    #[arg(
        long = "body",
        value_name = "string",
        default_value = "",
        help = "Longer description for the task"
    )]
    pub body: String,
    #[arg(
        long = "parent",
        value_name = "string",
        default_value = "",
        help = "Parent epic or task ID"
    )]
    pub parent: String,
    #[arg(
        long = "depends",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Comma-separated task IDs this item depends on"
    )]
    pub depends: Vec<String>,
    // TODO(task-source): remove "repo" flag alias one release after task-source.
    #[arg(
        long = "source",
        alias = "repo",
        value_name = "string",
        default_value = "",
        help = "Source name this item belongs to"
    )]
    pub source: String,
    #[arg(
        long = "owner",
        value_name = "string",
        default_value = "",
        help = "Pre-assign an owner (name@host)"
    )]
    pub owner: String,
    #[arg(long = "claim", help = "Create it active and owned by you")]
    pub claim: bool,
    #[arg(
        long = "budget",
        value_name = "string",
        default_value = "",
        help = "Check-in reminder threshold (e.g. 2h, 90m, or none to disable; default: 2h on claim)"
    )]
    pub budget: String,
    #[arg(
        long = "resolves",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Report ID(s) this task resolves (comma-separated; repeatable)"
    )]
    pub resolves: Vec<String>,
    #[arg(
        long = "targets",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Comma-separated target hosts that must install this item"
    )]
    pub targets: Vec<String>,
    #[arg(
        long = "priority",
        value_name = "int",
        default_value = "2",
        value_parser = flags::parse_int,
        help = "Priority from 0 (highest) to 3 (lowest)"
    )]
    pub priority: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the created task as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn create_def() -> Def {
    leaf!(CREATE, CreateArgs, run_create)
}

pub fn run_create(ctx: &Ctx, args: &CreateArgs) -> anyhow::Result<()> {
    let priority = if ctx.changed("priority") || args.priority != 2 {
        Some(
            i32::try_from(args.priority)
                .map_err(|_| anyhow::anyhow!("priority {} out of range (0..=3)", args.priority))?,
        )
    } else {
        None
    };
    let budget_secs = parse_cli_budget(ctx, "budget", &args.budget)?;
    let req = TaskCreateRequest {
        title: args.args[0].clone(),
        body: args.body.clone(),
        parent_id: args.parent.clone(),
        depends_on: non_empty(&args.depends),
        source: args.source.clone(),
        owner: args.owner.clone(),
        target_hosts: non_empty(&args.targets),
        priority,
        claim: args.claim,
        resolves: non_empty(&args.resolves),
        budget_secs,
        ..Default::default()
    };
    let reply = call_task_op(ctx, &args.store, None, TaskAction::Create(req), None)?;
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task create reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&item);
    }
    let owner = if item.owner.is_empty() {
        String::new()
    } else {
        format!(", owner {}", clean_line(&item.owner))
    };
    ctx.write_out(&format!(
        "Created task {} ({}, p{}{owner}): {}\n",
        clean_line(&item.id),
        item.state.as_str(),
        item.priority,
        clean_line(&item.title),
    ))?;
    emit_task_meter(ctx, &item);
    super::index::print_seen_before(ctx, &item.title, &item.error_signature, &item.id);
    Ok(())
}

// `agent task claim`

pub const CLAIM: Doc = Doc {
    use_line: "claim <id>",
    short: "Atomically claim an open task",
    long: r#"Claim atomically moves an open task to `active` and assigns it to the calling
agent (or `--as <agent@host>`, recording who assigned it). Fails if already
owned by someone else, or while any dependency is not done.

`--if-version N` claims only while the task is at version N."#,
    example: r#"  agent task claim hub-t1
  agent task claim hub-t1 --as worker@laptop --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ClaimArgs {
    #[arg(
        long = "as",
        value_name = "string",
        default_value = "",
        help = "Claim on behalf of this owner (name@host)"
    )]
    pub as_owner: String,
    #[arg(
        long = "budget",
        value_name = "string",
        default_value = "",
        help = "Check-in reminder threshold (e.g. 2h, 90m, or none to disable; default: 2h)"
    )]
    pub budget: String,
    #[arg(
        long = "if-version",
        alias = "version",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Claim only while the task is at this version (from agent task show)"
    )]
    pub if_version: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the claimed task as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn claim_def() -> Def {
    leaf!(CLAIM, ClaimArgs, run_claim)
}

pub fn run_claim(ctx: &Ctx, args: &ClaimArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let budget_secs = parse_cli_budget(ctx, "budget", &args.budget)?;
    let req = TaskClaimRequest {
        id: id.to_string(),
        as_owner: args.as_owner.clone(),
        expected_version: if_version(ctx, args.if_version),
        budget_secs,
    };
    let reply = call_task_op(ctx, &args.store, Some(id), TaskAction::Claim(req), None)?;
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task claim reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&item);
    }
    ctx.write_out(&format!(
        "Claimed task {} as {} ({}, v{}).\n",
        clean_line(&item.id),
        clean_line(&item.owner),
        item.state.as_str(),
        item.version,
    ))?;
    emit_task_meter(ctx, &item);
    Ok(())
}

// `agent task update`

pub const UPDATE: Doc = Doc {
    use_line: "update <id>",
    short: "Update a task's state, fields, verified revision ref, deps, links, or notes",
    long: r#"Update mutates fields or state on a work item and appends a timeline note.

States are open, active, blocked, done and cancelled. Closing (`--state done`
or `--state cancelled`) needs `--resolution "..."`: what changed, and the rev or
file. `--outcome` (commit, note, action, wontfix, duplicate) defaults to
`commit` for a landed task and `note` otherwise. Reopening (`--state open`)
needs `--note` saying why. Checks, landings and installs are badges, not
states: `agent run --task` stamps the check, `agent task land-check` the
landing, and the install watcher the installs.

`--resolves R` links the task to report R (repeatable); R closes once every
task that resolves it is done. `--unresolve R` removes the link.

Attaching a revision (`--revision REV`, or `--rev`) verifies the revision
locally in a source checkout (`--cwd`, default current directory): short IDs
expand to their canonical revision ID, unknown revisions fail loudly, `--line`
must contain the revision, and `published` is checked against local tracking
state with no network traffic unless a person at an interactive terminal
passes `--refresh` (requires a terminal on stdin; refused for agents and
non-interactive callers).

When rewritten history cannot be matched by land-check (for example
conflict-resolved cherry-picks), record the landing by hand with
`--state done --landed-via <rev> --resolution "..."` (with optional `--job <n>`
to record a check job ID in the transition note).

`--if-version N` applies the update only while the task is at version N."#,
    example: r#"  agent task update hub-t1 --source glyph3d-rs --line wall-ui --revision 60c8777e --note "ready for review"
  agent task update hub-t1 --resolves hub-t7
  agent task update hub-t1 --state done --resolution "fixed in crates/agent/src/cli/task.rs (abc1234)"
  agent task update hub-t1 --state done --landed-via a1b2c3d4 --resolution "cherry-picked with conflict resolution"
  agent task update hub-t1 --release --note "handing off""#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct UpdateArgs {
    #[arg(
        long = "state",
        value_name = "string",
        default_value = "",
        help = "New state: open, active, blocked, done, cancelled"
    )]
    pub state: String,
    #[arg(
        long = "unblock",
        help = "Unblock a blocked task, restoring its previous state"
    )]
    pub unblock: bool,
    #[arg(
        long = "note",
        value_name = "string",
        default_value = "",
        help = "Timeline note to append"
    )]
    pub note: String,
    #[arg(
        long = "resolution",
        value_name = "string",
        default_value = "",
        help = "What changed, and the rev or file (required with --state done or cancelled; before landing, land-check uses it)"
    )]
    pub resolution: String,
    #[arg(
        long = "outcome",
        value_name = "string",
        default_value = "",
        help = "How it closed: commit, note, action, wontfix, duplicate (with --state done or cancelled)"
    )]
    pub outcome: String,
    #[arg(
        long = "resolves",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Report ID(s) this task resolves (comma-separated; repeatable)"
    )]
    pub resolves: Vec<String>,
    #[arg(
        long = "unresolve",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Report ID(s) this task no longer resolves (comma-separated)"
    )]
    pub unresolve: Vec<String>,
    #[arg(
        long = "title",
        value_name = "string",
        default_value = "",
        help = "New task title"
    )]
    pub title: String,
    #[arg(
        long = "body",
        value_name = "string",
        default_value = "",
        help = "New task body"
    )]
    pub body: String,
    // TODO(task-source): remove "repo", "branch", "commit", and "fetch" aliases one release after task-source.
    #[arg(
        long = "source",
        alias = "repo",
        value_name = "string",
        default_value = "",
        help = "Source name (for the task or for --revision; with --revision, default: the primary checkout's folder name)"
    )]
    pub source: String,
    #[arg(
        long = "line",
        alias = "branch",
        value_name = "string",
        default_value = "",
        help = "Line expected to contain --revision"
    )]
    pub line: String,
    #[arg(
        long = "revision",
        visible_alias = "rev",
        alias = "commit",
        value_name = "string",
        default_value = "",
        help = "Revision ID to verify locally and attach as head ref"
    )]
    pub revision: String,
    #[arg(
        long = "cwd",
        alias = "dir",
        value_name = "string",
        default_value = "",
        help = "Local source checkout directory for --revision or --landed-via (default: current directory, else --source's checkout registered on the store host)"
    )]
    pub cwd: String,
    #[arg(
        long = "refresh",
        alias = "fetch",
        help = "Refresh remote tracking state before verifying --revision or --landed-via (requires an interactive terminal; refused for agents)"
    )]
    pub refresh: bool,
    #[arg(
        long = "parent",
        value_name = "string",
        default_value = "",
        help = "New parent task ID (empty string clears)"
    )]
    pub parent: String,
    #[arg(
        long = "targets",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Replace target hosts (comma-separated); removing one from a landed task takes --note from an agent"
    )]
    pub targets: Vec<String>,
    #[arg(
        long = "priority",
        value_name = "int",
        default_value = "2",
        value_parser = flags::parse_int,
        help = "New priority (0..=3)"
    )]
    pub priority: i64,
    #[arg(
        long = "owner",
        value_name = "string",
        default_value = "",
        help = "Assign or reassign owner (name@host)"
    )]
    pub owner: String,
    #[arg(long = "release", help = "Release ownership (moves active -> open)")]
    pub release: bool,
    #[arg(
        long = "budget",
        value_name = "string",
        default_value = "",
        help = "Update check-in reminder threshold (e.g. 4h, 30m, or none to disable)"
    )]
    pub budget: String,
    #[arg(
        long = "add-dep",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Add dependency task ID(s) (comma-separated)"
    )]
    pub add_dep: Vec<String>,
    #[arg(
        long = "rm-dep",
        value_name = "strings",
        value_delimiter = ',',
        action = ArgAction::Append,
        help = "Remove dependency task ID(s) (comma-separated)"
    )]
    pub rm_dep: Vec<String>,
    #[arg(
        long = "add-artifact",
        value_name = "stringArray",
        action = ArgAction::Append,
        help = "Attach a cleanup artifact as KIND:VALUE (checkout, line, agent, job, friction); repeatable"
    )]
    pub add_artifact: Vec<String>,
    #[arg(
        long = "landed-via",
        value_name = "string",
        default_value = "",
        help = "Published default-line revision that landed the task, recorded by hand (requires --state done)"
    )]
    pub landed_via: String,
    #[arg(
        long = "job",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Check job ID to record in the transition note with --landed-via (requires --landed-via)"
    )]
    pub job: i64,
    #[arg(
        long = "if-version",
        alias = "version",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Apply only while the task is at this version (from agent task show)"
    )]
    pub if_version: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the updated task as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn update_def() -> Def {
    leaf!(UPDATE, UpdateArgs, run_update)
}

/// Single reviewed workspace call site constructing [`PersonOnly`] for
/// `--refresh` (enforced by `agent-source`'s guard test).
fn refresh_capability(ctx: &Ctx, refresh: bool) -> anyhow::Result<Option<PersonOnly>> {
    if !refresh {
        return Ok(None);
    }
    if is_agent_or_ai_caller(ctx) {
        anyhow::bail!(
            "--refresh triggers a network refresh (which can execute source-configured helpers) and is refused for agents: ask a person to refresh, or sync by hand"
        );
    }
    Ok(Some(PersonOnly::from_person_check(ctx.is_person())?))
}

/// The checkout `task update` verifies `--revision` or `--landed-via` in:
/// `--cwd`, the current directory, or `source`'s registered checkout.
fn open_update_source_for(
    ctx: &Ctx,
    args: &UpdateArgs,
    source_name: &str,
) -> anyhow::Result<agent_source::LocalSource> {
    task_source::open_task_source(
        ctx,
        &args.store,
        source_name,
        &args.cwd,
        "--cwd",
        &task_source::caller_cwd(ctx)?,
    )
}

/// `--if-version N` (or the hidden `--version N`): `Some(N)` when given.
fn if_version(ctx: &Ctx, n: i64) -> Option<i64> {
    (ctx.changed("if-version") || n > 0).then_some(n)
}

/// Parses `--state` into a `TaskState`.
pub(crate) fn parse_cli_state(raw: &str) -> anyhow::Result<Option<TaskState>> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    Ok(Some(TaskState::from_str(raw)?))
}

/// Whether `req` only appends a note (no fields, state, links, refs or
/// version fence): the one update that may queue in the outbox.
fn is_note_only(req: &TaskUpdateRequest) -> bool {
    !req.note.trim().is_empty()
        && *req
            == TaskUpdateRequest {
                id: req.id.clone(),
                note: req.note.clone(),
                ..Default::default()
            }
}

/// Parses `--outcome` (empty: none).
fn parse_cli_outcome(raw: &str) -> anyhow::Result<Option<TaskOutcome>> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    Ok(Some(TaskOutcome::from_str(raw)?))
}

/// Parses `--budget <dur|none>` (empty: omit and keep default/existing value).
fn parse_cli_budget(ctx: &Ctx, flag: &str, raw: &str) -> anyhow::Result<Option<i64>> {
    let trimmed = raw.trim();
    if !ctx.changed(flag) && trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.is_empty() {
        anyhow::bail!("--{flag} cannot be empty (use \"none\" to disable)");
    }
    Ok(Some(parse_task_budget(trimmed)?))
}

/// Emits the factual 1-line live task meter to stderr when `!ctx.quiet()`.
fn emit_task_meter(ctx: &Ctx, item: &TaskItem) {
    if ctx.quiet() {
        return;
    }
    if let Some(meter) = agent_fleet::reconcile::format_task_meter(item, agent_bus::time_now()) {
        ctx.write_err_best_effort(&format!("{meter}\n"));
    }
}

pub fn run_update(ctx: &Ctx, args: &UpdateArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let landed_via = args.landed_via.trim();
    let has_landed_via = ctx.changed("landed-via") || !landed_via.is_empty();
    let has_job = ctx.changed("job") || args.job != 0;
    if has_job && !has_landed_via {
        anyhow::bail!(
            "`task update --job` records a check job with --landed-via only: run `agent run --task {id} [--dir DIR] <check-script>` (or `agent task check {id} --job {}`) to record check evidence",
            args.job
        );
    }
    let person_refresh = refresh_capability(ctx, args.refresh)?;
    let state = parse_cli_state(&args.state)?;
    let outcome = parse_cli_outcome(&args.outcome)?;

    if has_landed_via {
        if landed_via.is_empty() {
            anyhow::bail!("--landed-via cannot be empty");
        }
        if state != Some(TaskState::Done) {
            anyhow::bail!("--landed-via records a landing: pass it with --state done");
        }
    }
    let landed_via_job = if has_job {
        if args.job <= 0 {
            anyhow::bail!("--job must be a positive integer, got {}", args.job);
        }
        Some(args.job)
    } else {
        None
    };

    if !args.line.trim().is_empty() && args.revision.trim().is_empty() {
        anyhow::bail!("--line requires --revision");
    }

    let mut opened_source = None;
    let mut refreshed = false;
    let source_ref = if !args.revision.trim().is_empty() {
        let src = open_update_source_for(ctx, args, &args.source)?;
        let verified = task_source::verify_revision_ref(
            &src,
            &args.source,
            &args.line,
            &args.revision,
            person_refresh.as_ref(),
        )?;
        refreshed = person_refresh.is_some();
        opened_source = Some(src);
        if args.source.trim().is_empty() {
            check_inferred_source(ctx, &args.store, id, &verified.source)?;
        }
        Some(verified)
    } else {
        None
    };

    let land_check = if has_landed_via {
        let (expected_source_url, source_for_checkout) = if let Some(ref r) = source_ref {
            let src_name = if args.source.trim().is_empty() {
                r.source.clone()
            } else {
                args.source.clone()
            };
            (r.source_url.clone(), src_name)
        } else {
            let show_reply = call_task_op(
                ctx,
                &args.store,
                Some(id),
                TaskAction::Show { id: id.to_string() },
                None,
            )?;
            let TaskReply::Detail(detail) = show_reply else {
                anyhow::bail!(
                    "unexpected task show reply while checking --landed-via: {show_reply:?}"
                );
            };
            let item_source = detail.item.source.trim();
            let url = detail
                .refs
                .iter()
                .find(|r| {
                    r.is_head
                        && (item_source.is_empty() || r.source.eq_ignore_ascii_case(item_source))
                })
                .map(|r| r.source_url.clone())
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "cannot record a landing on {}: task has no head revision ref{} (attach one with --revision REV)",
                        quote(id),
                        if item_source.is_empty() {
                            String::new()
                        } else {
                            format!(" for source {item_source:?}")
                        }
                    )
                })?;
            let src_name = if args.source.trim().is_empty() {
                item_source.to_string()
            } else {
                args.source.clone()
            };
            (url, src_name)
        };
        let src = match opened_source {
            Some(s) => s,
            None => open_update_source_for(ctx, args, &source_for_checkout)?,
        };
        let land_refresh = if refreshed {
            None
        } else {
            person_refresh.as_ref()
        };
        Some(task_source::verify_landed_via(
            &src,
            landed_via,
            &expected_source_url,
            land_refresh,
            landed_via_job,
        )?)
    } else {
        None
    };

    let mut add_artifacts = Vec::with_capacity(args.add_artifact.len());
    for raw in &args.add_artifact {
        add_artifacts.push(parse_artifact_input(raw, &ctx.cfg().host)?);
    }

    let budget_secs = parse_cli_budget(ctx, "budget", &args.budget)?;
    let req = TaskUpdateRequest {
        id: id.to_string(),
        title: (ctx.changed("title") || !args.title.is_empty()).then(|| args.title.clone()),
        body: (ctx.changed("body") || !args.body.is_empty()).then(|| args.body.clone()),
        state,
        unblock: args.unblock,
        source: (ctx.changed("source") || (!args.source.is_empty() && source_ref.is_none()))
            .then(|| args.source.clone()),
        parent_id: (ctx.changed("parent") || !args.parent.is_empty()).then(|| args.parent.clone()),
        target_hosts: (ctx.changed("targets") || !args.targets.is_empty())
            .then(|| non_empty(&args.targets)),
        priority: if ctx.changed("priority") {
            Some(
                i32::try_from(args.priority).map_err(|_| {
                    anyhow::anyhow!("priority {} out of range (0..=3)", args.priority)
                })?,
            )
        } else {
            None
        },
        owner: (ctx.changed("owner") || !args.owner.is_empty()).then(|| args.owner.clone()),
        release: args.release,
        source_ref: source_ref.clone(),
        add_deps: non_empty(&args.add_dep),
        rm_deps: non_empty(&args.rm_dep),
        add_artifacts,
        land_check,
        note: args.note.clone(),
        expected_version: if_version(ctx, args.if_version),
        resolution: (ctx.changed("resolution") || !args.resolution.is_empty())
            .then(|| args.resolution.clone()),
        outcome,
        add_resolves: non_empty(&args.resolves),
        rm_resolves: non_empty(&args.unresolve),
        budget_secs,
        ..Default::default()
    };

    let targets_edited = ctx.changed("targets") || !args.targets.is_empty();
    let reply = if targets_edited {
        let proof = ctx.is_person().then_some(AnswerProof::Person);
        let caller_agent = match &proof {
            Some(AnswerProof::Person) => String::new(),
            _ => {
                let direct = ctx.caller_agent();
                if direct.is_empty() {
                    caller_actor(ctx)
                } else {
                    direct
                }
            }
        };
        call_task_op_as(
            ctx,
            &args.store,
            Some(id),
            &caller_agent,
            TaskAction::Update(Box::new(req)),
            proof,
        )?
    } else {
        // A note append needs no fresh read: while the hub is unreachable it
        // queues in this host's outbox (design S0 §5).
        let note_only = is_note_only(&req);
        let note = req.note.clone();
        match call_task_op(
            ctx,
            &args.store,
            Some(id),
            TaskAction::Update(Box::new(req)),
            None,
        ) {
            Ok(reply) => reply,
            Err(err) if note_only => {
                return super::task_outbox::queue_note_if_unreachable(
                    ctx, id, &note, err, args.json,
                );
            }
            Err(err) => return Err(err),
        }
    };
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task update reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&item);
    }
    let ref_note = match &source_ref {
        Some(r) => format!(
            ", ref {} published={}",
            short_sha(&r.revision, 7),
            if r.published { "yes" } else { "no" }
        ),
        None => String::new(),
    };
    ctx.write_out(&format!(
        "Updated task {} ({}, v{}{ref_note}).\n",
        clean_line(&item.id),
        item.state.as_str(),
        item.version,
    ))?;
    emit_task_meter(ctx, &item);
    Ok(())
}

/// Refuses a source name `--revision` inferred (no `--source`) when the task
/// names another source, refs or not, so a checkout whose folder names
/// something else never attaches a ref the task's check skips.
fn check_inferred_source(ctx: &Ctx, store: &str, id: &str, inferred: &str) -> anyhow::Result<()> {
    let reply = call_task_op(
        ctx,
        store,
        Some(id),
        TaskAction::Show { id: id.to_string() },
        None,
    )?;
    let TaskReply::Detail(detail) = reply else {
        anyhow::bail!("unexpected task show reply while checking the inferred source: {reply:?}");
    };
    let task_source = detail.item.source.trim();
    if inferred_source_conflicts(task_source, inferred) {
        anyhow::bail!(
            "task {}'s source is {}, but with no --source this checkout's source name was inferred as {} (its primary checkout's folder, or its source URL): pass --source {} to attach to the task's source (or --source {} if it really is another source)",
            quote(id),
            quote(task_source),
            quote(inferred),
            clean_line(task_source),
            clean_line(inferred),
        );
    }
    Ok(())
}

/// Whether an inferred source name disagrees with a task's own (non-empty)
/// source; names compare ignoring ASCII case.
fn inferred_source_conflicts(task_source: &str, inferred: &str) -> bool {
    !task_source.is_empty() && !task_source.eq_ignore_ascii_case(inferred.trim())
}

fn parse_artifact_input(raw: &str, default_host: &str) -> anyhow::Result<TaskArtifactInput> {
    let trimmed = raw.trim();
    let Some((kind_str, val)) = trimmed.split_once(':') else {
        anyhow::bail!(
            "invalid --add-artifact {}: expected KIND:VALUE (e.g. checkout:/var/tmp/wt, line:feat, agent:worker@laptop)",
            quote(trimmed)
        );
    };
    let kind = TaskArtifactKind::from_str(kind_str.trim())?;
    let ref_value = val.trim();
    if ref_value.is_empty() {
        anyhow::bail!("invalid --add-artifact {}: empty value", quote(trimmed));
    }
    let host = if kind == TaskArtifactKind::Agent
        && let Some((_, h)) = ref_value.rsplit_once('@')
        && !h.is_empty()
    {
        h.to_string()
    } else {
        default_host.to_string()
    };
    Ok(TaskArtifactInput {
        kind,
        host,
        ref_value: ref_value.to_string(),
        ..Default::default()
    })
}

// `agent task check`

pub const CHECK: Doc = Doc {
    use_line: "check <id> --job <n>",
    short: "Record a finished local `agent run` job as check evidence on a task",
    long: r#"Check sends a finished local `agent run` job row to the task store as
check evidence (the same `record_check` call `agent run --task` makes at job
end). Use this to report a job whose store call failed while the store was
unreachable.

The check passes, and the store stamps the task's check badge (`check_rev` =
the head revision), only when the job ran the source's registered promoted check
script by name with no arguments, exited 0, had no local changes
(`local_changes == 0`), matched the task's head revision, and the task is open,
active or blocked. Either way it records a `check` note; a check never moves a
state. When a parent batch task's check passes, every direct open, active or
blocked child for the same source whose head revision is an ancestor of the
checked revision gets its check badge stamped too."#,
    example: r#"  agent task check hub-t1 --job 17
  agent task check hub-t1 --job 17 --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct CheckArgs {
    #[arg(
        long = "job",
        value_name = "int",
        value_parser = flags::parse_int,
        help = "Local `agent run` job ID to report to the task store"
    )]
    pub job: Option<i64>,
    #[arg(
        long = "if-version",
        alias = "version",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Record only while the task is at this version (from agent task show)"
    )]
    pub if_version: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the check reply as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn check_def() -> Def {
    leaf!(CHECK, CheckArgs, run_check)
}

pub fn run_check(ctx: &Ctx, args: &CheckArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let Some(job_id) = args.job else {
        anyhow::bail!("--job <n> is required: agent task check {id} --job <n>");
    };
    if job_id <= 0 {
        anyhow::bail!("--job requires a positive job ID, got {job_id}");
    }
    let Some(j) = agent_fleet::run::show_with_hook(
        ctx.store()?,
        job_id,
        Some(&|id| ctx.publish_changed(agent_bus::CHANGED_JOBS, &id.to_string())),
    )?
    else {
        anyhow::bail!("no local job {job_id} (agent run --list --all lists them)");
    };
    if j.running() {
        anyhow::bail!(
            "job {job_id} is still running; wait for it to finish before recording its check"
        );
    }
    if !j.task_item_id.is_empty() && !j.task_item_id.eq_ignore_ascii_case(id) {
        anyhow::bail!(
            "local job {job_id} was recorded for task {}, not {}",
            quote(&j.task_item_id),
            quote(id)
        );
    }
    if !j.args.is_empty() {
        anyhow::bail!(
            "local job {job_id} ran with script arguments ({:?}); task checks must run with no arguments",
            j.args
        );
    }
    let batch_children = if !j.not_run
        && j.exit_code == Some(0)
        && j.local_changes == 0
        && !j.source_dir.trim().is_empty()
        && !j.revision.trim().is_empty()
    {
        collect_batch_child_proofs(ctx, &args.store, id, &j.source_dir, &j.revision)
    } else {
        Vec::new()
    };
    let req = TaskRecordCheckRequest {
        item_id: id.to_string(),
        job_id: j.id,
        script: j.script,
        promoted_script: j.promoted,
        sha256: j.sha256,
        cwd: j.cwd,
        source_dir: j.source_dir,
        source: j.source,
        revision: j.revision,
        local_changes: j.local_changes,
        exit_code: j.exit_code,
        not_run: j.not_run,
        batch_children,
        expected_version: if_version(ctx, args.if_version),
    };
    let reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::RecordCheck(req),
        None,
    )?;
    let TaskReply::CheckRecorded(rep) = reply else {
        anyhow::bail!("unexpected task check reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&rep);
    }
    if rep.passed {
        let batch_summary = format_batch_check_summary(&rep);
        ctx.write_out(&format!(
            "Recorded check for task {} (job {}: passed at {}, v{}){batch_summary}.\n",
            clean_line(&rep.item.id),
            job_id,
            short_sha(&rep.item.check_rev, 12),
            rep.item.version,
        ))?;
    } else {
        ctx.write_out(&format!(
            "Recorded check note on task {} (job {}, stayed {}: {}).\n",
            clean_line(&rep.item.id),
            job_id,
            rep.item.state.as_str(),
            clean_line(&rep.reason),
        ))?;
    }
    emit_task_meter(ctx, &rep.item);
    Ok(())
}

/// Scans the open, active and blocked direct children of `parent_id` and
/// returns verified `BatchChildProof` entries for those whose head revision is
/// an ancestor of `checked_rev` inside `source_dir`.
pub(crate) fn collect_batch_child_proofs(
    ctx: &Ctx,
    store_flag: &str,
    parent_id: &str,
    source_dir: &str,
    checked_rev: &str,
) -> Vec<BatchChildProof> {
    if source_dir.trim().is_empty() || checked_rev.trim().is_empty() {
        return Vec::new();
    }
    let Ok(children) = call_task_list(
        ctx,
        store_flag,
        TaskListRequest {
            parent_id: parent_id.to_string(),
            ..Default::default()
        },
    ) else {
        return Vec::new();
    };
    if children.is_empty() {
        return Vec::new();
    }
    let Ok(src) = agent_source::open(std::path::Path::new(source_dir)) else {
        return Vec::new();
    };
    let checkout_url = task_source::required_remote_url(&src).unwrap_or_default();
    let mut proofs = Vec::new();
    for child in children {
        let Ok(TaskReply::Detail(detail)) = call_task_op(
            ctx,
            store_flag,
            Some(&child.id),
            TaskAction::Show {
                id: child.id.clone(),
            },
            None,
        ) else {
            continue;
        };
        let item_source = detail.item.source.trim();
        let Some(head) = detail.refs.iter().find(|r| {
            r.is_head && !item_source.is_empty() && r.source.eq_ignore_ascii_case(item_source)
        }) else {
            continue;
        };
        if !checkout_url.is_empty()
            && !head.source_url.trim().is_empty()
            && !checkout_url.eq_ignore_ascii_case(head.source_url.trim())
        {
            continue;
        }
        if src.contains(&head.revision, checked_rev).unwrap_or(false) {
            proofs.push(BatchChildProof {
                item_id: child.id,
                revision: head.revision.clone(),
                source_url: if !checkout_url.is_empty() {
                    checkout_url.clone()
                } else {
                    head.source_url.clone()
                },
            });
        }
    }
    proofs
}

/// Formats a human-readable suffix describing any batch children whose check
/// badge a parent check stamped, or skipped.
pub(crate) fn format_batch_check_summary(rep: &TaskCheckReply) -> String {
    let mut parts = Vec::new();
    if !rep.batch_checked.is_empty() {
        let ids: Vec<String> = rep
            .batch_checked
            .iter()
            .map(|c| clean_line(&c.id))
            .collect();
        parts.push(format!(
            "+ {} batch {}: {}",
            rep.batch_checked.len(),
            if rep.batch_checked.len() == 1 {
                "child"
            } else {
                "children"
            },
            ids.join(", ")
        ));
    }
    if !rep.batch_skipped.is_empty() {
        let skipped: Vec<String> = rep
            .batch_skipped
            .iter()
            .map(|s| format!("{} ({})", clean_line(&s.id), clean_line(&s.reason)))
            .collect();
        parts.push(format!("skipped: {}", skipped.join("; ")));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(" [{}]", parts.join("; "))
    }
}

// `agent task land-check`

pub const LAND_CHECK: Doc = Doc {
    use_line: "land-check --source <source> [--dir DIR]",
    short: "Move tasks whose work is published on the default line to done",
    long: r#"Land-check inspects a local checkout of `<source>` (`--dir`, default current
directory) and records what reached the published default line:

- Commits since the last scan carry trailers: `Task: t12` moves task t12 to
  done; `Resolves: t7` closes report t7 (with a `Task:` in the same commit it
  links the task to the report, which then closes with the task). Use the short
  id (`t12`); a full id also works.
- An open, active or blocked task for `<source>` whose check passed at its head
  revision moves to done when that revision is on the line: by ancestry,
  per-commit `git patch-id --stable` (cherry-pick or rebase), or cumulative
  squash patch-id. A batch child whose head is an ancestor of its landed
  parent's head lands with it.
- Commits with no trailer that no task claimed are recorded: as a note on the
  one parent every landed task shares, or on a new done task
  `Landed batch <source> <old>..<new>`.

Each landing stamps `landed_rev` (the published commit), outcome `commit`, and a
resolution: the one the task already has, else the commit body without its
trailers, else the commit subject. A task that lands without a passing check is
still recorded; its check badge shows `none`.

The scan starts at the tip the last run recorded (from the merge-base when
history was rewritten); a first run scans commits newer than the oldest open
item for `<source>`, at most 500, and says what it skipped. The new tip is
recorded with the run's last landing.

Read-only by default (no network traffic); `--refresh` refreshes remote tracking
state first and requires a person at an interactive terminal."#,
    example: r#"  agent task land-check --source rmuxai --dir /srv/rmuxai
  agent task land-check --source rmuxai --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct LandCheckArgs {
    #[arg(
        long = "source",
        value_name = "string",
        default_value = "",
        help = "Source name whose tasks and commits should be checked for landing"
    )]
    pub source: String,
    #[arg(
        long = "dir",
        alias = "cwd",
        value_name = "string",
        default_value = "",
        help = "Local checkout directory of the source (default: current directory, else the source's checkout registered on the store host)"
    )]
    pub dir: String,
    #[arg(
        long = "refresh",
        help = "Refresh remote tracking state before checking published default line (requires an interactive terminal; refused for agents)"
    )]
    pub refresh: bool,
    #[arg(
        long = "rescan-from",
        value_name = "string",
        default_value = "",
        help = "Scan from this revision on the published line instead of the last recorded tip, after the line was rewound (a person at a terminal only; refused for agents)"
    )]
    pub rescan_from: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or all active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print land-check summary as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// Most commits one land-check run reads (design S0 §9).
const LAND_SCAN_CAP: usize = 500;

#[derive(Debug, Clone, Serialize)]
struct LandCheckLanded {
    id: String,
    revision: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    match_kind: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    landed_revision: String,
    version: i64,
}

#[derive(Debug, Clone, Serialize)]
struct LandCheckLeft {
    id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    revision: String,
    reason: String,
}

#[derive(Debug, Clone, Serialize)]
struct LandCheckUntracked {
    /// `<12-char rev> <subject>`, oldest first.
    commits: Vec<String>,
    /// The shared parent noted, or the batch record created.
    recorded_on: String,
}

#[derive(Debug, Clone, Serialize)]
struct LandCheckSummary {
    source: String,
    published_line: String,
    published_tip: String,
    /// Where the commit scan started (`<rev>`, `since <time>`, or empty).
    scanned_from: String,
    scanned: usize,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    skipped_older: bool,
    landed: Vec<LandCheckLanded>,
    left: Vec<LandCheckLeft>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    linked: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    untracked: Option<LandCheckUntracked>,
    /// Whether the run recorded `published_tip` as the next scan's start.
    scan_recorded: bool,
}

pub fn land_check_def() -> Def {
    leaf!(LAND_CHECK, LandCheckArgs, run_land_check)
}

/// Where a run's commit scan starts.
enum ScanStart {
    /// `exclude..tip`.
    From(String),
    /// Commits newer than this Unix time (a first run).
    Since(i64),
    /// No commits to read.
    Nothing,
}

/// The scan start for `source` (design S0 §9), and a line saying why when it
/// is not the plain continuation.
fn land_scan_start(
    src: &agent_source::LocalSource,
    source: &str,
    old_tip: Option<&str>,
    rescan_from: Option<&str>,
    tip: &str,
    items: &[TaskItem],
) -> anyhow::Result<(ScanStart, Option<String>)> {
    // A person's explicit start, for a line rewound behind the last scan.
    if let Some(from) = rescan_from {
        if !src.contains(from, tip)? {
            anyhow::bail!(
                "--rescan-from {} is not on the published line at {}",
                short_sha(from, 12),
                short_sha(tip, 12)
            );
        }
        let line = format!("rescanning from {} (--rescan-from)", short_sha(from, 12));
        return Ok((ScanStart::From(from.to_string()), Some(line)));
    }
    let first_run = |why: Option<String>| -> (ScanStart, Option<String>) {
        let oldest = items
            .iter()
            .filter(|it| !it.created_at.is_zero())
            .min_by_key(|it| it.created_at.timestamp());
        match oldest {
            Some(it) => {
                let secs = it.created_at.timestamp().as_second();
                let line = format!(
                    "{}scanning commits newer than the oldest open item {} ({})",
                    why.map(|w| format!("{w}; ")).unwrap_or_default(),
                    it.id,
                    it.created_at.timestamp().strftime("%Y-%m-%dT%H:%M:%SZ"),
                );
                (ScanStart::Since(secs), Some(line))
            }
            None => (
                ScanStart::Nothing,
                Some(format!(
                    "{}no open items for this source: no commits to scan",
                    why.map(|w| format!("{w}; ")).unwrap_or_default()
                )),
            ),
        }
    };
    let Some(old) = old_tip.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(first_run(Some("first scan".to_string())));
    };
    if old.eq_ignore_ascii_case(tip) {
        return Ok((ScanStart::Nothing, None));
    }
    // A checkout without the last scanned tip, or whose tip is behind it,
    // would rescan old commits and move the recorded tip backwards.
    let behind = || {
        anyhow::anyhow!(
            "this checkout is behind the last scan of {source} ({}): fetch first, or if the line was rewound, have a person run agent task land-check --source {source} --rescan-from <rev>",
            short_sha(old, 12)
        )
    };
    if !src.has_revision(old)? {
        return Err(behind());
    }
    if src.contains(old, tip)? {
        return Ok((ScanStart::From(old.to_string()), None));
    }
    if src.contains(tip, old)? {
        return Err(behind());
    }
    match src.merge_base(old, tip)? {
        Some(base) => {
            let line = format!(
                "history was rewritten since {}: scanning from the merge-base {}",
                short_sha(old, 12),
                short_sha(&base, 12)
            );
            Ok((ScanStart::From(base), Some(line)))
        }
        None => Ok(first_run(Some(format!(
            "history was rewritten since {} (no common ancestor)",
            short_sha(old, 12)
        )))),
    }
}

/// A trailer's task ids: `t12` expands against `store_host`; a full id is kept.
/// The value counts only when every token is an id (git also reads a prose
/// last paragraph of `Key: value` lines as trailers): otherwise the error
/// names the first token that is not.
pub(crate) fn trailer_task_ids(value: &str, store_host: &str) -> Result<Vec<String>, String> {
    value
        .split(|c: char| c == ',' || c.is_whitespace())
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|tok| {
            let short = tok.strip_prefix('t').filter(|n| {
                !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) && !n.starts_with('0')
            });
            if short.is_some() {
                if store_host.is_empty() {
                    return Err(format!(
                        "{tok}: the store host is unknown, so a short id cannot expand"
                    ));
                }
                return Ok(format!("{store_host}-{tok}"));
            }
            match agent_store::task_items::parse_task_id(tok) {
                Ok(_) => Ok(tok.to_string()),
                Err(_) => Err(format!(
                    "{tok} is not a task id (use the short id, like t269)"
                )),
            }
        })
        .collect()
}

/// Whether a failed write may succeed on a rerun (the store was unavailable,
/// or the item changed under the run) rather than being refused for good.
/// Anything else, unknown errors included, may succeed on a rerun: only the
/// store's typed refusal, or `id` not existing, is permanent.
fn land_write_is_transient(e: &anyhow::Error, id: &str) -> bool {
    !(agent_bus::is_refused(e) || super::task_route::is_task_not_found(e, id))
}

/// Lines joined under `max` characters, ending with "… and N more" when
/// they don't all fit.
fn join_capped(lines: &[String], sep: &str, max: usize) -> String {
    let mut out = String::new();
    for (i, line) in lines.iter().enumerate() {
        let piece = if i == 0 {
            line.clone()
        } else {
            format!("{sep}{line}")
        };
        let rest = lines.len() - i - 1;
        let tail = if rest > 0 {
            format!("{sep}… and {rest} more").chars().count()
        } else {
            0
        };
        if out.chars().count() + piece.chars().count() + tail > max {
            if !out.is_empty() {
                out.push_str(sep);
            }
            out.push_str(&format!("… and {} more", lines.len() - i));
            return out;
        }
        out.push_str(&piece);
    }
    out
}

/// A commit's resolution: its body without trailers, else its subject,
/// capped at what the store keeps.
fn commit_resolution(c: &agent_source::CommitMessage) -> String {
    let text = if c.body.trim().is_empty() {
        c.subject.trim()
    } else {
        c.body.trim()
    };
    cap_text(text, agent_store::task_items::MAX_RESOLUTION_CHARS)
}

fn cap_text(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// A landed item: its id, parent and target hosts.
type LandedItem = (String, String, Vec<String>);

/// One landing write a run makes.
struct PlannedLanding {
    id: String,
    /// The item's own source: only a landing for `--source` carries the
    /// scanned tip (the store refuses it on another source's item).
    source: String,
    revision: String,
    req: TaskUpdateRequest,
    parent_id: String,
    target_hosts: Vec<String>,
    /// Head revision of an auto-landed task (its commits are on the line).
    head: String,
    /// Published commits a rewritten landing matched.
    matched: Vec<String>,
}

pub fn run_land_check(ctx: &Ctx, args: &LandCheckArgs) -> anyhow::Result<()> {
    let source = args.source.trim();
    if source.is_empty() {
        anyhow::bail!(
            "--source <source> is required: agent task land-check --source <source> [--dir DIR]"
        );
    }
    let person_refresh = refresh_capability(ctx, args.refresh)?;
    let src = task_source::open_task_source(
        ctx,
        &args.store,
        source,
        &args.dir,
        "--dir",
        &task_source::caller_cwd(ctx)?,
    )?;
    let checkout_url = task_source::required_remote_url(&src)?;
    let published_line = task_source::published_default_line(&src, person_refresh.as_ref())?;
    let tip = published_line.tip.clone();
    let rescan_from = match args.rescan_from.trim() {
        "" => None,
        raw => {
            if is_agent_or_ai_caller(ctx) {
                anyhow::bail!(
                    "--rescan-from moves land-check's recorded tip and is refused for agents: ask a person to run it"
                );
            }
            PersonOnly::from_person_check(ctx.is_person())?;
            Some(src.resolve_revision(raw)?.id)
        }
    };

    let reply = call_task_op(ctx, &args.store, None, TaskAction::ConfigShow, None)?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    let store_host = cfg.store_host.clone();
    let old_tip = cfg
        .land_scans
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(source))
        .map(|(_, v)| v.clone());

    let items = call_task_list(
        ctx,
        &args.store,
        TaskListRequest {
            source: source.to_string(),
            ..Default::default()
        },
    )?;
    let mut versions: std::collections::HashMap<String, i64> =
        items.iter().map(|it| (it.id.clone(), it.version)).collect();

    // 0. The checkout must be the source's: the remote the source was last
    // scanned from, or on a first scan the remote of its open items' head
    // revisions (the store refuses a landing from another remote too).
    let pinned_url = cfg
        .land_urls
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(source))
        .map(|(_, v)| v.clone());
    match pinned_url {
        Some(url) if !url.eq_ignore_ascii_case(&checkout_url) => anyhow::bail!(
            "checkout source URL {} is not {}, the URL {} is landed from (pass --dir for a checkout of the source)",
            quote(&checkout_url),
            quote(&url),
            quote(source)
        ),
        Some(_) => {}
        None => {
            for it in &items {
                let Ok(TaskReply::Detail(d)) = call_task_op(
                    ctx,
                    &args.store,
                    Some(&it.id),
                    TaskAction::Show { id: it.id.clone() },
                    None,
                ) else {
                    continue;
                };
                let Some(url) = d
                    .refs
                    .iter()
                    .filter(|r| r.is_head && r.source.eq_ignore_ascii_case(source))
                    .map(|r| r.source_url.trim())
                    .find(|u| !u.is_empty())
                else {
                    continue;
                };
                if !url.eq_ignore_ascii_case(&checkout_url) {
                    anyhow::bail!(
                        "checkout source URL {} does not match {} of {}'s head revision (pass --dir for a checkout of the source)",
                        quote(&checkout_url),
                        quote(url),
                        it.id
                    );
                }
                break;
            }
        }
    }

    // 1. The commits since the last scan.
    let (start, range_note) = land_scan_start(
        &src,
        source,
        old_tip.as_deref(),
        rescan_from.as_deref(),
        &tip,
        &items,
    )?;
    if let Some(line) = &range_note {
        let _ = writeln!(ctx.err(), "land-check: {line}");
    }
    let (scanned_from, scan) = match &start {
        ScanStart::From(x) => (
            x.clone(),
            Some(src.commit_messages(Some(x), &tip, None, LAND_SCAN_CAP)?),
        ),
        ScanStart::Since(secs) => (
            format!("since {secs}"),
            Some(src.commit_messages(None, &tip, Some(*secs), LAND_SCAN_CAP)?),
        ),
        ScanStart::Nothing => (String::new(), None),
    };
    let (commits, skipped_older) = match scan {
        Some(s) => (s.commits, s.exceeded_cap),
        None => (Vec::new(), false),
    };
    if skipped_older && let Some(oldest) = commits.last() {
        let _ = writeln!(
            ctx.err(),
            "land-check: read the newest {LAND_SCAN_CAP} commits; older ones before {} were skipped",
            short_sha(&oldest.id, 12)
        );
    }

    let mut landed = Vec::new();
    let mut left = Vec::new();
    let mut linked = Vec::new();

    // 2. Trailers, oldest commit first (the newest naming an item wins).
    let mut trailer_tasks: std::collections::BTreeMap<String, &agent_source::CommitMessage> =
        std::collections::BTreeMap::new();
    let mut direct_reports: std::collections::BTreeMap<String, &agent_source::CommitMessage> =
        std::collections::BTreeMap::new();
    let mut links: Vec<(String, String)> = Vec::new();
    let mut untracked: Vec<&agent_source::CommitMessage> = Vec::new();
    for c in commits.iter().rev() {
        let mut tasks = Vec::new();
        let mut reports = Vec::new();
        let mut any_trailer = false;
        for (key, value) in &c.trailers {
            let is_task = key.eq_ignore_ascii_case("task");
            if !is_task && !key.eq_ignore_ascii_case("resolves") {
                continue;
            }
            any_trailer = true;
            match trailer_task_ids(value, &store_host) {
                Ok(ids) if is_task => tasks.extend(ids),
                Ok(ids) => reports.extend(ids),
                Err(reason) => left.push(LandCheckLeft {
                    id: format!("{key}: {value}"),
                    revision: c.id.clone(),
                    reason,
                }),
            }
        }
        if !any_trailer {
            untracked.push(c);
            continue;
        }
        for t in &tasks {
            trailer_tasks.insert(t.clone(), c);
            for r in &reports {
                links.push((t.clone(), r.clone()));
            }
        }
        if tasks.is_empty() {
            for r in reports {
                direct_reports.insert(r, c);
            }
        }
    }

    let show = |id: &str| -> anyhow::Result<TaskDetail> {
        match call_task_op(
            ctx,
            &args.store,
            Some(id),
            TaskAction::Show { id: id.to_string() },
            None,
        )? {
            TaskReply::Detail(d) => Ok(d),
            other => anyhow::bail!("unexpected task show reply: {other:?}"),
        }
    };
    let land_req = |id: &str,
                    version: Option<i64>,
                    kind: &str,
                    rev: &str,
                    resolution: String,
                    batch_parent: &str| {
        TaskUpdateRequest {
            id: id.to_string(),
            state: Some(TaskState::Done),
            land_check: Some(TaskLandCheck {
                published_line: published_line.name.clone(),
                published_tip: tip.clone(),
                source_url: checkout_url.clone(),
                match_kind: kind.to_string(),
                landed_revision: rev.to_string(),
                batch_parent: batch_parent.to_string(),
                ..Default::default()
            }),
            resolution: Some(resolution),
            expected_version: version,
            ..Default::default()
        }
    };

    // A write that may succeed on a rerun withholds the tip; a refusal goes
    // to `left` and the tip still moves (design S0 §9, L1).
    let mut transient_failure = false;
    // Links first, so a report closes with the task that resolves it.
    for (task_id, report_id) in &links {
        match call_task_op(
            ctx,
            &args.store,
            Some(task_id),
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: task_id.clone(),
                add_resolves: vec![report_id.clone()],
                ..Default::default()
            })),
            None,
        ) {
            Ok(TaskReply::Item(it)) => {
                versions.insert(it.id.clone(), it.version);
                linked.push(format!("{task_id} resolves {report_id}"));
            }
            Ok(other) => left.push(LandCheckLeft {
                id: task_id.clone(),
                revision: String::new(),
                reason: format!("unexpected task update reply: {other:?}"),
            }),
            Err(e) => {
                transient_failure |= land_write_is_transient(&e, task_id);
                left.push(LandCheckLeft {
                    id: task_id.clone(),
                    revision: String::new(),
                    reason: format!("linking {report_id}: {e:#}"),
                })
            }
        }
    }

    let mut plan: Vec<PlannedLanding> = Vec::new();
    for (id, c) in &trailer_tasks {
        let detail = match show(id) {
            Ok(d) => d,
            Err(e) => {
                transient_failure |= land_write_is_transient(&e, id);
                left.push(LandCheckLeft {
                    id: id.clone(),
                    revision: c.id.clone(),
                    reason: format!("{e:#}"),
                });
                continue;
            }
        };
        if detail.item.state.is_terminal() {
            left.push(LandCheckLeft {
                id: id.clone(),
                revision: c.id.clone(),
                reason: format!("already {}", detail.item.state.as_str()),
            });
            continue;
        }
        let version = versions.get(id).copied().unwrap_or(detail.item.version);
        plan.push(PlannedLanding {
            id: id.clone(),
            revision: c.id.clone(),
            req: land_req(
                id,
                Some(version),
                LAND_MATCH_TRAILER,
                &c.id,
                commit_resolution(c),
                "",
            ),
            source: detail.item.source.clone(),
            parent_id: detail.item.parent_id.clone(),
            target_hosts: detail.item.target_hosts.clone(),
            head: String::new(),
            matched: Vec::new(),
        });
    }
    for (id, c) in &direct_reports {
        let detail = match show(id) {
            Ok(d) => d,
            Err(e) => {
                transient_failure |= land_write_is_transient(&e, id);
                left.push(LandCheckLeft {
                    id: id.clone(),
                    revision: c.id.clone(),
                    reason: format!("{e:#}"),
                });
                continue;
            }
        };
        if detail.item.kind != TaskKind::Report {
            left.push(LandCheckLeft {
                id: id.clone(),
                revision: c.id.clone(),
                reason: format!("{id} is not a report: name a task with Task:"),
            });
            continue;
        }
        if detail.item.state.is_terminal() {
            left.push(LandCheckLeft {
                id: id.clone(),
                revision: c.id.clone(),
                reason: format!("already {}", detail.item.state.as_str()),
            });
            continue;
        }
        plan.push(PlannedLanding {
            id: id.clone(),
            revision: c.id.clone(),
            req: land_req(
                id,
                Some(detail.item.version),
                LAND_MATCH_TRAILER,
                &c.id,
                commit_resolution(c),
                "",
            ),
            source: detail.item.source.clone(),
            parent_id: detail.item.parent_id.clone(),
            target_hosts: detail.item.target_hosts.clone(),
            head: String::new(),
            matched: Vec::new(),
        });
    }

    // 3. Auto-done without a trailer: a task whose check passed at its head,
    // with that head on the line.
    struct MatchedCandidate {
        id: String,
        parent_id: String,
        version: i64,
        revision: String,
        match_kind: &'static str,
        landed_revision: String,
        batch_parent: String,
        matched: Vec<String>,
        target_hosts: Vec<String>,
    }
    struct UnmatchedChild {
        left_index: usize,
        id: String,
        version: i64,
        parent_id: String,
        revision: String,
        target_hosts: Vec<String>,
    }
    let mut matched_candidates: Vec<MatchedCandidate> = Vec::new();
    let mut unmatched_children: Vec<UnmatchedChild> = Vec::new();
    let mut patch_cache = task_source::PatchIdCache::default();
    for item in &items {
        if item.kind == TaskKind::Report || trailer_tasks.contains_key(&item.id) {
            continue;
        }
        let check = item.check_rev.trim();
        if check.is_empty() {
            continue;
        }
        let detail = match show(&item.id) {
            Ok(d) => d,
            Err(e) => {
                left.push(LandCheckLeft {
                    id: item.id.clone(),
                    revision: check.to_string(),
                    reason: format!("{e:#}"),
                });
                continue;
            }
        };
        let item_source = detail.item.source.trim();
        let Some(head) = detail.refs.iter().find(|r| {
            r.is_head && (item_source.is_empty() || r.source.eq_ignore_ascii_case(item_source))
        }) else {
            left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: check.to_string(),
                reason: format!("task has no head revision ref for source {source:?}"),
            });
            continue;
        };
        let rev = head.revision.clone();
        if !check.eq_ignore_ascii_case(&rev) {
            left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: rev.clone(),
                reason: format!(
                    "check is stale (passed at {}, head is {}): run the check again with agent run --task {}",
                    short_sha(check, 12),
                    short_sha(&rev, 12),
                    item.id
                ),
            });
            continue;
        }
        let head_url = head.source_url.trim();
        if head_url.is_empty() {
            left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: rev,
                reason: "head revision ref has no source_url (re-attach from a checkout with a configured remote)".to_string(),
            });
            continue;
        }
        if !checkout_url.eq_ignore_ascii_case(head_url) {
            left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: rev,
                reason: format!(
                    "checkout source URL {} does not match task head ref source URL {}",
                    quote(&checkout_url),
                    quote(head_url),
                ),
            });
            continue;
        }
        match task_source::probe_landed_on_line(&src, &rev, &published_line, &mut patch_cache) {
            Ok(task_source::LandProbeOutcome::Matched {
                match_kind,
                landed_revision,
                matched_commits,
            }) => {
                matched_candidates.push(MatchedCandidate {
                    id: item.id.clone(),
                    parent_id: item.parent_id.trim().to_string(),
                    version: item.version,
                    revision: rev,
                    match_kind,
                    landed_revision,
                    batch_parent: String::new(),
                    matched: matched_commits,
                    target_hosts: item.target_hosts.clone(),
                });
            }
            Ok(task_source::LandProbeOutcome::NotMatched { reason }) => {
                let left_index = left.len();
                let parent_id = item.parent_id.trim().to_string();
                left.push(LandCheckLeft {
                    id: item.id.clone(),
                    revision: rev.clone(),
                    reason,
                });
                if !parent_id.is_empty() {
                    unmatched_children.push(UnmatchedChild {
                        left_index,
                        id: item.id.clone(),
                        version: item.version,
                        parent_id,
                        revision: rev,
                        target_hosts: item.target_hosts.clone(),
                    });
                }
            }
            Err(e) => left.push(LandCheckLeft {
                id: item.id.clone(),
                revision: rev,
                reason: format!("{e:#}"),
            }),
        }
    }

    // Batch children land with a parent that landed in this run or before
    // (same source URL), when their head is an ancestor of the parent's head.
    if !unmatched_children.is_empty() {
        let mut landed_parents: std::collections::HashMap<String, (String, String)> =
            std::collections::HashMap::new();
        for cand in &matched_candidates {
            let eff = if cand.landed_revision.is_empty() {
                cand.revision.clone()
            } else {
                cand.landed_revision.clone()
            };
            landed_parents.insert(cand.id.clone(), (cand.revision.clone(), eff));
        }
        let mut fetched: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut promoted: std::collections::HashSet<usize> = std::collections::HashSet::new();
        for child in unmatched_children {
            if !landed_parents.contains_key(&child.parent_id)
                && fetched.insert(child.parent_id.clone())
                && let Ok(pdetail) = show(&child.parent_id)
                && pdetail.item.state == TaskState::Done
                && !pdetail.item.landed_rev.trim().is_empty()
                && pdetail.item.source.eq_ignore_ascii_case(source)
                && let Some(phead) = pdetail
                    .refs
                    .iter()
                    .find(|r| r.is_head && r.source.eq_ignore_ascii_case(source))
            {
                let p_url = phead.source_url.trim();
                if p_url.is_empty() || checkout_url.eq_ignore_ascii_case(p_url) {
                    landed_parents.insert(
                        pdetail.item.id.clone(),
                        (phead.revision.clone(), pdetail.item.landed_rev.clone()),
                    );
                }
            }
            if let Some((parent_head, parent_landed)) = landed_parents.get(&child.parent_id)
                && !parent_landed.is_empty()
                && src.contains(&child.revision, parent_head).unwrap_or(false)
            {
                promoted.insert(child.left_index);
                matched_candidates.push(MatchedCandidate {
                    id: child.id,
                    parent_id: child.parent_id.clone(),
                    version: child.version,
                    revision: child.revision,
                    match_kind: LAND_MATCH_BATCH,
                    landed_revision: parent_landed.clone(),
                    batch_parent: child.parent_id,
                    matched: Vec::new(),
                    target_hosts: child.target_hosts,
                });
            }
        }
        if !promoted.is_empty() {
            let mut idx = 0usize;
            left.retain(|_| {
                let keep = !promoted.contains(&idx);
                idx += 1;
                keep
            });
        }
    }

    // A child that matched the same rewritten revision as its parent lands
    // through the parent, not as an ambiguous patch-id collision.
    let matched_by_id: std::collections::HashMap<String, (String, String)> = matched_candidates
        .iter()
        .map(|c| {
            let eff = if c.landed_revision.is_empty() {
                c.revision.clone()
            } else {
                c.landed_revision.clone()
            };
            (c.id.clone(), (c.revision.clone(), eff))
        })
        .collect();
    for cand in &mut matched_candidates {
        if matches!(
            cand.match_kind,
            LAND_MATCH_PATCH_ID | LAND_MATCH_SQUASH_PATCH_ID
        ) && !cand.parent_id.is_empty()
            && let Some((parent_head, parent_landed)) = matched_by_id.get(&cand.parent_id)
            && !parent_landed.is_empty()
            && cand.landed_revision.eq_ignore_ascii_case(parent_landed)
            && src.contains(&cand.revision, parent_head).unwrap_or(false)
        {
            cand.match_kind = LAND_MATCH_BATCH;
            cand.batch_parent = cand.parent_id.clone();
            cand.landed_revision = parent_landed.clone();
        }
    }

    // Two tasks with distinct heads matching the same rewritten revision:
    // refuse to guess which one landed.
    let mut claims_by_landed: std::collections::HashMap<String, Vec<(String, String)>> =
        std::collections::HashMap::new();
    for cand in &matched_candidates {
        if matches!(
            cand.match_kind,
            LAND_MATCH_PATCH_ID | LAND_MATCH_SQUASH_PATCH_ID
        ) && !cand.landed_revision.is_empty()
        {
            claims_by_landed
                .entry(cand.landed_revision.to_ascii_lowercase())
                .or_default()
                .push((cand.id.clone(), cand.revision.to_ascii_lowercase()));
        }
    }
    // Parents and direct matches before batch children, so the store sees the
    // parent done when it checks a child's batch landing.
    matched_candidates.sort_by_key(|c| usize::from(c.match_kind == LAND_MATCH_BATCH));
    let mut ambiguous: std::collections::HashSet<String> = std::collections::HashSet::new();
    let messages: std::collections::HashMap<&str, &agent_source::CommitMessage> =
        commits.iter().map(|c| (c.id.as_str(), c)).collect();
    for cand in matched_candidates {
        if matches!(
            cand.match_kind,
            LAND_MATCH_PATCH_ID | LAND_MATCH_SQUASH_PATCH_ID
        ) && !cand.landed_revision.is_empty()
            && let Some(claimants) =
                claims_by_landed.get(&cand.landed_revision.to_ascii_lowercase())
        {
            let distinct: std::collections::BTreeSet<&str> =
                claimants.iter().map(|(_, r)| r.as_str()).collect();
            if distinct.len() > 1 {
                let ids: Vec<&str> = claimants.iter().map(|(id, _)| id.as_str()).collect();
                ambiguous.insert(cand.id.clone());
                left.push(LandCheckLeft {
                    id: cand.id,
                    revision: cand.revision,
                    reason: format!(
                        "ambiguous patch-id match: published revision {} matches several tasks ({}): record it by hand with agent task update <id> --state done --landed-via {} --resolution \"...\"",
                        short_sha(&cand.landed_revision, 12),
                        ids.join(", "),
                        short_sha(&cand.landed_revision, 12),
                    ),
                });
                continue;
            }
        }
        if cand.match_kind == LAND_MATCH_BATCH && ambiguous.contains(&cand.batch_parent) {
            left.push(LandCheckLeft {
                id: cand.id,
                revision: cand.revision,
                reason: format!(
                    "batch parent {} was left open by an ambiguous patch-id match",
                    cand.batch_parent,
                ),
            });
            continue;
        }
        let landed_rev = if cand.landed_revision.is_empty() {
            cand.revision.clone()
        } else {
            cand.landed_revision.clone()
        };
        let resolution = match messages.get(landed_rev.as_str()) {
            Some(c) => commit_resolution(c),
            None => match src.commit_messages(None, &landed_rev, None, 1) {
                Ok(m) if !m.commits.is_empty() => commit_resolution(&m.commits[0]),
                _ => format!("landed {}", short_sha(&landed_rev, 12)),
            },
        };
        plan.push(PlannedLanding {
            id: cand.id.clone(),
            revision: cand.revision.clone(),
            req: land_req(
                &cand.id,
                Some(versions.get(&cand.id).copied().unwrap_or(cand.version)),
                cand.match_kind,
                &landed_rev,
                resolution,
                &cand.batch_parent,
            ),
            source: source.to_string(),
            parent_id: cand.parent_id,
            target_hosts: cand.target_hosts,
            head: cand.revision,
            matched: cand.matched,
        });
    }

    // 4. Commits no trailer and no landing claimed. A task landed before this
    // run (by hand, --landed-via) at a commit in the range claims that commit
    // and its head's history too.
    let mut landed_before: Vec<(String, String)> = Vec::new();
    if !untracked.is_empty() {
        let scanned: std::collections::HashSet<String> =
            commits.iter().map(|c| c.id.to_ascii_lowercase()).collect();
        let done = call_task_list(
            ctx,
            &args.store,
            TaskListRequest {
                source: source.to_string(),
                state: Some(TaskState::Done),
                all: true,
                ..Default::default()
            },
        )?;
        for it in done
            .iter()
            .filter(|it| scanned.contains(&it.landed_rev.to_ascii_lowercase()))
        {
            let head = match call_task_op(
                ctx,
                &args.store,
                Some(&it.id),
                TaskAction::Show { id: it.id.clone() },
                None,
            )? {
                TaskReply::Detail(d) => d
                    .refs
                    .iter()
                    .find(|r| r.is_head && r.source.eq_ignore_ascii_case(source))
                    .map(|r| r.revision.clone())
                    .unwrap_or_default(),
                _ => String::new(),
            };
            landed_before.push((it.landed_rev.clone(), head));
        }
    }
    let claimed = |c: &agent_source::CommitMessage| -> bool {
        landed_before.iter().any(|(landed_rev, head)| {
            landed_rev.eq_ignore_ascii_case(&c.id)
                || (!head.is_empty() && src.contains(&c.id, head).unwrap_or(false))
        }) || plan.iter().any(|p| {
            p.matched.iter().any(|m| m.eq_ignore_ascii_case(&c.id))
                || p.req
                    .land_check
                    .as_ref()
                    .is_some_and(|lc| lc.landed_revision.eq_ignore_ascii_case(&c.id))
                || (!p.head.is_empty() && src.contains(&c.id, &p.head).unwrap_or(false))
        })
    };
    let untracked: Vec<&agent_source::CommitMessage> =
        untracked.into_iter().filter(|c| !claimed(c)).collect();

    // 5. Write. Every landing goes in; the run's last write records the
    // scanned tip, and only when nothing failed in a way a rerun could fix.
    // The untracked commits' note or batch record is written only when the
    // tip is recorded with it, so a rerun never records them twice (L1).
    let mut scan_recorded = false;
    let mut landed_items: Vec<(String, String, Vec<String>)> = Vec::new(); // (id, parent, targets)
    let mut recorded_on = String::new();
    let mut untracked_withheld = false;
    // Lands `p`: Ok also says whether it carried the scanned tip; Err(true)
    // is a failure a rerun could fix.
    let land = |p: PlannedLanding,
                record_scan: bool,
                landed: &mut Vec<LandCheckLanded>,
                left: &mut Vec<LandCheckLeft>|
     -> Result<(LandedItem, bool), bool> {
        let mut req = p.req;
        let record_scan = record_scan && p.source.trim().eq_ignore_ascii_case(source);
        if record_scan && let Some(lc) = req.land_check.as_mut() {
            lc.scan_source = source.to_string();
            lc.previous_tip = old_tip.clone().unwrap_or_default();
        }
        let kind = req
            .land_check
            .as_ref()
            .map(|lc| lc.match_kind.clone())
            .unwrap_or_default();
        let landed_rev = req
            .land_check
            .as_ref()
            .map(|lc| lc.landed_revision.clone())
            .unwrap_or_default();
        match call_task_op(
            ctx,
            &args.store,
            Some(&p.id),
            TaskAction::Update(Box::new(req)),
            None,
        ) {
            Ok(TaskReply::Item(it)) => {
                landed.push(LandCheckLanded {
                    id: it.id.clone(),
                    revision: p.revision,
                    match_kind: kind,
                    landed_revision: landed_rev,
                    version: it.version,
                });
                Ok(((it.id, p.parent_id, p.target_hosts), record_scan))
            }
            Ok(other) => {
                left.push(LandCheckLeft {
                    id: p.id,
                    revision: p.revision,
                    reason: format!("unexpected task update reply: {other:?}"),
                });
                Err(true)
            }
            Err(e) => {
                let transient = land_write_is_transient(&e, &p.id);
                left.push(LandCheckLeft {
                    id: p.id,
                    revision: p.revision,
                    reason: format!("{e:#}"),
                });
                Err(transient)
            }
        }
    };
    let last = plan.pop();
    for p in plan {
        match land(p, false, &mut landed, &mut left) {
            Ok((x, _)) => landed_items.push(x),
            Err(t) => transient_failure |= t,
        }
    }
    // The parent every landed task shares (with the pending last landing),
    // when there is one: untracked commits then go in a note on it.
    let shared_parent = |items: &[(String, String, Vec<String>)], extra: Option<&String>| {
        let mut parents = items
            .iter()
            .map(|(_, p, _)| p.as_str())
            .chain(extra.map(String::as_str));
        let first = parents.next()?;
        if first.is_empty() || !parents.all(|p| p == first) {
            return None;
        }
        Some(first.to_string())
    };
    let untracked_lines: Vec<String> = untracked
        .iter()
        .map(|c| format!("{} {}", short_sha(&c.id, 12), clean_line(&c.subject)))
        .collect();
    let range_label = format!(
        "{}..{}",
        match &start {
            ScanStart::From(x) => short_sha(x, 12),
            _ => commits
                .last()
                .map(|c| format!("{}^", short_sha(&c.id, 12)))
                .unwrap_or_default(),
        },
        short_sha(&tip, 12)
    );
    // The last landing carries the tip only when no untracked commits wait
    // to be recorded; otherwise their note or record goes in after every
    // landing, and the tip with it (or by LandScan), so a landing that fails
    // for now never leaves a note a rerun would write again.
    if let Some(p) = last {
        let record_scan = !transient_failure && untracked.is_empty();
        match land(p, record_scan, &mut landed, &mut left) {
            Ok((x, carried)) => {
                landed_items.push(x);
                scan_recorded = carried;
            }
            Err(t) => transient_failure |= t,
        }
    }
    let parent_for_note = if untracked.is_empty() {
        None
    } else {
        shared_parent(&landed_items, None)
    };
    if let Some(parent) = &parent_for_note {
        if transient_failure {
            untracked_withheld = true;
        } else {
            let note = format!(
                "landed with {source} {range_label}: {} untracked commit(s): {}",
                untracked_lines.len(),
                join_capped(
                    &untracked_lines,
                    "; ",
                    agent_store::task_items::MAX_RESOLUTION_CHARS - 80
                )
            );
            match call_task_op(
                ctx,
                &args.store,
                Some(parent),
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: parent.clone(),
                    note,
                    ..Default::default()
                })),
                None,
            ) {
                Ok(_) => recorded_on = parent.clone(),
                Err(e) => {
                    transient_failure |= land_write_is_transient(&e, parent);
                    left.push(LandCheckLeft {
                        id: parent.clone(),
                        revision: String::new(),
                        reason: format!("noting untracked commits: {e:#}"),
                    });
                }
            }
        }
    }
    let needs_record = !untracked.is_empty() && parent_for_note.is_none();
    if needs_record && transient_failure {
        untracked_withheld = true;
    } else if needs_record {
        let mut targets: Vec<String> = Vec::new();
        for (_, _, t) in &landed_items {
            for h in t {
                if !targets.iter().any(|x| x.eq_ignore_ascii_case(h)) {
                    targets.push(h.clone());
                }
            }
        }
        let landed_ids: Vec<String> = landed_items.iter().map(|(id, _, _)| id.clone()).collect();
        let subjects: Vec<String> = untracked.iter().map(|c| clean_line(&c.subject)).collect();
        let mut resolution = format!(
            "Landed {} untracked commit(s): {}",
            subjects.len(),
            join_capped(
                &subjects,
                "; ",
                agent_store::task_items::MAX_RESOLUTION_CHARS - 200
            )
        );
        if !landed_ids.is_empty() {
            resolution.push_str(&format!("; with {}", landed_ids.join(", ")));
        }
        let mut note_lines = untracked_lines.clone();
        if !landed_ids.is_empty() {
            note_lines.push(format!("landed in the same run: {}", landed_ids.join(", ")));
        }
        let created = call_task_op(
            ctx,
            &args.store,
            None,
            TaskAction::Create(TaskCreateRequest {
                title: format!("Landed batch {source} {range_label}"),
                source: source.to_string(),
                target_hosts: targets,
                ..Default::default()
            }),
            None,
        );
        match created {
            Ok(TaskReply::Item(rec)) => {
                let mut req = land_req(
                    &rec.id,
                    Some(rec.version),
                    LAND_MATCH_RECORD,
                    &tip,
                    cap_text(&resolution, agent_store::task_items::MAX_RESOLUTION_CHARS),
                    "",
                );
                req.note = note_lines.join("\n");
                match land(
                    PlannedLanding {
                        id: rec.id.clone(),
                        revision: tip.clone(),
                        req,
                        source: source.to_string(),
                        parent_id: String::new(),
                        target_hosts: Vec::new(),
                        head: String::new(),
                        matched: Vec::new(),
                    },
                    true,
                    &mut landed,
                    &mut left,
                ) {
                    Ok((_, carried)) => {
                        scan_recorded = carried;
                        recorded_on = rec.id;
                    }
                    Err(t) => {
                        transient_failure |= t;
                        // Cancel the record its landing left open, so no
                        // stray open batch record stays behind.
                        if let Err(e) = call_task_op(
                            ctx,
                            &args.store,
                            Some(&rec.id),
                            TaskAction::Update(Box::new(TaskUpdateRequest {
                                id: rec.id.clone(),
                                state: Some(TaskState::Cancelled),
                                resolution: Some(
                                    "the batch record's landing failed; the next land-check run records these commits"
                                        .into(),
                                ),
                                ..Default::default()
                            })),
                            None,
                        ) {
                            left.push(LandCheckLeft {
                                id: rec.id.clone(),
                                revision: tip.clone(),
                                reason: format!(
                                    "cancelling the batch record its landing left open: {e:#}"
                                ),
                            });
                        }
                    }
                }
            }
            Ok(other) => left.push(LandCheckLeft {
                id: "(batch record)".into(),
                revision: tip.clone(),
                reason: format!("unexpected task create reply: {other:?}"),
            }),
            Err(e) => left.push(LandCheckLeft {
                id: "(batch record)".into(),
                revision: tip.clone(),
                reason: format!("creating the batch record: {e:#}"),
            }),
        }
    }
    // No write carried the tip (nothing to land, or the last landing was
    // refused for good): it still moves once the untracked commits are
    // recorded (L8).
    if !scan_recorded
        && !transient_failure
        && (untracked.is_empty() || !recorded_on.is_empty())
        && !tip.is_empty()
        && old_tip.as_deref().map(str::trim) != Some(tip.as_str())
    {
        match call_task_op(
            ctx,
            &args.store,
            None,
            TaskAction::LandScan(TaskLandScanRequest {
                source: source.to_string(),
                published_tip: tip.clone(),
                source_url: checkout_url.clone(),
                previous_tip: old_tip.clone().unwrap_or_default(),
            }),
            None,
        ) {
            Ok(_) => scan_recorded = true,
            Err(e) => left.push(LandCheckLeft {
                id: "(scan tip)".into(),
                revision: tip.clone(),
                reason: format!("recording the scanned tip: {e:#}"),
            }),
        }
    }
    if untracked_withheld {
        let _ = writeln!(
            ctx.err(),
            "land-check: {} untracked commit(s) not recorded: a write failed and may succeed on a rerun",
            untracked.len()
        );
    }

    let summary = LandCheckSummary {
        source: source.to_string(),
        published_line: published_line.name.clone(),
        published_tip: tip.clone(),
        scanned_from,
        scanned: commits.len(),
        skipped_older,
        landed,
        left,
        linked,
        untracked: (!untracked_lines.is_empty()).then(|| LandCheckUntracked {
            commits: untracked_lines.clone(),
            recorded_on: recorded_on.clone(),
        }),
        scan_recorded,
    };
    if args.json {
        return ctx.print_json(&summary);
    }

    let mut out = format!(
        "Land check for {} against {} (tip {}): {} landed, {} left; {} commit(s) scanned{}.\n",
        clean_line(&summary.source),
        clean_line(&summary.published_line),
        short_sha(&summary.published_tip, 12),
        summary.landed.len(),
        summary.left.len(),
        summary.scanned,
        if summary.scan_recorded {
            ", tip recorded"
        } else {
            ""
        },
    );
    for l in &summary.linked {
        let _ = writeln!(out, "  linked {}", clean_line(l));
    }
    for l in &summary.landed {
        let _ = writeln!(
            out,
            "  landed {} ({} via {} -> {}, v{})",
            clean_line(&l.id),
            short_sha(&l.revision, 12),
            clean_line(&l.match_kind),
            short_sha(&l.landed_revision, 12),
            l.version,
        );
    }
    for l in &summary.left {
        let rev_label = if l.revision.is_empty() {
            "no revision".to_string()
        } else {
            short_sha(&l.revision, 12)
        };
        let _ = writeln!(
            out,
            "  left   {} ({}): {}",
            clean_line(&l.id),
            rev_label,
            clean_line(&l.reason),
        );
    }
    if let Some(u) = &summary.untracked {
        let _ = writeln!(
            out,
            "  untracked: {} commit(s) recorded on {}",
            u.commits.len(),
            if u.recorded_on.is_empty() {
                "(not recorded)".to_string()
            } else {
                clean_line(&u.recorded_on)
            }
        );
    }
    ctx.write_out(&out)
}

// `agent task install-check`

pub const INSTALL_CHECK: Doc = Doc {
    use_line: "install-check [id] [--host <host>]",
    short: "Re-check landed tasks against target hosts' running builds on the store host",
    long: r#"Install-check runs an on-demand install containment check on the store host for
one landed task (`<id>`) or every landed `rmuxai` task (optionally narrowed to
`--host <host>`).

Useful right after updating the store host's registered checkout or after a
transient peer outage. Reads each waiting target's running build (`OP_FLEET`, or
local buildinfo for the store host itself), checks containment against the
task's `landed_rev` on the store host's registered checkout, and records
verified installs (or skip notes) on done tasks."#,
    example: r#"  agent task install-check
  agent task install-check hub-t4 --host laptop
  agent task install-check --json"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct InstallCheckArgs {
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Check only this target host"
    )]
    pub host: String,
    #[arg(long = "json", help = "Print install-check summary as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn install_check_def() -> Def {
    leaf!(INSTALL_CHECK, InstallCheckArgs, run_install_check)
}

pub fn run_install_check(ctx: &Ctx, args: &InstallCheckArgs) -> anyhow::Result<()> {
    if !local_holds_task_store(ctx) {
        anyhow::bail!(
            "task install-check must run on the task store host (this host does not hold the task store role)"
        );
    }
    let store_host = local_verified_host(ctx);
    let caller_agent = caller_actor(ctx);
    let rpc = ctx
        .bus_connect()
        .ok()
        .map(|nc| RpcClient::new(nc, DEFAULT_RPC_TIMEOUT));
    let item_id = args
        .args
        .first()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    let host_filter = (!args.host.trim().is_empty()).then_some(args.host.trim());
    let local_build: super::bus_installs::LocalBuildFn = Arc::new(super::fleet::host_build);
    let summary = run_install_check_once(
        ctx.service()?,
        &store_host,
        &caller_agent,
        rpc.as_ref(),
        item_id,
        host_filter,
        &local_build,
    )?;
    if args.json {
        return ctx.print_json(&summary);
    }
    let mut out = format!(
        "Install check ({} landed task(s)): {} installed, {} skipped.\n",
        summary.checked_tasks,
        summary.installed.len(),
        summary.skipped.len(),
    );
    for rec in &summary.installed {
        let _ = writeln!(
            out,
            "  installed {} on {} ({}, {})",
            clean_line(&rec.item_id),
            clean_line(&rec.host),
            short_sha(&rec.build_revision, 12),
            clean_line(&rec.state),
        );
    }
    for skip in &summary.skipped {
        if skip.host.is_empty() {
            let _ = writeln!(
                out,
                "  skipped   {}: {}",
                clean_line(&skip.item_id),
                clean_line(&skip.reason),
            );
        } else {
            let _ = writeln!(
                out,
                "  skipped   {} on {}: {}",
                clean_line(&skip.item_id),
                clean_line(&skip.host),
                clean_line(&skip.reason),
            );
        }
    }
    ctx.write_out(&out)
}

// `agent task record-install`

pub const RECORD_INSTALL: Doc = Doc {
    use_line: "record-install <id> --host <host> --revision <rev> [--dir DIR]",
    short: "Record a verified host install for a landed task",
    long: r#"Record-install verifies locally in a checkout of the task's source (`--dir`,
default current directory) that `--revision` contains the task's `landed_rev`,
then records an install row for `--host` on the task store (recording the
caller's verified host as `checked_on`).

Refuses if the task is not done with a `landed_rev`, if no local checkout is
available, if `--revision` has local changes, or if `--revision` does not
contain the task's `landed_rev`. Installs are a badge (`installs n/m`): the task
stays done. Recording an install on a parent batch task also propagates to any
landed direct child targeting `--host` whose `landed_rev` is an ancestor of
`--revision` (listing propagated and skipped children)."#,
    example: r#"  agent task record-install hub-t4 --host laptop --revision 60c8777e --dir /srv/glyph3d-rs
  agent task record-install hub-t4 --host phone --revision 60c8777e --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RecordInstallArgs {
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Target host where the build was installed"
    )]
    pub host: String,
    #[arg(
        long = "revision",
        value_name = "string",
        default_value = "",
        help = "Installed build revision to verify for containment"
    )]
    pub revision: String,
    #[arg(
        long = "dir",
        alias = "cwd",
        value_name = "string",
        default_value = "",
        help = "Local checkout directory of the task's source (default: current directory, else the source's checkout registered on the store host)"
    )]
    pub dir: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the updated task as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn record_install_def() -> Def {
    leaf!(RECORD_INSTALL, RecordInstallArgs, run_record_install)
}

pub fn run_record_install(ctx: &Ctx, args: &RecordInstallArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let host = args.host.trim();
    let rev_input = args.revision.trim();
    if host.is_empty() {
        anyhow::bail!(
            "--host <host> is required: agent task record-install {id} --host <host> --revision <rev> [--dir DIR]"
        );
    }
    if rev_input.is_empty() {
        anyhow::bail!(
            "--revision <rev> is required: agent task record-install {id} --host {host} --revision <rev> [--dir DIR]"
        );
    }
    let show_reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::Show { id: id.to_string() },
        None,
    )?;
    let TaskReply::Detail(detail) = show_reply else {
        anyhow::bail!("unexpected task show reply while recording install: {show_reply:?}");
    };
    let target_rev = detail.item.landed_rev.trim();
    if target_rev.is_empty() {
        anyhow::bail!(
            "cannot record install on {}: it has no landing (land-check stamps landed_rev when it reaches the published line)",
            quote(id)
        );
    }
    let item_source = detail.item.source.trim();
    let head_ref = detail
        .refs
        .iter()
        .find(|r| r.is_head && !item_source.is_empty() && r.source.eq_ignore_ascii_case(item_source))
        .or_else(|| {
            detail
                .refs
                .iter()
                .find(|r| r.is_head && item_source.is_empty())
        })
        .ok_or_else(|| {
            if item_source.is_empty() {
                anyhow::anyhow!(
                    "cannot record install on {}: task has no head revision ref to verify source URL against",
                    quote(id)
                )
            } else {
                anyhow::anyhow!(
                    "cannot record install on {}: task has no head revision ref for source {item_source:?} to verify source URL against",
                    quote(id)
                )
            }
        })?;

    let src = task_source::open_task_source(
        ctx,
        &args.store,
        item_source,
        &args.dir,
        "--dir",
        &task_source::caller_cwd(ctx)?,
    )?;
    let build_revision =
        task_source::verify_install_containment(&src, target_rev, &head_ref.source_url, rev_input)?;

    let reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::RecordInstall(TaskRecordInstallRequest {
            item_id: id.to_string(),
            host: host.to_string(),
            build_revision: build_revision.clone(),
            source: TaskInstallSource::Manual,
        }),
        None,
    )?;
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task record-install reply: {reply:?}");
    };

    // Auto-propagate parent `record-install` to direct landed (done with
    // `landed_rev`) children targeting `host` whose landed revision is an
    // ancestor of `build_revision` in the verified checkout.
    let mut propagated_children: Vec<TaskItem> = Vec::new();
    let mut skipped_children: Vec<(String, String)> = Vec::new();
    if let Ok(children) = call_task_list(
        ctx,
        &args.store,
        TaskListRequest {
            state: Some(TaskState::Done),
            source: item_source.to_string(),
            parent_id: item.id.clone(),
            all: true,
            ..Default::default()
        },
    ) {
        let checkout_url = task_source::required_remote_url(&src).unwrap_or_default();
        for child in children {
            if !child
                .target_hosts
                .iter()
                .any(|h| h.eq_ignore_ascii_case(host))
            {
                continue;
            }
            if child
                .installed_hosts
                .iter()
                .any(|h| h.eq_ignore_ascii_case(host))
            {
                continue;
            }
            let Ok(TaskReply::Detail(cdetail)) = call_task_op(
                ctx,
                &args.store,
                Some(&child.id),
                TaskAction::Show {
                    id: child.id.clone(),
                },
                None,
            ) else {
                skipped_children.push((child.id, "failed to load child detail".to_string()));
                continue;
            };
            let child_target_rev = cdetail.item.landed_rev.trim();
            if child_target_rev.is_empty() {
                skipped_children.push((child.id, "no landed_rev recorded".to_string()));
                continue;
            }
            let child_url = cdetail
                .refs
                .iter()
                .find(|r| {
                    r.is_head
                        && !item_source.is_empty()
                        && r.source.eq_ignore_ascii_case(item_source)
                })
                .or_else(|| {
                    cdetail
                        .refs
                        .iter()
                        .find(|r| r.is_head && item_source.is_empty())
                })
                .map(|r| r.source_url.trim().to_string())
                .unwrap_or_default();
            if !checkout_url.is_empty()
                && !child_url.is_empty()
                && !checkout_url.eq_ignore_ascii_case(&child_url)
            {
                skipped_children.push((child.id, "source URL mismatch".to_string()));
                continue;
            }
            match src.contains(child_target_rev, &build_revision) {
                Ok(true) => {
                    match call_task_op(
                        ctx,
                        &args.store,
                        Some(&child.id),
                        TaskAction::RecordInstall(TaskRecordInstallRequest {
                            item_id: child.id.clone(),
                            host: host.to_string(),
                            build_revision: build_revision.clone(),
                            source: TaskInstallSource::Manual,
                        }),
                        None,
                    ) {
                        Ok(TaskReply::Item(citem)) => propagated_children.push(citem),
                        Ok(other) => skipped_children
                            .push((child.id, format!("unexpected reply: {other:?}"))),
                        Err(e) => skipped_children.push((child.id, format!("{e:#}"))),
                    }
                }
                Ok(false) => {
                    skipped_children.push((
                        child.id,
                        format!(
                            "revision {} is not an ancestor of {}",
                            short_sha(child_target_rev, 12),
                            short_sha(&build_revision, 12),
                        ),
                    ));
                }
                Err(e) => {
                    skipped_children.push((child.id, format!("containment check failed: {e:#}")));
                }
            }
        }
    }

    if args.json {
        if !ctx.quiet() && (!propagated_children.is_empty() || !skipped_children.is_empty()) {
            let mut note = String::new();
            if !propagated_children.is_empty() {
                let ids: Vec<String> = propagated_children
                    .iter()
                    .map(|c| {
                        format!(
                            "{} ({}, v{})",
                            clean_line(&c.id),
                            c.state.as_str(),
                            c.version
                        )
                    })
                    .collect();
                let _ = write!(note, "also recorded on batch children: {}", ids.join(", "));
            }
            if !skipped_children.is_empty() {
                if !note.is_empty() {
                    note.push_str("; ");
                }
                let sk: Vec<String> = skipped_children
                    .iter()
                    .map(|(cid, r)| format!("{} ({})", clean_line(cid), clean_line(r)))
                    .collect();
                let _ = write!(note, "skipped batch children: {}", sk.join(", "));
            }
            let _ = writeln!(ctx.err(), "record-install: {note}");
        }
        return ctx.print_json(&item);
    }
    let mut out = format!(
        "Recorded install of {} on {} for task {} ({}, v{}).\n",
        short_sha(&build_revision, 12),
        clean_line(host),
        clean_line(&item.id),
        item.state.as_str(),
        item.version,
    );
    if !propagated_children.is_empty() {
        let ids: Vec<String> = propagated_children
            .iter()
            .map(|c| {
                format!(
                    "{} ({}, v{})",
                    clean_line(&c.id),
                    c.state.as_str(),
                    c.version
                )
            })
            .collect();
        let _ = writeln!(
            out,
            "Also recorded on {} contained batch {} on {}: {}",
            propagated_children.len(),
            if propagated_children.len() == 1 {
                "child"
            } else {
                "children"
            },
            clean_line(host),
            ids.join(", "),
        );
    }
    if !skipped_children.is_empty() {
        let sk: Vec<String> = skipped_children
            .iter()
            .map(|(cid, r)| format!("{} ({})", clean_line(cid), clean_line(r)))
            .collect();
        let _ = writeln!(
            out,
            "Skipped {} batch {} on {}: {}",
            skipped_children.len(),
            if skipped_children.len() == 1 {
                "child"
            } else {
                "children"
            },
            clean_line(host),
            sk.join("; "),
        );
    }
    ctx.write_out(&out)
}

// `agent task block`

pub const BLOCK: Doc = Doc {
    use_line: "block <id>",
    short: "Move a task to blocked, with the reason",
    long: r#"Block moves an open or active task to `blocked`, recording its previous state
and the reason. Blocking an already blocked task replaces the reason.
`agent task update <id> --unblock` restores the previous state.

`--if-version N` applies only while the task is at version N."#,
    example: r#"  agent task block hub-t1 --reason "waiting on upstream release"
  agent task block hub-t1 --reason "needs the hub upgraded" --if-version 4"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct BlockArgs {
    #[arg(
        long = "reason",
        value_name = "string",
        default_value = "",
        help = "Reason the task is blocked"
    )]
    pub reason: String,
    #[arg(
        long = "if-version",
        alias = "version",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Apply only while the task is at this version (from agent task show)"
    )]
    pub if_version: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the block reply as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn block_def() -> Def {
    leaf!(BLOCK, BlockArgs, run_block)
}

pub fn run_block(ctx: &Ctx, args: &BlockArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let req = TaskBlockRequest {
        id: id.to_string(),
        reason: args.reason.clone(),
        expected_version: if_version(ctx, args.if_version),
    };
    let reply = call_task_op(ctx, &args.store, Some(id), TaskAction::Block(req), None)?;
    let TaskReply::Blocked(b) = reply else {
        anyhow::bail!("unexpected task block reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&b);
    }
    ctx.write_out(&format!(
        "Blocked task {}: {}\n",
        clean_line(&b.item_id),
        clean_line(&b.blocked_reason),
    ))
}

// `agent task done`

pub const DONE: Doc = Doc {
    use_line: "done <id>",
    short: "Mark a task done, saying how",
    long: r#"Done closes an open, active or blocked task. It needs `--resolution "..."`:
what changed, and the rev or file. `--outcome` (commit, note, action, wontfix,
duplicate) defaults to `commit` when the task landed and `note` otherwise.
A report the task resolves (`--resolves`) closes when its last such task is
done.

Landed work does not need this: `agent task land-check` moves it to done.

`--if-version N` applies only while the task is at version N."#,
    example: r#"  agent task done hub-t4 --resolution "pruned merged checkouts (scripts/wt.sh prune)"
  agent task done hub-t9 --resolution "not needed after hub-t7" --outcome wontfix"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct DoneArgs {
    #[arg(
        long = "resolution",
        visible_alias = "note",
        value_name = "string",
        default_value = "",
        help = "What changed, and the rev or file (required)"
    )]
    pub resolution: String,
    #[arg(
        long = "outcome",
        value_name = "string",
        default_value = "",
        help = "How it closed: commit, note, action, wontfix, duplicate (default: commit when landed, else note)"
    )]
    pub outcome: String,
    #[arg(
        long = "if-version",
        alias = "version",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Apply only while the task is at this version (from agent task show)"
    )]
    pub if_version: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the closed task as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn done_def() -> Def {
    leaf!(DONE, DoneArgs, run_done)
}

pub fn run_done(ctx: &Ctx, args: &DoneArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let req = TaskDoneRequest {
        id: id.to_string(),
        resolution: args.resolution.clone(),
        outcome: parse_cli_outcome(&args.outcome)?,
        expected_version: if_version(ctx, args.if_version),
        ..Default::default()
    };
    let reply = call_task_op(ctx, &args.store, Some(id), TaskAction::Done(req), None)?;
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task done reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&item);
    }
    let outcome = item
        .outcome
        .map(|o| format!(", {}", o.as_str()))
        .unwrap_or_default();
    ctx.write_out(&format!(
        "Closed task {} ({}{outcome}, v{}).\n",
        clean_line(&item.id),
        item.state.as_str(),
        item.version,
    ))
}

// `agent task list`

pub const LIST: Doc = Doc {
    use_line: "list",
    short: "List fleet work items",
    long: r#"List prints open, active and blocked items by default (pass `--all` to include
done and cancelled), with their badges: the check (passed at a revision, stale
against a newer head, or none), the landing, and installs still waiting."#,
    example: r#"  agent task list
  agent task list --source glyph3d-rs --state active --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ListArgs {
    #[arg(
        long = "state",
        value_name = "string",
        default_value = "",
        help = "Filter by state: open, active, blocked, done, cancelled"
    )]
    pub state: String,
    #[arg(
        long = "owner",
        value_name = "string",
        default_value = "",
        help = "Filter by owner (name@host)"
    )]
    pub owner: String,
    // TODO(task-source): remove "repo" flag alias one release after task-source.
    #[arg(
        long = "source",
        alias = "repo",
        value_name = "string",
        default_value = "",
        help = "Filter by source name"
    )]
    pub source: String,
    #[arg(
        long = "parent",
        value_name = "string",
        default_value = "",
        help = "Filter by parent task ID"
    )]
    pub parent: String,
    #[arg(long = "all", help = "Include terminal states (done, cancelled)")]
    pub all: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or all active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print tasks as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn list_def() -> Def {
    leaf!(LIST, ListArgs, run_list)
}

pub fn run_list(ctx: &Ctx, args: &ListArgs) -> anyhow::Result<()> {
    let state = parse_cli_state(&args.state)?;
    let req = TaskListRequest {
        state,
        owner: args.owner.clone(),
        source: args.source.clone(),
        parent_id: args.parent.clone(),
        all: args.all,
        ..Default::default()
    };
    let items = call_task_list(ctx, &args.store, req)?;
    if args.json {
        return ctx.print_json(&items);
    }
    if items.is_empty() {
        return ctx.write_out("No tasks match.\n");
    }
    let show_waiting = items.iter().any(|it| waiting_target_count(it) > 0);
    ctx.write_out(&format_task_table_with_cfg(
        &items,
        show_waiting,
        agent_bus::time_now(),
        &ctx.cfg().tasks,
    ))
}

// `agent task reconcile`

pub const RECONCILE: Doc = Doc {
    use_line: "reconcile",
    short: "Run one model-free task and fleet check-in/stall reconciliation pass",
    long: r#"Reconcile checks active tasks and live fleet state against five deterministic
predicates — check-in threshold (--budget, at 1x and 2x), stale silence window
(suppressed while the claimant is actively processing), dead/missing owner,
idle agent with held messages, and aged waiting prompt — and on the task store
host delivers new one-shot alerts to the waiting sender or live lead/parent
(or the live owner itself as a self check-in on owner-only tasks) while
auto-clearing resolved alert keys.

Pass `--dry-run` to inspect findings from any host without sending alerts or
updating persisted dedupe keys."#,
    example: r#"  agent task reconcile --dry-run
  agent task reconcile --dry-run --json
  agent task reconcile"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ReconcileArgs {
    #[arg(
        long = "dry-run",
        help = "Inspect findings without sending alerts or updating dedupe keys"
    )]
    pub dry_run: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print findings and alert deliveries as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn reconcile_def() -> Def {
    leaf!(RECONCILE, ReconcileArgs, run_reconcile)
}

pub fn run_reconcile(ctx: &Ctx, args: &ReconcileArgs) -> anyhow::Result<()> {
    let now = agent_bus::time_now();
    let local_host = local_verified_host(ctx);
    let target_is_local = args.store.trim().is_empty()
        || args.store.trim().eq_ignore_ascii_case(&local_host)
        || args.store.trim().eq_ignore_ascii_case(&ctx.cfg().host);

    let res = if local_holds_task_store(ctx) && target_is_local {
        let svc = ctx.service()?;
        let peers = super::remote::trusted_hosts(ctx);
        let build = super::fleet::host_build();
        match ctx.bus_connect() {
            Ok(nc) => {
                let rpc = RpcClient::new(nc.clone(), DEFAULT_RPC_TIMEOUT);
                let out = super::bus_reconcile::run_reconcile_pass(
                    &local_host,
                    svc,
                    Some(&rpc),
                    &peers,
                    &build,
                    now,
                    args.dry_run,
                    None,
                );
                nc.close();
                out?
            }
            Err(e) if agent_bus::is_no_bus(&e) => super::bus_reconcile::run_reconcile_pass(
                &local_host,
                svc,
                None,
                &[],
                &build,
                now,
                args.dry_run,
                None,
            )?,
            Err(e) => return Err(e.context("connecting to the agent bus")),
        }
    } else {
        if !args.dry_run {
            anyhow::bail!(
                "alert delivery and dedupe persistence run on the task-store host; pass --dry-run to inspect findings from this host"
            );
        }
        let tasks = call_task_list(
            ctx,
            &args.store,
            TaskListRequest {
                state: Some(TaskState::Active),
                ..Default::default()
            },
        )?;
        let view = super::fleet::gather_view(ctx, false)?;
        let plan = agent_fleet::reconcile::reconcile_plan(
            &tasks,
            &view.hosts,
            &std::collections::BTreeSet::new(),
            now,
            &agent_fleet::reconcile::ReconcileConfig {
                tasks: ctx.cfg().tasks.clone(),
                ..Default::default()
            },
        );
        super::bus_reconcile::ReconcileRunResult {
            dry_run: true,
            findings: plan.findings,
            delivered: Vec::new(),
            errors: Vec::new(),
        }
    };

    if args.json {
        return ctx.print_json(&res);
    }
    if res.findings.is_empty() {
        return ctx.write_out("No overdue tasks or fleet stalls.\n");
    }
    let mut out = String::new();
    for f in &res.findings {
        let target = f
            .recipient
            .as_deref()
            .map(|r| format!(" -> {r}"))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "[{}] {}{target}",
            f.kind.as_str(),
            clean_line(&f.summary)
        );
    }
    if !res.delivered.is_empty() {
        let _ = writeln!(out, "Delivered {} alert(s).", res.delivered.len());
    }
    for e in &res.errors {
        let _ = writeln!(out, "error: {}", clean_line(e));
    }
    ctx.write_out(&out)
}

// `agent task note`

pub const NOTE: Doc = Doc {
    use_line: "note <id> <text>",
    short: "Append a note to a task's timeline",
    long: "Note appends one timeline note to a task: the same as `agent task update <id> --note <text>`.",
    example: r#"  agent task note hub-t1 "rebased on main; check again""#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct NoteArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the updated task as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn note_def() -> Def {
    leaf!(NOTE, NoteArgs, run_note)
}

pub fn run_note(ctx: &Ctx, args: &NoteArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let req = TaskUpdateRequest {
        id: id.to_string(),
        note: args.args[1].clone(),
        ..Default::default()
    };
    let note = req.note.clone();
    let reply = match call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::Update(Box::new(req)),
        None,
    ) {
        Ok(reply) => reply,
        Err(err) => {
            return super::task_outbox::queue_note_if_unreachable(ctx, id, &note, err, args.json);
        }
    };
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task update reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&item);
    }
    ctx.write_out(&format!(
        "Noted on task {} (v{}).\n",
        clean_line(&item.id),
        item.version
    ))?;
    emit_task_meter(ctx, &item);
    Ok(())
}

// `agent task show`

pub const SHOW: Doc = Doc {
    use_line: "show <id>",
    aliases: &["get"],
    short: "Show full detail for a task",
    long: "Show prints an item's metadata, badges (check against the current head, landing, installs), resolution and links, revision refs, dependencies, children, installs, artifacts, and notes timeline.",
    example: r#"  agent task show hub-t1
  agent task show hub-t1 --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ShowArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print full detail as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn show_def() -> Def {
    leaf!(SHOW, ShowArgs, run_show)
}

pub fn run_show(ctx: &Ctx, args: &ShowArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::Show { id: id.to_string() },
        None,
    )?;
    let TaskReply::Detail(detail) = reply else {
        anyhow::bail!("unexpected task show reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&detail);
    }
    ctx.write_out(&format_task_detail(&detail))
}

// `agent task artifacts`

pub const ARTIFACTS: Doc = Doc {
    use_line: "artifacts [id]",
    short: "List cleanup artifacts or mark one cleaned",
    long: "Artifacts lists tracked checkouts, lines, agents, jobs, and friction items linked to tasks (for cleanup queries; nothing is deleted automatically), or marks an artifact cleaned with `--mark-cleaned ID`.",
    example: r#"  agent task artifacts hub-t1
  agent task artifacts --landed --uncleaned
  agent task artifacts --landed --uncleaned --host laptop --source rmuxai --json
  agent task artifacts --mark-cleaned 4"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ArtifactsArgs {
    #[arg(
        long = "landed",
        help = "Only artifacts on done tasks"
    )]
    pub landed: bool,
    #[arg(long = "uncleaned", help = "Only artifacts not yet marked cleaned")]
    pub uncleaned: bool,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Filter by host"
    )]
    pub host: String,
    // TODO(task-source): remove "repo" flag alias one release after task-source.
    #[arg(
        long = "source",
        alias = "repo",
        value_name = "string",
        default_value = "",
        help = "Filter by source name"
    )]
    pub source: String,
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "",
        help = "Filter by kind: checkout, line, agent, job, friction"
    )]
    pub kind: String,
    #[arg(
        long = "mark-cleaned",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Mark this artifact ID as cleaned"
    )]
    pub mark_cleaned: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn artifacts_def() -> Def {
    leaf!(ARTIFACTS, ArtifactsArgs, run_artifacts)
}

pub fn run_artifacts(ctx: &Ctx, args: &ArtifactsArgs) -> anyhow::Result<()> {
    if ctx.changed("mark-cleaned") || args.mark_cleaned > 0 {
        if args.mark_cleaned <= 0 {
            anyhow::bail!("--mark-cleaned requires a positive artifact ID");
        }
        let target_id = args
            .args
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty());
        let reply = call_task_op(
            ctx,
            &args.store,
            target_id,
            TaskAction::MarkArtifactCleaned {
                artifact_id: args.mark_cleaned,
            },
            None,
        )?;
        let TaskReply::Artifact(art) = reply else {
            anyhow::bail!("unexpected mark-cleaned reply: {reply:?}");
        };
        if args.json {
            return ctx.print_json(&art);
        }
        return ctx.write_out(&format!(
            "Marked artifact #{} ({}, {}) on {} cleaned.\n",
            art.id,
            art.kind.as_str(),
            clean_line(&art.ref_value),
            clean_line(&art.item_id),
        ));
    }

    let kind = if args.kind.trim().is_empty() {
        None
    } else {
        Some(TaskArtifactKind::from_str(args.kind.trim())?)
    };
    let req = TaskArtifactsRequest {
        item_id: args
            .args
            .first()
            .map(|s| s.trim().to_string())
            .unwrap_or_default(),
        landed: args.landed,
        uncleaned: args.uncleaned,
        host: args.host.clone(),
        source: args.source.clone(),
        kind,
    };
    let arts = call_task_artifacts(ctx, &args.store, req)?;
    if args.json {
        return ctx.print_json(&arts);
    }
    if arts.is_empty() {
        return ctx.write_out("No artifacts match.\n");
    }
    ctx.write_out(&format_artifact_table(&arts))
}

// `agent task export`

pub const EXPORT: Doc = Doc {
    use_line: "export",
    short: "Export all tasks as JSONL",
    long: "Export dumps the store's metadata, tasks (with their links), refs, deps, notes, installs, and artifacts as JSONL (for backups, hub moves, or dream reads).",
    example: "  agent task export --json",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ExportArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Emit JSONL records (same as default)")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn export_def() -> Def {
    leaf!(EXPORT, ExportArgs, run_export)
}

pub fn run_export(ctx: &Ctx, args: &ExportArgs) -> anyhow::Result<()> {
    let reply = call_task_op(ctx, &args.store, None, TaskAction::Export, None)?;
    let TaskReply::Export(exp) = reply else {
        anyhow::bail!("unexpected task export reply: {reply:?}");
    };
    let mut out = exp.jsonl;
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    ctx.write_out(&out)
}

// `agent task import`

pub const IMPORT: Doc = Doc {
    use_line: "import [file]",
    short: "Import tasks from a JSONL snapshot on the store host",
    long: "Import loads a JSONL snapshot produced by `agent task export` into this host's store (refused from remote callers; validates IDs, prefixes, and revisions; a snapshot from an older schema is refused).",
    example: r#"  agent task import snapshot.jsonl
  agent task import --stdin --json"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ImportArgs {
    #[arg(long = "stdin", help = "Read JSONL snapshot from stdin")]
    pub stdin: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print import summary as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn import_def() -> Def {
    leaf!(IMPORT, ImportArgs, run_import)
}

pub fn run_import(ctx: &Ctx, args: &ImportArgs) -> anyhow::Result<()> {
    let path = args.args.first().map(String::as_str);
    let jsonl = match (args.stdin, path) {
        (true, Some(_)) => anyhow::bail!("give a snapshot file or --stdin, not both"),
        (false, None) => anyhow::bail!("give a snapshot file path or pass --stdin"),
        (true, None) | (false, Some("-")) => {
            let bytes = ctx.read_stdin().context("reading JSONL from stdin")?;
            String::from_utf8(bytes).context("JSONL on stdin is not valid UTF-8")?
        }
        (false, Some(file)) => {
            let bytes = os::read_file(file).with_context(|| format!("reading {file}"))?;
            String::from_utf8(bytes).with_context(|| format!("{file} is not valid UTF-8"))?
        }
    };
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::Import(TaskImportRequest { jsonl }),
        None,
    )?;
    let TaskReply::Import(imp) = reply else {
        anyhow::bail!("unexpected task import reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&imp);
    }
    let prefixes = if imp.prefixes_added.is_empty() {
        String::new()
    } else {
        format!(" (prefixes added: {})", imp.prefixes_added.join(", "))
    };
    ctx.write_out(&format!(
        "Imported {} tasks, {} refs, {} notes, {} artifacts{prefixes}.\n",
        imp.items, imp.refs, imp.notes, imp.artifacts,
    ))
}

// `agent task config`

pub const CONFIG: Doc = Doc {
    use_line: "config",
    short: "Inspect or update task store checks and source checkouts",
    long: r#"Config manages the task store's registered promoted checks (`checks set` /
`checks rm`) and store-host source checkouts (`sources set` / `sources rm`),
persisted in `task_meta` on the store host (falling back to app config values
for checks only when `task_meta` has none).

Mutations (`checks set`, `checks rm`, `sources set`, `sources rm`) are local to
the store host only and refused over the bus from remote callers."#,
    example: r#"  agent task config show
  agent task config checks set rmuxai rmuxai-check --pin
  agent task config checks rm rmuxai
  agent task config sources set rmuxai /srv/rmuxai
  agent task config sources rm rmuxai"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn config_def() -> Def {
    Def::group(
        &CONFIG,
        vec![config_show_def(), config_checks_def(), config_sources_def()],
    )
}

pub const CONFIG_SHOW: Doc = Doc {
    use_line: "show",
    short: "Show registered checks and source checkouts on the task store",
    long: "Show prints the task store's effective registered promoted checks (and any pinned sha256) and store-host source checkouts.",
    example: r#"  agent task config show
  agent task config show --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigShowArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_show_def() -> Def {
    leaf!(CONFIG_SHOW, ConfigShowArgs, run_config_show)
}

pub fn run_config_show(ctx: &Ctx, args: &ConfigShowArgs) -> anyhow::Result<()> {
    let reply = call_task_op(ctx, &args.store, None, TaskAction::ConfigShow, None)?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format_task_config(&cfg))
}

pub const CONFIG_CHECKS: Doc = Doc {
    use_line: "checks",
    short: "Register or remove promoted check scripts per source",
    long: "Checks manages the source -> promoted-script registry in `task_meta` on the store host. Registering a check lets `agent run --task` stamp a task's check badge for that source.",
    example: r#"  agent task config checks set rmuxai rmuxai-check --pin
  agent task config checks rm rmuxai"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn config_checks_def() -> Def {
    Def::group(
        &CONFIG_CHECKS,
        vec![config_checks_set_def(), config_checks_rm_def()],
    )
}

pub const CONFIG_CHECKS_SET: Doc = Doc {
    use_line: "set <source> <promoted-name>",
    short: "Register a promoted check script for a source on the store host",
    long: r#"Set registers `<promoted-name>` as the check script that can move tasks for
`<source>`: a pass stamps their check badge (stored in `task_meta`, store host only).

With `--promote <file>`, promotes `<file>` as `<promoted-name>` on this store
host first (pass `--force` to replace a different script already promoted under
that name), then registers and pins it in one step (`--promote` implies `--pin`).

With `--pin`, also records the promoted script's current `sha256` from this
host's `scripts` table so every host running the check must promote the exact
same script content."#,
    example: r#"  agent task config checks set rmuxai rmuxai-check
  agent task config checks set rmuxai rmuxai-check --pin
  agent task config checks set rmuxai rmuxai-check --pin --promote scripts/check.sh --force"#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigChecksSetArgs {
    #[arg(
        long = "force",
        help = "With --promote: replace a different script already promoted under <promoted-name>"
    )]
    pub force: bool,
    #[arg(
        long = "pin",
        help = "Pin the check to the promoted script's current sha256 in this host's scripts table"
    )]
    pub pin: bool,
    #[arg(
        long = "promote",
        value_name = "string",
        default_value = "",
        help = "Promote <file> as <promoted-name> on this store host before registering (implies --pin)"
    )]
    pub promote: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print updated store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_checks_set_def() -> Def {
    leaf!(
        CONFIG_CHECKS_SET,
        ConfigChecksSetArgs,
        run_config_checks_set
    )
}

pub fn run_config_checks_set(ctx: &Ctx, args: &ConfigChecksSetArgs) -> anyhow::Result<()> {
    let source = args.args[0].trim();
    let script = args.args[1].trim();
    let promote_file = args.promote.trim();
    if args.force && promote_file.is_empty() {
        anyhow::bail!(
            "--force goes with --promote: agent task config checks set <source> <promoted-name> --promote <file> --force"
        );
    }
    let pin = args.pin || !promote_file.is_empty();
    let promoted = if !promote_file.is_empty() {
        validate_task_check_entry(source, &TaskCheckConfig::by_name(script))?;
        let local_host = local_verified_host(ctx);
        let store_arg = args.store.trim();
        if !store_arg.is_empty() && !store_arg.eq_ignore_ascii_case(&local_host) {
            anyhow::bail!(
                "task config checks set --promote is only allowed on the store host {:?} (got --store {:?})",
                local_host,
                store_arg,
            );
        }
        if !local_holds_task_store(ctx) {
            anyhow::bail!(
                "task config checks set --promote must run on the task store host ({} does not hold the task store role)",
                clean_line(&local_host),
            );
        }
        let cwd = match &ctx.run_cwd {
            Some(dir) => dir.clone(),
            None => os::getwd()?,
        };
        let by = {
            let name = ctx.caller_agent();
            if name.is_empty() {
                "user".to_string()
            } else {
                name
            }
        };
        Some(job::promote(
            ctx.store()?,
            &ctx.data_dir(),
            &cwd,
            promote_file,
            Some(script),
            &by,
            args.force,
        )?)
    } else {
        None
    };
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
            source: source.to_string(),
            script: script.to_string(),
            pin,
        }),
        None,
    )
    .map_err(|err| {
        if let Some(p) = &promoted {
            let psha = short_sha(&p.script.sha256, 12);
            err.context(format!(
                "promoted {} (sha256 {psha}), but registering and pinning it for source {} failed; rerun: agent task config checks set {} {} --pin",
                clean_line(&p.script.name),
                clean_line(source),
                clean_line(source),
                clean_line(script),
            ))
        } else {
            err
        }
    })?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    let pin_note = cfg
        .checks
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(source))
        .filter(|(_, v)| !v.sha256.is_empty())
        .map(|(_, v)| format!(" (pinned sha256={})", short_sha(&v.sha256, 12)))
        .unwrap_or_default();
    let promote_prefix = match &promoted {
        Some(p) => {
            let psha = short_sha(&p.script.sha256, 12);
            let pname = clean_line(&p.script.name);
            let psrc = clean_line(&p.script.source);
            match p.outcome {
                job::PromoteOutcome::New => format!("Promoted {psrc} as {pname} (sha256 {psha}); "),
                job::PromoteOutcome::Unchanged => {
                    format!("{pname} already promoted (sha256 {psha}); ")
                }
                job::PromoteOutcome::Restored => {
                    format!("Restored promoted {pname} (sha256 {psha}); ")
                }
                job::PromoteOutcome::Replaced => {
                    format!("Replaced promoted {pname} with {psrc} (sha256 {psha}); ")
                }
            }
        }
        None => String::new(),
    };
    ctx.write_out(&format!(
        "{promote_prefix}Registered check for source {}: {}{pin_note} (on {}).\n",
        clean_line(source),
        clean_line(script),
        clean_line(&cfg.store_host),
    ))
}

pub const CONFIG_CHECKS_RM: Doc = Doc {
    use_line: "rm <source>",
    short: "Remove a source's registered check on the store host",
    long: "Rm removes `<source>` from the task store's registered checks (store host only). Without a registered check, `agent run --task` stamps no check badge for that source.",
    example: "  agent task config checks rm rmuxai",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigChecksRmArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print updated store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_checks_rm_def() -> Def {
    leaf!(CONFIG_CHECKS_RM, ConfigChecksRmArgs, run_config_checks_rm)
}

pub fn run_config_checks_rm(ctx: &Ctx, args: &ConfigChecksRmArgs) -> anyhow::Result<()> {
    let source = args.args[0].trim();
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigRmCheck {
            source: source.to_string(),
        },
        None,
    )?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format!(
        "Removed registered check for source {} (on {}).\n",
        clean_line(source),
        clean_line(&cfg.store_host),
    ))
}

pub const CONFIG_SOURCES: Doc = Doc {
    use_line: "sources",
    short: "Register, remove, or show store-host source checkout directories",
    long: "Sources manages the `source -> checkout directory` registry in `task_meta` on the store host. Registering a checkout lets the store host's install watcher check containment automatically when target hosts come up.",
    example: r#"  agent task config sources show
  agent task config sources set rmuxai /srv/rmuxai
  agent task config sources rm rmuxai"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn config_sources_def() -> Def {
    Def::group(
        &CONFIG_SOURCES,
        vec![
            config_sources_show_def(),
            config_sources_set_def(),
            config_sources_rm_def(),
        ],
    )
}

pub const CONFIG_SOURCES_SHOW: Doc = Doc {
    use_line: "show",
    short: "Show registered store-host source checkouts",
    long: "Show prints the store host's registered source checkout directories from `task_meta.sources`.",
    example: r#"  agent task config sources show
  agent task config sources show --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigSourcesShowArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_sources_show_def() -> Def {
    leaf!(
        CONFIG_SOURCES_SHOW,
        ConfigSourcesShowArgs,
        run_config_sources_show
    )
}

pub fn run_config_sources_show(ctx: &Ctx, args: &ConfigSourcesShowArgs) -> anyhow::Result<()> {
    let reply = call_task_op(ctx, &args.store, None, TaskAction::ConfigShow, None)?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    let mut out = format!("Task store sources ({}):\n", clean_line(&cfg.store_host));
    if cfg.sources.is_empty() {
        out.push_str(
            "  (none — register one with `agent task config sources set <source> <dir>` on the store host)\n",
        );
    } else {
        for (source, dir) in &cfg.sources {
            let _ = writeln!(out, "  {} -> {}", clean_line(source), clean_line(dir));
        }
    }
    ctx.write_out(&out)
}

pub const CONFIG_SOURCES_SET: Doc = Doc {
    use_line: "set <source> <dir>",
    short: "Register a local checkout directory for a source on the store host",
    long: "Set registers `<dir>` as the store host's local checkout directory for `<source>` in `task_meta` (store host only; verifies `<dir>` is a source checkout and records its canonical root path).",
    example: "  agent task config sources set rmuxai /srv/rmuxai",
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigSourcesSetArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print updated store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_sources_set_def() -> Def {
    leaf!(
        CONFIG_SOURCES_SET,
        ConfigSourcesSetArgs,
        run_config_sources_set
    )
}

pub fn run_config_sources_set(ctx: &Ctx, args: &ConfigSourcesSetArgs) -> anyhow::Result<()> {
    let source = args.args[0].trim();
    let raw_dir = args.args[1].trim();
    if raw_dir.is_empty() {
        anyhow::bail!("source checkout directory cannot be empty");
    }
    let opened = task_source::open_source_dir(raw_dir)?;
    let canonical_dir = opened.root().display().to_string();
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigSetSource(TaskConfigSetSourceRequest {
            source: source.to_string(),
            dir: canonical_dir.clone(),
        }),
        None,
    )?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format!(
        "Registered checkout for source {}: {} (on {}).\n",
        clean_line(source),
        clean_line(&canonical_dir),
        clean_line(&cfg.store_host),
    ))
}

pub const CONFIG_SOURCES_RM: Doc = Doc {
    use_line: "rm <source>",
    short: "Remove a source's registered checkout directory on the store host",
    long: "Rm removes `<source>` from the task store's registered source checkouts (store host only). Without a registered checkout, automatic install checks for that source are disabled.",
    example: "  agent task config sources rm rmuxai",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigSourcesRmArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print updated store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_sources_rm_def() -> Def {
    leaf!(
        CONFIG_SOURCES_RM,
        ConfigSourcesRmArgs,
        run_config_sources_rm
    )
}

pub fn run_config_sources_rm(ctx: &Ctx, args: &ConfigSourcesRmArgs) -> anyhow::Result<()> {
    let source = args.args[0].trim();
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigRmSource {
            source: source.to_string(),
        },
        None,
    )?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format!(
        "Removed registered checkout for source {} (on {}).\n",
        clean_line(source),
        clean_line(&cfg.store_host),
    ))
}

pub(crate) fn format_task_config(cfg: &TaskConfigReply) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Task store config ({}):", clean_line(&cfg.store_host));
    if cfg.checks.is_empty() {
        out.push_str(
            "  checks: (none — register one with `agent task config checks set <source> <promoted-name>`)\n",
        );
    } else {
        out.push_str("  checks:\n");
        for (source, chk) in &cfg.checks {
            if chk.sha256.is_empty() {
                let _ = writeln!(
                    out,
                    "    {} -> {}",
                    clean_line(source),
                    clean_line(&chk.name)
                );
            } else {
                let _ = writeln!(
                    out,
                    "    {} -> {} (pinned sha256={})",
                    clean_line(source),
                    clean_line(&chk.name),
                    short_sha(&chk.sha256, 12),
                );
            }
        }
    }
    if cfg.sources.is_empty() {
        out.push_str(
            "  sources: (none — register one with `agent task config sources set <source> <dir>`)\n",
        );
    } else {
        out.push_str("  sources:\n");
        for (source, dir) in &cfg.sources {
            let _ = writeln!(out, "    {} -> {}", clean_line(source), clean_line(dir));
        }
    }
    for (source, tip) in &cfg.land_scans {
        let _ = writeln!(
            out,
            "  land_scan: {} at {}",
            clean_line(source),
            short_sha(tip, 12)
        );
    }
    if !cfg.install_watcher_status.is_empty() {
        let _ = writeln!(
            out,
            "  install_watcher: {}",
            clean_line(&cfg.install_watcher_status)
        );
    }
    out
}

// Formatting helpers

fn short_sha(s: &str, n: usize) -> String {
    clean_line(s).chars().take(n).collect()
}

fn non_empty(v: &[String]) -> Vec<String> {
    v.iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn waiting_target_count(it: &TaskItem) -> usize {
    it.target_hosts
        .iter()
        .filter(|target| {
            !it.installed_hosts
                .iter()
                .any(|h| h.eq_ignore_ascii_case(target))
        })
        .count()
}

#[cfg(test)]
pub(crate) fn format_task_table(items: &[TaskItem]) -> String {
    let show_waiting = items.iter().any(|it| waiting_target_count(it) > 0);
    format_task_table_with(items, show_waiting)
}

/// An item's badges for one table cell (design S0 §8): a report says so; the
/// check and landing name their revisions; installs show how many are still
/// waiting when `show_waiting`; active items append meter badges (`over-budget`,
/// `stale`).
fn item_badges(
    it: &TaskItem,
    show_waiting: bool,
    now: agent_bus::Time,
    tasks_cfg: &TasksConfig,
) -> String {
    let mut badges = Vec::new();
    if it.kind == TaskKind::Report {
        badges.push("report".to_string());
    }
    if !it.check_rev.is_empty() {
        if !it.head_rev.is_empty() && !it.head_rev.eq_ignore_ascii_case(&it.check_rev) {
            badges.push(format!("check-stale@{}", short_sha(&it.check_rev, 7)));
        } else {
            badges.push(format!("check@{}", short_sha(&it.check_rev, 7)));
        }
    }
    if !it.landed_rev.is_empty() {
        badges.push(format!("landed@{}", short_sha(&it.landed_rev, 7)));
    }
    if show_waiting && !it.target_hosts.is_empty() && !it.landed_rev.is_empty() {
        badges.push(format!(
            "installs {}/{}",
            it.target_hosts.len() - waiting_target_count(it),
            it.target_hosts.len()
        ));
    }
    for mb in agent_fleet::reconcile::task_meter_badges(it, now, tasks_cfg) {
        badges.push(mb.to_string());
    }
    if badges.is_empty() {
        "-".to_string()
    } else {
        badges.join(",")
    }
}

#[cfg(test)]
pub(crate) fn format_task_table_with(items: &[TaskItem], show_waiting: bool) -> String {
    format_task_table_with_cfg(
        items,
        show_waiting,
        agent_bus::time_now(),
        &TasksConfig::default(),
    )
}

pub(crate) fn format_task_table_with_cfg(
    items: &[TaskItem],
    show_waiting: bool,
    now: agent_bus::Time,
    tasks_cfg: &TasksConfig,
) -> String {
    let mut out = format!(
        "{:<12} {:<9} {:<3} {:<18} {:<14} {:<30} {}\n",
        "ID", "STATE", "PRI", "OWNER", "SOURCE", "BADGES", "TITLE"
    );
    for it in items {
        let owner = if it.owner.is_empty() {
            "-".to_string()
        } else {
            clean_line(&it.owner)
        };
        let source = if it.source.is_empty() {
            "-".to_string()
        } else {
            clean_line(&it.source)
        };
        let _ = writeln!(
            out,
            "{:<12} {:<9} p{:<2} {:<18} {:<14} {:<30} {}",
            clean_line(&it.id),
            it.state.as_str(),
            it.priority,
            owner,
            source,
            item_badges(it, show_waiting, now, tasks_cfg),
            clean_line(&it.title),
        );
    }
    out
}

pub(crate) fn format_task_detail(d: &TaskDetail) -> String {
    let it = &d.item;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "{} [{}] (p{}, v{}): {}",
        clean_line(&it.id),
        it.state.as_str(),
        it.priority,
        it.version,
        clean_line(&it.title),
    );
    if !it.source.is_empty() {
        let _ = writeln!(out, "  source: {}", clean_line(&it.source));
    }
    if it.kind == TaskKind::Report {
        let from = if it.origin_host.is_empty() {
            String::new()
        } else {
            format!(" from {}", clean_line(&it.origin_host))
        };
        let _ = writeln!(out, "  report{from}");
    }
    // Badges (design S0 §8): the check against the current head, the
    // landing, and the installs still waiting.
    let item_source = it.source.trim();
    let head = d.refs.iter().find(|r| {
        r.is_head && (item_source.is_empty() || r.source.eq_ignore_ascii_case(item_source))
    });
    let check = match (it.check_rev.is_empty(), head) {
        (true, _) => "none".to_string(),
        (false, Some(h)) if !h.revision.eq_ignore_ascii_case(&it.check_rev) => format!(
            "stale (passed at {}, head {})",
            short_sha(&it.check_rev, 12),
            short_sha(&h.revision, 12)
        ),
        (false, _) => format!("passed at {}", short_sha(&it.check_rev, 12)),
    };
    let _ = writeln!(out, "  check: {check}");
    if it.check_rev.is_empty() && !it.state.is_terminal() {
        if item_source.is_empty() {
            out.push_str(
                "  check script: none (set --source and run `agent task config checks set <source> <promoted-name>` on the store host)\n",
            );
        } else if let Some(chk) = &d.registered_check {
            let pin = if chk.sha256.is_empty() {
                String::new()
            } else {
                format!(" (pinned sha256={})", short_sha(&chk.sha256, 12))
            };
            let _ = writeln!(
                out,
                "  check script: {}{pin} — run `agent run --task {} [--dir DIR] {}`",
                clean_line(&chk.name),
                clean_line(&it.id),
                clean_line(&chk.name),
            );
        } else {
            let source = clean_line(item_source);
            let _ = writeln!(
                out,
                "  check script: none registered for {source} (run `agent task config checks set {source} <promoted-name>` on the store host)",
            );
        }
    }
    if !it.landed_rev.is_empty() {
        let _ = writeln!(out, "  landed: {}", short_sha(&it.landed_rev, 12));
        if !it.target_hosts.is_empty() {
            let waiting: Vec<String> = it
                .target_hosts
                .iter()
                .filter(|t| !it.installed_hosts.iter().any(|h| h.eq_ignore_ascii_case(t)))
                .map(|h| clean_line(h))
                .collect();
            let done = it.target_hosts.len() - waiting.len();
            if waiting.is_empty() {
                let _ = writeln!(out, "  installs: {done}/{}", it.target_hosts.len());
            } else {
                let _ = writeln!(
                    out,
                    "  installs: {done}/{} (waiting: {})",
                    it.target_hosts.len(),
                    waiting.join(", ")
                );
                if item_source.is_empty() {
                    out.push_str(
                        "  install check: none (set --source and run `agent task config sources set <source> <dir>` on the store host for automatic install checks)\n",
                    );
                } else if d.registered_source_dir.is_empty() {
                    let source = clean_line(item_source);
                    let _ = writeln!(
                        out,
                        "  install check: no checkout registered for {source} (run `agent task config sources set {source} <dir>` on the store host for automatic install checks)",
                    );
                } else {
                    let _ = writeln!(
                        out,
                        "  install checkout: {}",
                        clean_line(&d.registered_source_dir)
                    );
                }
            }
        }
    }
    if !it.resolution.is_empty() {
        let outcome = it
            .outcome
            .map(|o| format!(" [{}]", o.as_str()))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "  resolution{outcome}: {}",
            clean_inline_multiline(&it.resolution, "    ")
        );
    }
    for l in &it.links {
        let line = if l.task_id == it.id {
            match l.kind {
                agent_bus::TaskLinkKind::Resolves => {
                    format!("resolves {}", clean_line(&l.report_id))
                }
                agent_bus::TaskLinkKind::Duplicate => {
                    format!("duplicate of {}", clean_line(&l.report_id))
                }
            }
        } else {
            match l.kind {
                agent_bus::TaskLinkKind::Resolves => {
                    format!("resolved by {}", clean_line(&l.task_id))
                }
                agent_bus::TaskLinkKind::Duplicate => {
                    format!("duplicated by {}", clean_line(&l.task_id))
                }
            }
        };
        let _ = writeln!(out, "  link: {line}");
    }
    if !it.parent_id.is_empty() {
        let _ = writeln!(out, "  parent: {}", clean_line(&it.parent_id));
    }
    if !it.owner.is_empty() {
        let assigned = if it.assigned_by.is_empty() {
            String::new()
        } else {
            format!(" (assigned by {})", clean_line(&it.assigned_by))
        };
        let _ = writeln!(out, "  owner: {}{assigned}", clean_line(&it.owner));
    }
    if let Some(meter) = agent_fleet::reconcile::format_task_meter(it, agent_bus::time_now()) {
        let _ = writeln!(out, "  {meter}");
    } else if it.budget_secs > 0 {
        let _ = writeln!(
            out,
            "  budget: {}",
            format_duration_short(it.budget_secs as u64)
        );
    }
    if !it.target_hosts.is_empty() {
        let targets: Vec<String> = it.target_hosts.iter().map(|h| clean_line(h)).collect();
        let _ = writeln!(out, "  targets: {}", targets.join(", "));
    }
    if let Some(prev) = it.prev_state {
        let _ = writeln!(out, "  prev_state: {}", prev.as_str());
    }
    if !it.blocked_reason.is_empty() {
        let _ = writeln!(out, "  blocked_reason: {}", clean_line(&it.blocked_reason));
    }
    let _ = writeln!(
        out,
        "  created: {} by {}",
        it.created_at.format_rfc3339_nano(),
        clean_line(&it.created_by)
    );
    if !it.body.is_empty() {
        let _ = writeln!(out, "\n{}", clean_multiline_indented(&it.body, "  "));
    }
    if !d.refs.is_empty() {
        out.push_str("\nRefs:\n");
        for r in &d.refs {
            let head = if r.is_head { "*" } else { " " };
            let rev = short_sha(&r.revision, 12);
            let line = if r.line.is_empty() {
                "-".to_string()
            } else {
                clean_line(&r.line)
            };
            let _ = writeln!(
                out,
                "  {head} {} {} {} published={} verified_on={}  {}",
                clean_line(&r.source),
                line,
                rev,
                if r.published { "yes" } else { "no" },
                clean_line(&r.verified_on),
                clean_line(&r.subject),
            );
        }
    }
    if !d.deps.is_empty() {
        let deps: Vec<String> = d
            .deps
            .iter()
            .map(|dep| clean_line(&dep.depends_on))
            .collect();
        let _ = writeln!(out, "\nDepends on: {}", deps.join(", "));
    }
    if !d.children.is_empty() {
        out.push_str("\nChildren:\n");
        for c in &d.children {
            let _ = writeln!(
                out,
                "  {} [{}] {}",
                clean_line(&c.id),
                c.state.as_str(),
                clean_line(&c.title)
            );
        }
    }
    if !it.target_hosts.is_empty() || !d.installs.is_empty() {
        out.push_str("\nInstalls:\n");
        for target in &it.target_hosts {
            if let Some(inst) = d
                .installs
                .iter()
                .find(|ins| ins.host.eq_ignore_ascii_case(target))
            {
                let rev = short_sha(&inst.build_revision, 12);
                let _ = writeln!(
                    out,
                    "  {}: installed {} ({}) at {}",
                    clean_line(target),
                    rev,
                    inst.source.as_str(),
                    inst.installed_at.format_rfc3339_nano(),
                );
            } else if let Some((_, reason)) = d
                .install_skips
                .iter()
                .find(|(h, _)| h.eq_ignore_ascii_case(target))
            {
                let _ = writeln!(
                    out,
                    "  {}: waiting ({})",
                    clean_line(target),
                    clean_line(reason),
                );
            } else {
                let _ = writeln!(out, "  {}: waiting", clean_line(target));
            }
        }
        for inst in &d.installs {
            if it
                .target_hosts
                .iter()
                .any(|t| t.eq_ignore_ascii_case(&inst.host))
            {
                continue;
            }
            let rev = short_sha(&inst.build_revision, 12);
            let _ = writeln!(
                out,
                "  {}: installed {} ({}) at {} (not a current target)",
                clean_line(&inst.host),
                rev,
                inst.source.as_str(),
                inst.installed_at.format_rfc3339_nano(),
            );
        }
    }
    if !d.artifacts.is_empty() {
        out.push_str("\nArtifacts:\n");
        for a in &d.artifacts {
            let status = if a.cleaned_at.is_zero() {
                "uncleaned"
            } else {
                "cleaned"
            };
            let _ = writeln!(
                out,
                "  #{} [{}] {} on {}: {}",
                a.id,
                status,
                a.kind.as_str(),
                clean_line(&a.host),
                clean_line(&a.ref_value),
            );
        }
    }
    if !d.notes.is_empty() {
        out.push_str("\nNotes:\n");
        for n in &d.notes {
            let _ = writeln!(
                out,
                "  {} [{}] {}: {}",
                n.created_at.format_rfc3339_nano(),
                n.kind.as_str(),
                clean_line(&n.author),
                clean_inline_multiline(&n.body, "    "),
            );
        }
    }
    out
}

fn format_artifact_table(arts: &[TaskArtifact]) -> String {
    let mut out = format!(
        "{:<5} {:<12} {:<10} {:<12} {:<10} {}\n",
        "ID", "ITEM", "KIND", "HOST", "STATUS", "REF"
    );
    for a in arts {
        let status = if a.cleaned_at.is_zero() {
            "uncleaned"
        } else {
            "cleaned"
        };
        let _ = writeln!(
            out,
            "{:<5} {:<12} {:<10} {:<12} {:<10} {}",
            a.id,
            clean_line(&a.item_id),
            a.kind.as_str(),
            clean_line(&a.host),
            status,
            clean_line(&a.ref_value),
        );
    }
    out
}
