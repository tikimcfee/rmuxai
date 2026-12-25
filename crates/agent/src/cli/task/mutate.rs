//! Simple single-task mutation commands: `create`, `claim`, `block`, `done`, `note`.

use agent_bus::{
    TaskAction, TaskBlockRequest, TaskClaimRequest, TaskCreateRequest, TaskDoneRequest, TaskReply,
    TaskUpdateRequest,
};
use clap::ArgAction;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::root::Ctx;
use crate::cli::task_route::{call_task_op, clean_line};

use super::{emit_task_meter, if_version, non_empty, parse_cli_budget, parse_cli_outcome};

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
    crate::cli::index::print_seen_before(ctx, &item.title, &item.error_signature, &item.id);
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
    example: r#"  agent task done hub-t4 --resolution "pruned merged checkouts (disk-sweep --apply)"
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
            return crate::cli::task_outbox::queue_note_if_unreachable(
                ctx, id, &note, err, args.json,
            );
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
