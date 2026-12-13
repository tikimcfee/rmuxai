//! `agent task` — fleet work items backed by the store host (`docs/TASKS.md` section 3).

use std::fmt::Write as _;
use std::str::FromStr as _;
use std::sync::Arc;

use agent_base::config::{TaskCheckConfig, validate_task_check_entry};
use agent_base::gostd::os;
use agent_base::gostd::strconv::quote;
use agent_fleet::run as job;
use agent_bus::{
    AnswerProof, BatchChildProof, BatchGreenProof, DEFAULT_RPC_TIMEOUT, DecisionAskRequest,
    DecisionKind, DecisionNeeds, LAND_MATCH_BATCH, LAND_MATCH_PATCH_ID, LAND_MATCH_SQUASH_PATCH_ID,
    RpcClient, TaskAction, TaskArtifact, TaskArtifactInput, TaskArtifactKind, TaskArtifactsRequest,
    TaskBlockRequest, TaskCheckReply, TaskClaimRequest, TaskConfigReply,
    TaskConfigSetCheckRequest, TaskConfigSetFloorRequest, TaskConfigSetSourceRequest,
    TaskCreateRequest, TaskDetail, TaskDoneRequest, TaskImportRequest, TaskInstallSource,
    TaskItem, TaskLandCheck, TaskListRequest, TaskReadyRequest, TaskRecordCheckRequest,
    TaskRecordInstallRequest, TaskReply, TaskState, TaskUpdateRequest,
};
use agent_source::{PersonOnly, Source as _};
use anyhow::Context as _;
use clap::ArgAction;
use serde::Serialize;

use super::bus_installs::run_install_check_once;
use super::command::{ArgRule, Def, Doc};
use super::decide::{format_decision_summary_line, parse_decision_option};
use super::flags;
use super::root::Ctx;
use super::task_route::{
    call_task_artifacts, call_task_list, call_task_op, call_task_op_as, call_task_ready,
    caller_actor, clean_inline_multiline, clean_line, clean_multiline_indented,
    is_agent_or_ai_caller, local_holds_task_store, local_verified_host,
};
use super::task_source;

// `agent task`

pub const DOC: Doc = Doc {
    use_line: "task",
    short: "Track fleet work items, verified revision refs, and cleanup artifacts",
    long: r#"Task manages fleet work items stored on the task-store host (usually the
hub) and reached from any linked host over the agent bus.

Items move through: open -> in_progress -> review -> green -> landed ->
installed -> done (with blocked and cancelled). Revision references are
optional: a task without refs moves by state alone. When attached via
`task update --revision`, revisions are verified locally against a checkout on
the caller's host.

The normal way to move a task from `review` to `green` is
`agent run --task <id> [--dir DIR] <check-script>` (running the source's
registered promoted check with no arguments), which samples the revision and
local changes before and after the run and reports the result automatically (or
`agent task check <id> --job <n>` to re-send from a local job record).

Reusable spawn prompt templates moved to `agent brief`."#,
    example: r#"  agent task create "Wall edges phase 4" --source glyph3d-rs --targets laptop
  agent task ready --source glyph3d-rs
  agent task claim hub-t1
  agent task update hub-t1 --source glyph3d-rs --line feat --revision 60c8777e --state review --note "ready"
  agent run --task hub-t1 --dir /srv/glyph3d-rs glyph3d-check
  agent task show hub-t1"#,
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
            record_install_def(),
            block_def(),
            done_def(),
            list_def(),
            ready_def(),
            show_def(),
            super::task_watch::watch_def(),
            super::task_outbox::outbox_def(),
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
    long: r#"Create adds a new work item in state `open` on the task store host.

Dependencies (`--depends`) must already exist and may not form a cycle.
Priority ranges from 0 (highest) to 3 (lowest), defaulting to 2."#,
    example: r#"  agent task create "Wall phase 4: edges" --source glyph3d-rs --targets laptop --json
  agent task create "Takeover fix" --parent hub-t1 --depends hub-t2 --priority 1"#,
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
    let req = TaskCreateRequest {
        title: args.args[0].clone(),
        body: args.body.clone(),
        parent_id: args.parent.clone(),
        depends_on: non_empty(&args.depends),
        source: args.source.clone(),
        owner: args.owner.clone(),
        target_hosts: non_empty(&args.targets),
        priority,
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
    ))
}

// `agent task claim`

pub const CLAIM: Doc = Doc {
    use_line: "claim <id>",
    short: "Atomically claim an open task",
    long: r#"Claim atomically moves an open task to `in_progress` and assigns it to the
calling agent (or `--as <agent@host>`, recording who assigned it). Fails if
already owned by someone else, blocked by an open decision, or waiting on
unsatisfied dependencies."#,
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
        long = "version",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Require the item to be at this version (CAS check)"
    )]
    pub version: i64,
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
    let expected_version = if ctx.changed("version") || args.version > 0 {
        Some(args.version)
    } else {
        None
    };
    let req = TaskClaimRequest {
        id: id.to_string(),
        as_owner: args.as_owner.clone(),
        expected_version,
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
    ))
}

// `agent task update`

pub const UPDATE: Doc = Doc {
    use_line: "update <id>",
    short: "Update a task's state, fields, verified revision ref, deps, or notes",
    long: r#"Update mutates fields or state on a work item and appends a timeline note.

Attaching a revision (`--revision REV`) verifies the revision locally in a
source checkout (`--cwd`, default current directory): short IDs expand to their
canonical revision ID, unknown revisions fail loudly, `--line` must contain the
revision, and `published` is checked against local tracking state with no
network traffic unless a person at an interactive terminal passes `--refresh`
(requires a terminal on stdin; refused for agents and non-interactive callers).

Moving to `--state landed` checks locally whether the task's head revision is
published on the default line (by ancestry containment, per-commit
`git patch-id --stable`, or cumulative squash patch-id). When rewritten history
cannot be matched automatically (for example conflict-resolved cherry-picks or
batch squashes), pass `--landed-via <rev> --note "..."` (with optional
`--job <n>` to record a check job ID in the transition note).

The normal way to move `review -> green` is
`agent run --task <id> [--dir DIR] <check-script>` (or
`agent task check <id> --job <n>` to re-send a finished local job row), running
the source's registered promoted check with no arguments. For a batch child whose
head revision is an ancestor of its parent batch task's checked revision, pass
`--state green --batch <parent-id>` to green it citing the parent's passing
check job. `--state green --no-job --note` remains available only for a person
at an interactive terminal."#,
    example: r#"  agent task update hub-t1 --source glyph3d-rs --line wall-ui --revision 60c8777e --state review --note "ready for review"
  agent task update hub-t2 --state green --batch hub-t1 --cwd /srv/glyph3d-rs
  agent task update hub-t1 --state green --no-job --note "checked manually"
  agent task update hub-t1 --state landed --cwd /srv/glyph3d-rs
  agent task update hub-t1 --state landed --landed-via a1b2c3d4 --note "cherry-picked with conflict resolution"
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
        help = "New state: open, in_progress, review, green, landed, installed, blocked, done, cancelled"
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
        help = "Local source checkout directory for --revision or --state landed (default: current directory, else --source's checkout registered on the store host)"
    )]
    pub cwd: String,
    #[arg(
        long = "refresh",
        alias = "fetch",
        help = "Refresh remote tracking state before verifying --revision or --state landed (requires an interactive terminal; refused for agents)"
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
    #[arg(long = "release", help = "Release ownership (moves in_progress -> open)")]
    pub release: bool,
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
        help = "Published default-line revision that landed a rewritten task (requires --state landed and --note)"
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
        long = "no-job",
        help = "Move review -> green without a passing check (person at a terminal only; requires --note)"
    )]
    pub no_job: bool,
    #[arg(
        long = "batch",
        value_name = "string",
        default_value = "",
        help = "Parent batch task ID whose recorded passing check greens this child (requires --state green)"
    )]
    pub batch: String,
    #[arg(
        long = "version",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Require the item to be at this version (CAS check)"
    )]
    pub version: i64,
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

/// The checkout `task update` verifies `--revision` or `--state landed` in:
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

pub fn run_update(ctx: &Ctx, args: &UpdateArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let landed_via = args.landed_via.trim();
    let has_landed_via = ctx.changed("landed-via") || !landed_via.is_empty();
    let batch_parent_id = args.batch.trim();
    let has_batch = ctx.changed("batch") || !batch_parent_id.is_empty();
    let has_job = ctx.changed("job") || args.job != 0;
    if has_job && !has_landed_via {
        anyhow::bail!(
            "`task update --job` is no longer supported for review -> green (use it with --landed-via, or run `agent run --task {id} [--dir DIR] <check-script>` / `agent task check {id} --job {}` to record check evidence)",
            args.job
        );
    }
    let person_refresh = refresh_capability(ctx, args.refresh)?;
    let state = if !args.state.trim().is_empty() {
        Some(TaskState::from_str(args.state.trim())?)
    } else {
        None
    };

    if has_batch {
        if batch_parent_id.is_empty() {
            anyhow::bail!("--batch cannot be empty");
        }
        if state != Some(TaskState::Green) {
            anyhow::bail!("--batch requires --state green");
        }
        if args.no_job {
            anyhow::bail!("cannot combine --batch with --no-job");
        }
        if has_landed_via {
            anyhow::bail!("cannot combine --batch with --landed-via");
        }
    }

    if has_landed_via {
        if landed_via.is_empty() {
            anyhow::bail!("--landed-via cannot be empty");
        }
        if state != Some(TaskState::Landed) {
            anyhow::bail!("--landed-via requires --state landed");
        }
        if args.note.trim().is_empty() {
            anyhow::bail!("--landed-via requires a non-empty --note");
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

    let batch_parent = if has_batch {
        let parent_reply = call_task_op(
            ctx,
            &args.store,
            Some(batch_parent_id),
            TaskAction::Show {
                id: batch_parent_id.to_string(),
            },
            None,
        )?;
        let TaskReply::Detail(parent_detail) = parent_reply else {
            anyhow::bail!("unexpected task show reply for batch parent {batch_parent_id}: {parent_reply:?}");
        };
        if !matches!(
            parent_detail.item.state,
            TaskState::Green | TaskState::Landed | TaskState::Installed
        ) {
            anyhow::bail!(
                "cannot green {} via batch parent {}: parent state is {:?}, expected green, landed, or installed",
                quote(id),
                quote(&parent_detail.item.id),
                parent_detail.item.state.as_str(),
            );
        }
        let parent_rev = parent_detail.item.green_revision.trim().to_string();
        if parent_rev.is_empty() {
            anyhow::bail!(
                "cannot green {} via batch parent {}: parent has no green_revision recorded",
                quote(id),
                quote(&parent_detail.item.id),
            );
        }
        let parent_source = parent_detail.item.source.trim().to_string();
        if parent_source.is_empty() {
            anyhow::bail!(
                "cannot green {} via batch parent {}: parent has no source set",
                quote(id),
                quote(&parent_detail.item.id),
            );
        }

        let (child_rev, child_url) = if let Some(ref r) = source_ref {
            (r.revision.clone(), r.source_url.clone())
        } else {
            let show_reply = call_task_op(
                ctx,
                &args.store,
                Some(id),
                TaskAction::Show { id: id.to_string() },
                None,
            )?;
            let TaskReply::Detail(detail) = show_reply else {
                anyhow::bail!("unexpected task show reply while verifying --batch: {show_reply:?}");
            };
            let head = detail
                .refs
                .iter()
                .find(|r| r.is_head && r.source.eq_ignore_ascii_case(&parent_source))
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "cannot green {} via batch parent {}: task has no head revision ref for source {parent_source:?} (attach one with --revision REV)",
                        quote(id),
                        quote(&parent_detail.item.id),
                    )
                })?;
            (head.revision.clone(), head.source_url.clone())
        };

        let src = match opened_source.take() {
            Some(s) => s,
            None => open_update_source_for(ctx, args, &parent_source)?,
        };
        let checkout_url = task_source::required_remote_url(&src).unwrap_or_default();
        if !child_url.trim().is_empty()
            && !checkout_url.is_empty()
            && !checkout_url.eq_ignore_ascii_case(child_url.trim())
        {
            anyhow::bail!(
                "checkout {} has source URL {} which does not match task head ref source URL {}",
                quote(&src.root().display().to_string()),
                quote(&checkout_url),
                quote(child_url.trim()),
            );
        }
        if !src.contains(&child_rev, &parent_rev).with_context(|| {
            format!(
                "checking whether child revision {} is an ancestor of batch parent {}'s checked revision {}",
                short_sha(&child_rev, 12),
                parent_detail.item.id,
                short_sha(&parent_rev, 12),
            )
        })? {
            anyhow::bail!(
                "cannot green {} via batch parent {}: child revision {} is not an ancestor of parent checked revision {}",
                quote(id),
                quote(&parent_detail.item.id),
                short_sha(&child_rev, 12),
                short_sha(&parent_rev, 12),
            );
        }
        Some(BatchGreenProof {
            parent_id: parent_detail.item.id,
            parent_revision: parent_rev,
            source_url: if !checkout_url.is_empty() {
                checkout_url
            } else {
                child_url
            },
        })
    } else {
        None
    };

    let land_check = if state == Some(TaskState::Landed) {
        let (revision, expected_source_url, source_for_checkout) = if let Some(ref r) = source_ref {
            let src_name = if args.source.trim().is_empty() {
                r.source.clone()
            } else {
                args.source.clone()
            };
            (r.revision.clone(), r.source_url.clone(), src_name)
        } else {
            let show_reply = call_task_op(
                ctx,
                &args.store,
                Some(id),
                TaskAction::Show { id: id.to_string() },
                None,
            )?;
            let TaskReply::Detail(detail) = show_reply else {
                anyhow::bail!("unexpected task show reply while checking landed: {show_reply:?}");
            };
            let item_source = detail.item.source.trim();
            let (rev, url) = detail
                .refs
                .iter()
                .find(|r| {
                    r.is_head
                        && !item_source.is_empty()
                        && r.source.eq_ignore_ascii_case(item_source)
                })
                .or_else(|| {
                    detail
                        .refs
                        .iter()
                        .find(|r| r.is_head && item_source.is_empty())
                })
                .map(|r| (r.revision.clone(), r.source_url.clone()))
                .ok_or_else(|| {
                    if item_source.is_empty() {
                        anyhow::anyhow!(
                            "cannot mark {} landed: task has no head revision ref (attach one with --revision REV)",
                            quote(id)
                        )
                    } else {
                        anyhow::anyhow!(
                            "cannot mark {} landed: task has no head revision ref for source {item_source:?} (attach one with --revision REV)",
                            quote(id)
                        )
                    }
                })?;
            let src_name = if args.source.trim().is_empty() {
                item_source.to_string()
            } else {
                args.source.clone()
            };
            (rev, url, src_name)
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
        if has_landed_via {
            Some(task_source::verify_landed_via(
                &src,
                landed_via,
                &expected_source_url,
                land_refresh,
                landed_via_job,
            )?)
        } else {
            Some(task_source::verify_landed(
                &src,
                &revision,
                &expected_source_url,
                land_refresh,
            )?)
        }
    } else {
        None
    };

    let mut add_artifacts = Vec::with_capacity(args.add_artifact.len());
    for raw in &args.add_artifact {
        add_artifacts.push(parse_artifact_input(raw, &ctx.cfg().host)?);
    }

    let sent_landed_revision = land_check
        .as_ref()
        .map(|lc| lc.landed_revision.clone())
        .unwrap_or_default();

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
        job_id: None,
        no_job: args.no_job,
        batch_parent,
        land_check,
        note: args.note.clone(),
        expected_version: (ctx.changed("version") || args.version > 0).then_some(args.version),
        ..Default::default()
    };

    let targets_edited = ctx.changed("targets") || !args.targets.is_empty();
    let reply = if (state == Some(TaskState::Green) && args.no_job) || targets_edited {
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
        call_task_op(
            ctx,
            &args.store,
            Some(id),
            TaskAction::Update(Box::new(req)),
            None,
        )?
    };
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task update reply: {reply:?}");
    };
    if !sent_landed_revision.is_empty()
        && !sent_landed_revision.eq_ignore_ascii_case(&item.green_revision)
        && item.landed_revision.is_empty()
    {
        let _ = writeln!(
            ctx.err(),
            "warning: store host did not persist landed_revision {} (older store host: upgrade it so install checks track rewritten landings)",
            short_sha(&sent_landed_revision, 12),
        );
    }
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
    ))
}

/// Refuses a source name `--revision` inferred (no `--source`) when the task
/// names another source, refs or not, so a checkout whose folder names
/// something else never attaches a ref the task's check skips.
fn check_inferred_source(
    ctx: &Ctx,
    store: &str,
    id: &str,
    inferred: &str,
) -> anyhow::Result<()> {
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

The store moves `review -> green` (recording `green_revision`) only when the
job ran the source's registered promoted check script by name with no arguments,
exited 0, had no local changes (`local_changes == 0`), matched the task's head
revision, and the task is in `review`; otherwise it records a `check` note and
leaves the state unchanged. When a parent batch task moves `review -> green`,
every direct `review` child for the same source whose head revision is an
ancestor of the checked revision moves `review -> green` with it."#,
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
        anyhow::bail!("job {job_id} is still running; wait for it to finish before recording its check");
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
        collect_batch_child_proofs(
            ctx,
            &args.store,
            id,
            &j.source_dir,
            &j.revision,
        )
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
        ..Default::default()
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
    if rep.moved_to_green {
        let batch_summary = format_batch_check_summary(&rep);
        ctx.write_out(&format!(
            "Recorded check for task {} (job {}: moved review -> green, v{}){batch_summary}.\n",
            clean_line(&rep.item.id),
            job_id,
            rep.item.version,
        ))
    } else {
        ctx.write_out(&format!(
            "Recorded check note on task {} (job {}, stayed {}: {}).\n",
            clean_line(&rep.item.id),
            job_id,
            rep.item.state.as_str(),
            clean_line(&rep.reason),
        ))
    }
}

/// Scans direct `review` children of `parent_id` and returns verified
/// `BatchChildProof` entries for those whose head revision is an ancestor of
/// `checked_rev` inside `source_dir`.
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
            state: Some(TaskState::Review),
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
            r.is_head
                && !item_source.is_empty()
                && r.source.eq_ignore_ascii_case(item_source)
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

/// Formats a human-readable suffix describing any batch children greened or
/// skipped alongside a parent check.
pub(crate) fn format_batch_check_summary(rep: &TaskCheckReply) -> String {
    let mut parts = Vec::new();
    if !rep.batch_greened.is_empty() {
        let ids: Vec<String> = rep
            .batch_greened
            .iter()
            .map(|c| clean_line(&c.id))
            .collect();
        parts.push(format!(
            "+ {} batch {}: {}",
            rep.batch_greened.len(),
            if rep.batch_greened.len() == 1 {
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
    short: "Move green tasks whose revisions are published on the default line to landed",
    long: r#"Land-check inspects a local checkout of `<source>` (`--dir`, default current
directory) and finds every `green` task for `<source>` whose `green_revision`
has landed on the published default line — by direct ancestry containment,
per-commit `git patch-id --stable` (cherry-pick or rebase), or cumulative
squash patch-id (`merge-base..green_revision`), bounded by the task's base.

Each matched task is moved `green -> landed` with its land check (one store
call per task). When a parent batch task lands (including via squash patch-id),
any green direct child whose `green_revision` is an ancestor of the parent's
`green_revision` lands with it, inheriting the parent's `landed_revision`.
Partially matched tasks, unmatched tasks, or tasks missing a `green_revision`
are left in `green` with the reason printed (use
`agent task update <id> --state landed --landed-via <rev> --note "..."` when
conflict resolution changed the diff).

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
        help = "Source name whose green tasks should be checked for landing"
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
struct LandCheckSummary {
    source: String,
    published_line: String,
    published_tip: String,
    landed: Vec<LandCheckLanded>,
    left: Vec<LandCheckLeft>,
}

pub fn land_check_def() -> Def {
    leaf!(LAND_CHECK, LandCheckArgs, run_land_check)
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

    let items = call_task_list(
        ctx,
        &args.store,
        TaskListRequest {
            state: Some(TaskState::Green),
            source: source.to_string(),
            ..Default::default()
        },
    )?;

    struct MatchedCandidate {
        id: String,
        parent_id: String,
        version: i64,
        revision: String,
        match_kind: &'static str,
        landed_revision: String,
        batch_parent: String,
    }
    struct UnmatchedChild {
        left_index: usize,
        id: String,
        version: i64,
        parent_id: String,
        revision: String,
    }

    let mut landed = Vec::new();
    let mut left = Vec::new();
    let mut matched_candidates: Vec<MatchedCandidate> = Vec::new();
    let mut unmatched_children: Vec<UnmatchedChild> = Vec::new();
    let mut patch_cache = task_source::PatchIdCache::default();
    let mut warned_older_store = false;

    for item in items {
        let rev = item.green_revision.trim().to_string();
        if rev.is_empty() {
            left.push(LandCheckLeft {
                id: item.id,
                revision: String::new(),
                reason: "no green_revision recorded".to_string(),
            });
            continue;
        }
        // Tie the `--dir` checkout to the task's head ref `source_url` before
        // checking containment or calling Update.
        let head_source_url = match call_task_op(
            ctx,
            &args.store,
            Some(&item.id),
            TaskAction::Show {
                id: item.id.clone(),
            },
            None,
        ) {
            Ok(TaskReply::Detail(detail)) => {
                let item_source = detail.item.source.trim();
                let head_ref = detail
                    .refs
                    .iter()
                    .find(|r| {
                        r.is_head
                            && !item_source.is_empty()
                            && r.source.eq_ignore_ascii_case(item_source)
                    })
                    .or_else(|| {
                        detail
                            .refs
                            .iter()
                            .find(|r| r.is_head && item_source.is_empty())
                    });
                match head_ref {
                    Some(r) => r.source_url.trim().to_string(),
                    None => {
                        left.push(LandCheckLeft {
                            id: item.id,
                            revision: rev,
                            reason: format!("task has no head revision ref for source {source:?}"),
                        });
                        continue;
                    }
                }
            }
            Ok(other) => {
                left.push(LandCheckLeft {
                    id: item.id,
                    revision: rev,
                    reason: format!("unexpected task show reply: {other:?}"),
                });
                continue;
            }
            Err(e) => {
                left.push(LandCheckLeft {
                    id: item.id,
                    revision: rev,
                    reason: format!("{e:#}"),
                });
                continue;
            }
        };
        if head_source_url.is_empty() {
            left.push(LandCheckLeft {
                id: item.id,
                revision: rev,
                reason: "head revision ref has no source_url (re-attach from a checkout with a configured remote)".to_string(),
            });
            continue;
        }
        if !checkout_url.eq_ignore_ascii_case(&head_source_url) {
            left.push(LandCheckLeft {
                id: item.id,
                revision: rev,
                reason: format!(
                    "checkout source URL {} does not match task head ref source URL {}",
                    quote(&checkout_url),
                    quote(&head_source_url),
                ),
            });
            continue;
        }
        match task_source::probe_landed_on_line(&src, &rev, &published_line, &mut patch_cache) {
            Ok(task_source::LandProbeOutcome::Matched {
                match_kind,
                landed_revision,
            }) => {
                matched_candidates.push(MatchedCandidate {
                    id: item.id,
                    parent_id: item.parent_id.trim().to_string(),
                    version: item.version,
                    revision: rev,
                    match_kind,
                    landed_revision,
                    batch_parent: String::new(),
                });
            }
            Ok(task_source::LandProbeOutcome::NotMatched { reason }) => {
                let left_index = left.len();
                let parent_id = item.parent_id.trim().to_string();
                let item_id = item.id.clone();
                let version = item.version;
                left.push(LandCheckLeft {
                    id: item.id,
                    revision: rev.clone(),
                    reason,
                });
                if !parent_id.is_empty() {
                    unmatched_children.push(UnmatchedChild {
                        left_index,
                        id: item_id,
                        version,
                        parent_id,
                        revision: rev,
                    });
                }
            }
            Err(e) => {
                left.push(LandCheckLeft {
                    id: item.id,
                    revision: rev,
                    reason: format!("{e:#}"),
                });
            }
        }
    }

    // Batch landing propagation: if a green direct child did not match
    // directly (for example when its parent batch branch was squash-merged
    // onto the published line), check whether its parent matched in this run
    // or is already landed/installed for the same source URL and its
    // `green_revision` is an ancestor of the parent's `green_revision`.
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
        let mut fetched_parents: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut promoted_left_indices: std::collections::HashSet<usize> =
            std::collections::HashSet::new();
        for child in unmatched_children {
            if !landed_parents.contains_key(&child.parent_id)
                && fetched_parents.insert(child.parent_id.clone())
                && let Ok(TaskReply::Detail(pdetail)) = call_task_op(
                    ctx,
                    &args.store,
                    Some(&child.parent_id),
                    TaskAction::Show {
                        id: child.parent_id.clone(),
                    },
                    None,
                )
                && matches!(pdetail.item.state, TaskState::Landed | TaskState::Installed)
                && pdetail.item.source.eq_ignore_ascii_case(source)
                && !pdetail.item.green_revision.trim().is_empty()
            {
                let p_url = pdetail
                    .refs
                    .iter()
                    .find(|r| r.is_head && r.source.eq_ignore_ascii_case(source))
                    .map(|r| r.source_url.trim().to_string())
                    .unwrap_or_default();
                if p_url.is_empty() || checkout_url.eq_ignore_ascii_case(&p_url) {
                    landed_parents.insert(
                        pdetail.item.id.clone(),
                        (
                            pdetail.item.green_revision.clone(),
                            pdetail.item.effective_landed_revision().to_string(),
                        ),
                    );
                }
            }
            if let Some((parent_green, parent_eff_landed)) = landed_parents.get(&child.parent_id)
                && !parent_eff_landed.is_empty()
                && src.contains(&child.revision, parent_green).unwrap_or(false)
            {
                promoted_left_indices.insert(child.left_index);
                matched_candidates.push(MatchedCandidate {
                    id: child.id,
                    parent_id: child.parent_id.clone(),
                    version: child.version,
                    revision: child.revision,
                    match_kind: LAND_MATCH_BATCH,
                    landed_revision: parent_eff_landed.clone(),
                    batch_parent: child.parent_id,
                });
            }
        }
        if !promoted_left_indices.is_empty() {
            let mut idx = 0usize;
            left.retain(|_| {
                let keep = !promoted_left_indices.contains(&idx);
                idx += 1;
                keep
            });
        }
    }

    // If a direct child matched the exact same rewritten published revision as
    // its batch parent (e.g., a single-child non-FF merge batch squash-merged
    // onto `main`, where `main..parent` and `main..child` have identical diff
    // and patch-id) and the child's green_revision is an ancestor of the
    // parent's green_revision, land the child via `LAND_MATCH_BATCH` rather
    // than treating parent + child as an ambiguous patch-id collision.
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
            && let Some((parent_green, parent_eff_landed)) = matched_by_id.get(&cand.parent_id)
            && !parent_eff_landed.is_empty()
            && cand.landed_revision.eq_ignore_ascii_case(parent_eff_landed)
            && src.contains(&cand.revision, parent_green).unwrap_or(false)
        {
            cand.match_kind = LAND_MATCH_BATCH;
            cand.batch_parent = cand.parent_id.clone();
            cand.landed_revision = parent_eff_landed.clone();
        }
    }

    // If two or more green tasks with distinct `green_revision`s match the
    // exact same rewritten published revision by patch-id/squash, refuse to guess
    // which one landed and leave them in `green` with an actionable message.
    // Batch children intentionally share their parent's `landed_revision`.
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

    // Land parents / direct matches BEFORE batch children so the store sees
    // the parent in `landed` when validating each child's `LAND_MATCH_BATCH`.
    matched_candidates.sort_by_key(|c| usize::from(c.match_kind == LAND_MATCH_BATCH));

    let mut ambiguous_ids: std::collections::HashSet<String> = std::collections::HashSet::new();
    for cand in matched_candidates {
        if matches!(
            cand.match_kind,
            LAND_MATCH_PATCH_ID | LAND_MATCH_SQUASH_PATCH_ID
        ) && !cand.landed_revision.is_empty()
            && let Some(claimants) = claims_by_landed.get(&cand.landed_revision.to_ascii_lowercase())
        {
            let distinct_green_revs: std::collections::BTreeSet<&str> =
                claimants.iter().map(|(_, r)| r.as_str()).collect();
            if distinct_green_revs.len() > 1 {
                let ids: Vec<&str> = claimants.iter().map(|(id, _)| id.as_str()).collect();
                ambiguous_ids.insert(cand.id.clone());
                left.push(LandCheckLeft {
                    id: cand.id,
                    revision: cand.revision,
                    reason: format!(
                        "ambiguous patch-id match: published revision {} matches multiple green tasks ({}) — verify and land explicitly with --landed-via {} --note \"...\"",
                        short_sha(&cand.landed_revision, 12),
                        ids.join(", "),
                        short_sha(&cand.landed_revision, 12),
                    ),
                });
                continue;
            }
        }
        if cand.match_kind == LAND_MATCH_BATCH && ambiguous_ids.contains(&cand.batch_parent) {
            left.push(LandCheckLeft {
                id: cand.id,
                revision: cand.revision,
                reason: format!(
                    "batch parent {} was left in green due to ambiguous patch-id match",
                    cand.batch_parent,
                ),
            });
            continue;
        }

        let req = TaskUpdateRequest {
            id: cand.id.clone(),
            state: Some(TaskState::Landed),
            land_check: Some(TaskLandCheck {
                published_line: published_line.name.clone(),
                published_tip: published_line.tip.clone(),
                source_url: checkout_url.clone(),
                match_kind: cand.match_kind.to_string(),
                landed_revision: cand.landed_revision.clone(),
                check_job_id: None,
                batch_parent: cand.batch_parent.clone(),
            }),
            expected_version: Some(cand.version),
            ..Default::default()
        };
        match call_task_op(
            ctx,
            &args.store,
            Some(&cand.id),
            TaskAction::Update(Box::new(req)),
            None,
        ) {
            Ok(TaskReply::Item(updated)) => {
                if !warned_older_store
                    && !cand.landed_revision.is_empty()
                    && !cand.landed_revision.eq_ignore_ascii_case(&cand.revision)
                    && updated.landed_revision.is_empty()
                {
                    warned_older_store = true;
                    let _ = writeln!(
                        ctx.err(),
                        "warning: store host did not persist landed_revision (older store host: upgrade it so install checks track rewritten landings)",
                    );
                }
                landed.push(LandCheckLanded {
                    id: updated.id,
                    revision: cand.revision,
                    match_kind: cand.match_kind.to_string(),
                    landed_revision: cand.landed_revision,
                    version: updated.version,
                });
            }
            Ok(other) => {
                left.push(LandCheckLeft {
                    id: cand.id,
                    revision: cand.revision,
                    reason: format!("unexpected task update reply: {other:?}"),
                });
            }
            Err(e) => {
                left.push(LandCheckLeft {
                    id: cand.id,
                    revision: cand.revision,
                    reason: format!("{e:#}"),
                });
            }
        }
    }

    let summary = LandCheckSummary {
        source: source.to_string(),
        published_line: published_line.name.clone(),
        published_tip: published_line.tip.clone(),
        landed,
        left,
    };
    if args.json {
        return ctx.print_json(&summary);
    }

    let mut out = format!(
        "Land check for {} against {} (tip {}): {} landed, {} left.\n",
        clean_line(&summary.source),
        clean_line(&summary.published_line),
        short_sha(&summary.published_tip, 12),
        summary.landed.len(),
        summary.left.len(),
    );
    for l in &summary.landed {
        if l.landed_revision.is_empty() {
            let _ = writeln!(
                out,
                "  landed {} ({}, v{})",
                clean_line(&l.id),
                short_sha(&l.revision, 12),
                l.version,
            );
        } else {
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
task's `landed_revision` (or `green_revision`) on the store host's registered
checkout, and records verified installs (or skip notes)."#,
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
    let item_id = args.args.first().map(|s| s.trim()).filter(|s| !s.is_empty());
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
default current directory) that `--revision` contains the task's
`landed_revision` (or `green_revision`), then records an install row for
`--host` on the task store (recording the caller's verified host as
`checked_on`).

Refuses if no local checkout is available, if `--revision` has local changes, or
if `--revision` does not contain the task's `landed_revision` (or
`green_revision`). When every host in `target_hosts` has an install row, the
store moves the task `landed -> installed`. Recording an install on a parent
batch task also propagates to any landed direct child targeting `--host` whose
landed revision is an ancestor of `--revision` (listing propagated and skipped
children)."#,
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
    let target_rev = detail.item.effective_landed_revision();
    if target_rev.is_empty() {
        anyhow::bail!(
            "cannot record install on {}: task has no green_revision (re-land the task with a verified green revision first)",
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
    let build_revision = task_source::verify_install_containment(
        &src,
        target_rev,
        &head_ref.source_url,
        rev_input,
    )?;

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

    // Auto-propagate parent `record-install` to direct `landed` children
    // targeting `host` whose effective landed revision is an ancestor of
    // `build_revision` in the verified checkout.
    let mut propagated_children: Vec<TaskItem> = Vec::new();
    let mut skipped_children: Vec<(String, String)> = Vec::new();
    if let Ok(children) = call_task_list(
        ctx,
        &args.store,
        TaskListRequest {
            state: Some(TaskState::Landed),
            source: item_source.to_string(),
            parent_id: item.id.clone(),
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
            let child_target_rev = cdetail.item.effective_landed_revision();
            if child_target_rev.is_empty() {
                skipped_children.push((child.id, "no landed/green revision recorded".to_string()));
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
                    .map(|c| format!("{} ({}, v{})", clean_line(&c.id), c.state.as_str(), c.version))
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
            .map(|c| format!("{} ({}, v{})", clean_line(&c.id), c.state.as_str(), c.version))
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
    short: "Move a task to blocked (with a reason, decision, or inline question)",
    long: r#"Block moves an active task to `blocked`, recording its previous state.

Pass `--reason "..."` for a manual block, `--decision <did>` to link an
existing open decision, or `--ask "<question>"` to open a new blocking
decision atomically (the task auto-unblocks once all its blocking decisions
are answered)."#,
    example: r#"  agent task block hub-t1 --reason "waiting on upstream release"
  agent task block hub-t1 --ask "Ship phase 4 edges first?" --opt "A:Edges first" --opt "B:Fold first" --rec "A""#,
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
        long = "decision",
        value_name = "string",
        default_value = "",
        help = "Existing open decision ID blocking this task"
    )]
    pub decision: String,
    #[arg(
        long = "ask",
        value_name = "string",
        default_value = "",
        help = "Open a new blocking decision inline with this question"
    )]
    pub ask: String,
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "design",
        help = "Decision kind for --ask: design, install, push, delete"
    )]
    pub kind: String,
    #[arg(
        long = "needs",
        value_name = "string",
        default_value = "",
        help = "Minimum trust level for --ask: relay or person"
    )]
    pub needs: String,
    #[arg(
        long = "opt",
        value_name = "stringArray",
        action = ArgAction::Append,
        help = "Selectable option for --ask as KEY:label (or KEY:label|detail); repeatable"
    )]
    pub opt: Vec<String>,
    #[arg(
        long = "rec",
        value_name = "string",
        default_value = "",
        help = "Recommendation for --ask"
    )]
    pub rec: String,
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
    let has_ask = !args.ask.trim().is_empty();
    if has_ask && !args.decision.trim().is_empty() {
        anyhow::bail!("cannot pass both --ask and --decision");
    }
    if !has_ask
        && (!args.opt.is_empty()
            || !args.rec.trim().is_empty()
            || !args.needs.trim().is_empty()
            || ctx.changed("kind"))
    {
        anyhow::bail!("--kind, --needs, --opt, and --rec only apply with --ask");
    }

    let ask = if has_ask {
        let kind = DecisionKind::from_str(args.kind.trim())?;
        let needs = if args.needs.trim().is_empty() {
            None
        } else {
            Some(DecisionNeeds::from_str(args.needs.trim())?)
        };
        let mut options = Vec::with_capacity(args.opt.len());
        for raw in &args.opt {
            options.push(parse_decision_option(raw)?);
        }
        Some(DecisionAskRequest {
            item_id: id.to_string(),
            kind,
            needs,
            blocking: true,
            question: args.ask.clone(),
            options,
            recommendation: args.rec.clone(),
        })
    } else {
        None
    };

    let req = TaskBlockRequest {
        id: id.to_string(),
        reason: args.reason.clone(),
        decision_id: args.decision.trim().to_string(),
        ask,
        ..Default::default()
    };
    let reply = call_task_op(ctx, &args.store, Some(id), TaskAction::Block(req), None)?;
    let TaskReply::Blocked(b) = reply else {
        anyhow::bail!("unexpected task block reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&b);
    }
    if !b.decision_id.is_empty() {
        let needs = b
            .needs
            .map(|n| format!(", needs {}", n.as_str()))
            .unwrap_or_default();
        return ctx.write_out(&format!(
            "Blocked task {} on decision {}{needs}.\n",
            clean_line(&b.item_id),
            clean_line(&b.decision_id),
        ));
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
    short: "Mark a task done",
    long: r#"Done closes a task with no revision refs or target hosts (from `in_progress`,
`review`, or `green`), a landed task with no target hosts, or an installed task
after artifact cleanup. Refuses if open blocking decisions or unlanded revision
refs exist unless `--force-reason` is provided."#,
    example: r#"  agent task done hub-t4 --note "Pruned merged checkouts and cleaned up helpers""#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct DoneArgs {
    #[arg(
        long = "note",
        value_name = "string",
        default_value = "",
        help = "Closing note"
    )]
    pub note: String,
    #[arg(
        long = "force-reason",
        value_name = "string",
        default_value = "",
        help = "Override open blocking decisions or unlanded refs with an explicit reason"
    )]
    pub force_reason: String,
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
        note: args.note.clone(),
        force_reason: args.force_reason.clone(),
        ..Default::default()
    };
    let reply = call_task_op(ctx, &args.store, Some(id), TaskAction::Done(req), None)?;
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task done reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&item);
    }
    ctx.write_out(&format!(
        "Closed task {} ({}, v{}).\n",
        clean_line(&item.id),
        item.state.as_str(),
        item.version,
    ))
}

// `agent task list`

pub const LIST: Doc = Doc {
    use_line: "list",
    short: "List fleet work items",
    long: "List prints non-terminal fleet tasks by default (pass `--all` to include done and cancelled).",
    example: r#"  agent task list
  agent task list --source glyph3d-rs --state review --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ListArgs {
    #[arg(
        long = "state",
        value_name = "string",
        default_value = "",
        help = "Filter by state"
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
    let state = if args.state.trim().is_empty() {
        None
    } else {
        Some(TaskState::from_str(args.state.trim())?)
    };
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
    let show_waiting = state == Some(TaskState::Landed)
        || items
            .iter()
            .any(|it| it.state == TaskState::Landed && !it.target_hosts.is_empty());
    ctx.write_out(&format_task_table_with(&items, show_waiting))
}

// `agent task ready`

pub const READY: Doc = Doc {
    use_line: "ready",
    short: "List open, unblocked, dependency-satisfied tasks ready to claim",
    long: "Ready lists unclaimed `open` tasks with zero open blocking decisions and all dependencies satisfied, sorted by priority then creation time.",
    example: r#"  agent task ready
  agent task ready --source glyph3d-rs --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ReadyArgs {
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
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or all active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print ready tasks as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn ready_def() -> Def {
    leaf!(READY, ReadyArgs, run_ready)
}

pub fn run_ready(ctx: &Ctx, args: &ReadyArgs) -> anyhow::Result<()> {
    let req = TaskReadyRequest {
        source: args.source.clone(),
        parent_id: args.parent.clone(),
    };
    let items = call_task_ready(ctx, &args.store, req)?;
    if args.json {
        return ctx.print_json(&items);
    }
    if items.is_empty() {
        return ctx.write_out("No ready tasks.\n");
    }
    ctx.write_out(&format_task_table(&items))
}

// `agent task show`

pub const SHOW: Doc = Doc {
    use_line: "show <id>",
    short: "Show full detail for a task",
    long: "Show prints a task's metadata, revision refs, dependencies, children, linked decisions (with trust provenance), installs, artifacts, and notes timeline.",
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
        help = "Only artifacts on landed, installed, or done tasks"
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
        let target_id = args.args.first().map(|s| s.trim()).filter(|s| !s.is_empty());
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
    short: "Export all tasks and decisions as JSONL",
    long: "Export dumps the store's metadata, tasks, refs, deps, notes, installs, artifacts, decisions, and decision notes as JSONL (for backups, hub moves, or dream reads).",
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
    short: "Import tasks and decisions from a JSONL snapshot on the store host",
    long: "Import loads a JSONL snapshot produced by `agent task export` into this host's store (refused from remote callers; validates IDs, prefixes, hashes, and decision trust rules).",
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
        "Imported {} tasks, {} decisions, {} refs, {} notes, {} artifacts{prefixes}.\n",
        imp.items, imp.decisions, imp.refs, imp.notes, imp.artifacts,
    ))
}

// `agent task config`

pub const CONFIG: Doc = Doc {
    use_line: "config",
    short: "Inspect or update task store checks, source checkouts, and decision floors",
    long: r#"Config manages the task store's registered promoted checks (`checks set` /
`checks rm`), store-host source checkouts (`sources set` / `sources rm`), and
per-kind decision floors (`floors set`), persisted in `task_meta` on the store
host (falling back to app config values for checks and floors only when
`task_meta` has none).

Mutations (`checks set`, `checks rm`, `sources set`, `sources rm`, `floors set`)
are local to the store host only and refused over the bus from remote callers."#,
    example: r#"  agent task config show
  agent task config checks set rmuxai rmuxai-check --pin
  agent task config checks rm rmuxai
  agent task config sources set rmuxai /srv/rmuxai
  agent task config sources rm rmuxai
  agent task config floors set install person"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn config_def() -> Def {
    Def::group(
        &CONFIG,
        vec![
            config_show_def(),
            config_checks_def(),
            config_sources_def(),
            config_floors_def(),
        ],
    )
}

pub const CONFIG_SHOW: Doc = Doc {
    use_line: "show",
    short: "Show registered checks, source checkouts, and decision floors on the task store",
    long: "Show prints the task store's effective registered promoted checks (and any pinned sha256), store-host source checkouts, and per-kind decision floors.",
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
    long: "Checks manages the source -> promoted-script registry in `task_meta` on the store host. Registering a check lets `agent run --task` move `review -> green` for that source.",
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
`<source>` from `review` to `green` (stored in `task_meta`, store host only).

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
    leaf!(CONFIG_CHECKS_SET, ConfigChecksSetArgs, run_config_checks_set)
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
    long: "Rm removes `<source>` from the task store's registered checks (store host only). Without a registered check, check-driven `review -> green` is disabled for that source.",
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
    leaf!(CONFIG_SOURCES_RM, ConfigSourcesRmArgs, run_config_sources_rm)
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

pub const CONFIG_FLOORS: Doc = Doc {
    use_line: "floors",
    short: "Set per-kind decision trust floors on the store host",
    long: "Floors manages minimum decision trust floors (`relay` or `person`) per decision kind (`design`, `install`, `push`, `delete`) in `task_meta` on the store host.",
    example: "  agent task config floors set install person",
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn config_floors_def() -> Def {
    Def::group(&CONFIG_FLOORS, vec![config_floors_set_def()])
}

pub const CONFIG_FLOORS_SET: Doc = Doc {
    use_line: "set <kind> <floor>",
    short: "Set the minimum trust floor (relay or person) for a decision kind",
    long: "Set records the minimum decision floor (`relay` or `person`; `signed` is refused because no signing is configured) for `<kind>` (`design`, `install`, `push`, or `delete`) in `task_meta` on the store host.",
    example: r#"  agent task config floors set install person
  agent task config floors set push relay"#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigFloorsSetArgs {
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

pub fn config_floors_set_def() -> Def {
    leaf!(CONFIG_FLOORS_SET, ConfigFloorsSetArgs, run_config_floors_set)
}

pub fn run_config_floors_set(ctx: &Ctx, args: &ConfigFloorsSetArgs) -> anyhow::Result<()> {
    let kind = DecisionKind::from_str(args.args[0].trim())?;
    let floor = DecisionNeeds::from_str(args.args[1].trim())?;
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigSetFloor(TaskConfigSetFloorRequest { kind, floor }),
        None,
    )?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format!(
        "Set decision floor for {} to {} (on {}).\n",
        kind.as_str(),
        floor.as_str(),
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
    out.push_str("  floors:\n");
    let _ = writeln!(out, "    design:  {}", cfg.floors.design.as_str());
    let _ = writeln!(out, "    install: {}", cfg.floors.install.as_str());
    let _ = writeln!(out, "    push:    {}", cfg.floors.push.as_str());
    let _ = writeln!(out, "    delete:  {}", cfg.floors.delete.as_str());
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

pub(crate) fn format_task_table(items: &[TaskItem]) -> String {
    let show_waiting = items
        .iter()
        .any(|it| it.state == TaskState::Landed && !it.target_hosts.is_empty());
    format_task_table_with(items, show_waiting)
}

pub(crate) fn format_task_table_with(items: &[TaskItem], show_waiting: bool) -> String {
    let mut out = if show_waiting {
        format!(
            "{:<12} {:<12} {:<3} {:<18} {:<14} {:<14} {}\n",
            "ID", "STATE", "PRI", "OWNER", "SOURCE", "WAITING", "TITLE"
        )
    } else {
        format!(
            "{:<12} {:<12} {:<3} {:<18} {:<14} {}\n",
            "ID", "STATE", "PRI", "OWNER", "SOURCE", "TITLE"
        )
    };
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
        if show_waiting {
            let waiting = if it.target_hosts.is_empty() {
                "-".to_string()
            } else {
                format!("{}/{} waiting", waiting_target_count(it), it.target_hosts.len())
            };
            let _ = writeln!(
                out,
                "{:<12} {:<12} p{:<2} {:<18} {:<14} {:<14} {}",
                clean_line(&it.id),
                it.state.as_str(),
                it.priority,
                owner,
                source,
                waiting,
                clean_line(&it.title),
            );
        } else {
            let _ = writeln!(
                out,
                "{:<12} {:<12} p{:<2} {:<18} {:<14} {}",
                clean_line(&it.id),
                it.state.as_str(),
                it.priority,
                owner,
                source,
                clean_line(&it.title),
            );
        }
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
    if !it.green_revision.is_empty() {
        let _ = writeln!(out, "  green_revision: {}", clean_line(&it.green_revision));
    }
    if !it.landed_revision.is_empty() {
        let _ = writeln!(
            out,
            "  landed_revision: {}",
            clean_line(&it.landed_revision)
        );
    }
    if it.state == TaskState::Review {
        if it.source.trim().is_empty() {
            out.push_str(
                "  check: none (set --source and run `agent task config checks set <source> <promoted-name>` on the store host)\n",
            );
        } else if let Some(chk) = &d.registered_check {
            let pin = if chk.sha256.is_empty() {
                String::new()
            } else {
                format!(" (pinned sha256={})", short_sha(&chk.sha256, 12))
            };
            let _ = writeln!(
                out,
                "  check: {}{pin} — run `agent run --task {} [--dir DIR] {}`",
                clean_line(&chk.name),
                clean_line(&it.id),
                clean_line(&chk.name),
            );
        } else {
            let source = clean_line(&it.source);
            let _ = writeln!(
                out,
                "  check: none registered for {source} (run `agent task config checks set {source} <promoted-name>` on the store host)",
            );
        }
    }
    if it.state == TaskState::Landed && !it.target_hosts.is_empty() {
        if it.source.trim().is_empty() {
            out.push_str(
                "  install check: none (set --source and run `agent task config sources set <source> <dir>` on the store host for automatic install checks)\n",
            );
        } else if d.registered_source_dir.is_empty() {
            let source = clean_line(&it.source);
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
    if !d.decisions.is_empty() {
        out.push_str("\nDecisions:\n");
        for dec in &d.decisions {
            let _ = writeln!(out, "  {}", format_decision_summary_line(dec));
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
