//! `agent task update` — field/state updates, revision verification, and `--landed-via`.

use std::str::FromStr as _;

use agent_base::gostd::strconv::quote;
use agent_bus::{
    AnswerProof, TaskAction, TaskArtifactInput, TaskArtifactKind, TaskLandCheck, TaskRefInput,
    TaskReply, TaskState, TaskUpdateRequest,
};
use agent_source::PersonOnly;
use clap::ArgAction;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::root::Ctx;
use crate::cli::task_route::{call_task_op, call_task_op_as, caller_actor, clean_line};
use crate::cli::task_source;

use super::{
    emit_task_meter, if_version, non_empty, parse_cli_budget, parse_cli_outcome, parse_cli_state,
    refresh_capability, short_sha,
};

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
        long = "awaiting-review",
        conflicts_with = "no_awaiting_review",
        help = "Mark this active task as awaiting review (suppresses stale-task alerts)"
    )]
    pub awaiting_review: bool,
    #[arg(
        long = "no-awaiting-review",
        conflicts_with = "awaiting_review",
        help = "Clear awaiting-review status on this task"
    )]
    pub no_awaiting_review: bool,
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

/// Locally verified revision and landing metadata produced before dispatching
/// a `task update` RPC.
struct VerifiedUpdateRefs {
    source_ref: Option<TaskRefInput>,
    land_check: Option<TaskLandCheck>,
}

fn verify_update_refs(
    ctx: &Ctx,
    id: &str,
    args: &UpdateArgs,
    person_refresh: Option<&PersonOnly>,
    landed_via: Option<&str>,
    landed_via_job: Option<i64>,
) -> anyhow::Result<VerifiedUpdateRefs> {
    let mut opened_source = None;
    let mut refreshed = false;
    let source_ref = if !args.revision.trim().is_empty() {
        let src = open_update_source_for(ctx, args, &args.source)?;
        let verified = task_source::verify_revision_ref(
            &src,
            &args.source,
            &args.line,
            &args.revision,
            person_refresh,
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

    let land_check = if let Some(landed_via) = landed_via {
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
        let land_refresh = if refreshed { None } else { person_refresh };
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

    Ok(VerifiedUpdateRefs {
        source_ref,
        land_check,
    })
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

    let VerifiedUpdateRefs {
        source_ref,
        land_check,
    } = verify_update_refs(
        ctx,
        id,
        args,
        person_refresh.as_ref(),
        has_landed_via.then_some(landed_via),
        landed_via_job,
    )?;

    let mut add_artifacts = Vec::with_capacity(args.add_artifact.len());
    for raw in &args.add_artifact {
        add_artifacts.push(parse_artifact_input(raw, &ctx.cfg().host)?);
    }

    let budget_secs = parse_cli_budget(ctx, "budget", &args.budget)?;
    let awaiting_review = if args.awaiting_review {
        Some(true)
    } else if args.no_awaiting_review {
        Some(false)
    } else {
        None
    };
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
        awaiting_review,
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
                return crate::cli::task_outbox::queue_note_if_unreachable(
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
        return ctx.print_json_raw(&item.to_json_string()?);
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
