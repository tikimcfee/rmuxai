//! Task briefing and cleanup-artifact helpers for `agent spawn`, `agent revive`,
//! and `agent cleanup` (`docs/TASKS.md` sections 8.4–8.5).
//!
//! All task-store access flows through the 1c routing in `task_route` (direct on
//! the store host, over the bus via `OP_TASKS` elsewhere) under a single bounded
//! overall budget. All artifact kinds reference [`TaskArtifactKind`] enum
//! variants directly, never string literals.

use std::collections::HashSet;
use std::path::Path;
use std::time::{Duration, Instant};

use agent_bus::{
    Decision, DecisionListRequest, DecisionStatus, SpawnTaskStatus, TaskAction, TaskArtifactInput,
    TaskArtifactKind, TaskDetail, TaskListRequest, TaskMarkArtifactsCleanedRequest, TaskReply,
    TaskState, TaskUpdateRequest, Time as BusTime, validate_task_id,
};
use agent_service::{
    AssignedWorkBrief, BriefContext, MAX_BRIEF_TASKS, SpawnBriefOutput, SpawnRegisterOutput,
    format_assigned_work,
};
use agent_store::Agent;

use super::root::Ctx;
use super::task_route::{
    TaskBusContext, call_decide_list_timeout, call_task_list_timeout,
    call_task_list_with_stores_live_as, call_task_op_as_live, call_task_op_timeout,
    is_store_unreachable, is_task_not_found, local_verified_host,
};
use super::task_source;

/// Overall wall-clock budget for fetching the "Assigned work" briefing block
/// across spawn and revive. Sized well inside `agent_bus::SPAWN_TIMEOUT` (120s)
/// so a slow or stalled store never times out a remote spawn.
pub(crate) const BRIEF_FETCH_BUDGET: Duration = Duration::from_secs(10);

/// Per-call timeout for `agent cleanup`'s best-effort agent artifact mark.
pub(crate) const CLEANUP_ARTIFACT_TIMEOUT: Duration = Duration::from_secs(3);

/// Result of `agent cleanup`'s best-effort store call to mark an agent artifact cleaned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CleanupMarkResult {
    /// Store answered; `n` artifacts were marked cleaned (may be 0).
    Marked(usize),
    /// Store was unreachable or timed out; callers stop marking for the rest of the run.
    StoreUnreachable,
    /// Store returned an application error (non-fatal for cleanup).
    Failed,
}

/// Validates a `--task-id` string as `<host>-t<n>` before sending it over the
/// bus or querying a store (empty string is allowed when `--task-id` is omitted).
pub(crate) fn validate_task_id_arg(raw: &str) -> anyhow::Result<String> {
    if raw.is_empty() {
        return Ok(String::new());
    }
    if raw.chars().any(|c| c.is_control()) {
        anyhow::bail!("--task-id carries a control character");
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    validate_task_id(trimmed).map_err(|e| anyhow::anyhow!("--task-id: {e}"))?;
    Ok(trimmed.to_string())
}

fn remaining_budget(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

fn fetch_task_detail_timeout(ctx: &Ctx, id: &str, timeout: Duration) -> anyhow::Result<TaskDetail> {
    match call_task_op_timeout(
        ctx,
        "",
        Some(id),
        TaskAction::Show { id: id.to_string() },
        None,
        timeout,
    )? {
        TaskReply::Detail(detail) => Ok(detail),
        other => anyhow::bail!("unexpected task show reply for {id}: {other:?}"),
    }
}

fn fetch_task_detail_live(
    ctx: &Ctx,
    id: &str,
    actor: &str,
    timeout: Duration,
    live_bus: TaskBusContext<'_>,
) -> anyhow::Result<TaskDetail> {
    match call_task_op_as_live(
        ctx,
        "",
        Some(id),
        actor,
        TaskAction::Show { id: id.to_string() },
        None,
        timeout,
        Some(live_bus),
    )? {
        TaskReply::Detail(detail) => Ok(detail),
        other => anyhow::bail!("unexpected task show reply for {id}: {other:?}"),
    }
}

/// Builds the "Assigned work" briefing block for a newly spawned agent (`name@host`),
/// listing the explicit `--task-id` (when given) plus every `open`, `in_progress`,
/// `review`, or `blocked` task owned by `name@host`, all under [`BRIEF_FETCH_BUDGET`].
///
/// - With `--task-id`: fails the spawn ONLY on a positive "task not found" reply
///   from a live store. Unreachable/timeout errors produce a one-line unreachable
///   note; any other error (schema mismatch, ambiguous store, malformed reply,
///   connect error) is downgraded to a one-line note naming the error so spawn
///   still succeeds.
/// - Without `--task-id`: an unreachable or errored store adds nothing to the
///   briefing (zero noise on hosts that don't use tasks).
/// - Stops the per-task detail loop immediately on the first unreachable/timeout
///   error or when [`BRIEF_FETCH_BUDGET`] is exhausted.
pub(crate) fn build_spawn_assigned_work(
    ctx: &Ctx,
    agent_name: &str,
    host: &str,
    task_id: &str,
) -> anyhow::Result<SpawnBriefOutput> {
    build_spawn_assigned_work_with_budget(ctx, agent_name, host, task_id, BRIEF_FETCH_BUDGET)
}

/// Like [`build_spawn_assigned_work`], executing over a running bus's
/// [`TaskBusContext`] with an explicit `actor` (never the daemon's ancestry)
/// and honoring `live_bus.bus_ctx` cancellation immediately (propagating
/// cancellation as `Err` rather than downgrading it to unreachable/empty).
pub(crate) fn build_spawn_assigned_work_live(
    ctx: &Ctx,
    agent_name: &str,
    host: &str,
    task_id: &str,
    actor: &str,
    live_bus: TaskBusContext<'_>,
) -> anyhow::Result<SpawnBriefOutput> {
    if let Some(err) = live_bus.bus_ctx.err() {
        return Err(anyhow::anyhow!(err));
    }
    let deadline = Instant::now() + BRIEF_FETCH_BUDGET;
    let owner = format!("{agent_name}@{host}");
    let task_id = task_id.trim();

    let mut details: Vec<TaskDetail> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    if !task_id.is_empty() {
        match fetch_task_detail_live(ctx, task_id, actor, remaining_budget(deadline), live_bus) {
            Ok(detail) => {
                seen.insert(detail.item.id.clone());
                details.push(detail);
            }
            Err(err) if agent_bus::is_canceled(&err) || live_bus.bus_ctx.err().is_some() => {
                return Err(err);
            }
            Err(err) if is_task_not_found(&err, task_id) => return Err(err),
            Err(err) if is_store_unreachable(&err) => {
                let brief = AssignedWorkBrief {
                    owner,
                    store_unreachable: true,
                    requested_task_id: task_id.to_string(),
                    context: BriefContext::Spawn,
                    ..Default::default()
                };
                return Ok(SpawnBriefOutput {
                    markdown: format_assigned_work(&brief),
                    store_unreachable: true,
                });
            }
            Err(err) => {
                let brief = AssignedWorkBrief {
                    owner,
                    store_error: format!("{err:#}"),
                    requested_task_id: task_id.to_string(),
                    context: BriefContext::Spawn,
                    ..Default::default()
                };
                return Ok(SpawnBriefOutput {
                    markdown: format_assigned_work(&brief),
                    store_unreachable: false,
                });
            }
        }
    }

    if let Some(err) = live_bus.bus_ctx.err() {
        return Err(anyhow::anyhow!(err));
    }
    let list_rem = remaining_budget(deadline);
    let owned_items = if list_rem.is_zero() {
        if details.is_empty() {
            return Ok(SpawnBriefOutput {
                markdown: String::new(),
                store_unreachable: true,
            });
        }
        Vec::new()
    } else {
        match call_task_list_with_stores_live_as(
            ctx,
            "",
            actor,
            TaskListRequest {
                owner: owner.clone(),
                all: false,
                ..Default::default()
            },
            list_rem,
            Some(live_bus),
        ) {
            Ok((_, items)) => items,
            Err(err) if agent_bus::is_canceled(&err) || live_bus.bus_ctx.err().is_some() => {
                return Err(err);
            }
            Err(err) if is_store_unreachable(&err) => {
                if details.is_empty() {
                    return Ok(SpawnBriefOutput {
                        markdown: String::new(),
                        store_unreachable: true,
                    });
                }
                Vec::new()
            }
            Err(_) => Vec::new(),
        }
    };

    let active_owned: Vec<String> = owned_items
        .into_iter()
        .filter(|it| {
            matches!(
                it.state,
                TaskState::Open | TaskState::InProgress | TaskState::Review | TaskState::Blocked
            ) && !seen.contains(&it.id)
        })
        .map(|it| it.id)
        .collect();

    let remaining_slots = MAX_BRIEF_TASKS.saturating_sub(details.len());
    let mut omitted_tasks = active_owned.len().saturating_sub(remaining_slots);
    let to_fetch: Vec<String> = active_owned.into_iter().take(remaining_slots).collect();

    for (idx, id) in to_fetch.iter().enumerate() {
        if let Some(err) = live_bus.bus_ctx.err() {
            return Err(anyhow::anyhow!(err));
        }
        let rem = remaining_budget(deadline);
        if rem.is_zero() {
            omitted_tasks += to_fetch.len() - idx;
            break;
        }
        match fetch_task_detail_live(ctx, id, actor, rem, live_bus) {
            Ok(detail) => {
                if seen.insert(detail.item.id.clone()) {
                    details.push(detail);
                }
            }
            Err(err) if agent_bus::is_canceled(&err) || live_bus.bus_ctx.err().is_some() => {
                return Err(err);
            }
            Err(err) if is_store_unreachable(&err) => {
                omitted_tasks += to_fetch.len() - idx;
                break;
            }
            Err(_) => {
                omitted_tasks += 1;
            }
        }
    }

    let brief = AssignedWorkBrief {
        owner,
        requested_task_id: task_id.to_string(),
        tasks: details,
        omitted_tasks,
        context: BriefContext::Spawn,
        ..Default::default()
    };
    Ok(SpawnBriefOutput {
        markdown: format_assigned_work(&brief),
        store_unreachable: false,
    })
}

pub(crate) fn build_spawn_assigned_work_with_budget(
    ctx: &Ctx,
    agent_name: &str,
    host: &str,
    task_id: &str,
    budget: Duration,
) -> anyhow::Result<SpawnBriefOutput> {
    let deadline = Instant::now() + budget;
    let owner = format!("{agent_name}@{host}");
    let task_id = task_id.trim();

    let mut details: Vec<TaskDetail> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    if !task_id.is_empty() {
        match fetch_task_detail_timeout(ctx, task_id, remaining_budget(deadline)) {
            Ok(detail) => {
                seen.insert(detail.item.id.clone());
                details.push(detail);
            }
            Err(err) if is_task_not_found(&err, task_id) => return Err(err),
            Err(err) if is_store_unreachable(&err) => {
                let brief = AssignedWorkBrief {
                    owner,
                    store_unreachable: true,
                    requested_task_id: task_id.to_string(),
                    context: BriefContext::Spawn,
                    ..Default::default()
                };
                return Ok(SpawnBriefOutput {
                    markdown: format_assigned_work(&brief),
                    store_unreachable: true,
                });
            }
            Err(err) => {
                let brief = AssignedWorkBrief {
                    owner,
                    store_error: format!("{err:#}"),
                    requested_task_id: task_id.to_string(),
                    context: BriefContext::Spawn,
                    ..Default::default()
                };
                return Ok(SpawnBriefOutput {
                    markdown: format_assigned_work(&brief),
                    store_unreachable: false,
                });
            }
        }
    }

    let list_rem = remaining_budget(deadline);
    let owned_items = if list_rem.is_zero() {
        if details.is_empty() {
            return Ok(SpawnBriefOutput {
                markdown: String::new(),
                store_unreachable: true,
            });
        }
        Vec::new()
    } else {
        match call_task_list_timeout(
            ctx,
            "",
            TaskListRequest {
                owner: owner.clone(),
                all: false,
                ..Default::default()
            },
            list_rem,
        ) {
            Ok(items) => items,
            Err(err) if is_store_unreachable(&err) => {
                if details.is_empty() {
                    // Without --task-id, an unreachable store adds nothing.
                    return Ok(SpawnBriefOutput {
                        markdown: String::new(),
                        store_unreachable: true,
                    });
                }
                Vec::new()
            }
            Err(_) => Vec::new(),
        }
    };

    let active_owned: Vec<String> = owned_items
        .into_iter()
        .filter(|it| {
            matches!(
                it.state,
                TaskState::Open | TaskState::InProgress | TaskState::Review | TaskState::Blocked
            ) && !seen.contains(&it.id)
        })
        .map(|it| it.id)
        .collect();

    let remaining_slots = MAX_BRIEF_TASKS.saturating_sub(details.len());
    let mut omitted_tasks = active_owned.len().saturating_sub(remaining_slots);
    let to_fetch: Vec<String> = active_owned.into_iter().take(remaining_slots).collect();

    for (idx, id) in to_fetch.iter().enumerate() {
        let rem = remaining_budget(deadline);
        if rem.is_zero() {
            omitted_tasks += to_fetch.len() - idx;
            break;
        }
        match fetch_task_detail_timeout(ctx, id, rem) {
            Ok(detail) => {
                if seen.insert(detail.item.id.clone()) {
                    details.push(detail);
                }
            }
            Err(err) if is_store_unreachable(&err) => {
                omitted_tasks += to_fetch.len() - idx;
                break;
            }
            Err(_) => {
                omitted_tasks += 1;
            }
        }
    }

    let brief = AssignedWorkBrief {
        owner,
        tasks: details,
        omitted_tasks,
        context: BriefContext::Spawn,
        ..Default::default()
    };
    Ok(SpawnBriefOutput {
        markdown: format_assigned_work(&brief),
        store_unreachable: false,
    })
}

/// Registers cleanup artifacts on `task_id` for a newly spawned agent:
/// - `TaskArtifactKind::Agent` (`<name>@<host>`)
/// - if `agent.cwd` is a secondary checkout: the checkout directory
///   (`TaskArtifactKind::Checkout`) and its current non-default line
///   (`TaskArtifactKind::Line`). Main checkouts and default published lines
///   are never registered as cleanup artifacts.
///
/// Must only be called AFTER the spawn succeeds. When `created_by_override` is
/// supplied (remote spawn's vouched `spawned_by`), it is recorded as each
/// artifact's `created_by` instead of the newly spawned agent.
pub(crate) fn register_spawn_artifacts(
    ctx: &Ctx,
    agent: &Agent,
    host: &str,
    task_id: &str,
    actor_override: Option<&str>,
    created_by_override: Option<&str>,
) -> SpawnRegisterOutput {
    register_spawn_artifacts_inner(
        ctx,
        agent,
        host,
        task_id,
        actor_override,
        created_by_override,
        None,
    )
}

/// Like [`register_spawn_artifacts`], using a running bus's [`TaskBusContext`]
/// with explicit `actor` and `created_by` and respecting `live_bus.bus_ctx`
/// cancellation.
pub(crate) fn register_spawn_artifacts_live(
    ctx: &Ctx,
    agent: &Agent,
    host: &str,
    task_id: &str,
    actor: &str,
    created_by: &str,
    live_bus: TaskBusContext<'_>,
) -> SpawnRegisterOutput {
    if live_bus.bus_ctx.err().is_some() {
        return SpawnRegisterOutput::default();
    }
    register_spawn_artifacts_inner(
        ctx,
        agent,
        host,
        task_id,
        Some(actor),
        Some(created_by),
        Some(live_bus),
    )
}

fn register_spawn_artifacts_inner(
    ctx: &Ctx,
    agent: &Agent,
    host: &str,
    task_id: &str,
    actor_override: Option<&str>,
    created_by_override: Option<&str>,
    live_bus: Option<TaskBusContext<'_>>,
) -> SpawnRegisterOutput {
    let task_id = task_id.trim();
    if task_id.is_empty() {
        return SpawnRegisterOutput::default();
    }

    let created_by = created_by_override.unwrap_or("").trim().to_string();
    let mut artifacts = vec![TaskArtifactInput {
        kind: TaskArtifactKind::Agent,
        host: host.to_string(),
        ref_value: format!("{}@{host}", agent.name),
        created_by: created_by.clone(),
    }];

    let mut warning = String::new();
    if !agent.cwd.is_empty() {
        match task_source::probe_secondary_checkout(Path::new(&agent.cwd)) {
            Ok(Some(info)) => {
                artifacts.push(TaskArtifactInput {
                    kind: TaskArtifactKind::Checkout,
                    host: host.to_string(),
                    ref_value: info.checkout_dir,
                    created_by: created_by.clone(),
                });
                if let Some(line) = info.line {
                    artifacts.push(TaskArtifactInput {
                        kind: TaskArtifactKind::Line,
                        host: host.to_string(),
                        ref_value: line,
                        created_by,
                    });
                } else if let Some(reason) = info.line_error {
                    warning = format!("line artifact not registered ({reason})");
                }
            }
            Ok(None) => {}
            Err(err) => {
                warning = format!(
                    "checkout/line artifacts not registered (could not inspect checkout: {err:#})"
                );
            }
        }
    }

    let kinds: Vec<TaskArtifactKind> = artifacts.iter().map(|a| a.kind).collect();
    let req = TaskUpdateRequest {
        id: task_id.to_string(),
        add_artifacts: artifacts,
        ..Default::default()
    };
    let action = TaskAction::Update(Box::new(req));
    let res = match actor_override {
        Some(actor) => call_task_op_as_live(
            ctx,
            "",
            Some(task_id),
            actor,
            action,
            None,
            BRIEF_FETCH_BUDGET,
            live_bus,
        ),
        None => call_task_op_timeout(ctx, "", Some(task_id), action, None, BRIEF_FETCH_BUDGET),
    };
    match res {
        Ok(_) => SpawnRegisterOutput {
            status: SpawnTaskStatus::Registered,
            artifacts: kinds,
            error: String::new(),
            warning,
        },
        Err(err) if is_store_unreachable(&err) => SpawnRegisterOutput {
            status: SpawnTaskStatus::StoreUnreachable,
            artifacts: Vec::new(),
            error: String::new(),
            warning,
        },
        Err(err) => SpawnRegisterOutput {
            status: SpawnTaskStatus::Error,
            artifacts: Vec::new(),
            error: format!("{err:#}"),
            warning,
        },
    }
}

/// Builds the "Assigned work" block appended to `agent revive`'s re-brief message.
///
/// Lists every non-terminal task owned by `name@host` (including `in_progress`
/// items held across `ended (gone)`) plus decisions asked by `name@host` and
/// answered while it was stopped (`answered_at > stopped_at`, filtered in the
/// store). Bounded by [`BRIEF_FETCH_BUDGET`]; stops the detail loop on the
/// first unreachable/timeout error, and adds a note line if the decision query
/// fails rather than dropping it silently.
pub(crate) fn build_revive_assigned_work(
    ctx: &Ctx,
    agent_name: &str,
    host: &str,
    stopped_at: Option<BusTime>,
) -> String {
    build_revive_assigned_work_with_budget(ctx, agent_name, host, stopped_at, BRIEF_FETCH_BUDGET)
}

pub(crate) fn build_revive_assigned_work_with_budget(
    ctx: &Ctx,
    agent_name: &str,
    host: &str,
    stopped_at: Option<BusTime>,
    budget: Duration,
) -> String {
    let deadline = Instant::now() + budget;
    let owner = format!("{agent_name}@{host}");

    let list_rem = remaining_budget(deadline);
    let owned_items = match call_task_list_timeout(
        ctx,
        "",
        TaskListRequest {
            owner: owner.clone(),
            all: false,
            ..Default::default()
        },
        list_rem,
    ) {
        Ok(items) => items,
        Err(err) if is_store_unreachable(&err) => {
            let brief = AssignedWorkBrief {
                owner,
                store_unreachable: true,
                context: BriefContext::Revive,
                ..Default::default()
            };
            return format_assigned_work(&brief);
        }
        Err(err) => {
            let brief = AssignedWorkBrief {
                owner,
                store_error: format!("{err:#}"),
                context: BriefContext::Revive,
                ..Default::default()
            };
            return format_assigned_work(&brief);
        }
    };

    let non_terminal: Vec<String> = owned_items
        .into_iter()
        .filter(|it| !it.state.is_terminal())
        .map(|it| it.id)
        .collect();

    let mut details: Vec<TaskDetail> = Vec::new();
    let mut seen_decisions: HashSet<String> = HashSet::new();
    let mut omitted_tasks = non_terminal.len().saturating_sub(MAX_BRIEF_TASKS);
    let to_fetch: Vec<String> = non_terminal.into_iter().take(MAX_BRIEF_TASKS).collect();
    let mut detail_stopped_unreachable = false;

    for (idx, id) in to_fetch.iter().enumerate() {
        let rem = remaining_budget(deadline);
        if rem.is_zero() {
            omitted_tasks += to_fetch.len() - idx;
            detail_stopped_unreachable = true;
            break;
        }
        match fetch_task_detail_timeout(ctx, id, rem) {
            Ok(detail) => {
                for d in &detail.decisions {
                    seen_decisions.insert(d.id.clone());
                }
                details.push(detail);
            }
            Err(err) if is_store_unreachable(&err) => {
                omitted_tasks += to_fetch.len() - idx;
                detail_stopped_unreachable = true;
                break;
            }
            Err(_) => {
                omitted_tasks += 1;
            }
        }
    }

    // Surface decisions asked by this agent that were answered while stopped
    // and aren't already attached to one of its listed tasks, filtered in the store.
    let mut extra_answered: Vec<Decision> = Vec::new();
    let mut extra_decisions_note = String::new();
    if let Some(since) = stopped_at
        && !since.is_zero()
    {
        let rem = remaining_budget(deadline);
        if detail_stopped_unreachable || rem.is_zero() {
            extra_decisions_note = "could not check decisions answered while stopped (task store unreachable or slow); run `agent decide list --all`.".to_string();
        } else {
            match call_decide_list_timeout(
                ctx,
                "",
                DecisionListRequest {
                    all: true,
                    asked_by: owner.clone(),
                    answered_after: since,
                    ..Default::default()
                },
                rem,
            ) {
                Ok(decisions) => {
                    for d in decisions {
                        if d.status == DecisionStatus::Answered
                            && !d.answered_at.is_zero()
                            && d.answered_at.0 > since.0
                            && !seen_decisions.contains(&d.id)
                        {
                            seen_decisions.insert(d.id.clone());
                            extra_answered.push(d);
                        }
                    }
                }
                Err(err) => {
                    extra_decisions_note = format!(
                        "could not check decisions answered while stopped ({err:#}); run `agent decide list --all`."
                    );
                }
            }
        }
    }

    let brief = AssignedWorkBrief {
        owner,
        tasks: details,
        omitted_tasks,
        extra_answered_while_stopped: extra_answered,
        extra_decisions_note,
        stopped_at,
        context: BriefContext::Revive,
        ..Default::default()
    };
    format_assigned_work(&brief)
}

/// Marks any matching uncleaned `agent` artifact for `agent_name@<local_host>`
/// cleaned in ONE best-effort store call bounded by [`CLEANUP_ARTIFACT_TIMEOUT`].
pub(crate) fn mark_agent_artifact_cleaned(ctx: &Ctx, agent_name: &str) -> CleanupMarkResult {
    let host = local_verified_host(ctx);
    let req = TaskMarkArtifactsCleanedRequest {
        kind: TaskArtifactKind::Agent,
        host: host.clone(),
        ref_value: format!("{agent_name}@{host}"),
    };
    match call_task_op_timeout(
        ctx,
        "",
        None,
        TaskAction::MarkArtifactsCleaned(req),
        None,
        CLEANUP_ARTIFACT_TIMEOUT,
    ) {
        Ok(TaskReply::Artifacts(arts)) => CleanupMarkResult::Marked(arts.len()),
        Err(err) if is_store_unreachable(&err) => CleanupMarkResult::StoreUnreachable,
        _ => CleanupMarkResult::Failed,
    }
}
