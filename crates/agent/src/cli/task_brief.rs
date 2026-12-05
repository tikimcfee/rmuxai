//! Task briefing and cleanup-artifact helpers for `agent spawn`, `agent revive`,
//! and `agent cleanup` (`docs/TASKS.md` sections 8.4–8.5).
//!
//! All task-store access flows through the 1c routing in `task_route` (direct on
//! the store host, over the bus via `OP_TASKS` elsewhere). All artifact kinds
//! reference [`TaskArtifactKind`] enum variants directly, never string literals.

use std::collections::HashSet;
use std::path::Path;

use agent_bus::{
    Decision, DecisionListRequest, DecisionStatus, TaskAction, TaskArtifactInput, TaskArtifactKind,
    TaskDetail, TaskListRequest, TaskMarkArtifactsCleanedRequest, TaskReply, TaskState,
    TaskUpdateRequest, Time as BusTime,
};
use agent_service::{AssignedWorkBrief, BriefContext, MAX_BRIEF_TASKS, format_assigned_work};
use agent_store::Agent;

use super::root::Ctx;
use super::task_route::{
    call_decide_list, call_task_list, call_task_op, call_task_op_as, is_store_unreachable,
    local_verified_host,
};
use super::task_source;

/// Result of fetching the "Assigned work" briefing block for `agent spawn`.
#[derive(Debug, Clone, Default)]
pub(crate) struct SpawnBriefResult {
    /// Rendered markdown section (`""` when reachable and no tasks apply).
    pub markdown: String,
    /// True when no task store could be reached.
    pub store_unreachable: bool,
}

/// Validates a `--task-id` string before sending it over the bus or querying a store.
pub(crate) fn validate_task_id_arg(raw: &str) -> anyhow::Result<String> {
    if raw.chars().any(|c| c.is_control()) {
        anyhow::bail!("--task-id carries a control character");
    }
    Ok(raw.trim().to_string())
}

fn fetch_task_detail(ctx: &Ctx, id: &str) -> anyhow::Result<TaskDetail> {
    match call_task_op(
        ctx,
        "",
        Some(id),
        TaskAction::Show { id: id.to_string() },
        None,
    )? {
        TaskReply::Detail(detail) => Ok(detail),
        other => anyhow::bail!("unexpected task show reply for {id}: {other:?}"),
    }
}

/// Builds the "Assigned work" briefing block for a newly spawned agent (`name@host`),
/// listing the explicit `--task-id` (when given) plus every `open`, `in_progress`,
/// `review`, or `blocked` task owned by `name@host`.
///
/// - When no task store is reachable, returns a one-line unreachable block and
///   never fails the spawn.
/// - When `task_id` is non-empty and a reachable store rejects it (e.g. task not
///   found), returns that error so spawn fails loudly before starting the agent.
pub(crate) fn build_spawn_assigned_work(
    ctx: &Ctx,
    agent_name: &str,
    host: &str,
    task_id: &str,
) -> anyhow::Result<SpawnBriefResult> {
    let owner = format!("{agent_name}@{host}");
    let task_id = task_id.trim();

    let mut details: Vec<TaskDetail> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    if !task_id.is_empty() {
        match fetch_task_detail(ctx, task_id) {
            Ok(detail) => {
                seen.insert(detail.item.id.clone());
                details.push(detail);
            }
            Err(err) if is_store_unreachable(&err) => {
                let brief = AssignedWorkBrief {
                    owner,
                    store_unreachable: true,
                    requested_task_id: task_id.to_string(),
                    context: BriefContext::Spawn,
                    ..Default::default()
                };
                return Ok(SpawnBriefResult {
                    markdown: format_assigned_work(&brief),
                    store_unreachable: true,
                });
            }
            Err(err) => return Err(err),
        }
    }

    let owned_items = match call_task_list(
        ctx,
        "",
        TaskListRequest {
            owner: owner.clone(),
            all: false,
            ..Default::default()
        },
    ) {
        Ok(items) => items,
        Err(err) if is_store_unreachable(&err) => {
            if details.is_empty() {
                let brief = AssignedWorkBrief {
                    owner,
                    store_unreachable: true,
                    requested_task_id: task_id.to_string(),
                    context: BriefContext::Spawn,
                    ..Default::default()
                };
                return Ok(SpawnBriefResult {
                    markdown: format_assigned_work(&brief),
                    store_unreachable: true,
                });
            }
            Vec::new()
        }
        Err(_) => Vec::new(),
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

    for id in active_owned.into_iter().take(remaining_slots) {
        match fetch_task_detail(ctx, &id) {
            Ok(detail) => {
                if seen.insert(detail.item.id.clone()) {
                    details.push(detail);
                }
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
    Ok(SpawnBriefResult {
        markdown: format_assigned_work(&brief),
        store_unreachable: false,
    })
}

/// Registers cleanup artifacts on `task_id` for a newly spawned agent:
/// - `TaskArtifactKind::Agent` (`<name>@<host>`)
/// - if `agent.cwd` is a secondary checkout: the checkout directory
///   (`TaskArtifactKind::Checkout`) and its current line (`TaskArtifactKind::Line`)
///   when it has a non-default line.
///
/// Must only be called AFTER the spawn succeeds. When no task store is reachable,
/// returns `Ok(Vec::new())` so the spawn still succeeds.
pub(crate) fn register_spawn_artifacts(
    ctx: &Ctx,
    agent: &Agent,
    host: &str,
    task_id: &str,
    actor_override: Option<&str>,
) -> anyhow::Result<Vec<TaskArtifactInput>> {
    let task_id = task_id.trim();
    if task_id.is_empty() {
        return Ok(Vec::new());
    }

    let mut artifacts = vec![TaskArtifactInput {
        kind: TaskArtifactKind::Agent,
        host: host.to_string(),
        ref_value: format!("{}@{host}", agent.name),
    }];

    if !agent.cwd.is_empty()
        && let Some(info) = task_source::probe_secondary_checkout(Path::new(&agent.cwd))
    {
        artifacts.push(TaskArtifactInput {
            kind: TaskArtifactKind::Checkout,
            host: host.to_string(),
            ref_value: info.checkout_dir,
        });
        if let Some(line) = info.line {
            artifacts.push(TaskArtifactInput {
                kind: TaskArtifactKind::Line,
                host: host.to_string(),
                ref_value: line,
            });
        }
    }

    let req = TaskUpdateRequest {
        id: task_id.to_string(),
        add_artifacts: artifacts.clone(),
        ..Default::default()
    };
    let action = TaskAction::Update(Box::new(req));
    let res = match actor_override {
        Some(actor) => call_task_op_as(ctx, "", Some(task_id), actor, action, None),
        None => call_task_op(ctx, "", Some(task_id), action, None),
    };
    match res {
        Ok(_) => Ok(artifacts),
        Err(err) if is_store_unreachable(&err) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// Builds the "Assigned work" block appended to `agent revive`'s re-brief message.
///
/// Lists every non-terminal task owned by `name@host` (including `in_progress`
/// items held across `ended (gone)`) plus decisions answered while the agent was
/// stopped (`answered_at > stopped_at`). Never fails revive when the store is down.
pub(crate) fn build_revive_assigned_work(
    ctx: &Ctx,
    agent_name: &str,
    host: &str,
    stopped_at: Option<BusTime>,
) -> String {
    let owner = format!("{agent_name}@{host}");

    let owned_items = match call_task_list(
        ctx,
        "",
        TaskListRequest {
            owner: owner.clone(),
            all: false,
            ..Default::default()
        },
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
        Err(_) => return String::new(),
    };

    let non_terminal: Vec<String> = owned_items
        .into_iter()
        .filter(|it| !it.state.is_terminal())
        .map(|it| it.id)
        .collect();

    let mut details: Vec<TaskDetail> = Vec::new();
    let mut seen_decisions: HashSet<String> = HashSet::new();
    let mut omitted_tasks = non_terminal.len().saturating_sub(MAX_BRIEF_TASKS);

    for id in non_terminal.into_iter().take(MAX_BRIEF_TASKS) {
        match fetch_task_detail(ctx, &id) {
            Ok(detail) => {
                for d in &detail.decisions {
                    seen_decisions.insert(d.id.clone());
                }
                details.push(detail);
            }
            Err(_) => {
                omitted_tasks += 1;
            }
        }
    }

    // Also surface any decision asked by this agent that was answered while it
    // was stopped and isn't already attached to one of its listed tasks.
    let mut extra_answered: Vec<Decision> = Vec::new();
    if let Some(since) = stopped_at
        && !since.is_zero()
        && let Ok(decisions) = call_decide_list(
            ctx,
            "",
            DecisionListRequest {
                all: true,
                ..Default::default()
            },
        )
    {
        for d in decisions {
            if d.status == DecisionStatus::Answered
                && !d.answered_at.is_zero()
                && d.answered_at.0 > since.0
                && !seen_decisions.contains(&d.id)
                && d.asked_by.eq_ignore_ascii_case(&owner)
            {
                seen_decisions.insert(d.id.clone());
                extra_answered.push(d);
            }
        }
    }

    let brief = AssignedWorkBrief {
        owner,
        tasks: details,
        omitted_tasks,
        extra_answered_while_stopped: extra_answered,
        stopped_at,
        context: BriefContext::Revive,
        ..Default::default()
    };
    format_assigned_work(&brief)
}

/// Marks any matching uncleaned `agent` artifact for `agent_name@<local_host>`
/// cleaned in ONE best-effort store call, returning how many artifacts were
/// marked cleaned (`0` when none matched or the store is unreachable).
pub(crate) fn mark_agent_artifact_cleaned(ctx: &Ctx, agent_name: &str) -> usize {
    let host = local_verified_host(ctx);
    let req = TaskMarkArtifactsCleanedRequest {
        kind: TaskArtifactKind::Agent,
        host: host.clone(),
        ref_value: format!("{agent_name}@{host}"),
    };
    match call_task_op(ctx, "", None, TaskAction::MarkArtifactsCleaned(req), None) {
        Ok(TaskReply::Artifacts(arts)) => arts.len(),
        _ => 0,
    }
}
