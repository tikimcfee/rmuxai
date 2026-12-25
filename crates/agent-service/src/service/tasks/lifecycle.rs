//! Task lifecycle handlers: create, claim, block, done, and shared close/reopen helpers.

use std::collections::BTreeMap;

use anyhow::{Result, bail};

use agent_bus::{
    CHANGED_TASKS, TASK_DEFAULT_PRIORITY, TaskBlockReply, TaskBlockRequest, TaskClaimRequest,
    TaskCreateRequest, TaskDoneRequest, TaskKind, TaskLinkKind, TaskNoteKind, TaskOutcome,
    TaskReply, TaskState, validate_host,
};
use agent_store::task_items::{NewTaskItem, NewTaskNote, TaskMutateContext};

use super::super::agent_service::AgentService;
use super::TaskCaller;
use super::wire::{
    MAX_ERROR_SIGNATURE_LEN, to_wire_item, validate_priority, validate_resolution_len,
    validate_single_line_text, vouch_actor,
};

/// Records a close into done or cancelled on `ctx.item` (design S0 §6): a
/// non-empty resolution is required; the outcome defaults to `commit` for a
/// landed done item and `note` for any other done item, and stays unset for a
/// cancel unless given. The caller sets the state and writes the note.
pub(super) fn close_item(
    ctx: &mut TaskMutateContext<'_>,
    short: &str,
    target: TaskState,
    resolution: &str,
    outcome: Option<TaskOutcome>,
    meta: &mut BTreeMap<String, serde_json::Value>,
) -> Result<()> {
    let resolution = resolution.trim();
    if resolution.is_empty() {
        if target == TaskState::Done {
            bail!(
                "{short}: done needs a resolution (what changed, and the rev or file): agent task done {short} --resolution \"...\""
            );
        }
        bail!(
            "{short}: cancelled needs a resolution (why it stops here): agent task update {short} --state cancelled --resolution \"...\""
        );
    }
    validate_resolution_len(short, resolution)?;
    let outcome = match (target, outcome) {
        (_, Some(o)) => o.as_str(),
        (TaskState::Done, None) if !ctx.item.landed_rev.is_empty() => TaskOutcome::Commit.as_str(),
        (TaskState::Done, None) => TaskOutcome::Note.as_str(),
        _ => "",
    };
    ctx.item.resolution = resolution.to_string();
    ctx.item.outcome = outcome.to_string();
    ctx.item.awaiting_review = false;
    meta.insert("resolution".into(), serde_json::json!(resolution));
    if !outcome.is_empty() {
        meta.insert("outcome".into(), serde_json::json!(outcome));
    }
    Ok(())
}

/// Reopening clears what the close and any landing recorded, keeping them in
/// the transition note (design S0 §8): a later landing stamps afresh.
pub(super) fn reopen_item(
    ctx: &mut TaskMutateContext<'_>,
    meta: &mut BTreeMap<String, serde_json::Value>,
) -> Result<()> {
    for (k, v) in [
        ("cleared_resolution", &ctx.item.resolution),
        ("cleared_outcome", &ctx.item.outcome),
        ("cleared_landed_rev", &ctx.item.landed_rev),
    ] {
        if !v.is_empty() {
            meta.insert(k.into(), serde_json::json!(v));
        }
    }
    let had_landing = !ctx.item.landed_rev.is_empty();
    ctx.item.resolution.clear();
    ctx.item.outcome.clear();
    ctx.item.landed_rev.clear();
    ctx.item.awaiting_review = false;
    if had_landing {
        let n = ctx.clear_installs()?;
        if n > 0 {
            meta.insert("cleared_installs".into(), serde_json::json!(n));
        }
    }
    Ok(())
}

impl AgentService {
    pub(super) fn tasks_create(
        &self,
        caller: &TaskCaller,
        req: TaskCreateRequest,
    ) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        if req.title.trim().is_empty() {
            bail!("task title cannot be empty");
        }
        validate_single_line_text("title", &req.title)?;
        validate_single_line_text("source", &req.source)?;
        let priority = validate_priority(req.priority.unwrap_or(TASK_DEFAULT_PRIORITY))?;
        for h in &req.target_hosts {
            validate_host(h)?;
        }
        let created_by = vouch_actor(caller)?;
        // Schema v3 (S0): a report records the host it was filed from, which
        // is always the verified caller's host.
        let caller_host = created_by
            .rsplit_once('@')
            .map(|(_, h)| h.to_string())
            .unwrap_or_default();
        let origin_host = match (req.kind, req.origin_host.trim()) {
            (_, "") if req.kind == TaskKind::Report => caller_host,
            (_, "") => String::new(),
            (_, h) if h.eq_ignore_ascii_case(&caller_host) => caller_host,
            (_, h) => bail!("origin host {h:?} is not the caller's host {caller_host:?}"),
        };
        if req.error_signature.len() > MAX_ERROR_SIGNATURE_LEN {
            bail!("error signature exceeds {MAX_ERROR_SIGNATURE_LEN} bytes");
        }
        let (owner, claim_host, claim_agent, assigned_by) = if req.claim {
            if !req.owner.is_empty() {
                bail!(
                    "--claim claims the task for you: leave out --owner, or create it with --owner and no --claim"
                );
            }
            let (ag, h) = self.caller_owner(&store_host, caller)?;
            (format!("{ag}@{h}"), h, ag, String::new())
        } else if req.owner.is_empty() {
            (String::new(), String::new(), String::new(), String::new())
        } else {
            let (ag, h) = self.canonicalize_owner_spec(&store_host, &req.owner)?;
            (format!("{ag}@{h}"), h, ag, created_by.clone())
        };
        let budget_secs = match req.budget_secs {
            Some(b) if b < 0 => bail!("task budget cannot be negative (got {b}s)"),
            Some(b) => b,
            None if req.claim && req.kind == TaskKind::Task => {
                self.live_config().tasks.default_budget_secs()
            }
            None => 0,
        };
        let resolves = req.resolves.clone();
        let item = self.storage.create_task_item(
            &store_host,
            &NewTaskItem {
                title: req.title,
                body: req.body,
                parent_id: req.parent_id,
                depends_on: req.depends_on,
                source: req.source,
                target_hosts: req.target_hosts,
                owner,
                claim_host,
                claim_agent,
                assigned_by,
                priority,
                created_by,
                kind: req.kind.as_str().to_string(),
                error_signature: req.error_signature,
                origin_host,
                claim: req.claim,
                resolves: req.resolves,
                budget_secs,
            },
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        // The reports it resolves changed links: announce them too.
        for r in resolves {
            if let Ok(Some(report)) = self.storage.get_task_item(&r) {
                self.publish_changed_id(CHANGED_TASKS, &report.id);
            }
        }
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    pub(super) fn tasks_claim(
        &self,
        caller: &TaskCaller,
        req: TaskClaimRequest,
    ) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let author = vouch_actor(caller)?;
        let (owner, claim_host, claim_agent, assigned_by) = if !req.as_owner.is_empty() {
            let (ag, h) = self.canonicalize_owner_spec(&store_host, &req.as_owner)?;
            (format!("{ag}@{h}"), h, ag, author.clone())
        } else {
            let (ag, h) = self.caller_owner(&store_host, caller)?;
            (format!("{ag}@{h}"), h, ag, String::new())
        };
        if let Some(b) = req.budget_secs
            && b < 0
        {
            bail!("task budget cannot be negative (got {b}s)");
        }
        let effective_budget = match req.budget_secs {
            Some(b) => Some(b),
            None => {
                let existing = self.storage.get_task_item(&req.id)?;
                match existing {
                    Some(it) if it.budget_secs == 0 && !it.is_report() => {
                        Some(self.live_config().tasks.default_budget_secs())
                    }
                    _ => None,
                }
            }
        };
        let item = self.storage.claim_task_item_with_budget(
            &req.id,
            &owner,
            &claim_host,
            &claim_agent,
            &assigned_by,
            req.expected_version,
            effective_budget,
            &author,
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    pub(super) fn tasks_block(
        &self,
        caller: &TaskCaller,
        req: TaskBlockRequest,
    ) -> Result<TaskReply> {
        validate_single_line_text("reason", &req.reason)?;
        let author = vouch_actor(caller)?;
        let item =
            self.storage
                .block_task_item(&req.id, &req.reason, req.expected_version, &author)?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Blocked(TaskBlockReply {
            item_id: item.id,
            state: TaskState::Blocked,
            blocked_reason: item.blocked_reason,
        }))
    }

    pub(super) fn tasks_done(
        &self,
        caller: &TaskCaller,
        req: TaskDoneRequest,
    ) -> Result<TaskReply> {
        let author = vouch_actor(caller)?;
        let resolution = req.resolution.trim().to_string();
        validate_resolution_len(&req.id, &resolution)?;
        let duplicate_of = req.duplicate_of.trim().to_string();
        if !duplicate_of.is_empty()
            && req.outcome.is_some()
            && req.outcome != Some(TaskOutcome::Duplicate)
        {
            bail!(
                "{}: a duplicate closes with outcome duplicate, not {}",
                req.id,
                req.outcome.map(|o| o.as_str()).unwrap_or_default()
            );
        }
        let outcome = if duplicate_of.is_empty() {
            req.outcome
        } else {
            Some(TaskOutcome::Duplicate)
        };
        let (item, _, touched) = self.storage.mutate_task_item_settling(
            &req.id,
            req.expected_version,
            &author,
            |ctx| {
                let old_state: TaskState = ctx.item.state.parse()?;
                let short = ctx.short_id(&ctx.item.id.clone());
                if old_state.is_terminal() {
                    bail!(
                        "cannot mark {short} done: it is already {} (reopen it first)",
                        old_state.as_str()
                    );
                }
                if !duplicate_of.is_empty() {
                    if !ctx.item.is_report() {
                        bail!("{short} is not a report: only a report closes as a duplicate");
                    }
                    ctx.add_link(&duplicate_of, TaskLinkKind::Duplicate.as_str())?;
                }
                let mut meta = BTreeMap::new();
                meta.insert("old_state".into(), serde_json::json!(old_state.as_str()));
                meta.insert("new_state".into(), serde_json::json!("done"));
                // A resolution set earlier (`task update --resolution`) stands
                // when `task done` names none.
                let resolution = if resolution.is_empty() {
                    ctx.item.resolution.trim().to_string()
                } else {
                    resolution.clone()
                };
                close_item(
                    ctx,
                    &short,
                    TaskState::Done,
                    &resolution,
                    outcome,
                    &mut meta,
                )?;
                if old_state == TaskState::Blocked {
                    ctx.item.prev_state.clear();
                    ctx.item.blocked_reason.clear();
                }
                ctx.item.state = TaskState::Done.as_str().to_string();
                ctx.item.closed_at = ctx.now;
                let body = if req.note.trim().is_empty() {
                    ctx.item.resolution.clone()
                } else {
                    req.note.clone()
                };
                ctx.add_note(&NewTaskNote {
                    kind: TaskNoteKind::Transition.as_str().into(),
                    author: author.clone(),
                    body,
                    meta,
                })?;
                Ok(())
            },
        )?;
        self.publish_item_change(item, &touched)
    }
}
