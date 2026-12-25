//! Task update validation, fast-path mutations, state transitions, and landed target updates.

use std::collections::BTreeMap;

use anyhow::{Result, bail};

use agent_bus::{
    CHANGED_TASKS, TaskLinkKind, TaskNoteKind, TaskReply, TaskState, TaskUpdateRequest,
    validate_host,
};
use agent_store::Time as StoreTime;
use agent_store::task_items::{NewTaskArtifact, NewTaskNote, NewTaskRef, TaskMutateContext};

use super::super::agent_service::AgentService;
use super::TaskCaller;
use super::landing::{VerifiedLanding, apply_landing, note_landed_target_change};
use super::lifecycle::{close_item, reopen_item};
use super::wire::{
    clear_owner, to_wire_item, validate_priority, validate_resolution_len, validate_revision,
    validate_single_line_text, vouch_actor,
};

/// Pre-transaction validated fields extracted from a [`TaskUpdateRequest`].
struct ValidatedUpdate {
    author: String,
    parsed_owner: Option<(String, String)>,
    validated_ref: Option<NewTaskRef>,
    validated_artifacts: Vec<NewTaskArtifact>,
}

impl ValidatedUpdate {
    fn from_request(
        service: &AgentService,
        store_host: &str,
        caller: &TaskCaller,
        req: &TaskUpdateRequest,
    ) -> Result<Self> {
        let author = vouch_actor(caller)?;
        if let Some(jid) = req.job_id {
            bail!(
                "`task update --job` is no longer supported; run `agent run --task {} [--dir DIR] <check-script>` or `agent task check {} --job {jid}` to record check evidence",
                req.id,
                req.id,
            );
        }
        if req.no_job {
            bail!(
                "--no-job was removed in schema v3: run the registered check (`agent run --task {} [--dir DIR] <check-script>`); a landing without one still records, with check: none",
                req.id
            );
        }
        let has_mutation = req.title.is_some()
            || req.body.is_some()
            || req.state.is_some()
            || req.unblock
            || req.source.is_some()
            || req.parent_id.is_some()
            || req.target_hosts.is_some()
            || req.priority.is_some()
            || req.owner.is_some()
            || req.release
            || req.source_ref.is_some()
            || req.land_check.is_some()
            || req.resolution.is_some()
            || req.outcome.is_some()
            || !req.add_deps.is_empty()
            || !req.rm_deps.is_empty()
            || !req.add_artifacts.is_empty()
            || !req.add_resolves.is_empty()
            || !req.rm_resolves.is_empty()
            || req.budget_secs.is_some()
            || req.awaiting_review.is_some()
            || !req.note.trim().is_empty();
        if !has_mutation {
            bail!(
                "empty task update on {}: specify at least one field, state transition, ref, dep, artifact, link, or note",
                req.id
            );
        }
        if let Some(title) = &req.title {
            if title.trim().is_empty() {
                bail!("task title cannot be empty");
            }
            validate_single_line_text("title", title)?;
        }
        if let Some(source) = &req.source {
            validate_single_line_text("source", source)?;
        }
        if let Some(p) = req.priority {
            validate_priority(p)?;
        }
        if let Some(hosts) = &req.target_hosts {
            for h in hosts {
                validate_host(h)?;
            }
        }
        if let Some(r) = &req.resolution {
            validate_resolution_len(&req.id, r)?;
        }
        if req.release && req.owner.is_some() {
            bail!("cannot set both owner and release in the same update");
        }
        let parsed_owner = match &req.owner {
            Some(o) if !o.is_empty() => Some(service.canonicalize_owner_spec(store_host, o)?),
            _ => None,
        };
        let validated_ref = match &req.source_ref {
            Some(r) => {
                let Some(verified_on) = &caller.verified_host else {
                    bail!("attaching a revision ref requires a verified caller host");
                };
                validate_host(verified_on)?;
                if r.source.trim().is_empty() {
                    bail!("revision ref source cannot be empty");
                }
                validate_single_line_text("source_ref.source", &r.source)?;
                validate_single_line_text("source_ref.line", &r.line)?;
                validate_single_line_text("source_ref.subject", &r.subject)?;
                validate_single_line_text("source_ref.source_url", &r.source_url)?;
                let rev = validate_revision(&r.revision)?;
                Some(NewTaskRef {
                    source: r.source.clone(),
                    line: r.line.clone(),
                    revision: rev,
                    subject: r.subject.clone(),
                    verified_on: verified_on.clone(),
                    published: r.published,
                    source_url: r.source_url.clone(),
                })
            }
            None => None,
        };
        let mut validated_artifacts = Vec::with_capacity(req.add_artifacts.len());
        for a in &req.add_artifacts {
            if a.ref_value.trim().is_empty() {
                bail!("artifact ref_value cannot be empty");
            }
            let host = if !a.host.is_empty() {
                validate_host(&a.host)?;
                service.canonicalize_owner_host(store_host, &a.host)
            } else if let Some(vh) = &caller.verified_host {
                validate_host(vh)?;
                service.canonicalize_owner_host(store_host, vh)
            } else {
                bail!("artifact host is required for an unverified caller");
            };
            let art_created_by = if !a.created_by.trim().is_empty() {
                if caller.verified_host.is_none() {
                    bail!("artifact created_by override requires a verified caller host");
                }
                let (ag, h) = service.canonicalize_owner_spec(store_host, a.created_by.trim())?;
                format!("{ag}@{h}")
            } else {
                author.clone()
            };
            validated_artifacts.push(NewTaskArtifact {
                kind: a.kind.as_str().to_string(),
                host,
                ref_value: a.ref_value.clone(),
                created_by: art_created_by,
            });
        }
        Ok(Self {
            author,
            parsed_owner,
            validated_ref,
            validated_artifacts,
        })
    }

    fn is_artifact_only(&self, req: &TaskUpdateRequest) -> bool {
        !self.validated_artifacts.is_empty()
            && req.title.is_none()
            && req.body.is_none()
            && req.state.is_none()
            && !req.unblock
            && req.source.is_none()
            && req.parent_id.is_none()
            && req.target_hosts.is_none()
            && req.priority.is_none()
            && req.owner.is_none()
            && !req.release
            && req.source_ref.is_none()
            && req.land_check.is_none()
            && req.resolution.is_none()
            && req.outcome.is_none()
            && req.add_deps.is_empty()
            && req.rm_deps.is_empty()
            && req.add_resolves.is_empty()
            && req.rm_resolves.is_empty()
            && req.budget_secs.is_none()
            && req.awaiting_review.is_none()
            && req.note.trim().is_empty()
    }

    fn is_note_only(&self, req: &TaskUpdateRequest) -> bool {
        self.validated_artifacts.is_empty()
            && !req.note.trim().is_empty()
            && *req
                == (TaskUpdateRequest {
                    id: req.id.clone(),
                    note: req.note.clone(),
                    expected_version: req.expected_version,
                    ..Default::default()
                })
    }
}

/// Applies a validated [`TaskUpdateRequest`] inside a single store write transaction.
struct UpdateTxApplier<'a, 'tx> {
    ctx: &'a mut TaskMutateContext<'tx>,
    caller: &'a TaskCaller,
    req: &'a TaskUpdateRequest,
    validated: &'a ValidatedUpdate,
    verified_land: Option<&'a VerifiedLanding>,
    old_state: TaskState,
    prev_state: Option<TaskState>,
    short: String,
    /// Set when a note below takes `req.note` as its body, so the
    /// note isn't also recorded on its own at the end.
    note_consumed: bool,
}

impl<'a, 'tx> UpdateTxApplier<'a, 'tx> {
    fn new(
        ctx: &'a mut TaskMutateContext<'tx>,
        caller: &'a TaskCaller,
        req: &'a TaskUpdateRequest,
        validated: &'a ValidatedUpdate,
        verified_land: Option<&'a VerifiedLanding>,
    ) -> Result<Self> {
        let old_state: TaskState = ctx.item.state.parse()?;
        let prev_state: Option<TaskState> = if ctx.item.prev_state.is_empty() {
            None
        } else {
            Some(ctx.item.prev_state.parse()?)
        };
        let short = ctx.short_id(&ctx.item.id.clone());
        Ok(Self {
            ctx,
            caller,
            req,
            validated,
            verified_land,
            old_state,
            prev_state,
            short,
            note_consumed: false,
        })
    }

    fn apply(mut self) -> Result<()> {
        self.apply_fields()?;
        self.apply_relations()?;
        self.apply_ref_and_artifacts()?;
        let (target_state, effective_prev_state) = self.resolve_target_state()?;
        self.apply_state_transition(target_state, effective_prev_state)?;
        self.apply_awaiting_review(target_state)?;
        self.apply_owner_change(target_state)?;
        self.apply_trailing_note()?;
        Ok(())
    }

    fn apply_fields(&mut self) -> Result<()> {
        if let Some(title) = &self.req.title {
            self.ctx.item.title = title.clone();
        }
        if let Some(body) = &self.req.body {
            self.ctx.item.body = body.clone();
        }
        if let Some(source) = &self.req.source {
            self.ctx.item.source = source.clone();
        }
        if let Some(p) = self.req.priority {
            self.ctx.item.priority = p;
        }
        if let Some(b) = self.req.budget_secs {
            if b < 0 {
                bail!("task budget cannot be negative (got {b}s)");
            }
            let old_b = self.ctx.item.budget_secs;
            self.ctx.item.budget_secs = b;
            self.ctx.item.last_evidence_at = self.ctx.now;
            if old_b != b {
                let desc = if b == 0 {
                    "check-in threshold cleared (none)".to_string()
                } else {
                    format!(
                        "check-in threshold set to {}",
                        agent_base::config::format_duration_short(b as u64)
                    )
                };
                self.ctx.add_note(&NewTaskNote {
                    kind: TaskNoteKind::Note.as_str().into(),
                    author: self.validated.author.clone(),
                    body: desc,
                    meta: BTreeMap::from([("budget_secs".to_string(), serde_json::json!(b))]),
                })?;
            }
        }
        if let Some(hosts) = &self.req.target_hosts {
            if self.old_state == TaskState::Done && !self.ctx.item.landed_rev.is_empty() {
                self.note_consumed |= note_landed_target_change(
                    self.ctx,
                    self.caller,
                    &self.validated.author,
                    self.req,
                    hosts,
                )?;
            }
            self.ctx.item.target_hosts = hosts.clone();
        }
        if let Some(parent) = &self.req.parent_id {
            self.ctx.check_parent_acyclic(parent)?;
            self.ctx.item.parent_id = parent.clone();
        }
        Ok(())
    }

    fn apply_relations(&mut self) -> Result<()> {
        for dep in &self.req.add_deps {
            self.ctx.add_dep(dep)?;
        }
        for dep in &self.req.rm_deps {
            self.ctx.remove_dep(dep)?;
        }
        for r in &self.req.add_resolves {
            let Some(rid) = self.ctx.add_link(r, TaskLinkKind::Resolves.as_str())? else {
                continue;
            };
            self.ctx.add_note(&NewTaskNote {
                kind: TaskNoteKind::Note.as_str().into(),
                author: self.validated.author.clone(),
                body: format!("resolves {}", self.ctx.short_id(&rid)),
                meta: BTreeMap::from([("resolves".to_string(), serde_json::json!(rid))]),
            })?;
        }
        for r in &self.req.rm_resolves {
            let rid = self.ctx.remove_link(r, TaskLinkKind::Resolves.as_str())?;
            self.ctx.add_note(&NewTaskNote {
                kind: TaskNoteKind::Note.as_str().into(),
                author: self.validated.author.clone(),
                body: format!("no longer resolves {}", self.ctx.short_id(&rid)),
                meta: BTreeMap::from([("unresolves".to_string(), serde_json::json!(rid))]),
            })?;
        }
        Ok(())
    }

    fn apply_ref_and_artifacts(&mut self) -> Result<()> {
        if let Some(new_ref) = &self.validated.validated_ref {
            if self.old_state.is_terminal() {
                bail!(
                    "cannot attach a revision ref while {} is {}: reopen it (`agent task update {} --state open --note \"...\"`) to change its revision",
                    self.short,
                    self.old_state.as_str(),
                    self.short,
                );
            }
            self.ctx.attach_ref(new_ref)?;
            self.ctx.item.last_evidence_at = self.ctx.now;
            let mut meta = BTreeMap::new();
            meta.insert("source".into(), serde_json::json!(new_ref.source));
            meta.insert("line".into(), serde_json::json!(new_ref.line));
            meta.insert("revision".into(), serde_json::json!(new_ref.revision));
            meta.insert("published".into(), serde_json::json!(new_ref.published));
            self.ctx.add_note(&NewTaskNote {
                kind: TaskNoteKind::Ref.as_str().into(),
                author: self.validated.author.clone(),
                body: format!(
                    "attached {}@{} ({})",
                    new_ref.source,
                    &new_ref.revision[..8],
                    new_ref.verified_on
                ),
                meta,
            })?;
        }
        for art in &self.validated.validated_artifacts {
            self.ctx.add_artifact(art)?;
        }
        Ok(())
    }

    fn resolve_target_state(&self) -> Result<(TaskState, Option<TaskState>)> {
        let clearing_owner = self.req.release || matches!(&self.req.owner, Some(o) if o.is_empty());
        let effective_prev_state = if clearing_owner && self.prev_state == Some(TaskState::Active) {
            Some(TaskState::Open)
        } else {
            self.prev_state
        };

        let target_state = if self.req.unblock {
            if self.old_state != TaskState::Blocked {
                bail!(
                    "cannot unblock {}: state is {:?}, expected \"blocked\"",
                    self.short,
                    self.old_state.as_str()
                );
            }
            let restored = effective_prev_state.unwrap_or(TaskState::Open);
            if let Some(explicit) = self.req.state
                && explicit != restored
            {
                bail!(
                    "`--unblock` restores prev_state {:?}, conflicting with `--state {}`; run `agent task update {} --state {}` or `agent task update {} --unblock`",
                    restored.as_str(),
                    explicit.as_str(),
                    self.short,
                    restored.as_str(),
                    self.short,
                );
            }
            restored
        } else if clearing_owner && self.req.state.is_none() && self.old_state == TaskState::Active
        {
            TaskState::Open
        } else {
            self.req.state.unwrap_or(self.old_state)
        };

        if clearing_owner && target_state == TaskState::Active {
            bail!(
                "cannot clear owner on {} while it stays active; release it or move it to open",
                self.short
            );
        }
        if self.req.outcome.is_some() && !target_state.is_terminal() {
            bail!(
                "--outcome is set when {} closes: pass it with --state done or cancelled (or agent task done {})",
                self.short,
                self.short
            );
        }
        Ok((target_state, effective_prev_state))
    }

    fn apply_state_transition(
        &mut self,
        target_state: TaskState,
        effective_prev_state: Option<TaskState>,
    ) -> Result<()> {
        let mut transition_default_body: Option<String> = None;
        if target_state != self.old_state {
            let mut transition_meta = BTreeMap::new();
            transition_meta.insert(
                "old_state".into(),
                serde_json::json!(self.old_state.as_str()),
            );
            transition_meta.insert("new_state".into(), serde_json::json!(target_state.as_str()));

            match (self.old_state, target_state) {
                (TaskState::Open, TaskState::Active) => {
                    bail!(
                        "cannot move {} open -> active with update: claim it (`agent task claim {}`)",
                        self.short,
                        self.short
                    );
                }
                (TaskState::Open | TaskState::Active, TaskState::Blocked) => {}
                (TaskState::Active, TaskState::Open) => {}
                (
                    TaskState::Open | TaskState::Active | TaskState::Blocked,
                    TaskState::Done | TaskState::Cancelled,
                ) => {
                    let resolution = match self.verified_land {
                        // Land-check's resolution precedence starts
                        // with one the task already has (design S0 §9).
                        Some(_) if !self.ctx.item.resolution.trim().is_empty() => {
                            self.ctx.item.resolution.clone()
                        }
                        _ => self
                            .req
                            .resolution
                            .clone()
                            .filter(|r| !r.trim().is_empty())
                            .unwrap_or_else(|| self.ctx.item.resolution.clone()),
                    };
                    if let Some(land) = self.verified_land {
                        apply_landing(self.ctx, land, &mut transition_meta)?;
                        transition_default_body = Some(land.note_body.clone());
                    }
                    close_item(
                        self.ctx,
                        &self.short,
                        target_state,
                        &resolution,
                        self.req.outcome,
                        &mut transition_meta,
                    )?;
                }
                (TaskState::Blocked, dst) => {
                    let expected = effective_prev_state.unwrap_or(TaskState::Open);
                    if dst != expected {
                        if expected == TaskState::Open && dst == TaskState::Active {
                            bail!(
                                "cannot move {} blocked -> active: run `agent task update {} --unblock` (it returns to open), then `agent task claim {}`",
                                self.short,
                                self.short,
                                self.short
                            );
                        }
                        bail!(
                            "cannot move {} blocked -> {}: run `agent task update {} --unblock` to restore {}, or close it with a resolution",
                            self.short,
                            dst.as_str(),
                            self.short,
                            expected.as_str(),
                        );
                    }
                }
                (TaskState::Done | TaskState::Cancelled, TaskState::Open) => {
                    if self.req.note.trim().is_empty() {
                        bail!(
                            "reopening {} ({}) needs a note saying why: agent task update {} --state open --note \"...\"",
                            self.short,
                            self.old_state.as_str(),
                            self.short
                        );
                    }
                    reopen_item(self.ctx, &mut transition_meta)?;
                }
                (TaskState::Done | TaskState::Cancelled, to) => {
                    bail!(
                        "cannot move {} {} -> {}: reopen it first (`agent task update {} --state open --note \"...\"`)",
                        self.short,
                        self.old_state.as_str(),
                        to.as_str(),
                        self.short
                    );
                }
                (from, to) => {
                    bail!(
                        "invalid state transition {:?} -> {:?} on {}",
                        from.as_str(),
                        to.as_str(),
                        self.short
                    );
                }
            }

            if target_state == TaskState::Blocked {
                self.ctx.item.prev_state = self.old_state.as_str().to_string();
                if !self.req.note.trim().is_empty() {
                    self.ctx.item.blocked_reason = self.req.note.clone();
                }
            } else if self.old_state == TaskState::Blocked {
                self.ctx.item.prev_state.clear();
                self.ctx.item.blocked_reason.clear();
            }
            if self.old_state == TaskState::Active && target_state == TaskState::Open {
                clear_owner(self.ctx.item);
                self.ctx.item.awaiting_review = false;
            }
            if target_state.is_terminal() {
                self.ctx.item.closed_at = self.ctx.now;
                self.ctx.item.awaiting_review = false;
            } else if self.old_state.is_terminal() && target_state == TaskState::Open {
                self.ctx.item.closed_at = StoreTime::zero();
                clear_owner(self.ctx.item);
                self.ctx.item.awaiting_review = false;
            }
            self.ctx.item.state = target_state.as_str().to_string();

            let kind = if self.req.release && target_state == TaskState::Open {
                TaskNoteKind::Release
            } else {
                TaskNoteKind::Transition
            };
            let body = if !self.req.note.trim().is_empty() {
                self.note_consumed = true;
                match transition_default_body {
                    Some(prefix) => format!("{prefix}: {}", self.req.note),
                    None => self.req.note.clone(),
                }
            } else if target_state.is_terminal() {
                transition_default_body.unwrap_or_else(|| self.ctx.item.resolution.clone())
            } else {
                transition_default_body.unwrap_or_else(|| {
                    format!("{} -> {}", self.old_state.as_str(), target_state.as_str())
                })
            };
            self.ctx.add_note(&NewTaskNote {
                kind: kind.as_str().into(),
                author: self.validated.author.clone(),
                body,
                meta: transition_meta,
            })?;
            self.ctx.item.last_evidence_at = self.ctx.now;
        } else {
            if self.verified_land.is_some() {
                bail!(
                    "{} is already {}: land-check lands open, active or blocked tasks",
                    self.short,
                    self.old_state.as_str()
                );
            }
            // A resolution recorded ahead of the close (land-check
            // prefers it), or an outcome fixed on a closed item.
            if let Some(r) = &self.req.resolution {
                if r.trim().is_empty() && self.old_state.is_terminal() {
                    bail!(
                        "{} is {}: it keeps a resolution; pass the new one with --resolution \"...\"",
                        self.short,
                        self.old_state.as_str()
                    );
                }
                self.ctx.item.resolution = r.trim().to_string();
            }
            if let Some(o) = self.req.outcome {
                self.ctx.item.outcome = o.as_str().to_string();
            }
        }
        Ok(())
    }

    fn apply_awaiting_review(&mut self, target_state: TaskState) -> Result<()> {
        let Some(ar) = self.req.awaiting_review else {
            return Ok(());
        };
        if ar && target_state != TaskState::Active {
            bail!(
                "cannot mark {} awaiting review while its state is {} (expected active)",
                self.short,
                target_state.as_str()
            );
        }
        if !ar && target_state.is_terminal() {
            bail!(
                "cannot update awaiting-review on {} while it is {}",
                self.short,
                target_state.as_str()
            );
        }
        let prev = self.ctx.item.awaiting_review;
        self.ctx.item.awaiting_review = ar;
        self.ctx.item.last_evidence_at = self.ctx.now;
        if prev != ar {
            let body = if !self.req.note.trim().is_empty() && !self.note_consumed {
                self.note_consumed = true;
                if ar {
                    format!("awaiting review: {}", self.req.note.trim())
                } else {
                    format!("cleared awaiting review: {}", self.req.note.trim())
                }
            } else if ar {
                "marked awaiting review".to_string()
            } else {
                "cleared awaiting review".to_string()
            };
            self.ctx.add_note(&NewTaskNote {
                kind: TaskNoteKind::Note.as_str().into(),
                author: self.validated.author.clone(),
                body,
                meta: BTreeMap::from([("awaiting_review".to_string(), serde_json::json!(ar))]),
            })?;
        }
        Ok(())
    }

    fn apply_owner_change(&mut self, target_state: TaskState) -> Result<()> {
        if self.req.release {
            let had_owner = !self.ctx.item.owner.is_empty();
            clear_owner(self.ctx.item);
            let mut prev_reset = false;
            if self.ctx.item.state == TaskState::Blocked.as_str()
                && self.ctx.item.prev_state == TaskState::Active.as_str()
            {
                self.ctx.item.prev_state = TaskState::Open.as_str().to_string();
                prev_reset = true;
            }
            if target_state == self.old_state && (had_owner || prev_reset) {
                let body = if !self.req.note.trim().is_empty() {
                    self.note_consumed = true;
                    self.req.note.clone()
                } else {
                    "released claim".to_string()
                };
                self.ctx.add_note(&NewTaskNote {
                    kind: TaskNoteKind::Release.as_str().into(),
                    author: self.validated.author.clone(),
                    body,
                    meta: BTreeMap::new(),
                })?;
            }
        } else if let Some((ag, h)) = &self.validated.parsed_owner {
            self.ctx.item.owner = format!("{ag}@{h}");
            self.ctx.item.claim_host = h.clone();
            self.ctx.item.claim_agent = ag.clone();
            self.ctx.item.assigned_by = self.validated.author.clone();
            self.ctx.item.claimed_at = self.ctx.now;
            self.ctx.item.last_evidence_at = self.ctx.now;
        } else if matches!(&self.req.owner, Some(o) if o.is_empty()) {
            clear_owner(self.ctx.item);
            if self.ctx.item.state == TaskState::Blocked.as_str()
                && self.ctx.item.prev_state == TaskState::Active.as_str()
            {
                self.ctx.item.prev_state = TaskState::Open.as_str().to_string();
            }
        }
        Ok(())
    }

    fn apply_trailing_note(&mut self) -> Result<()> {
        if !self.req.note.trim().is_empty() && !self.note_consumed {
            self.ctx.add_note(&NewTaskNote {
                kind: TaskNoteKind::Note.as_str().into(),
                author: self.validated.author.clone(),
                body: self.req.note.clone(),
                meta: BTreeMap::new(),
            })?;
            self.ctx.item.last_evidence_at = self.ctx.now;
        }
        Ok(())
    }
}

impl AgentService {
    pub(super) fn tasks_update(
        &self,
        caller: &TaskCaller,
        req: TaskUpdateRequest,
    ) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let validated = ValidatedUpdate::from_request(self, &store_host, caller, &req)?;

        // Artifact-only updates attach/reactivate rows in task_artifacts without
        // bumping task_items.version so concurrent CAS mutations aren't disturbed.
        if validated.is_artifact_only(&req) {
            let item = self.storage.add_task_artifacts(
                &req.id,
                req.expected_version,
                &validated.validated_artifacts,
            )?;
            self.publish_changed_id(CHANGED_TASKS, &item.id);
            return Ok(TaskReply::Item(to_wire_item(item)?));
        }

        // A note alone does not bump the version (design S0 §1.2), the same
        // as a note delivered through the outbox.
        if validated.is_note_only(&req) {
            let item = self.storage.add_task_note(
                &req.id,
                req.expected_version,
                &NewTaskNote {
                    kind: TaskNoteKind::Note.as_str().into(),
                    author: validated.author.clone(),
                    body: req.note.clone(),
                    meta: BTreeMap::new(),
                },
            )?;
            self.publish_changed_id(CHANGED_TASKS, &item.id);
            return Ok(TaskReply::Item(to_wire_item(item)?));
        }

        // A landing (land-check's write) is verified before the write
        // transaction, so no git command runs while it holds the lock.
        let verified_land = match &req.land_check {
            Some(lc) => {
                if req.state != Some(TaskState::Done) {
                    bail!(
                        "land_check / --landed-via moves {} to done: pass it with state done",
                        req.id
                    );
                }
                Some(self.verify_landing(caller, &req.id, lc)?)
            }
            None => None,
        };

        let (item, _, touched) = self.storage.mutate_task_item_settling(
            &req.id,
            req.expected_version,
            &validated.author,
            |ctx| {
                UpdateTxApplier::new(ctx, caller, &req, &validated, verified_land.as_ref())?.apply()
            },
        )?;
        self.publish_item_change(item, &touched)
    }
}
