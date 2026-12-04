//! Single write path for the fleet task & decision layer (`docs/TASKS.md`).
//!
//! Both the local CLI on the store host and remote bus calls (`OP_TASKS`)
//! dispatch through [`AgentService::tasks`], carrying a [`TaskCaller`] that
//! separates the verified caller host from the caller's self-reported agent
//! name and optional decision proof.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, anyhow, bail};
use sha2::{Digest, Sha256};

use agent_bus::{
    AnswerKind, AnswerProof, CHANGED_DECISIONS, CHANGED_TASKS, Caller, Decision,
    DecisionAnswerReply, DecisionAnswerRequest, DecisionAskRequest, DecisionDetail, DecisionKind,
    DecisionListRequest, DecisionNeeds, DecisionNote, DecisionNoteRequest, DecisionOption,
    DecisionSetNeedsRequest, DecisionStatus, HOST_NOT_VERIFIED, ProofKind, TASK_DEFAULT_PRIORITY,
    TASK_SCHEMA_VERSION, TaskAction, TaskArtifact, TaskArtifactsRequest, TaskBlockReply,
    TaskBlockRequest, TaskClaimRequest, TaskCreateRequest, TaskDecisionFloors, TaskDep, TaskDetail,
    TaskDoneRequest, TaskExportMeta, TaskExportRecord, TaskExportReply, TaskImportReply,
    TaskImportRequest, TaskInstall, TaskItem, TaskListRequest, TaskNote, TaskNoteKind,
    TaskReadyRequest, TaskRecordInstallRequest, TaskRef, TaskReply, TaskRequest, TaskState,
    TaskStoreInfo, TaskUpdateRequest, TaskWhereReply, Time as BusTime, validate_agent,
    validate_host,
};
use agent_store::Time as StoreTime;
use agent_store::task_items::{
    DecisionAnswerUpdate, DecisionFilter, DecisionNoteRow, DecisionOptionRow, DecisionRow,
    NewDecision, NewTaskArtifact, NewTaskItem, NewTaskNote, NewTaskRef, TaskArtifactFilter,
    TaskArtifactRow, TaskDepRow, TaskDetailRow, TaskInstallRow, TaskItemFilter, TaskItemRow,
    TaskMeta, TaskNoteRow, TaskRefRow, TaskSnapshot,
};

use super::agent_service::AgentService;
use super::events::bus_time;

/// Verified host and claimed identity for an [`AgentService::tasks`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskCaller {
    /// Bus-verified host of the caller (`Some(local_host)` for local CLI calls
    /// on the store host; `None` for calls arriving on the legacy unverified
    /// bus key `rmux/<host>/rpc/tasks`).
    pub verified_host: Option<String>,
    /// Claimed agent name (bare name or `name@host`; empty for a person).
    /// Always vouched against `verified_host` before recording.
    pub agent: String,
    /// Proof supplied for `decide_answer` and lowering `decide_set_needs`.
    pub proof: Option<AnswerProof>,
}

impl TaskCaller {
    /// Caller on the store host itself (local CLI or local watcher).
    pub fn local(
        host: impl Into<String>,
        agent: impl Into<String>,
        proof: Option<AnswerProof>,
    ) -> Self {
        Self {
            verified_host: Some(host.into()),
            agent: agent.into(),
            proof,
        }
    }

    /// Caller constructed by a bus RPC handler from `ctx.caller()` and the wire
    /// [`TaskRequest`]. A missing or legacy `Caller` yields `verified_host: None`.
    pub fn from_bus(bus_caller: Option<&Caller>, req: &TaskRequest) -> Self {
        Self {
            verified_host: bus_caller.and_then(|c| c.host.clone()),
            agent: req.from.clone(),
            proof: req.proof.clone(),
        }
    }

    /// Legacy unverified caller (`verified_host: None`), for tests and legacy paths.
    pub fn unverified(agent: impl Into<String>, proof: Option<AnswerProof>) -> Self {
        Self {
            verified_host: None,
            agent: agent.into(),
            proof,
        }
    }
}

fn store_time(t: &BusTime) -> StoreTime {
    StoreTime(t.0)
}

fn vouch_actor(caller: &TaskCaller) -> Result<String> {
    match &caller.verified_host {
        Some(host) => {
            validate_host(host)?;
            let claimed = caller.agent.trim();
            if claimed.is_empty() {
                return Ok(format!("person@{host}"));
            }
            let name = claimed.rsplit_once('@').map_or(claimed, |(n, _)| n);
            validate_agent(name)?;
            Ok(format!("{name}@{host}"))
        }
        None => {
            let claimed = caller.agent.trim();
            if claimed.is_empty() {
                Ok(format!("remote {HOST_NOT_VERIFIED}"))
            } else if claimed.ends_with(HOST_NOT_VERIFIED) {
                Ok(claimed.to_string())
            } else {
                Ok(format!("{claimed} {HOST_NOT_VERIFIED}"))
            }
        }
    }
}

fn parse_owner_spec(spec: &str) -> Result<(String, String)> {
    let Some((agent, host)) = spec.rsplit_once('@') else {
        bail!("invalid owner {spec:?}: expected <agent>@<host>");
    };
    validate_agent(agent)?;
    validate_host(host)?;
    Ok((agent.to_string(), host.to_string()))
}

fn validate_priority(p: i32) -> Result<i32> {
    if !(0..=3).contains(&p) {
        bail!("invalid priority {p}: expected 0 (urgent), 1 (high), 2 (normal) or 3 (low)");
    }
    Ok(p)
}

fn validate_commit_sha(sha: &str) -> Result<String> {
    let trimmed = sha.trim();
    if trimmed.len() != 40 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid commit_sha {sha:?}: expected a full 40-character hex SHA");
    }
    Ok(trimmed.to_ascii_lowercase())
}

fn question_sha256(question: &str, options: &[DecisionOption]) -> Result<String> {
    #[derive(serde::Serialize)]
    struct Canonical<'a> {
        question: &'a str,
        options: &'a [DecisionOption],
    }
    let bytes = serde_json::to_vec(&Canonical { question, options })
        .context("encoding canonical decision question")?;
    let digest = Sha256::digest(&bytes);
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

fn validate_decision_ask(
    ask: &DecisionAskRequest,
    floors: &TaskDecisionFloors,
) -> Result<(DecisionNeeds, String)> {
    if ask.question.trim().is_empty() {
        bail!("decision question cannot be empty");
    }
    let mut seen_keys = BTreeSet::new();
    for opt in &ask.options {
        if opt.key.trim().is_empty() {
            bail!("decision option key cannot be empty");
        }
        if !seen_keys.insert(opt.key.as_str()) {
            bail!("duplicate decision option key {:?}", opt.key);
        }
    }
    let floor = floors.floor_for(ask.kind);
    let needs = ask.needs.unwrap_or(floor);
    if needs == DecisionNeeds::Signed {
        bail!("cannot require needs = signed: no signing is configured");
    }
    if needs < floor {
        bail!(
            "decision kind {:?} requires at least needs = {:?} (configured floor), got {:?}",
            ask.kind.as_str(),
            floor.as_str(),
            needs.as_str()
        );
    }
    let sha = question_sha256(&ask.question, &ask.options)?;
    Ok((needs, sha))
}

fn to_wire_item(r: TaskItemRow) -> Result<TaskItem> {
    let prev_state = if r.prev_state.is_empty() {
        None
    } else {
        Some(r.prev_state.parse()?)
    };
    Ok(TaskItem {
        id: r.id,
        title: r.title,
        body: r.body,
        state: r.state.parse()?,
        prev_state,
        blocked_reason: r.blocked_reason,
        parent_id: r.parent_id,
        repo: r.repo,
        target_hosts: r.target_hosts,
        owner: r.owner,
        claim_host: r.claim_host,
        claim_agent: r.claim_agent,
        assigned_by: r.assigned_by,
        claimed_at: bus_time(&r.claimed_at),
        priority: r.priority,
        created_by: r.created_by,
        created_at: bus_time(&r.created_at),
        updated_at: bus_time(&r.updated_at),
        closed_at: bus_time(&r.closed_at),
        version: r.version,
    })
}

fn from_wire_item(w: TaskItem) -> TaskItemRow {
    TaskItemRow {
        id: w.id,
        title: w.title,
        body: w.body,
        state: w.state.as_str().to_string(),
        prev_state: w
            .prev_state
            .map(|s| s.as_str().to_string())
            .unwrap_or_default(),
        blocked_reason: w.blocked_reason,
        parent_id: w.parent_id,
        repo: w.repo,
        target_hosts: w.target_hosts,
        owner: w.owner,
        claim_host: w.claim_host,
        claim_agent: w.claim_agent,
        assigned_by: w.assigned_by,
        claimed_at: store_time(&w.claimed_at),
        priority: w.priority,
        created_by: w.created_by,
        created_at: store_time(&w.created_at),
        updated_at: store_time(&w.updated_at),
        closed_at: store_time(&w.closed_at),
        version: w.version,
    }
}

fn to_wire_dep(r: TaskDepRow) -> TaskDep {
    TaskDep {
        item_id: r.item_id,
        depends_on: r.depends_on,
        created_at: bus_time(&r.created_at),
    }
}

fn from_wire_dep(w: TaskDep) -> TaskDepRow {
    TaskDepRow {
        item_id: w.item_id,
        depends_on: w.depends_on,
        created_at: store_time(&w.created_at),
    }
}

fn to_wire_ref(r: TaskRefRow) -> TaskRef {
    TaskRef {
        id: r.id,
        item_id: r.item_id,
        repo: r.repo,
        branch: r.branch,
        commit_sha: r.commit_sha,
        subject: r.subject,
        verified_on: r.verified_on,
        verified_at: bus_time(&r.verified_at),
        pushed_origin: r.pushed_origin,
        origin_url: r.origin_url,
        is_head: r.is_head,
    }
}

fn from_wire_ref(w: TaskRef) -> TaskRefRow {
    TaskRefRow {
        id: w.id,
        item_id: w.item_id,
        repo: w.repo,
        branch: w.branch,
        commit_sha: w.commit_sha,
        subject: w.subject,
        verified_on: w.verified_on,
        verified_at: store_time(&w.verified_at),
        pushed_origin: w.pushed_origin,
        origin_url: w.origin_url,
        is_head: w.is_head,
    }
}

fn to_wire_install(r: TaskInstallRow) -> Result<TaskInstall> {
    Ok(TaskInstall {
        item_id: r.item_id,
        host: r.host,
        build_commit: r.build_commit,
        installed_at: bus_time(&r.installed_at),
        source: r.source.parse()?,
    })
}

fn from_wire_install(w: TaskInstall) -> TaskInstallRow {
    TaskInstallRow {
        item_id: w.item_id,
        host: w.host,
        build_commit: w.build_commit,
        installed_at: store_time(&w.installed_at),
        source: w.source.as_str().to_string(),
    }
}

fn to_wire_note(r: TaskNoteRow) -> Result<TaskNote> {
    Ok(TaskNote {
        id: r.id,
        item_id: r.item_id,
        kind: r.kind.parse()?,
        author: r.author,
        body: r.body,
        meta: r.meta,
        created_at: bus_time(&r.created_at),
    })
}

fn from_wire_note(w: TaskNote) -> TaskNoteRow {
    TaskNoteRow {
        id: w.id,
        item_id: w.item_id,
        kind: w.kind.as_str().to_string(),
        author: w.author,
        body: w.body,
        meta: w.meta,
        created_at: store_time(&w.created_at),
    }
}

fn to_wire_artifact(r: TaskArtifactRow) -> Result<TaskArtifact> {
    Ok(TaskArtifact {
        id: r.id,
        item_id: r.item_id,
        kind: r.kind.parse()?,
        host: r.host,
        ref_value: r.ref_value,
        created_by: r.created_by,
        created_at: bus_time(&r.created_at),
        cleaned_at: bus_time(&r.cleaned_at),
    })
}

fn from_wire_artifact(w: TaskArtifact) -> TaskArtifactRow {
    TaskArtifactRow {
        id: w.id,
        item_id: w.item_id,
        kind: w.kind.as_str().to_string(),
        host: w.host,
        ref_value: w.ref_value,
        created_by: w.created_by,
        created_at: store_time(&w.created_at),
        cleaned_at: store_time(&w.cleaned_at),
    }
}

fn to_wire_option(r: DecisionOptionRow) -> DecisionOption {
    DecisionOption {
        key: r.key,
        label: r.label,
        detail: r.detail,
    }
}

fn from_wire_option(w: DecisionOption) -> DecisionOptionRow {
    DecisionOptionRow {
        key: w.key,
        label: w.label,
        detail: w.detail,
    }
}

fn to_wire_decision(r: DecisionRow) -> Result<Decision> {
    let proof_kind = if r.proof_kind.is_empty() {
        None
    } else {
        Some(r.proof_kind.parse()?)
    };
    let answer_kind = if r.answer_kind.is_empty() {
        AnswerKind::Verbatim
    } else {
        r.answer_kind.parse()?
    };
    Ok(Decision {
        id: r.id,
        item_id: r.item_id,
        kind: r.kind.parse()?,
        blocking: r.blocking,
        question: r.question,
        question_sha256: r.question_sha256,
        options: r.options.into_iter().map(to_wire_option).collect(),
        recommendation: r.recommendation,
        needs: r.needs.parse()?,
        asked_by: r.asked_by,
        asked_at: bus_time(&r.asked_at),
        status: r.status.parse()?,
        answer_verbatim: r.answer_verbatim,
        answer_kind,
        chosen_option: r.chosen_option,
        answered_by: r.answered_by,
        answered_host: r.answered_host,
        answered_at: bus_time(&r.answered_at),
        proof_kind,
        relayed_from_host: r.relayed_from_host,
        relayed_msg_ref: r.relayed_msg_ref,
        proof_key_id: r.proof_key_id,
        proof_sig: r.proof_sig,
        note_count: r.note_count,
    })
}

fn from_wire_decision(w: Decision) -> DecisionRow {
    DecisionRow {
        id: w.id,
        item_id: w.item_id,
        kind: w.kind.as_str().to_string(),
        blocking: w.blocking,
        question: w.question,
        question_sha256: w.question_sha256,
        options: w.options.into_iter().map(from_wire_option).collect(),
        recommendation: w.recommendation,
        needs: w.needs.as_str().to_string(),
        asked_by: w.asked_by,
        asked_at: store_time(&w.asked_at),
        status: w.status.as_str().to_string(),
        answer_verbatim: w.answer_verbatim,
        answer_kind: w.answer_kind.as_str().to_string(),
        chosen_option: w.chosen_option,
        answered_by: w.answered_by,
        answered_host: w.answered_host,
        answered_at: store_time(&w.answered_at),
        proof_kind: w
            .proof_kind
            .map(|p| p.as_str().to_string())
            .unwrap_or_default(),
        relayed_from_host: w.relayed_from_host,
        relayed_msg_ref: w.relayed_msg_ref,
        proof_key_id: w.proof_key_id,
        proof_sig: w.proof_sig,
        note_count: w.note_count,
    }
}

fn to_wire_decision_note(r: DecisionNoteRow) -> DecisionNote {
    DecisionNote {
        id: r.id,
        decision_id: r.decision_id,
        author: r.author,
        host: r.host,
        body: r.body,
        created_at: bus_time(&r.created_at),
    }
}

fn from_wire_decision_note(w: DecisionNote) -> DecisionNoteRow {
    DecisionNoteRow {
        id: w.id,
        decision_id: w.decision_id,
        author: w.author,
        host: w.host,
        body: w.body,
        created_at: store_time(&w.created_at),
    }
}

fn to_wire_detail(d: TaskDetailRow) -> Result<TaskDetail> {
    Ok(TaskDetail {
        item: to_wire_item(d.item)?,
        refs: d.refs.into_iter().map(to_wire_ref).collect(),
        deps: d.deps.into_iter().map(to_wire_dep).collect(),
        children: d
            .children
            .into_iter()
            .map(to_wire_item)
            .collect::<Result<Vec<_>>>()?,
        decisions: d
            .decisions
            .into_iter()
            .map(to_wire_decision)
            .collect::<Result<Vec<_>>>()?,
        notes: d
            .notes
            .into_iter()
            .map(to_wire_note)
            .collect::<Result<Vec<_>>>()?,
        installs: d
            .installs
            .into_iter()
            .map(to_wire_install)
            .collect::<Result<Vec<_>>>()?,
        artifacts: d
            .artifacts
            .into_iter()
            .map(to_wire_artifact)
            .collect::<Result<Vec<_>>>()?,
    })
}

impl AgentService {
    /// Single entry point for all fleet task and decision reads and mutations.
    ///
    /// Both local CLI commands and remote `OP_TASKS` RPC calls go through this
    /// dispatcher so caller vouching, state transitions, decision floors,
    /// proof checks, and `publish_changed` stay unified in one path.
    pub fn tasks(&self, caller: &TaskCaller, req: TaskRequest) -> Result<TaskReply> {
        match req.action {
            TaskAction::Info => self.tasks_info(),
            TaskAction::Where { id } => self.tasks_where(&id),
            TaskAction::Create(c) => self.tasks_create(caller, c),
            TaskAction::Claim(c) => self.tasks_claim(caller, c),
            TaskAction::Update(u) => self.tasks_update(caller, *u),
            TaskAction::Block(b) => self.tasks_block(caller, b),
            TaskAction::Done(d) => self.tasks_done(caller, d),
            TaskAction::List(l) => self.tasks_list(l),
            TaskAction::Ready(r) => self.tasks_ready(r),
            TaskAction::Show { id } => self.tasks_show(&id),
            TaskAction::Artifacts(a) => self.tasks_artifacts(a),
            TaskAction::MarkArtifactCleaned { artifact_id } => {
                self.tasks_mark_artifact_cleaned(artifact_id)
            }
            TaskAction::RecordInstall(ri) => self.tasks_record_install(caller, ri),
            TaskAction::Export => self.tasks_export(),
            TaskAction::Import(imp) => self.tasks_import(imp),
            TaskAction::DecideAsk(ask) => self.decide_ask(caller, ask),
            TaskAction::DecideSetNeeds(sn) => self.decide_set_needs(caller, sn),
            TaskAction::DecideAnswer(ans) => self.decide_answer(caller, ans),
            TaskAction::DecideNote(dn) => self.decide_note(caller, dn),
            TaskAction::DecideList(dl) => self.decide_list(dl),
            TaskAction::DecideShow { id } => self.decide_show(&id),
        }
    }

    fn store_host(&self) -> Result<&str> {
        validate_host(&self.cfg.host)?;
        Ok(&self.cfg.host)
    }

    fn configured_floors(&self) -> Result<TaskDecisionFloors> {
        self.cfg.tasks.floors.validate()?;
        Ok(TaskDecisionFloors {
            design: self.cfg.tasks.floors.design.parse()?,
            install: self.cfg.tasks.floors.install.parse()?,
            push: self.cfg.tasks.floors.push.parse()?,
            delete: self.cfg.tasks.floors.delete.parse()?,
        })
    }

    fn tasks_info(&self) -> Result<TaskReply> {
        let floors = self.configured_floors()?;
        let meta = self.storage.task_meta(&self.cfg.host)?;
        Ok(TaskReply::Info(TaskStoreInfo {
            store_host: meta.store_host,
            schema_version: meta.schema_version,
            prefixes: meta.prefixes,
            floors,
        }))
    }

    fn tasks_where(&self, id: &str) -> Result<TaskReply> {
        let found = self.storage.locate_task_or_decision(id)?;
        let meta = self.storage.task_meta(&self.cfg.host)?;
        Ok(TaskReply::Where(TaskWhereReply {
            id: id.to_string(),
            found: found.is_some(),
            store_host: if found.is_some() {
                meta.store_host
            } else {
                String::new()
            },
            kind: found.unwrap_or("").to_string(),
        }))
    }

    fn tasks_create(&self, caller: &TaskCaller, req: TaskCreateRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        if req.title.trim().is_empty() {
            bail!("task title cannot be empty");
        }
        let priority = validate_priority(req.priority.unwrap_or(TASK_DEFAULT_PRIORITY))?;
        for h in &req.target_hosts {
            validate_host(h)?;
        }
        let created_by = vouch_actor(caller)?;
        let (owner, claim_host, claim_agent, assigned_by) = if req.owner.is_empty() {
            (String::new(), String::new(), String::new(), String::new())
        } else {
            let (ag, h) = parse_owner_spec(&req.owner)?;
            (format!("{ag}@{h}"), h, ag, created_by.clone())
        };
        let item = self.storage.create_task_item(
            store_host,
            &NewTaskItem {
                title: req.title,
                body: req.body,
                parent_id: req.parent_id,
                depends_on: req.depends_on,
                repo: req.repo,
                target_hosts: req.target_hosts,
                owner,
                claim_host,
                claim_agent,
                assigned_by,
                priority,
                created_by,
            },
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    fn tasks_claim(&self, caller: &TaskCaller, req: TaskClaimRequest) -> Result<TaskReply> {
        let author = vouch_actor(caller)?;
        let (owner, claim_host, claim_agent, assigned_by) = if !req.as_owner.is_empty() {
            let (ag, h) = parse_owner_spec(&req.as_owner)?;
            (format!("{ag}@{h}"), h, ag, author.clone())
        } else {
            let Some(host) = &caller.verified_host else {
                bail!(
                    "cannot claim task without a verified host (pass --as <agent@host> or upgrade caller)"
                );
            };
            validate_host(host)?;
            let agent = if caller.agent.trim().is_empty() {
                "person".to_string()
            } else {
                let raw = caller.agent.trim();
                let name = raw.rsplit_once('@').map_or(raw, |(n, _)| n);
                validate_agent(name)?;
                name.to_string()
            };
            (
                format!("{agent}@{host}"),
                host.clone(),
                agent,
                String::new(),
            )
        };
        let item = self.storage.claim_task_item(
            &req.id,
            &owner,
            &claim_host,
            &claim_agent,
            &assigned_by,
            req.expected_version,
            &author,
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    fn tasks_update(&self, caller: &TaskCaller, req: TaskUpdateRequest) -> Result<TaskReply> {
        let author = vouch_actor(caller)?;
        if let Some(title) = &req.title
            && title.trim().is_empty()
        {
            bail!("task title cannot be empty");
        }
        if let Some(p) = req.priority {
            validate_priority(p)?;
        }
        if let Some(hosts) = &req.target_hosts {
            for h in hosts {
                validate_host(h)?;
            }
        }
        if req.release && req.owner.is_some() {
            bail!("cannot set both owner and release in the same update");
        }
        let parsed_owner = match &req.owner {
            Some(o) if !o.is_empty() => Some(parse_owner_spec(o)?),
            _ => None,
        };
        let validated_ref = match &req.git_ref {
            Some(r) => {
                let Some(verified_on) = &caller.verified_host else {
                    bail!("attaching a git ref requires a verified caller host");
                };
                validate_host(verified_on)?;
                if r.repo.trim().is_empty() {
                    bail!("git ref repo cannot be empty");
                }
                let sha = validate_commit_sha(&r.commit_sha)?;
                Some(NewTaskRef {
                    repo: r.repo.clone(),
                    branch: r.branch.clone(),
                    commit_sha: sha,
                    subject: r.subject.clone(),
                    verified_on: verified_on.clone(),
                    pushed_origin: r.pushed_origin,
                    origin_url: r.origin_url.clone(),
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
                a.host.clone()
            } else if let Some(vh) = &caller.verified_host {
                validate_host(vh)?;
                vh.clone()
            } else {
                bail!("artifact host is required for an unverified caller");
            };
            validated_artifacts.push(NewTaskArtifact {
                kind: a.kind.as_str().to_string(),
                host,
                ref_value: a.ref_value.clone(),
                created_by: author.clone(),
            });
        }

        let (item, _) = self
            .storage
            .mutate_task_item(&req.id, req.expected_version, |ctx| {
                let old_state: TaskState = ctx.item.state.parse()?;
                let prev_state: Option<TaskState> = if ctx.item.prev_state.is_empty() {
                    None
                } else {
                    Some(ctx.item.prev_state.parse()?)
                };

                if let Some(title) = &req.title {
                    ctx.item.title = title.clone();
                }
                if let Some(body) = &req.body {
                    ctx.item.body = body.clone();
                }
                if let Some(repo) = &req.repo {
                    ctx.item.repo = repo.clone();
                }
                if let Some(p) = req.priority {
                    ctx.item.priority = p;
                }
                if let Some(hosts) = &req.target_hosts {
                    ctx.item.target_hosts = hosts.clone();
                }
                if let Some(parent) = &req.parent_id {
                    ctx.check_parent_acyclic(parent)?;
                    ctx.item.parent_id = parent.clone();
                }

                for dep in &req.add_deps {
                    ctx.add_dep(dep)?;
                }
                for dep in &req.rm_deps {
                    ctx.remove_dep(dep)?;
                }

                let mut has_refs_after = !ctx.refs.is_empty();
                if let Some(new_ref) = &validated_ref {
                    ctx.attach_ref(new_ref)?;
                    has_refs_after = true;
                    let mut meta = BTreeMap::new();
                    meta.insert("repo".into(), serde_json::json!(new_ref.repo));
                    meta.insert("branch".into(), serde_json::json!(new_ref.branch));
                    meta.insert("commit_sha".into(), serde_json::json!(new_ref.commit_sha));
                    meta.insert(
                        "pushed_origin".into(),
                        serde_json::json!(new_ref.pushed_origin),
                    );
                    ctx.add_note(&NewTaskNote {
                        kind: TaskNoteKind::Ref.as_str().into(),
                        author: author.clone(),
                        body: format!(
                            "attached {}@{} ({})",
                            new_ref.repo,
                            &new_ref.commit_sha[..8],
                            new_ref.verified_on
                        ),
                        meta,
                    })?;
                }
                for art in &validated_artifacts {
                    ctx.add_artifact(art)?;
                }

                let target_state = if req.unblock {
                    if old_state != TaskState::Blocked {
                        bail!(
                            "cannot unblock {}: state is {:?}, expected \"blocked\"",
                            ctx.item.id,
                            old_state.as_str()
                        );
                    }
                    let restored = prev_state.unwrap_or(TaskState::Open);
                    if let Some(explicit) = req.state
                        && explicit != restored
                    {
                        bail!(
                            "unblock restores prev_state {:?}, conflicting with requested state {:?}",
                            restored.as_str(),
                            explicit.as_str()
                        );
                    }
                    restored
                } else if req.release && req.state.is_none() && old_state == TaskState::InProgress {
                    TaskState::Open
                } else {
                    req.state.unwrap_or(old_state)
                };

                let mut note_consumed = false;
                if target_state != old_state {
                    let mut transition_meta = BTreeMap::new();
                    transition_meta
                        .insert("old_state".into(), serde_json::json!(old_state.as_str()));
                    transition_meta.insert(
                        "new_state".into(),
                        serde_json::json!(target_state.as_str()),
                    );

                    match (old_state, target_state) {
                        (TaskState::Open, TaskState::InProgress) => {
                            bail!(
                                "cannot transition open -> in_progress via update; use `task claim` for atomic claiming"
                            );
                        }
                        (TaskState::Open, TaskState::Blocked | TaskState::Cancelled) => {}
                        (
                            TaskState::InProgress,
                            TaskState::Open
                            | TaskState::Review
                            | TaskState::Blocked
                            | TaskState::Cancelled,
                        ) => {}
                        (TaskState::InProgress, TaskState::Done) => {
                            if !ctx.open_blocking_decisions.is_empty() {
                                bail!(
                                    "cannot transition in_progress -> done while blocking decision(s) {} remain open",
                                    ctx.open_blocking_decisions.join(", ")
                                );
                            }
                            if has_refs_after || !ctx.item.target_hosts.is_empty() {
                                bail!(
                                    "cannot transition in_progress -> done while task has git refs or target_hosts; move to review or use `task done` with force_reason"
                                );
                            }
                        }
                        (
                            TaskState::Review,
                            TaskState::InProgress | TaskState::Blocked | TaskState::Cancelled,
                        ) => {}
                        (TaskState::Review, TaskState::Green) => {
                            if let Some(jid) = req.job_id {
                                ctx.check_job_passed(jid)?;
                                transition_meta
                                    .insert("job_id".into(), serde_json::json!(jid));
                            } else if req.no_job {
                                if req.note.trim().is_empty() {
                                    bail!(
                                        "review -> green with --no-job requires a non-empty note explaining why"
                                    );
                                }
                                transition_meta
                                    .insert("no_job".into(), serde_json::json!(true));
                            } else {
                                bail!(
                                    "review -> green requires an exit-0 job_id or explicit no_job with a note"
                                );
                            }
                        }
                        (
                            TaskState::Green,
                            TaskState::InProgress | TaskState::Blocked | TaskState::Cancelled,
                        ) => {}
                        (TaskState::Green, TaskState::Landed) => {
                            ctx.mark_head_refs_pushed()?;
                            if let Some(lc) = &req.land_check {
                                if let Some(vh) = &caller.verified_host {
                                    transition_meta
                                        .insert("checked_on".into(), serde_json::json!(vh));
                                }
                                if !lc.default_ref.is_empty() {
                                    transition_meta.insert(
                                        "default_ref".into(),
                                        serde_json::json!(lc.default_ref),
                                    );
                                }
                                if !lc.default_tip_sha.is_empty() {
                                    transition_meta.insert(
                                        "default_tip_sha".into(),
                                        serde_json::json!(lc.default_tip_sha),
                                    );
                                }
                            }
                        }
                        (TaskState::Landed, TaskState::InProgress | TaskState::Blocked) => {}
                        (TaskState::Landed, TaskState::Installed) => {
                            if ctx.item.target_hosts.is_empty() {
                                bail!(
                                    "cannot transition landed -> installed when target_hosts is empty; mark done instead"
                                );
                            }
                            let missing: Vec<&str> = ctx
                                .item
                                .target_hosts
                                .iter()
                                .filter(|h| {
                                    !ctx.installs
                                        .iter()
                                        .any(|ins| ins.host.eq_ignore_ascii_case(h))
                                })
                                .map(String::as_str)
                                .collect();
                            if !missing.is_empty() {
                                bail!(
                                    "cannot transition landed -> installed: missing verified installs for host(s) {}",
                                    missing.join(", ")
                                );
                            }
                        }
                        (TaskState::Landed, TaskState::Done) => {
                            if !ctx.item.target_hosts.is_empty() {
                                bail!(
                                    "cannot transition landed -> done while target_hosts {:?} still require install",
                                    ctx.item.target_hosts
                                );
                            }
                        }
                        (TaskState::Installed, TaskState::Done) => {}
                        (TaskState::Blocked, TaskState::Cancelled) => {}
                        (TaskState::Blocked, dst) => {
                            let expected = prev_state.unwrap_or(TaskState::Open);
                            if dst != expected {
                                bail!(
                                    "cannot transition blocked -> {:?}: unblock restores prev_state {:?} (or cancel)",
                                    dst.as_str(),
                                    expected.as_str()
                                );
                            }
                            if !ctx.open_blocking_decisions.is_empty() {
                                bail!(
                                    "cannot unblock {}: open blocking decision(s) {} must be answered first",
                                    ctx.item.id,
                                    ctx.open_blocking_decisions.join(", ")
                                );
                            }
                        }
                        (TaskState::Done | TaskState::Cancelled, TaskState::Open) => {
                            if req.note.trim().is_empty() {
                                bail!(
                                    "reopening a {:?} task to open requires a non-empty note",
                                    old_state.as_str()
                                );
                            }
                        }
                        (from, to) => {
                            bail!(
                                "invalid state transition {:?} -> {:?}",
                                from.as_str(),
                                to.as_str()
                            );
                        }
                    }

                    if target_state == TaskState::Blocked {
                        ctx.item.prev_state = old_state.as_str().to_string();
                        if !req.note.is_empty() {
                            ctx.item.blocked_reason = req.note.clone();
                        }
                    } else if old_state == TaskState::Blocked {
                        ctx.item.prev_state.clear();
                        ctx.item.blocked_reason.clear();
                    }

                    if old_state == TaskState::InProgress && target_state == TaskState::Open {
                        clear_owner(ctx.item);
                    }
                    if target_state.is_terminal() {
                        ctx.item.closed_at = ctx.now;
                    } else if old_state.is_terminal() && target_state == TaskState::Open {
                        ctx.item.closed_at = StoreTime::zero();
                    }
                    ctx.item.state = target_state.as_str().to_string();

                    let kind = if req.release && target_state == TaskState::Open {
                        TaskNoteKind::Release
                    } else {
                        TaskNoteKind::Transition
                    };
                    let body = if !req.note.is_empty() {
                        note_consumed = true;
                        req.note.clone()
                    } else {
                        format!("{} -> {}", old_state.as_str(), target_state.as_str())
                    };
                    ctx.add_note(&NewTaskNote {
                        kind: kind.as_str().into(),
                        author: author.clone(),
                        body,
                        meta: transition_meta,
                    })?;
                }

                if req.release {
                    let had_owner = !ctx.item.owner.is_empty();
                    clear_owner(ctx.item);
                    if target_state == old_state && had_owner {
                        let body = if !req.note.is_empty() {
                            note_consumed = true;
                            req.note.clone()
                        } else {
                            "released claim".to_string()
                        };
                        ctx.add_note(&NewTaskNote {
                            kind: TaskNoteKind::Release.as_str().into(),
                            author: author.clone(),
                            body,
                            meta: BTreeMap::new(),
                        })?;
                    }
                } else if let Some((ag, h)) = &parsed_owner {
                    ctx.item.owner = format!("{ag}@{h}");
                    ctx.item.claim_host = h.clone();
                    ctx.item.claim_agent = ag.clone();
                    ctx.item.assigned_by = author.clone();
                    ctx.item.claimed_at = ctx.now;
                } else if matches!(&req.owner, Some(o) if o.is_empty()) {
                    clear_owner(ctx.item);
                }

                if !req.note.is_empty() && !note_consumed {
                    ctx.add_note(&NewTaskNote {
                        kind: TaskNoteKind::Note.as_str().into(),
                        author: author.clone(),
                        body: req.note.clone(),
                        meta: BTreeMap::new(),
                    })?;
                }

                Ok(())
            })?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    fn tasks_block(&self, caller: &TaskCaller, req: TaskBlockRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let floors = self.configured_floors()?;
        if !req.decision_id.is_empty() && req.ask.is_some() {
            bail!("specify either decision_id or ask when blocking a task, not both");
        }
        let author = vouch_actor(caller)?;
        let new_decision = match &req.ask {
            Some(ask) => {
                let (needs, sha) = validate_decision_ask(ask, &floors)?;
                Some(NewDecision {
                    item_id: req.id.clone(),
                    kind: ask.kind.as_str().to_string(),
                    blocking: true,
                    question: ask.question.clone(),
                    question_sha256: sha,
                    options: ask.options.iter().cloned().map(from_wire_option).collect(),
                    recommendation: ask.recommendation.clone(),
                    needs: needs.as_str().to_string(),
                    asked_by: author.clone(),
                })
            }
            None => None,
        };

        let (item, decision) = self.storage.block_task_item(
            store_host,
            &req.id,
            &req.reason,
            &req.decision_id,
            new_decision.as_ref(),
            &author,
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        let (decision_id, needs) = match decision {
            Some(d) => {
                self.publish_changed_id(CHANGED_DECISIONS, &d.id);
                let n: DecisionNeeds = d.needs.parse()?;
                (d.id, Some(n))
            }
            None => (String::new(), None),
        };
        Ok(TaskReply::Blocked(TaskBlockReply {
            item_id: item.id,
            state: TaskState::Blocked,
            decision_id,
            needs,
            blocked_reason: item.blocked_reason,
        }))
    }

    fn tasks_done(&self, caller: &TaskCaller, req: TaskDoneRequest) -> Result<TaskReply> {
        let author = vouch_actor(caller)?;
        let forced = !req.force_reason.trim().is_empty();
        let (item, _) = self.storage.mutate_task_item(&req.id, None, |ctx| {
            let old_state: TaskState = ctx.item.state.parse()?;
            if !matches!(
                old_state,
                TaskState::InProgress | TaskState::Landed | TaskState::Installed
            ) {
                bail!(
                    "cannot mark {} done from state {:?}: allowed from in_progress, landed or installed",
                    ctx.item.id,
                    old_state.as_str()
                );
            }
            if !forced {
                if !ctx.open_blocking_decisions.is_empty() {
                    bail!(
                        "cannot mark {} done: open blocking decision(s) {} exist (answer them or pass force_reason)",
                        ctx.item.id,
                        ctx.open_blocking_decisions.join(", ")
                    );
                }
                if old_state == TaskState::InProgress
                    && (!ctx.refs.is_empty() || !ctx.item.target_hosts.is_empty())
                {
                    bail!(
                        "cannot mark {} done directly from in_progress: task has unlanded git refs or target_hosts (pass force_reason to override)",
                        ctx.item.id
                    );
                }
                if old_state == TaskState::Landed && !ctx.item.target_hosts.is_empty() {
                    bail!(
                        "cannot mark {} done from landed while target_hosts {:?} are configured (record installs or pass force_reason)",
                        ctx.item.id,
                        ctx.item.target_hosts
                    );
                }
            }
            ctx.item.state = TaskState::Done.as_str().to_string();
            ctx.item.closed_at = ctx.now;
            let mut meta = BTreeMap::new();
            meta.insert("old_state".into(), serde_json::json!(old_state.as_str()));
            meta.insert("new_state".into(), serde_json::json!("done"));
            if forced {
                meta.insert(
                    "force_reason".into(),
                    serde_json::json!(req.force_reason.trim()),
                );
            }
            let body = if !req.note.is_empty() {
                req.note.clone()
            } else if forced {
                format!("done (forced: {})", req.force_reason.trim())
            } else {
                format!("{} -> done", old_state.as_str())
            };
            ctx.add_note(&NewTaskNote {
                kind: TaskNoteKind::Transition.as_str().into(),
                author: author.clone(),
                body,
                meta,
            })?;
            Ok(())
        })?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    fn tasks_list(&self, req: TaskListRequest) -> Result<TaskReply> {
        let rows = self.storage.list_task_items(&TaskItemFilter {
            state: req.state.map(|s| s.as_str().to_string()),
            owner: req.owner,
            repo: req.repo,
            parent_id: req.parent_id,
            all: req.all,
        })?;
        let items = rows
            .into_iter()
            .map(to_wire_item)
            .collect::<Result<Vec<_>>>()?;
        Ok(TaskReply::Items(items))
    }

    fn tasks_ready(&self, req: TaskReadyRequest) -> Result<TaskReply> {
        let rows = self.storage.ready_task_items(&req.repo, &req.parent_id)?;
        let items = rows
            .into_iter()
            .map(to_wire_item)
            .collect::<Result<Vec<_>>>()?;
        Ok(TaskReply::Items(items))
    }

    fn tasks_show(&self, id: &str) -> Result<TaskReply> {
        let detail = self
            .storage
            .get_task_detail(id)?
            .ok_or_else(|| anyhow!("task {id:?} not found"))?;
        Ok(TaskReply::Detail(to_wire_detail(detail)?))
    }

    fn tasks_artifacts(&self, req: TaskArtifactsRequest) -> Result<TaskReply> {
        let rows = self.storage.list_task_artifacts(&TaskArtifactFilter {
            item_id: req.item_id,
            landed: req.landed,
            uncleaned: req.uncleaned,
            host: req.host,
            repo: req.repo,
            kind: req.kind.map(|k| k.as_str().to_string()),
        })?;
        let arts = rows
            .into_iter()
            .map(to_wire_artifact)
            .collect::<Result<Vec<_>>>()?;
        Ok(TaskReply::Artifacts(arts))
    }

    fn tasks_mark_artifact_cleaned(&self, artifact_id: i64) -> Result<TaskReply> {
        let art = self.storage.mark_task_artifact_cleaned(artifact_id)?;
        self.publish_changed_id(CHANGED_TASKS, &art.item_id);
        Ok(TaskReply::Artifact(to_wire_artifact(art)?))
    }

    fn tasks_record_install(
        &self,
        caller: &TaskCaller,
        req: TaskRecordInstallRequest,
    ) -> Result<TaskReply> {
        validate_host(&req.host)?;
        let commit = req.build_commit.trim();
        if commit.is_empty() {
            bail!("install build_commit cannot be empty");
        }
        if commit.ends_with("-dirty") {
            bail!("a -dirty build ({commit}) never satisfies installed");
        }
        let author = vouch_actor(caller)?;
        let item = self.storage.record_task_install(
            &req.item_id,
            &req.host,
            commit,
            req.source.as_str(),
            &author,
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    fn tasks_export(&self) -> Result<TaskReply> {
        let snap = self.storage.export_task_snapshot(&self.cfg.host)?;
        let mut out = String::new();
        let push = |out: &mut String, rec: &TaskExportRecord| -> Result<()> {
            out.push_str(&serde_json::to_string(rec)?);
            out.push('\n');
            Ok(())
        };
        push(
            &mut out,
            &TaskExportRecord::Meta(TaskExportMeta {
                schema_version: snap.meta.schema_version,
                store_host: snap.meta.store_host,
                prefixes: snap.meta.prefixes,
                next_task_seq: snap.meta.next_task_seq,
                next_decision_seq: snap.meta.next_decision_seq,
            }),
        )?;
        for item in snap.items {
            push(&mut out, &TaskExportRecord::Item(to_wire_item(item)?))?;
        }
        for dep in snap.deps {
            push(&mut out, &TaskExportRecord::Dep(to_wire_dep(dep)))?;
        }
        for r in snap.refs {
            push(&mut out, &TaskExportRecord::Ref(to_wire_ref(r)))?;
        }
        for ins in snap.installs {
            push(&mut out, &TaskExportRecord::Install(to_wire_install(ins)?))?;
        }
        for note in snap.notes {
            push(&mut out, &TaskExportRecord::Note(to_wire_note(note)?))?;
        }
        for art in snap.artifacts {
            push(
                &mut out,
                &TaskExportRecord::Artifact(to_wire_artifact(art)?),
            )?;
        }
        for dec in snap.decisions {
            push(
                &mut out,
                &TaskExportRecord::Decision(to_wire_decision(dec)?),
            )?;
        }
        for dn in snap.decision_notes {
            push(
                &mut out,
                &TaskExportRecord::DecisionNote(to_wire_decision_note(dn)),
            )?;
        }
        Ok(TaskReply::Export(TaskExportReply { jsonl: out }))
    }

    fn tasks_import(&self, req: TaskImportRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let mut snap = TaskSnapshot {
            meta: TaskMeta {
                schema_version: TASK_SCHEMA_VERSION,
                ..Default::default()
            },
            ..Default::default()
        };
        for (idx, line) in req.jsonl.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let rec: TaskExportRecord = serde_json::from_str(trimmed)
                .with_context(|| format!("parsing import JSONL line {}", idx + 1))?;
            match rec {
                TaskExportRecord::Meta(m) => {
                    snap.meta = TaskMeta {
                        schema_version: if m.schema_version == 0 {
                            TASK_SCHEMA_VERSION
                        } else {
                            m.schema_version
                        },
                        store_host: m.store_host,
                        prefixes: m.prefixes,
                        next_task_seq: m.next_task_seq,
                        next_decision_seq: m.next_decision_seq,
                    };
                }
                TaskExportRecord::Item(it) => snap.items.push(from_wire_item(it)),
                TaskExportRecord::Dep(d) => snap.deps.push(from_wire_dep(d)),
                TaskExportRecord::Ref(r) => snap.refs.push(from_wire_ref(r)),
                TaskExportRecord::Install(ins) => snap.installs.push(from_wire_install(ins)),
                TaskExportRecord::Note(n) => snap.notes.push(from_wire_note(n)),
                TaskExportRecord::Artifact(a) => snap.artifacts.push(from_wire_artifact(a)),
                TaskExportRecord::Decision(d) => snap.decisions.push(from_wire_decision(d)),
                TaskExportRecord::DecisionNote(dn) => {
                    snap.decision_notes.push(from_wire_decision_note(dn))
                }
            }
        }
        let counts = self.storage.import_task_snapshot(store_host, &snap)?;
        let task_rows = counts.items
            + counts.deps
            + counts.refs
            + counts.installs
            + counts.notes
            + counts.artifacts;
        let dec_rows = counts.decisions + counts.decision_notes;
        if task_rows > 0 {
            self.publish_changed_id(CHANGED_TASKS, "");
        }
        if dec_rows > 0 {
            self.publish_changed_id(CHANGED_DECISIONS, "");
        }
        Ok(TaskReply::Import(TaskImportReply {
            items: counts.items,
            deps: counts.deps,
            refs: counts.refs,
            installs: counts.installs,
            notes: counts.notes,
            artifacts: counts.artifacts,
            decisions: counts.decisions,
            decision_notes: counts.decision_notes,
            prefixes_added: counts.prefixes_added,
        }))
    }

    fn decide_ask(&self, caller: &TaskCaller, req: DecisionAskRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let floors = self.configured_floors()?;
        let (needs, sha) = validate_decision_ask(&req, &floors)?;
        let asked_by = vouch_actor(caller)?;
        let dec = self.storage.create_decision(
            store_host,
            &NewDecision {
                item_id: req.item_id,
                kind: req.kind.as_str().to_string(),
                blocking: req.blocking,
                question: req.question,
                question_sha256: sha,
                options: req.options.into_iter().map(from_wire_option).collect(),
                recommendation: req.recommendation,
                needs: needs.as_str().to_string(),
                asked_by,
            },
        )?;
        self.publish_changed_id(CHANGED_DECISIONS, &dec.id);
        Ok(TaskReply::Decision(to_wire_decision(dec)?))
    }

    fn decide_set_needs(
        &self,
        caller: &TaskCaller,
        req: DecisionSetNeedsRequest,
    ) -> Result<TaskReply> {
        let floors = self.configured_floors()?;
        if req.needs == DecisionNeeds::Signed {
            bail!("cannot set needs = signed: no signing is configured");
        }
        let current = self
            .storage
            .get_decision(&req.id)?
            .ok_or_else(|| anyhow!("decision {:?} not found", req.id))?;
        let status: DecisionStatus = current.status.parse()?;
        if status != DecisionStatus::Open {
            bail!(
                "cannot change needs on decision {}: status is {:?}, expected \"open\"",
                req.id,
                status.as_str()
            );
        }
        let kind: DecisionKind = current.kind.parse()?;
        let current_needs: DecisionNeeds = current.needs.parse()?;
        let floor = floors.floor_for(kind);

        if req.needs == current_needs {
            return Ok(TaskReply::Decision(to_wire_decision(current)?));
        }

        if req.needs < current_needs {
            // Lowering requires a verified non-legacy person caller supplying
            // direct proof >= the current level, and never below the kind floor.
            let Some(host) = &caller.verified_host else {
                bail!(
                    "cannot lower decision {} needs from an unverified legacy caller",
                    req.id
                );
            };
            validate_host(host)?;
            if !caller.agent.trim().is_empty() {
                bail!(
                    "agents may raise decision needs, but only a person may lower {} from {:?} to {:?}",
                    req.id,
                    current_needs.as_str(),
                    req.needs.as_str()
                );
            }
            if req.needs < floor {
                bail!(
                    "cannot lower decision {} below the configured floor for kind {:?} ({:?})",
                    req.id,
                    kind.as_str(),
                    floor.as_str()
                );
            }
            match &caller.proof {
                None => bail!(
                    "lowering decision {} from {:?} to {:?} requires person proof >= {:?}",
                    req.id,
                    current_needs.as_str(),
                    req.needs.as_str(),
                    current_needs.as_str()
                ),
                Some(AnswerProof::Signed { .. }) => {
                    bail!("cannot verify signed proof: no signing is configured");
                }
                Some(AnswerProof::Relayed { .. }) => {
                    bail!(
                        "cannot lower decision {} with a relayed proof; lowering requires direct person proof",
                        req.id
                    );
                }
                Some(p @ (AnswerProof::Person | AnswerProof::UiDirect)) => {
                    if !p.kind().satisfies(current_needs) {
                        bail!(
                            "proof {:?} does not satisfy current needs {:?} to lower decision {}",
                            p.kind().as_str(),
                            current_needs.as_str(),
                            req.id
                        );
                    }
                }
            }
        }

        let updated = self
            .storage
            .set_decision_needs(&req.id, req.needs.as_str())?;
        self.publish_changed_id(CHANGED_DECISIONS, &updated.id);
        Ok(TaskReply::Decision(to_wire_decision(updated)?))
    }

    fn decide_answer(&self, caller: &TaskCaller, req: DecisionAnswerRequest) -> Result<TaskReply> {
        // Verify floors config is valid even on answer.
        let _ = self.configured_floors()?;
        let Some(verified_host) = &caller.verified_host else {
            bail!(
                "cannot answer decision {} from an unverified legacy caller",
                req.id
            );
        };
        validate_host(verified_host)?;
        if req.answer_verbatim.trim().is_empty() {
            bail!("decision answer text cannot be empty");
        }
        let Some(proof) = &caller.proof else {
            bail!("answering decision {} requires proof", req.id);
        };

        let (proof_kind, answered_by, relayed_from_host, relayed_msg_ref) = match proof {
            AnswerProof::Signed { .. } => {
                bail!(
                    "cannot accept signed proof on decision {}: no signing is configured",
                    req.id
                );
            }
            AnswerProof::Relayed { from_host, msg_ref } => {
                let msg_ref = msg_ref.trim();
                if msg_ref.is_empty() {
                    bail!(
                        "relayed decision answer on {} requires a non-empty msg_ref",
                        req.id
                    );
                }
                let raw_agent = caller.agent.trim();
                if raw_agent.is_empty() {
                    bail!(
                        "relayed decision answer on {} must come from a named relaying agent, never a person",
                        req.id
                    );
                }
                let agent_name = raw_agent.rsplit_once('@').map_or(raw_agent, |(n, _)| n);
                if agent_name.eq_ignore_ascii_case("person") {
                    bail!(
                        "relayed decision answer on {} must record the relaying agent@host, never \"person\"",
                        req.id
                    );
                }
                validate_agent(agent_name)?;
                (
                    ProofKind::Relayed,
                    format!("{agent_name}@{verified_host}"),
                    from_host.trim().to_string(),
                    msg_ref.to_string(),
                )
            }
            AnswerProof::Person | AnswerProof::UiDirect => {
                if !caller.agent.trim().is_empty() {
                    bail!(
                        "agent {:?} cannot close decision {} with {:?} proof",
                        caller.agent,
                        req.id,
                        proof.kind().as_str()
                    );
                }
                (
                    proof.kind(),
                    format!("person@{verified_host}"),
                    String::new(),
                    String::new(),
                )
            }
        };

        let dec = self
            .storage
            .get_decision(&req.id)?
            .ok_or_else(|| anyhow!("decision {:?} not found", req.id))?;
        let status: DecisionStatus = dec.status.parse()?;
        if status != DecisionStatus::Open {
            bail!(
                "cannot answer decision {}: status is {:?}, expected \"open\"",
                req.id,
                status.as_str()
            );
        }
        let needs: DecisionNeeds = dec.needs.parse()?;
        if !proof_kind.satisfies(needs) {
            if proof_kind == ProofKind::Relayed {
                bail!(
                    "decision {} requires needs = {:?}, which relayed proof cannot satisfy (use `decide note` to record the relayed reply without closing)",
                    req.id,
                    needs.as_str()
                );
            }
            bail!(
                "decision {} requires needs = {:?}, which proof {:?} cannot satisfy",
                req.id,
                needs.as_str(),
                proof_kind.as_str()
            );
        }
        if !req.chosen_option.is_empty()
            && !dec.options.is_empty()
            && !dec.options.iter().any(|o| o.key == req.chosen_option)
        {
            let keys: Vec<&str> = dec.options.iter().map(|o| o.key.as_str()).collect();
            bail!(
                "invalid option {:?} for decision {}: expected one of {}",
                req.chosen_option,
                req.id,
                keys.join(", ")
            );
        }

        let (updated, unblocked) = self.storage.answer_decision(
            &req.id,
            &DecisionAnswerUpdate {
                answer_verbatim: req.answer_verbatim,
                chosen_option: req.chosen_option,
                answered_by,
                answered_host: verified_host.clone(),
                proof_kind: proof_kind.as_str().to_string(),
                relayed_from_host,
                relayed_msg_ref,
                proof_key_id: String::new(),
                proof_sig: String::new(),
            },
        )?;
        self.publish_changed_id(CHANGED_DECISIONS, &updated.id);
        for task_id in &unblocked {
            self.publish_changed_id(CHANGED_TASKS, task_id);
        }
        Ok(TaskReply::DecisionAnswered(DecisionAnswerReply {
            decision: to_wire_decision(updated)?,
            unblocked,
        }))
    }

    fn decide_note(&self, caller: &TaskCaller, req: DecisionNoteRequest) -> Result<TaskReply> {
        if req.body.trim().is_empty() {
            bail!("decision note body cannot be empty");
        }
        let author = vouch_actor(caller)?;
        let host = match &caller.verified_host {
            Some(h) => {
                validate_host(h)?;
                h.clone()
            }
            None => HOST_NOT_VERIFIED.to_string(),
        };
        let note = self
            .storage
            .add_decision_note(&req.id, &author, &host, &req.body)?;
        self.publish_changed_id(CHANGED_DECISIONS, &req.id);
        Ok(TaskReply::DecisionNote(to_wire_decision_note(note)))
    }

    fn decide_list(&self, req: DecisionListRequest) -> Result<TaskReply> {
        let rows = self.storage.list_decisions(&DecisionFilter {
            all: req.all,
            item_id: req.item_id,
            needs: req.needs.map(|n| n.as_str().to_string()),
            kind: req.kind.map(|k| k.as_str().to_string()),
        })?;
        let decisions = rows
            .into_iter()
            .map(to_wire_decision)
            .collect::<Result<Vec<_>>>()?;
        Ok(TaskReply::Decisions(decisions))
    }

    fn decide_show(&self, id: &str) -> Result<TaskReply> {
        let (dec, notes) = self
            .storage
            .get_decision_detail(id)?
            .ok_or_else(|| anyhow!("decision {id:?} not found"))?;
        Ok(TaskReply::DecisionDetail(DecisionDetail {
            decision: to_wire_decision(dec)?,
            notes: notes.into_iter().map(to_wire_decision_note).collect(),
        }))
    }
}

fn clear_owner(item: &mut TaskItemRow) {
    item.owner.clear();
    item.claim_host.clear();
    item.claim_agent.clear();
    item.assigned_by.clear();
    item.claimed_at = StoreTime::zero();
}
