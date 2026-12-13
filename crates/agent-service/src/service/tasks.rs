//! Single write path for the fleet task & decision layer (`docs/TASKS.md`).
//!
//! Both the local CLI on the store host and remote bus calls (`OP_TASKS`)
//! dispatch through [`AgentService::tasks`], carrying a [`TaskCaller`] that
//! separates the verified caller host from the caller's self-reported agent
//! name and optional decision proof.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;

use anyhow::{Context, Result, anyhow, bail};
use sha2::{Digest, Sha256};

use agent_base::config::{TaskCheckConfig, scripts_dir, validate_task_check_entry};
use agent_base::gostd::filepath;
use agent_bus::{
    AnswerKind, AnswerProof, BatchChildProof, BatchGreenedChild, BatchSkippedChild,
    CHANGED_DECISIONS, CHANGED_PRACTICE, CHANGED_TASKS, Caller, Decision, DecisionAnswerReply,
    DecisionAnswerRequest, DecisionAskRequest, DecisionDetail, DecisionKind, DecisionListRequest,
    DecisionNeeds, DecisionNote, DecisionNoteRequest, DecisionOption, DecisionRecordReply,
    DecisionRecordRequest, DecisionSetNeedsRequest, DecisionStatus, HOST_NOT_VERIFIED,
    LAND_MATCH_BATCH, LAND_MATCH_CONTAINED, LAND_MATCH_EXPLICIT, LAND_MATCH_PATCH_ID,
    LAND_MATCH_SQUASH_PATCH_ID, MAX_CHECK_SCRIPT_BYTES, ProofKind, TASK_DEFAULT_PRIORITY,
    TASK_SCHEMA_VERSION, TaskAction, TaskArtifact, TaskArtifactKind, TaskArtifactsRequest,
    TaskBlockReply, TaskBlockRequest, TaskCheckReply, TaskCheckScriptReply, TaskClaimRequest,
    TaskConfigReply, TaskConfigSetCheckRequest, TaskConfigSetFloorRequest,
    TaskConfigSetSourceRequest, TaskCreateRequest, TaskDecisionFloors, TaskDep, TaskDetail,
    TaskDoneRequest, TaskExportMeta, TaskExportRecord, TaskExportReply, TaskImportReply,
    TaskImportRequest, TaskInstall, TaskInstallSource, TaskItem, TaskKind, TaskListRequest,
    TaskMarkArtifactsCleanedRequest, TaskNote, TaskNoteKind, TaskReadyRequest,
    TaskRecordCheckRequest, TaskRecordInstallRequest, TaskRef, TaskRegisteredCheck, TaskReply,
    TaskRequest, TaskState, TaskStoreInfo, TaskUpdateRequest, TaskWhereReply, Time as BusTime,
    validate_agent, validate_host,
};
use agent_source::Source as _;
use agent_store::Time as StoreTime;
use agent_store::task_items::{
    BatchChildGreenInput, DecisionAnswerUpdate, DecisionFilter, DecisionNoteRow, DecisionOptionRow,
    DecisionRow, MAX_TASK_SEQ, NewDecision, NewTaskArtifact, NewTaskItem, NewTaskNote, NewTaskRef,
    RegisteredCheck, TaskArtifactFilter, TaskArtifactRow, TaskCheckInput, TaskDepRow,
    TaskDetailRow, TaskInstallRow, TaskItemFilter, TaskItemRow, TaskMeta, TaskNoteRow, TaskRefRow,
    TaskSnapshot, parse_decision_id, parse_task_id,
};
use agent_store::{
    NewPracticeProposal, PRACTICE_PROPOSAL_ACTION_ACCEPT, PRACTICE_PROPOSAL_ACTION_COMMENT,
    PRACTICE_PROPOSAL_ACTION_DECLINE, PRACTICE_PROPOSAL_ACTION_WITHDRAW, PracticeProposalRecord,
};
use agent_wire::{PracticeProposal, PracticeProposalsReply, PracticeProposeRequest, ProposalNote};

use super::agent_service::AgentService;
use super::events::bus_time;

/// Typed error returned by `AgentService::tasks` when a task item ID does not exist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskNotFoundError {
    pub id: String,
}

impl std::fmt::Display for TaskNotFoundError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "task {:?} not found", self.id)
    }
}

impl std::error::Error for TaskNotFoundError {}

/// Verified host and claimed identity for an [`AgentService::tasks`] call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskCaller {
    /// Bus-verified host of the caller (`Some(local_host)` for local CLI calls
    /// on the store host; `None` only for defensive unverified checks/tests).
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
    /// [`TaskRequest`]. A missing `Caller` (in-process call without bus context)
    /// yields `verified_host: None`.
    pub fn from_bus(bus_caller: Option<&Caller>, req: &TaskRequest) -> Self {
        Self {
            verified_host: bus_caller.map(|c| c.host.clone()),
            agent: req.from.clone(),
            proof: req.proof.clone(),
        }
    }

    /// Unverified caller (`verified_host: None`), for tests and defensive paths.
    pub fn unverified(agent: impl Into<String>, proof: Option<AnswerProof>) -> Self {
        Self {
            verified_host: None,
            agent: agent.into(),
            proof,
        }
    }
}

/// Largest `error_signature` accepted on a report (schema v3): an attached
/// failed command with its output tail fits well inside it.
const MAX_ERROR_SIGNATURE_LEN: usize = 16 * 1024;

fn store_time(t: &BusTime) -> StoreTime {
    StoreTime(t.0)
}

const MAX_IDENTITY_LEN: usize = 128;

pub(crate) use agent_base::util::is_disallowed_identity_char;

fn validate_identity_text(field: &str, value: &str) -> Result<()> {
    if value.chars().count() > MAX_IDENTITY_LEN {
        bail!("invalid {field}: exceeds maximum length of {MAX_IDENTITY_LEN} characters");
    }
    if let Some(bad) = value.chars().find(|&c| is_disallowed_identity_char(c)) {
        bail!(
            "invalid {field}: disallowed control or format character U+{:04X}",
            bad as u32
        );
    }
    Ok(())
}

/// Refuses newlines, control characters, and bidi/zero-width format characters
/// in single-line fields (title, question, option keys/labels, recommendation,
/// source, line, blocked_reason) so values cannot spoof additional output rows.
fn validate_single_line_text(field: &str, value: &str) -> Result<()> {
    if let Some(bad) = value.chars().find(|&c| is_disallowed_identity_char(c)) {
        bail!(
            "invalid {field}: disallowed newline, control, or format character U+{:04X}",
            bad as u32
        );
    }
    Ok(())
}

fn vouch_actor(caller: &TaskCaller) -> Result<String> {
    validate_identity_text("caller.agent", &caller.agent)?;
    let actor = match &caller.verified_host {
        Some(host) => {
            validate_host(host)?;
            let claimed = caller.agent.trim();
            if claimed.is_empty() {
                format!("person@{host}")
            } else {
                let name = claimed.rsplit_once('@').map_or(claimed, |(n, _)| n);
                validate_agent(name)?;
                format!("{name}@{host}")
            }
        }
        None => {
            let claimed = caller.agent.trim();
            if claimed.is_empty() {
                format!("remote {HOST_NOT_VERIFIED}")
            } else if claimed.ends_with(HOST_NOT_VERIFIED) {
                claimed.to_string()
            } else {
                format!("{claimed} {HOST_NOT_VERIFIED}")
            }
        }
    };
    validate_identity_text("caller", &actor)?;
    Ok(actor)
}

fn parse_owner_spec(spec: &str) -> Result<(String, String)> {
    validate_identity_text("owner", spec)?;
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

fn validate_revision(rev: &str) -> Result<String> {
    let trimmed = rev.trim();
    if trimmed.len() != 40 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid revision {rev:?}: expected a canonical 40-character hex revision id");
    }
    Ok(trimmed.to_ascii_lowercase())
}

fn parse_valid_floor(kind: &str, raw: &str) -> Result<DecisionNeeds> {
    match raw.trim() {
        "relay" => Ok(DecisionNeeds::Relay),
        "person" => Ok(DecisionNeeds::Person),
        "signed" => {
            bail!("tasks.floors.{kind}: \"signed\" cannot be used because no signing is configured")
        }
        other => {
            bail!("tasks.floors.{kind}: invalid floor {other:?}: expected \"relay\" or \"person\"")
        }
    }
}

fn lookup_check<'a>(
    checks: &'a BTreeMap<String, TaskCheckConfig>,
    source: &str,
) -> Option<&'a TaskCheckConfig> {
    let trimmed = source.trim();
    if trimmed.is_empty() {
        return None;
    }
    checks.get(trimmed).or_else(|| {
        checks
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(trimmed))
            .map(|(_, v)| v)
    })
}

pub(crate) fn question_sha256(question: &str, options: &[DecisionOption]) -> Result<String> {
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

fn validate_decision_question(
    question: &str,
    recommendation: &str,
    options: &[DecisionOption],
    kind: DecisionKind,
    requested_needs: Option<DecisionNeeds>,
    floors: &TaskDecisionFloors,
) -> Result<(DecisionNeeds, String)> {
    if question.trim().is_empty() {
        bail!("decision question cannot be empty");
    }
    validate_single_line_text("question", question)?;
    validate_single_line_text("recommendation", recommendation)?;
    let mut seen_keys = BTreeSet::new();
    for opt in options {
        if opt.key.trim().is_empty() {
            bail!("decision option key cannot be empty");
        }
        validate_single_line_text("option.key", &opt.key)?;
        validate_single_line_text("option.label", &opt.label)?;
        validate_single_line_text("option.detail", &opt.detail)?;
        if !seen_keys.insert(opt.key.as_str()) {
            bail!("duplicate decision option key {:?}", opt.key);
        }
    }
    let floor = floors.floor_for(kind);
    let needs = requested_needs.unwrap_or(floor);
    if needs == DecisionNeeds::Signed {
        bail!("cannot require needs = signed: no signing is configured");
    }
    if needs < floor {
        bail!(
            "decision kind {:?} requires at least needs = {:?} (configured floor), got {:?}",
            kind.as_str(),
            floor.as_str(),
            needs.as_str()
        );
    }
    let sha = question_sha256(question, options)?;
    Ok((needs, sha))
}

fn validate_decision_ask(
    ask: &DecisionAskRequest,
    floors: &TaskDecisionFloors,
) -> Result<(DecisionNeeds, String)> {
    validate_decision_question(
        &ask.question,
        &ask.recommendation,
        &ask.options,
        ask.kind,
        ask.needs,
        floors,
    )
}

struct VerifiedAnswerProof {
    verified_host: String,
    proof_kind: ProofKind,
    answered_by: String,
    relayed_from_host: String,
    relayed_msg_ref: String,
    relayed_msg_created_at: Option<BusTime>,
}

fn validate_answer_proof(caller: &TaskCaller, label: &str) -> Result<VerifiedAnswerProof> {
    validate_identity_text("caller.agent", &caller.agent)?;
    let Some(verified_host) = &caller.verified_host else {
        bail!("cannot {label} from an unverified legacy caller");
    };
    validate_host(verified_host)?;
    let Some(proof) = &caller.proof else {
        bail!("{label} requires proof");
    };
    let (proof_kind, answered_by, relayed_from_host, relayed_msg_ref, relayed_msg_created_at) =
        match proof {
            AnswerProof::Signed { .. } => {
                bail!("cannot accept signed proof when {label}: no signing is configured");
            }
            AnswerProof::Relayed {
                from_host,
                msg_ref,
                msg_created_at,
            } => {
                validate_identity_text("relayed_msg_ref", msg_ref)?;
                let msg_ref = msg_ref.trim();
                if msg_ref.is_empty() {
                    bail!("relayed proof when {label} requires a non-empty msg_ref");
                }
                let Some((ref_host, ref_seq)) = msg_ref.split_once(':') else {
                    bail!(
                        "relayed proof when {label} requires msg_ref in HOST:N format, got {msg_ref:?}"
                    );
                };
                validate_host(ref_host)?;
                if ref_seq.is_empty()
                    || !ref_seq.bytes().all(|b| b.is_ascii_digit())
                    || ref_seq.parse::<i64>().unwrap_or(0) <= 0
                {
                    bail!(
                        "relayed proof when {label} requires a positive message id in msg_ref HOST:N, got {msg_ref:?}"
                    );
                }
                if !ref_host.eq_ignore_ascii_case(verified_host) {
                    bail!(
                        "relayed proof when {label} references message on host {ref_host:?}, which does not match caller's verified host {verified_host:?}"
                    );
                }
                if msg_created_at.is_zero() {
                    bail!(
                        "relayed proof when {label} requires msg_created_at from the cited message"
                    );
                }
                let relayed_from_host = if from_host.is_empty() {
                    String::new()
                } else {
                    validate_host(from_host)?;
                    from_host.clone()
                };
                let raw_agent = caller.agent.trim();
                if raw_agent.is_empty() {
                    bail!(
                        "relayed proof when {label} must come from a named relaying agent, never a person"
                    );
                }
                let agent_name = raw_agent.rsplit_once('@').map_or(raw_agent, |(n, _)| n);
                if agent_name.eq_ignore_ascii_case("person") {
                    bail!(
                        "relayed proof when {label} must record the relaying agent@host, never \"person\""
                    );
                }
                validate_agent(agent_name)?;
                (
                    ProofKind::Relayed,
                    format!("{agent_name}@{verified_host}"),
                    relayed_from_host,
                    msg_ref.to_string(),
                    Some(*msg_created_at),
                )
            }
            AnswerProof::Person | AnswerProof::UiDirect => {
                if !caller.agent.trim().is_empty() {
                    bail!(
                        "agent {:?} cannot close a decision with {:?} proof when {label}",
                        caller.agent,
                        proof.kind().as_str()
                    );
                }
                (
                    proof.kind(),
                    format!("person@{verified_host}"),
                    String::new(),
                    String::new(),
                    None,
                )
            }
        };
    Ok(VerifiedAnswerProof {
        verified_host: verified_host.clone(),
        proof_kind,
        answered_by,
        relayed_from_host,
        relayed_msg_ref,
        relayed_msg_created_at,
    })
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
        blocked_by_decision: r.blocked_by_decision,
        parent_id: r.parent_id,
        source: r.source,
        target_hosts: r.target_hosts,
        installed_hosts: r.installed_hosts,
        owner: r.owner,
        claim_host: r.claim_host,
        claim_agent: r.claim_agent,
        assigned_by: r.assigned_by,
        claimed_at: bus_time(&r.claimed_at),
        self_claimed: r.self_claimed,
        claim_run_id: r.claim_run_id,
        green_revision: r.green_revision,
        landed_revision: r.landed_revision,
        priority: r.priority,
        created_by: r.created_by,
        created_at: bus_time(&r.created_at),
        updated_at: bus_time(&r.updated_at),
        closed_at: bus_time(&r.closed_at),
        version: r.version,
        kind: if r.kind.is_empty() {
            TaskKind::Task
        } else {
            r.kind.parse()?
        },
        resolution: r.resolution,
        outcome: if r.outcome.is_empty() {
            None
        } else {
            Some(r.outcome.parse()?)
        },
        error_signature: r.error_signature,
        origin_host: r.origin_host,
        legacy_ref: r.legacy_ref,
        check_rev: r.check_rev,
        landed_rev: r.landed_rev,
        ..Default::default()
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
        blocked_by_decision: w.blocked_by_decision,
        parent_id: w.parent_id,
        source: w.source,
        target_hosts: w.target_hosts,
        installed_hosts: w.installed_hosts,
        owner: w.owner,
        claim_host: w.claim_host,
        claim_agent: w.claim_agent,
        assigned_by: w.assigned_by,
        claimed_at: store_time(&w.claimed_at),
        self_claimed: w.self_claimed,
        claim_run_id: w.claim_run_id,
        green_revision: w.green_revision,
        landed_revision: w.landed_revision,
        priority: w.priority,
        created_by: w.created_by,
        created_at: store_time(&w.created_at),
        updated_at: store_time(&w.updated_at),
        closed_at: store_time(&w.closed_at),
        version: w.version,
        kind: w.kind.as_str().to_string(),
        resolution: w.resolution,
        outcome: w
            .outcome
            .map(|o| o.as_str().to_string())
            .unwrap_or_default(),
        error_signature: w.error_signature,
        origin_host: w.origin_host,
        legacy_ref: w.legacy_ref,
        check_rev: w.check_rev,
        landed_rev: w.landed_rev,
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
        source: r.source,
        line: r.line,
        revision: r.revision,
        subject: r.subject,
        verified_on: r.verified_on,
        verified_at: bus_time(&r.verified_at),
        published: r.published,
        source_url: r.source_url,
        is_head: r.is_head,
    }
}

fn from_wire_ref(w: TaskRef) -> TaskRefRow {
    TaskRefRow {
        id: w.id,
        item_id: w.item_id,
        source: w.source,
        line: w.line,
        revision: w.revision,
        subject: w.subject,
        verified_on: w.verified_on,
        verified_at: store_time(&w.verified_at),
        published: w.published,
        source_url: w.source_url,
        is_head: w.is_head,
    }
}

fn to_wire_install(r: TaskInstallRow) -> Result<TaskInstall> {
    Ok(TaskInstall {
        item_id: r.item_id,
        host: r.host,
        build_revision: r.build_revision,
        installed_at: bus_time(&r.installed_at),
        source: r.source.parse()?,
    })
}

fn from_wire_install(w: TaskInstall) -> TaskInstallRow {
    TaskInstallRow {
        item_id: w.item_id,
        host: w.host,
        build_revision: w.build_revision,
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
        recorded_after_fact: r.recorded_after_fact,
        relayed_msg_at: bus_time(&r.relayed_msg_at),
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
        recorded_after_fact: w.recorded_after_fact,
        relayed_msg_at: store_time(&w.relayed_msg_at),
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

fn to_wire_detail(
    d: TaskDetailRow,
    registered_check: Option<TaskRegisteredCheck>,
    registered_source_dir: String,
    install_skips: BTreeMap<String, String>,
) -> Result<TaskDetail> {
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
        registered_check,
        registered_source_dir,
        install_skips,
    })
}

impl AgentService {
    /// Single entry point for all fleet task and decision reads and mutations.
    ///
    /// Both local CLI commands and remote `OP_TASKS` RPC calls go through this
    /// dispatcher so caller vouching, state transitions, decision floors,
    /// proof checks, and `publish_changed` stay unified in one path.
    pub fn tasks(&self, caller: &TaskCaller, req: TaskRequest) -> Result<TaskReply> {
        self.storage.check_task_schema_parsable()?;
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
            TaskAction::MarkArtifactsCleaned(m) => self.tasks_mark_artifacts_cleaned(caller, m),
            TaskAction::RecordCheck(rc) => self.tasks_record_check(caller, rc),
            TaskAction::RecordInstall(ri) => self.tasks_record_install(caller, ri),
            TaskAction::Export => self.tasks_export(),
            TaskAction::Import(imp) => self.tasks_import(caller, imp),
            TaskAction::ConfigShow => self.tasks_config_show(),
            TaskAction::ConfigCheckScript { source } => self.tasks_config_check_script(&source),
            TaskAction::ConfigSetCheck(sc) => self.tasks_config_set_check(caller, sc),
            TaskAction::ConfigRmCheck { source } => self.tasks_config_rm_check(caller, &source),
            TaskAction::ConfigSetSource(ss) => self.tasks_config_set_source(caller, ss),
            TaskAction::ConfigRmSource { source } => self.tasks_config_rm_source(caller, &source),
            TaskAction::ConfigSetFloor(sf) => self.tasks_config_set_floor(caller, sf),
            TaskAction::DecideAsk(ask) => self.decide_ask(caller, ask),
            TaskAction::DecideSetNeeds(sn) => self.decide_set_needs(caller, sn),
            TaskAction::DecideAnswer(ans) => self.decide_answer(caller, ans),
            TaskAction::DecideRecord(rec) => self.decide_record(caller, rec),
            TaskAction::DecideNote(dn) => self.decide_note(caller, dn),
            TaskAction::DecideList(dl) => self.decide_list(dl),
            TaskAction::DecideShow { id } => self.decide_show(&id),
            TaskAction::PracticeProposalCreate(req) => self.practice_proposal_create(caller, req),
            TaskAction::PracticeProposalList {
                include_closed,
                limit_closed,
            } => self.practice_proposal_list(caller, include_closed, limit_closed),
            TaskAction::PracticeProposalShow { id } => self.practice_proposal_show(caller, id),
            TaskAction::PracticeProposalAnswer {
                id,
                answer_action,
                note,
                commit,
            } => self.practice_proposal_answer(caller, id, &answer_action, &note, &commit),
            // Schema v3 (S0): lane B serves these; until then they refuse.
            TaskAction::Vote(_) | TaskAction::OutboxApply(_) => {
                bail!(
                    "this task store does not serve votes or outbox entries yet (schema v3 in progress)"
                )
            }
        }
    }

    fn store_host(&self) -> Result<String> {
        let host =
            agent_bus::identity_host(self.cfg.bus_dir()).unwrap_or_else(|| self.cfg.host.clone());
        validate_host(&host)?;
        Ok(host)
    }

    /// Canonicalizes `host` against this store's bus identity and peer table
    /// (case folding and host renames / `aka`), falling back to `host` when unknown.
    fn canonicalize_owner_host(&self, store_host: &str, host: &str) -> String {
        agent_bus::canonical_host(self.cfg.bus_dir(), store_host, host)
    }

    /// Parses `<agent>@<host>` and canonicalizes `<host>` in one place so
    /// stored owners (`create --owner`, `update --owner`, `claim --as`) and
    /// owner queries share the same canonical host spelling.
    fn canonicalize_owner_spec(&self, store_host: &str, spec: &str) -> Result<(String, String)> {
        let (agent, raw_host) = parse_owner_spec(spec)?;
        let host = self.canonicalize_owner_host(store_host, &raw_host);
        validate_host(&host)?;
        Ok((agent, host))
    }

    /// Matches `<agent>@<host>` with exact agent name and canonicalized host
    /// (case-insensitive on the canonical host so unknown hosts still fold case).
    fn owner_matches(
        &self,
        store_host: &str,
        stored: &str,
        want_agent: &str,
        want_canon_host: &str,
    ) -> bool {
        let Some((got_agent, got_host)) = stored.rsplit_once('@') else {
            return false;
        };
        if got_agent != want_agent {
            return false;
        }
        self.canonicalize_owner_host(store_host, got_host)
            .eq_ignore_ascii_case(want_canon_host)
    }

    fn require_store_host_caller(&self, caller: &TaskCaller, op: &str) -> Result<String> {
        let store_host = self.store_host()?;
        let _ = vouch_actor(caller)?;
        match caller.verified_host.as_deref() {
            Some(host) if host == store_host => Ok(store_host),
            Some(host) => bail!(
                "{op} is only allowed from the store host {store_host:?} (caller host is {host:?})"
            ),
            None => bail!(
                "{op} requires a local caller on store host {store_host:?}; unverified legacy callers are refused"
            ),
        }
    }

    fn configured_floors(&self) -> Result<TaskDecisionFloors> {
        if let Some(stored) = self.storage.get_task_floors()? {
            let mut floors = TaskDecisionFloors::default();
            for (kind, raw_floor) in stored {
                let needs = parse_valid_floor(&kind, &raw_floor)?;
                match kind.as_str() {
                    "design" => floors.design = needs,
                    "install" => floors.install = needs,
                    "push" => floors.push = needs,
                    "delete" => floors.delete = needs,
                    other => bail!("invalid decision kind {other:?} in task_meta.floors"),
                }
            }
            return Ok(floors);
        }
        self.cfg.tasks.floors.validate()?;
        Ok(TaskDecisionFloors {
            design: self.cfg.tasks.floors.design.parse()?,
            install: self.cfg.tasks.floors.install.parse()?,
            push: self.cfg.tasks.floors.push.parse()?,
            delete: self.cfg.tasks.floors.delete.parse()?,
        })
    }

    fn effective_checks(&self) -> Result<BTreeMap<String, TaskCheckConfig>> {
        if let Some(stored) = self.storage.get_task_checks()? {
            let mut out = BTreeMap::new();
            for (source, entry) in stored {
                let cfg = TaskCheckConfig {
                    name: entry.name,
                    sha256: entry.sha256,
                };
                validate_task_check_entry(&source, &cfg)?;
                out.insert(source, cfg);
            }
            return Ok(out);
        }
        self.cfg.tasks.validate()?;
        Ok(self.cfg.tasks.checks.clone())
    }

    fn effective_check_for_source(&self, source: &str) -> Result<Option<TaskCheckConfig>> {
        let trimmed = source.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let checks = self.effective_checks()?;
        Ok(lookup_check(&checks, trimmed).cloned())
    }

    fn effective_sources(&self) -> Result<BTreeMap<String, String>> {
        Ok(self.storage.get_task_sources()?.unwrap_or_default())
    }

    fn effective_source_dir(&self, source: &str) -> Result<Option<String>> {
        let trimmed = source.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let sources = self.effective_sources()?;
        Ok(sources
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(trimmed))
            .map(|(_, v)| v.clone()))
    }

    /// Opens the store host's registered checkout for `source` when present AND
    /// when it already has `revision` locally (so an unpushed remote worktree
    /// commit cleanly falls back to the verified caller's proof instead of
    /// failing with a missing git object).
    fn open_store_source_containing(
        &self,
        source: &str,
        revision: &str,
    ) -> Result<Option<agent_source::LocalSource>> {
        let Some(dir) = self.effective_source_dir(source)? else {
            return Ok(None);
        };
        let Ok(src) = agent_source::open(std::path::Path::new(&dir)) else {
            return Ok(None);
        };
        if src.contains(revision, revision).unwrap_or(false) {
            Ok(Some(src))
        } else {
            Ok(None)
        }
    }

    fn current_config_reply(&self) -> Result<TaskConfigReply> {
        let store_host = self.store_host()?;
        let floors = self.configured_floors()?;
        let checks = self
            .effective_checks()?
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    TaskRegisteredCheck {
                        name: v.name,
                        sha256: v.sha256,
                    },
                )
            })
            .collect();
        let sources = self.effective_sources()?;
        let install_watcher_status = self.storage.get_install_watcher_status()?;
        Ok(TaskConfigReply {
            store_host,
            checks,
            sources,
            floors,
            install_watcher_status,
        })
    }

    /// Persists the store host's install watcher health status (`"running"` or
    /// `"stopped: <reason>"`) in `task_meta` so `task config show` can surface it.
    pub fn set_install_watcher_status(&self, status: &str) -> Result<()> {
        let store_host = self.store_host()?;
        self.storage
            .set_install_watcher_status(&store_host, status)?;
        self.publish_changed(agent_bus::CHANGED_TASKS);
        Ok(())
    }

    fn tasks_config_show(&self) -> Result<TaskReply> {
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    fn tasks_config_check_script(&self, source: &str) -> Result<TaskReply> {
        let source = source.trim();
        if source.is_empty() || source.chars().any(|c| c.is_control()) {
            bail!("invalid source name {source:?}");
        }
        let store_host = self.store_host()?;
        let checks = self.effective_checks()?;
        let Some((canon_source, check)) =
            checks.iter().find(|(k, _)| k.eq_ignore_ascii_case(source))
        else {
            bail!(
                "no registered check for source {source:?} on {store_host} (register and pin one on {store_host} with `agent task config checks set {source} <name> --pin --promote <file>`)"
            );
        };
        let pinned_sha = check.sha256.trim().to_ascii_lowercase();
        if pinned_sha.is_empty() {
            bail!(
                "registered check {:?} for source {:?} on {store_host} is not pinned (pin it on {store_host} with `agent task config checks set {canon_source} {} --pin`)",
                check.name,
                canon_source,
                check.name,
            );
        }
        let Some(rec) = self.storage.get_script(&check.name)? else {
            bail!(
                "pinned check {:?} for source {:?} is not in {store_host}'s promoted scripts table (re-promote it on {store_host})",
                check.name,
                canon_source,
            );
        };
        let rec_sha = rec.sha256.trim().to_ascii_lowercase();
        if rec_sha != pinned_sha {
            let got_short: String = rec_sha.chars().take(12).collect();
            let want_short: String = pinned_sha.chars().take(12).collect();
            bail!(
                "promoted script {:?} on {store_host} (sha256 {got_short}) does not match pinned sha256 {want_short} for source {:?}; re-pin it on {store_host}",
                check.name,
                canon_source,
            );
        }
        if self.cfg.database_path.is_empty() {
            bail!("store host {store_host} has no data directory configured for promoted scripts");
        }
        let data_dir = filepath::dir(&self.cfg.database_path);
        let dir = scripts_dir(&data_dir);
        let script_path = filepath::join(&[dir.as_str(), &check.name]);
        let file = std::fs::File::open(&script_path).with_context(|| {
            format!(
                "opening promoted check script {:?} on {store_host} ({script_path})",
                check.name
            )
        })?;
        let meta = file.metadata().with_context(|| {
            format!(
                "reading metadata for promoted check script {:?} on {store_host}",
                check.name
            )
        })?;
        if !meta.is_file() {
            bail!(
                "promoted check script {:?} on {store_host} is not a regular file",
                check.name
            );
        }
        let mut bytes = Vec::new();
        file.take((MAX_CHECK_SCRIPT_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .with_context(|| {
                format!(
                    "reading promoted check script {:?} on {store_host}",
                    check.name
                )
            })?;
        if bytes.len() > MAX_CHECK_SCRIPT_BYTES {
            bail!(
                "promoted check script {:?} on {store_host} exceeds maximum size of {} bytes",
                check.name,
                MAX_CHECK_SCRIPT_BYTES
            );
        }
        let actual_sha: String = Sha256::digest(&bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        if actual_sha != pinned_sha {
            let got_short = &actual_sha[..actual_sha.len().min(12)];
            let want_short = &pinned_sha[..pinned_sha.len().min(12)];
            bail!(
                "promoted check script {:?} on {store_host} changed on disk (sha256 {got_short} on disk, pinned {want_short}); re-promote it on {store_host}",
                check.name,
            );
        }
        Ok(TaskReply::CheckScript(TaskCheckScriptReply {
            store_host,
            source: canon_source.clone(),
            name: check.name.clone(),
            sha256: pinned_sha,
            content_base64: TaskCheckScriptReply::encode_content(&bytes),
        }))
    }

    fn tasks_config_set_check(
        &self,
        caller: &TaskCaller,
        req: TaskConfigSetCheckRequest,
    ) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config checks set")?;
        let source = req.source.trim();
        let script = req.script.trim();
        validate_task_check_entry(source, &TaskCheckConfig::by_name(script))?;
        let _ = self
            .storage
            .set_task_check(&store_host, source, script, req.pin)?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    fn tasks_config_rm_check(&self, caller: &TaskCaller, source: &str) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config checks rm")?;
        let source = source.trim();
        if source.is_empty() || source.chars().any(|c| c.is_control()) {
            bail!("invalid source name {source:?}");
        }
        self.storage.remove_task_check(&store_host, source)?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    fn tasks_config_set_source(
        &self,
        caller: &TaskCaller,
        req: TaskConfigSetSourceRequest,
    ) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config sources set")?;
        let source = req.source.trim();
        let dir = req.dir.trim();
        if source.is_empty() || source.chars().any(|c| c.is_control()) {
            bail!("invalid source name {source:?}");
        }
        if dir.is_empty() || dir.chars().any(|c| c.is_control()) {
            bail!("invalid source checkout directory {dir:?}");
        }
        let dir_path = std::path::Path::new(dir);
        if !dir_path.is_absolute() {
            bail!("source checkout directory {dir:?} must be an absolute path");
        }
        if !dir_path.is_dir() {
            bail!("source checkout directory {dir:?} does not exist or is not a directory");
        }
        self.storage.set_task_source(&store_host, source, dir)?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    fn tasks_config_rm_source(&self, caller: &TaskCaller, source: &str) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config sources rm")?;
        let source = source.trim();
        if source.is_empty() || source.chars().any(|c| c.is_control()) {
            bail!("invalid source name {source:?}");
        }
        self.storage.remove_task_source(&store_host, source)?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    fn tasks_config_set_floor(
        &self,
        caller: &TaskCaller,
        req: TaskConfigSetFloorRequest,
    ) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task config floors set")?;
        let kind = req.kind.as_str();
        let floor = parse_valid_floor(kind, req.floor.as_str())?;
        self.storage
            .set_task_floor(&store_host, kind, floor.as_str())?;
        self.publish_changed_id(CHANGED_TASKS, "");
        Ok(TaskReply::Config(self.current_config_reply()?))
    }

    fn tasks_info(&self) -> Result<TaskReply> {
        let floors = self.configured_floors()?;
        let store_host = self.store_host()?;
        let meta = self.storage.task_meta(&store_host)?;
        Ok(TaskReply::Info(TaskStoreInfo {
            store_host: meta.store_host,
            schema_version: meta.schema_version,
            prefixes: meta.prefixes,
            floors,
            features: vec![agent_wire::TASK_FEATURE_PRACTICE_PROPOSALS.to_string()],
        }))
    }

    fn tasks_where(&self, id: &str) -> Result<TaskReply> {
        let found = self.storage.locate_task_or_decision(id)?;
        let store_host = self.store_host()?;
        let meta = self.storage.task_meta(&store_host)?;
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
        let (owner, claim_host, claim_agent, assigned_by) = if req.owner.is_empty() {
            (String::new(), String::new(), String::new(), String::new())
        } else {
            let (ag, h) = self.canonicalize_owner_spec(&store_host, &req.owner)?;
            (format!("{ag}@{h}"), h, ag, created_by.clone())
        };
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
            },
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    fn tasks_claim(&self, caller: &TaskCaller, req: TaskClaimRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let author = vouch_actor(caller)?;
        let (owner, claim_host, claim_agent, assigned_by, self_claimed) = if !req
            .as_owner
            .is_empty()
        {
            let (ag, h) = self.canonicalize_owner_spec(&store_host, &req.as_owner)?;
            (format!("{ag}@{h}"), h, ag, author.clone(), false)
        } else {
            let Some(raw_host) = &caller.verified_host else {
                bail!(
                    "cannot claim task without a verified host (pass --as <agent@host> or upgrade caller)"
                );
            };
            validate_host(raw_host)?;
            let host = self.canonicalize_owner_host(&store_host, raw_host);
            let is_person = caller.agent.trim().is_empty();
            let agent = if is_person {
                "person".to_string()
            } else {
                let raw = caller.agent.trim();
                let name = raw.rsplit_once('@').map_or(raw, |(n, _)| n);
                validate_agent(name)?;
                name.to_string()
            };
            (
                format!("{agent}@{host}"),
                host,
                agent,
                String::new(),
                !is_person,
            )
        };
        let is_local_owner =
            agent_bus::canonical_host(self.cfg.bus_dir(), &store_host, &claim_host) == store_host;
        let item = self.storage.claim_task_item(
            &req.id,
            &owner,
            &claim_host,
            &claim_agent,
            &assigned_by,
            self_claimed,
            is_local_owner,
            req.expected_version,
            &author,
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    fn tasks_update(&self, caller: &TaskCaller, req: TaskUpdateRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let author = vouch_actor(caller)?;
        if let Some(jid) = req.job_id {
            bail!(
                "`task update --job` is no longer supported; run `agent run --task {} [--dir DIR] <check-script>` or `agent task check {} --job {jid}` to record check evidence",
                req.id,
                req.id,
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
            || !req.add_deps.is_empty()
            || !req.rm_deps.is_empty()
            || !req.add_artifacts.is_empty()
            || !req.note.trim().is_empty();
        if !has_mutation {
            bail!(
                "empty task update on {}: specify at least one field, state transition, ref, dep, artifact, or note",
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
        if req.release && req.owner.is_some() {
            bail!("cannot set both owner and release in the same update");
        }
        let parsed_owner = match &req.owner {
            Some(o) if !o.is_empty() => Some(self.canonicalize_owner_spec(&store_host, o)?),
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
                self.canonicalize_owner_host(&store_host, &a.host)
            } else if let Some(vh) = &caller.verified_host {
                validate_host(vh)?;
                self.canonicalize_owner_host(&store_host, vh)
            } else {
                bail!("artifact host is required for an unverified caller");
            };
            let art_created_by = if !a.created_by.trim().is_empty() {
                if caller.verified_host.is_none() {
                    bail!("artifact created_by override requires a verified caller host");
                }
                let (ag, h) = self.canonicalize_owner_spec(&store_host, a.created_by.trim())?;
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

        // Artifact-only updates attach/reactivate rows in task_artifacts without
        // bumping task_items.version so concurrent CAS mutations aren't disturbed.
        let artifact_only = !validated_artifacts.is_empty()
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
            && req.batch_parent.is_none()
            && req.land_check.is_none()
            && req.add_deps.is_empty()
            && req.rm_deps.is_empty()
            && req.note.trim().is_empty();
        if artifact_only {
            let item = self.storage.add_task_artifacts(
                &req.id,
                req.expected_version,
                &validated_artifacts,
            )?;
            self.publish_changed_id(CHANGED_TASKS, &item.id);
            return Ok(TaskReply::Item(to_wire_item(item)?));
        }

        // Pre-verify `--batch PARENT` evidence outside the write transaction so
        // we never open nested SQLite connections or run git commands while
        // holding a write lock.
        struct VerifiedBatchGreen {
            parent_id: String,
            parent_source: String,
            parent_revision: String,
            parent_source_url: String,
            proof_source_url: String,
            evidence: ParentCheckEvidence,
            store_src: Option<agent_source::LocalSource>,
        }
        let verified_batch_green: Option<VerifiedBatchGreen> = if let Some(bp) = &req.batch_parent {
            if req.no_job {
                bail!("cannot combine --batch with --no-job on {}", req.id);
            }
            if req.state != Some(TaskState::Green) {
                bail!(
                    "--batch requires `--state green` on {} (moves review -> green citing the parent check job)",
                    req.id
                );
            }
            let Some(vh) = &caller.verified_host else {
                bail!(
                    "review -> green with --batch requires a verified caller host on {}",
                    req.id
                );
            };
            validate_host(vh)?;
            let parent_id = bp.parent_id.trim();
            if parent_id.is_empty() {
                bail!("batch_parent.parent_id cannot be empty on {}", req.id);
            }
            let parent_rev = validate_revision(&bp.parent_revision)?;
            let proof_source_url = bp.source_url.trim().to_string();
            validate_single_line_text("batch_parent.source_url", &proof_source_url)?;

            let parent_detail = self
                .storage
                .get_task_detail(parent_id)?
                .ok_or_else(|| anyhow!("batch parent task {parent_id:?} not found"))?;
            if !matches!(
                parent_detail.item.state.as_str(),
                "green" | "landed" | "installed"
            ) {
                bail!(
                    "cannot green {} via batch parent {parent_id}: parent state is {:?}, expected green, landed, or installed",
                    req.id,
                    parent_detail.item.state
                );
            }
            let parent_source = parent_detail.item.source.trim().to_string();
            if parent_source.is_empty() {
                bail!(
                    "cannot green {} via batch parent {parent_id}: parent has no source set",
                    req.id
                );
            }
            if parent_detail.item.green_revision.trim().is_empty()
                || !parent_detail
                    .item
                    .green_revision
                    .eq_ignore_ascii_case(&parent_rev)
            {
                let want: String = parent_detail.item.green_revision.chars().take(12).collect();
                let got: String = parent_rev.chars().take(12).collect();
                bail!(
                    "cannot green {} via batch parent {parent_id}: parent green_revision is {:?}, not {:?}",
                    req.id,
                    want,
                    got
                );
            }
            let Some(evidence) =
                find_passing_parent_check(&parent_detail, &parent_detail.item.green_revision)
            else {
                let short: String = parent_rev.chars().take(12).collect();
                bail!(
                    "cannot green {} via batch parent {parent_id}: parent has no recorded passing check job for revision {short}",
                    req.id
                );
            };
            let parent_source_url = head_ref_for_source(&parent_detail.refs, &parent_source)
                .map(|r| r.source_url.trim().to_string())
                .unwrap_or_default();
            if !parent_source_url.is_empty()
                && !proof_source_url.is_empty()
                && !parent_source_url.eq_ignore_ascii_case(&proof_source_url)
            {
                bail!(
                    "cannot green {} via batch parent {parent_id}: source URL {:?} does not match parent head ref URL {:?}",
                    req.id,
                    proof_source_url,
                    parent_source_url
                );
            }
            let store_src = self.open_store_source_containing(&parent_source, &parent_rev)?;
            Some(VerifiedBatchGreen {
                parent_id: parent_detail.item.id,
                parent_source,
                parent_revision: parent_detail.item.green_revision,
                parent_source_url,
                proof_source_url,
                evidence,
                store_src,
            })
        } else {
            None
        };

        // Pre-verify `LAND_MATCH_BATCH` parent landing before entering the write tx.
        struct VerifiedBatchLand {
            parent_id: String,
            parent_source: String,
            parent_source_url: String,
            parent_green_revision: String,
            parent_effective_landed_rev: String,
            store_src: Option<agent_source::LocalSource>,
        }
        let verified_batch_land: Option<VerifiedBatchLand> = if let Some(lc) = &req.land_check
            && lc.match_kind.trim() == LAND_MATCH_BATCH
        {
            let parent_id = lc.batch_parent.trim();
            if parent_id.is_empty() {
                bail!(
                    "green -> landed with match_kind \"batch\" requires land_check.batch_parent on {}",
                    req.id
                );
            }
            let parent_detail = self
                .storage
                .get_task_detail(parent_id)?
                .ok_or_else(|| anyhow!("batch parent task {parent_id:?} not found"))?;
            if !matches!(parent_detail.item.state.as_str(), "landed" | "installed") {
                bail!(
                    "green -> landed via batch parent {parent_id} refused on {}: parent state is {:?}, expected landed or installed",
                    req.id,
                    parent_detail.item.state
                );
            }
            let parent_green_rev = parent_detail.item.green_revision.trim().to_string();
            if parent_green_rev.is_empty() {
                bail!(
                    "green -> landed via batch parent {parent_id} refused on {}: parent has no green_revision",
                    req.id
                );
            }
            let eff_rev = parent_detail.item.effective_landed_revision().to_string();
            if eff_rev.is_empty() {
                bail!(
                    "green -> landed via batch parent {parent_id} refused on {}: parent has no landed or green revision",
                    req.id
                );
            }
            let parent_source = parent_detail.item.source.trim().to_string();
            let parent_source_url = head_ref_for_source(&parent_detail.refs, &parent_source)
                .map(|r| r.source_url.trim().to_string())
                .unwrap_or_default();
            let store_src = self.open_store_source_containing(&parent_source, &parent_green_rev)?;
            Some(VerifiedBatchLand {
                parent_id: parent_detail.item.id,
                parent_source,
                parent_source_url,
                parent_green_revision: parent_green_rev,
                parent_effective_landed_rev: eff_rev,
                store_src,
            })
        } else {
            None
        };

        let (item, _) = self
            .storage
            .mutate_task_item(&req.id, req.expected_version, |ctx| {
                let old_state: TaskState = ctx.item.state.parse()?;
                let mut prev_state: Option<TaskState> = if ctx.item.prev_state.is_empty() {
                    None
                } else {
                    Some(ctx.item.prev_state.parse()?)
                };
                let old_source = ctx.item.source.clone();
                let old_green_revision = ctx.item.green_revision.clone();
                let old_landed_revision = ctx.item.landed_revision.clone();
                // Set when a note below takes `req.note` as its body, so the
                // note isn't also recorded on its own at the end.
                let mut note_consumed = false;

                if let Some(title) = &req.title {
                    ctx.item.title = title.clone();
                }
                if let Some(body) = &req.body {
                    ctx.item.body = body.clone();
                }
                if let Some(source) = &req.source {
                    ctx.item.source = source.clone();
                }
                if let Some(p) = req.priority {
                    ctx.item.priority = p;
                }
                if let Some(hosts) = &req.target_hosts {
                    if old_state == TaskState::Landed {
                        let old_targets = ctx.item.target_hosts.clone();
                        let removed: Vec<String> = old_targets
                            .iter()
                            .filter(|old| !hosts.iter().any(|h| h.eq_ignore_ascii_case(old)))
                            .cloned()
                            .collect();
                        let added: Vec<String> = hosts
                            .iter()
                            .filter(|h| !old_targets.iter().any(|old| old.eq_ignore_ascii_case(h)))
                            .cloned()
                            .collect();
                        let mut target_note_meta = BTreeMap::new();
                        if !removed.is_empty() {
                            // A goodwill check, not security:
                            // an agent may drop targets from a landed task, saying
                            // why in a note the timeline keeps; a person at a
                            // terminal may without one.
                            if !caller.agent.trim().is_empty() {
                                if req.note.trim().is_empty() {
                                    bail!(
                                        "removing target host(s) {} from landed task {} needs --note saying why (it goes in the task's timeline)",
                                        removed.join(", "),
                                        ctx.item.id,
                                    );
                                }
                                target_note_meta.insert(
                                    "removed_by_agent".into(),
                                    serde_json::json!(caller.agent.trim()),
                                );
                            } else {
                            match &caller.proof {
                                Some(p @ (AnswerProof::Person | AnswerProof::UiDirect)) => {
                                    target_note_meta.insert(
                                        "proof_kind".into(),
                                        serde_json::json!(p.kind().as_str()),
                                    );
                                }
                                Some(AnswerProof::Relayed { .. }) => {
                                    bail!(
                                        "relayed proof cannot remove target host(s) {} from landed task {}; confirm directly as a person at an interactive terminal",
                                        removed.join(", "),
                                        ctx.item.id,
                                    );
                                }
                                Some(AnswerProof::Signed { .. }) => {
                                    bail!(
                                        "cannot verify signed proof on {}: no signing is configured",
                                        ctx.item.id
                                    );
                                }
                                None => {
                                    bail!(
                                        "removing target host(s) {} from landed task {} requires a person at an interactive terminal",
                                        removed.join(", "),
                                        ctx.item.id,
                                    );
                                }
                            }
                            }
                        }
                        if !removed.is_empty() || !added.is_empty() {
                            target_note_meta.insert(
                                "old_targets".into(),
                                serde_json::json!(&old_targets),
                            );
                            target_note_meta.insert(
                                "new_targets".into(),
                                serde_json::json!(hosts),
                            );
                            if !added.is_empty() {
                                target_note_meta.insert("added".into(), serde_json::json!(&added));
                            }
                            if !removed.is_empty() {
                                target_note_meta
                                    .insert("removed".into(), serde_json::json!(&removed));
                            }
                            let mut parts = Vec::new();
                            if !added.is_empty() {
                                parts.push(format!("added {}", added.join(", ")));
                            }
                            if !removed.is_empty() {
                                parts.push(format!("removed {}", removed.join(", ")));
                            }
                            let mut body =
                                format!("updated target_hosts while landed ({})", parts.join("; "));
                            if !req.note.trim().is_empty() {
                                body.push_str(": ");
                                body.push_str(req.note.trim());
                                note_consumed = true;
                            }
                            ctx.add_note(&NewTaskNote {
                                kind: TaskNoteKind::Note.as_str().into(),
                                author: author.clone(),
                                body,
                                meta: target_note_meta,
                            })?;
                        }
                    }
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
                    if matches!(old_state, TaskState::Landed | TaskState::Installed) {
                        bail!(
                            "cannot attach a revision ref while {} is {:?}: reopen the task (`--state in_progress`) to change its revision",
                            ctx.item.id,
                            old_state.as_str(),
                        );
                    }
                    ctx.attach_ref(new_ref)?;
                    has_refs_after = true;
                    let mut meta = BTreeMap::new();
                    meta.insert("source".into(), serde_json::json!(new_ref.source));
                    meta.insert("line".into(), serde_json::json!(new_ref.line));
                    meta.insert("revision".into(), serde_json::json!(new_ref.revision));
                    meta.insert("published".into(), serde_json::json!(new_ref.published));
                    ctx.add_note(&NewTaskNote {
                        kind: TaskNoteKind::Ref.as_str().into(),
                        author: author.clone(),
                        body: format!(
                            "attached {}@{} ({})",
                            new_ref.source,
                            &new_ref.revision[..8],
                            new_ref.verified_on
                        ),
                        meta,
                    })?;
                }
                for art in &validated_artifacts {
                    ctx.add_artifact(art)?;
                }

                let head_refs_after = ctx.head_refs()?;
                let was_green_or_blocked_green = old_state == TaskState::Green
                    || (old_state == TaskState::Blocked && prev_state == Some(TaskState::Green));
                let green_invalidated_reason: Option<String> = if was_green_or_blocked_green {
                    if let Some(new_ref) = &validated_ref {
                        let same_revision = !old_green_revision.is_empty()
                            && new_ref.revision.eq_ignore_ascii_case(&old_green_revision);
                        let source_changed =
                            !ctx.item.source.trim().eq_ignore_ascii_case(old_source.trim());
                        let ref_for_other_source = !ctx.item.source.trim().is_empty()
                            && !new_ref.source.eq_ignore_ascii_case(ctx.item.source.trim());
                        if !same_revision || source_changed || ref_for_other_source {
                            let prev_short = if old_green_revision.is_empty() {
                                "(none)"
                            } else {
                                &old_green_revision[..old_green_revision.len().min(12)]
                            };
                            Some(format!(
                                "head revision updated to {}@{} (green was on {prev_short}); returned to review",
                                new_ref.source,
                                &new_ref.revision[..12],
                            ))
                        } else {
                            None
                        }
                    } else if !ctx.item.source.trim().eq_ignore_ascii_case(old_source.trim()) {
                        Some(format!(
                            "task source changed from {old_source:?} to {:?}; returned to review",
                            ctx.item.source
                        ))
                    } else {
                        None
                    }
                } else {
                    None
                };

                if let Some(ref inv_reason) = green_invalidated_reason
                    && old_state == TaskState::Blocked
                    && prev_state == Some(TaskState::Green)
                {
                    prev_state = Some(TaskState::Review);
                    ctx.item.prev_state = TaskState::Review.as_str().to_string();
                    ctx.item.green_revision.clear();
                    ctx.item.landed_revision.clear();
                    let mut inv_meta = BTreeMap::new();
                    inv_meta.insert("old_prev_state".into(), serde_json::json!("green"));
                    inv_meta.insert("new_prev_state".into(), serde_json::json!("review"));
                    if !old_green_revision.is_empty() {
                        inv_meta.insert(
                            "invalidated_green_revision".into(),
                            serde_json::json!(old_green_revision),
                        );
                    }
                    ctx.add_note(&NewTaskNote {
                        kind: TaskNoteKind::Transition.as_str().into(),
                        author: author.clone(),
                        body: format!("{inv_reason} (prev_state green -> review)"),
                        meta: inv_meta,
                    })?;
                }

                let clearing_owner = req.release || matches!(&req.owner, Some(o) if o.is_empty());
                let effective_prev_state =
                    if clearing_owner && prev_state == Some(TaskState::InProgress) {
                        Some(TaskState::Open)
                    } else {
                        prev_state
                    };

                if let Some(ref inv_reason) = green_invalidated_reason
                    && old_state == TaskState::Green
                    && matches!(req.state, Some(TaskState::Green | TaskState::Landed))
                {
                    bail!(
                        "cannot move {} to {:?} after invalidating green: {inv_reason}",
                        ctx.item.id,
                        req.state.unwrap().as_str(),
                    );
                }

                let target_state = if req.unblock {
                    if old_state != TaskState::Blocked {
                        bail!(
                            "cannot unblock {}: state is {:?}, expected \"blocked\"",
                            ctx.item.id,
                            old_state.as_str()
                        );
                    }
                    let restored = effective_prev_state.unwrap_or(TaskState::Open);
                    if let Some(explicit) = req.state
                        && explicit != restored
                    {
                        bail!(
                            "`--unblock` restores prev_state {:?}, conflicting with `--state {}`; run `agent task update {} --state {}` or `agent task update {} --unblock`",
                            restored.as_str(),
                            explicit.as_str(),
                            ctx.item.id,
                            restored.as_str(),
                            ctx.item.id
                        );
                    }
                    restored
                } else if green_invalidated_reason.is_some()
                    && old_state == TaskState::Green
                    && req.state.is_none()
                {
                    TaskState::Review
                } else if clearing_owner && req.state.is_none() && old_state == TaskState::InProgress
                {
                    TaskState::Open
                } else {
                    req.state.unwrap_or(old_state)
                };

                if clearing_owner && target_state == TaskState::InProgress {
                    bail!(
                        "cannot clear owner on {} while remaining in_progress; release or transition to open",
                        ctx.item.id
                    );
                }

                if req.batch_parent.is_some()
                    && (old_state != TaskState::Review || target_state != TaskState::Green)
                {
                    bail!(
                        "--batch requires a review -> green transition on {} (current state is {:?})",
                        ctx.item.id,
                        old_state.as_str(),
                    );
                }

                if req.land_check.is_some()
                    && (old_state != TaskState::Green || target_state != TaskState::Landed)
                {
                    bail!(
                        "land_check / --landed-via requires a green -> landed transition on {} (current state is {:?})",
                        ctx.item.id,
                        old_state.as_str(),
                    );
                }

                let mut transition_default_body: Option<String> = None;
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
                                    "cannot transition in_progress -> done while task has revision refs or target_hosts; move to review or use `task done` with force_reason"
                                );
                            }
                        }
                        (
                            TaskState::Review,
                            TaskState::InProgress | TaskState::Blocked | TaskState::Cancelled,
                        ) => {}
                        (TaskState::Review, TaskState::Done) => {
                            if !ctx.open_blocking_decisions.is_empty() {
                                bail!(
                                    "cannot transition review -> done while blocking decision(s) {} remain open",
                                    ctx.open_blocking_decisions.join(", ")
                                );
                            }
                            if has_refs_after || !ctx.item.target_hosts.is_empty() {
                                bail!(
                                    "cannot transition review -> done while task has revision refs or target_hosts; run the registered check to move to green"
                                );
                            }
                        }
                        (TaskState::Review, TaskState::Green) => {
                            if req.no_job {
                                let Some(vh) = &caller.verified_host else {
                                    bail!(
                                        "cannot move {} review -> green with --no-job from an unverified legacy caller; run the registered check with `agent run --task {} [--dir DIR] <check-script>`",
                                        ctx.item.id,
                                        ctx.item.id,
                                    );
                                };
                                validate_host(vh)?;
                                if !caller.agent.trim().is_empty() {
                                    bail!(
                                        "only a person at an interactive terminal may move {} review -> green with --no-job; agents must run the registered check with `agent run --task {} [--dir DIR] <check-script>`",
                                        ctx.item.id,
                                        ctx.item.id,
                                    );
                                }
                                match &caller.proof {
                                    Some(p @ (AnswerProof::Person | AnswerProof::UiDirect)) => {
                                        transition_meta.insert(
                                            "proof_kind".into(),
                                            serde_json::json!(p.kind().as_str()),
                                        );
                                    }
                                    Some(AnswerProof::Relayed { .. }) => {
                                        bail!(
                                            "relayed proof cannot move {} review -> green with --no-job; run the registered check with `agent run --task {} [--dir DIR] <check-script>` or confirm directly as a person at a terminal",
                                            ctx.item.id,
                                            ctx.item.id,
                                        );
                                    }
                                    Some(AnswerProof::Signed { .. }) => {
                                        bail!(
                                            "cannot verify signed proof on {}: no signing is configured",
                                            ctx.item.id
                                        );
                                    }
                                    None => {
                                        bail!(
                                            "only a person at an interactive terminal may move {} review -> green with --no-job; run the registered check with `agent run --task {} [--dir DIR] <check-script>`",
                                            ctx.item.id,
                                            ctx.item.id,
                                        );
                                    }
                                }
                                if req.note.trim().is_empty() {
                                    bail!(
                                        "review -> green with --no-job requires a non-empty note explaining why"
                                    );
                                }
                                let item_source = ctx.item.source.trim();
                                let checked_head = if !item_source.is_empty() {
                                    head_refs_after
                                        .iter()
                                        .find(|r| r.source.eq_ignore_ascii_case(item_source))
                                } else {
                                    head_refs_after.first()
                                };
                                ctx.item.green_revision = checked_head
                                    .map(|r| r.revision.clone())
                                    .unwrap_or_default();
                                if !ctx.item.green_revision.is_empty() {
                                    transition_meta.insert(
                                        "green_revision".into(),
                                        serde_json::json!(ctx.item.green_revision),
                                    );
                                }
                                transition_meta
                                    .insert("no_job".into(), serde_json::json!(true));
                            } else if let Some(ref bg) = verified_batch_green {
                                if ctx.item.parent_id != bg.parent_id {
                                    bail!(
                                        "cannot green {} via batch parent {}: task parent_id is {:?}",
                                        ctx.item.id,
                                        bg.parent_id,
                                        ctx.item.parent_id,
                                    );
                                }
                                let item_source = ctx.item.source.trim();
                                if item_source.is_empty()
                                    || !item_source.eq_ignore_ascii_case(&bg.parent_source)
                                {
                                    bail!(
                                        "cannot green {} via batch parent {}: source {:?} does not match parent source {:?}",
                                        ctx.item.id,
                                        bg.parent_id,
                                        item_source,
                                        bg.parent_source,
                                    );
                                }
                                let checked_head = head_refs_after
                                    .iter()
                                    .find(|r| r.source.eq_ignore_ascii_case(item_source))
                                    .ok_or_else(|| {
                                        anyhow!(
                                            "cannot green {} via batch parent {}: task has no head revision for source {:?}",
                                            ctx.item.id,
                                            bg.parent_id,
                                            item_source,
                                        )
                                    })?;
                                let child_url = checked_head.source_url.trim();
                                if !child_url.is_empty()
                                    && !bg.proof_source_url.is_empty()
                                    && !child_url.eq_ignore_ascii_case(&bg.proof_source_url)
                                {
                                    bail!(
                                        "cannot green {} via batch parent {}: child head ref source URL {:?} does not match checkout URL {:?}",
                                        ctx.item.id,
                                        bg.parent_id,
                                        child_url,
                                        bg.proof_source_url,
                                    );
                                }
                                if !child_url.is_empty()
                                    && !bg.parent_source_url.is_empty()
                                    && !child_url.eq_ignore_ascii_case(&bg.parent_source_url)
                                {
                                    bail!(
                                        "cannot green {} via batch parent {}: child head ref source URL {:?} does not match parent head ref URL {:?}",
                                        ctx.item.id,
                                        bg.parent_id,
                                        child_url,
                                        bg.parent_source_url,
                                    );
                                }
                                if let Some(ref store_src) = bg.store_src {
                                    match store_src
                                        .contains(&checked_head.revision, &bg.parent_revision)
                                    {
                                        Ok(true) => {}
                                        Ok(false) => {
                                            let child_short: String =
                                                checked_head.revision.chars().take(12).collect();
                                            let parent_short: String =
                                                bg.parent_revision.chars().take(12).collect();
                                            bail!(
                                                "cannot green {} via batch parent {}: child head revision {child_short} is not an ancestor of parent checked revision {parent_short}",
                                                ctx.item.id,
                                                bg.parent_id,
                                            );
                                        }
                                        Err(e) => {
                                            bail!(
                                                "cannot green {} via batch parent {}: verifying ancestry on store checkout failed: {e:#}",
                                                ctx.item.id,
                                                bg.parent_id,
                                            );
                                        }
                                    }
                                }
                                ctx.item.green_revision = checked_head.revision.clone();
                                transition_meta.insert(
                                    "batch_parent".into(),
                                    serde_json::json!(&bg.parent_id),
                                );
                                transition_meta.insert(
                                    "batch_revision".into(),
                                    serde_json::json!(&bg.parent_revision),
                                );
                                transition_meta.insert(
                                    "green_revision".into(),
                                    serde_json::json!(&ctx.item.green_revision),
                                );
                                transition_meta.insert(
                                    "job_ref".into(),
                                    serde_json::json!(&bg.evidence.job_ref),
                                );
                                if let Some(jid) = bg.evidence.job_id {
                                    transition_meta.insert("job_id".into(), serde_json::json!(jid));
                                }
                                if !bg.evidence.job_host.is_empty() {
                                    transition_meta.insert(
                                        "job_host".into(),
                                        serde_json::json!(&bg.evidence.job_host),
                                    );
                                }
                                if !bg.evidence.script.is_empty() {
                                    transition_meta.insert(
                                        "script".into(),
                                        serde_json::json!(&bg.evidence.script),
                                    );
                                }
                                if !bg.evidence.promoted_script.is_empty() {
                                    transition_meta.insert(
                                        "promoted_script".into(),
                                        serde_json::json!(&bg.evidence.promoted_script),
                                    );
                                }
                                if !bg.evidence.sha256.is_empty() {
                                    transition_meta.insert(
                                        "sha256".into(),
                                        serde_json::json!(&bg.evidence.sha256),
                                    );
                                }
                                let parent_short: String =
                                    bg.parent_revision.chars().take(12).collect();
                                let child_short: String =
                                    checked_head.revision.chars().take(12).collect();
                                transition_default_body = Some(format!(
                                    "batch check passed via {} (job {}, parent revision {parent_short}, child revision {child_short} is ancestor): moved review -> green",
                                    bg.parent_id, bg.evidence.job_ref,
                                ));
                            } else {
                                bail!(
                                    "review -> green requires a passing registered check (`agent run --task {} [--dir DIR] <check-script>` or `agent task check {} --job <n>`), `--batch <parent>`, or a person passing --no-job --note",
                                    ctx.item.id,
                                    ctx.item.id,
                                );
                            }
                        }
                        (
                            TaskState::Green,
                            TaskState::InProgress | TaskState::Blocked | TaskState::Cancelled,
                        ) => {
                            if let Some(ref inv_reason) = green_invalidated_reason {
                                transition_default_body = Some(inv_reason.clone());
                                if !old_green_revision.is_empty() {
                                    transition_meta.insert(
                                        "invalidated_green_revision".into(),
                                        serde_json::json!(old_green_revision),
                                    );
                                }
                            }
                        }
                        (TaskState::Green, TaskState::Done) => {
                            if !ctx.open_blocking_decisions.is_empty() {
                                bail!(
                                    "cannot transition green -> done while blocking decision(s) {} remain open",
                                    ctx.open_blocking_decisions.join(", ")
                                );
                            }
                            if has_refs_after || !ctx.item.target_hosts.is_empty() {
                                bail!(
                                    "cannot transition green -> done while task has revision refs or target_hosts; land the revision first"
                                );
                            }
                        }
                        (TaskState::Green, TaskState::Review)
                            if green_invalidated_reason.is_some() =>
                        {
                            if let Some(ref inv_reason) = green_invalidated_reason {
                                transition_default_body = Some(inv_reason.clone());
                            }
                            if !old_green_revision.is_empty() {
                                transition_meta.insert(
                                    "invalidated_green_revision".into(),
                                    serde_json::json!(old_green_revision),
                                );
                            }
                        }
                        (TaskState::Green, TaskState::Landed) => {
                            let Some(vh) = &caller.verified_host else {
                                bail!("green -> landed requires a verified caller host");
                            };
                            validate_host(vh)?;
                            let Some(lc) = &req.land_check else {
                                bail!(
                                    "green -> landed requires land_check with a non-empty published_line"
                                );
                            };
                            validate_identity_text(
                                "land_check.published_line",
                                &lc.published_line,
                            )?;
                            let published_line = lc.published_line.trim();
                            if published_line.is_empty() {
                                bail!(
                                    "green -> landed requires land_check with a non-empty published_line"
                                );
                            }
                            let item_source = ctx.item.source.trim();
                            let head_ref = if !item_source.is_empty() {
                                head_refs_after
                                    .iter()
                                    .find(|r| r.source.eq_ignore_ascii_case(item_source))
                                    .ok_or_else(|| {
                                        anyhow!(
                                            "green -> landed requires a head revision for source {item_source:?} on {}",
                                            ctx.item.id
                                        )
                                    })?
                            } else {
                                head_refs_after.first().ok_or_else(|| {
                                    anyhow!(
                                        "green -> landed requires at least one head revision on {}",
                                        ctx.item.id
                                    )
                                })?
                            };
                            if ctx.item.green_revision.is_empty() {
                                bail!(
                                    "green -> landed refused on {}: no green_revision recorded (re-run the check with `agent run --task {}` or confirm with `--no-job` after attaching a head revision)",
                                    ctx.item.id,
                                    ctx.item.id,
                                );
                            }
                            if !head_ref
                                .revision
                                .eq_ignore_ascii_case(&ctx.item.green_revision)
                            {
                                let head_short: String =
                                    head_ref.revision.chars().take(12).collect();
                                let green_short: String =
                                    ctx.item.green_revision.chars().take(12).collect();
                                bail!(
                                    "green -> landed refused on {}: head revision {head_short} does not match green_revision {green_short}",
                                    ctx.item.id,
                                );
                            }
                            let lc_source_url = lc.source_url.trim();
                            if lc_source_url.is_empty() {
                                bail!(
                                    "green -> landed requires land_check with a non-empty source_url"
                                );
                            }
                            validate_identity_text("land_check.source_url", lc_source_url)?;
                            let head_source_url = head_ref.source_url.trim();
                            if head_source_url.is_empty() {
                                bail!(
                                    "green -> landed refused on {}: head revision ref has no source_url (re-attach the revision from a checkout with a configured remote)",
                                    ctx.item.id,
                                );
                            }
                            if !lc_source_url.eq_ignore_ascii_case(head_source_url) {
                                bail!(
                                    "green -> landed refused on {}: land check checkout source URL {:?} does not match head revision source URL {:?}",
                                    ctx.item.id,
                                    lc_source_url,
                                    head_source_url,
                                );
                            }
                            let match_kind = match lc.match_kind.trim() {
                                "" | LAND_MATCH_CONTAINED => LAND_MATCH_CONTAINED,
                                LAND_MATCH_PATCH_ID => LAND_MATCH_PATCH_ID,
                                LAND_MATCH_SQUASH_PATCH_ID => LAND_MATCH_SQUASH_PATCH_ID,
                                LAND_MATCH_EXPLICIT => LAND_MATCH_EXPLICIT,
                                LAND_MATCH_BATCH => LAND_MATCH_BATCH,
                                other => bail!(
                                    "green -> landed refused on {}: invalid land_check.match_kind {:?} (expected contained, patch_id, squash_patch_id, explicit, or batch)",
                                    ctx.item.id,
                                    other,
                                ),
                            };
                            if match_kind == LAND_MATCH_BATCH {
                                let Some(ref bl) = verified_batch_land else {
                                    bail!(
                                        "green -> landed with match_kind \"batch\" requires land_check.batch_parent on {}",
                                        ctx.item.id
                                    );
                                };
                                if ctx.item.parent_id != bl.parent_id {
                                    bail!(
                                        "green -> landed via batch parent {} refused on {}: task parent_id is {:?}",
                                        bl.parent_id,
                                        ctx.item.id,
                                        ctx.item.parent_id,
                                    );
                                }
                                if !bl.parent_source.is_empty()
                                    && !ctx
                                        .item
                                        .source
                                        .trim()
                                        .eq_ignore_ascii_case(&bl.parent_source)
                                {
                                    bail!(
                                        "green -> landed via batch parent {} refused on {}: source {:?} does not match parent source {:?}",
                                        bl.parent_id,
                                        ctx.item.id,
                                        ctx.item.source,
                                        bl.parent_source,
                                    );
                                }
                                if !bl.parent_source_url.is_empty()
                                    && !lc_source_url.eq_ignore_ascii_case(&bl.parent_source_url)
                                {
                                    bail!(
                                        "green -> landed via batch parent {} refused on {}: checkout source URL {:?} does not match parent head ref URL {:?}",
                                        bl.parent_id,
                                        ctx.item.id,
                                        lc_source_url,
                                        bl.parent_source_url,
                                    );
                                }
                                let raw_landed = lc.landed_revision.trim();
                                if !raw_landed.eq_ignore_ascii_case(&bl.parent_effective_landed_rev)
                                {
                                    bail!(
                                        "green -> landed via batch parent {} refused on {}: landed_revision {:?} does not match parent effective landed revision {:?}",
                                        bl.parent_id,
                                        ctx.item.id,
                                        raw_landed,
                                        bl.parent_effective_landed_rev,
                                    );
                                }
                                if let Some(ref store_src) = bl.store_src {
                                    match store_src
                                        .contains(&ctx.item.green_revision, &bl.parent_green_revision)
                                    {
                                        Ok(true) => {}
                                        Ok(false) => {
                                            let child_short: String = ctx
                                                .item
                                                .green_revision
                                                .chars()
                                                .take(12)
                                                .collect();
                                            let parent_short: String = bl
                                                .parent_green_revision
                                                .chars()
                                                .take(12)
                                                .collect();
                                            bail!(
                                                "green -> landed via batch parent {} refused on {}: child green_revision {child_short} is not an ancestor of parent green_revision {parent_short}",
                                                bl.parent_id,
                                                ctx.item.id,
                                            );
                                        }
                                        Err(e) => {
                                            bail!(
                                                "green -> landed via batch parent {} refused on {}: verifying ancestry on store checkout failed: {e:#}",
                                                bl.parent_id,
                                                ctx.item.id,
                                            );
                                        }
                                    }
                                }
                                transition_meta
                                    .insert("batch_parent".into(), serde_json::json!(&bl.parent_id));
                            }
                            if match_kind == LAND_MATCH_EXPLICIT && req.note.trim().is_empty() {
                                bail!(
                                    "green -> landed with --landed-via requires a non-empty --note on {}",
                                    ctx.item.id,
                                );
                            }
                            let landed_rev = if match_kind == LAND_MATCH_CONTAINED {
                                let raw = lc.landed_revision.trim();
                                if !raw.is_empty() {
                                    let validated = validate_revision(raw)?;
                                    if !validated.eq_ignore_ascii_case(&ctx.item.green_revision) {
                                        bail!(
                                            "green -> landed refused on {}: match_kind \"contained\" cannot carry a different landed_revision",
                                            ctx.item.id,
                                        );
                                    }
                                }
                                ctx.item.landed_revision.clear();
                                None
                            } else {
                                let raw = lc.landed_revision.trim();
                                if raw.is_empty() {
                                    bail!(
                                        "green -> landed refused on {}: match_kind {match_kind:?} requires a non-empty land_check.landed_revision",
                                        ctx.item.id,
                                    );
                                }
                                let validated = validate_revision(raw)?;
                                if validated.eq_ignore_ascii_case(&ctx.item.green_revision) {
                                    ctx.item.landed_revision.clear();
                                } else {
                                    ctx.item.landed_revision = validated.clone();
                                }
                                Some(validated)
                            };
                            if let Some(jid) = lc.check_job_id {
                                if jid <= 0 {
                                    bail!(
                                        "green -> landed refused on {}: check_job_id must be positive, got {jid}",
                                        ctx.item.id,
                                    );
                                }
                                if match_kind != LAND_MATCH_EXPLICIT {
                                    bail!(
                                        "green -> landed refused on {}: check_job_id is only allowed with --landed-via (explicit match)",
                                        ctx.item.id,
                                    );
                                }
                                transition_meta.insert("check_job_id".into(), serde_json::json!(jid));
                            }
                            ctx.mark_head_refs_published()?;
                            transition_meta.insert("checked_on".into(), serde_json::json!(vh));
                            transition_meta.insert(
                                "published_line".into(),
                                serde_json::json!(published_line),
                            );
                            transition_meta.insert(
                                "source_url".into(),
                                serde_json::json!(lc_source_url),
                            );
                            transition_meta.insert(
                                "green_revision".into(),
                                serde_json::json!(ctx.item.green_revision),
                            );
                            transition_meta
                                .insert("match_kind".into(), serde_json::json!(match_kind));
                            if let Some(ref lrev) = landed_rev {
                                transition_meta
                                    .insert("landed_revision".into(), serde_json::json!(lrev));
                                let short: String = lrev.chars().take(12).collect();
                                transition_default_body = Some(match (match_kind, lc.check_job_id) {
                                    (LAND_MATCH_EXPLICIT, Some(jid)) => {
                                        format!("green -> landed via {short} (check job {jid})")
                                    }
                                    (LAND_MATCH_EXPLICIT, None) => {
                                        format!("green -> landed via {short}")
                                    }
                                    (LAND_MATCH_BATCH, _) => {
                                        format!(
                                            "green -> landed via batch {} ({short})",
                                            lc.batch_parent.trim()
                                        )
                                    }
                                    (kind, _) => {
                                        format!("green -> landed via {kind} ({short})")
                                    }
                                });
                            }
                            if !lc.published_tip.trim().is_empty() {
                                let tip = validate_revision(&lc.published_tip)?;
                                transition_meta
                                    .insert("published_tip".into(), serde_json::json!(tip));
                            }
                        }
                        (TaskState::Landed | TaskState::Installed, TaskState::InProgress) => {
                            let cleared_installs = ctx.clear_installs()?;
                            if !old_green_revision.is_empty() {
                                transition_meta.insert(
                                    "cleared_green_revision".into(),
                                    serde_json::json!(&old_green_revision),
                                );
                            }
                            if !old_landed_revision.is_empty() {
                                transition_meta.insert(
                                    "cleared_landed_revision".into(),
                                    serde_json::json!(&old_landed_revision),
                                );
                            }
                            if cleared_installs > 0 {
                                transition_meta.insert(
                                    "cleared_installs".into(),
                                    serde_json::json!(cleared_installs),
                                );
                            }
                            ctx.item.green_revision.clear();
                            ctx.item.landed_revision.clear();
                            let cleared_fields = if !old_landed_revision.is_empty() {
                                "green_revision, landed_revision, and"
                            } else {
                                "green_revision and"
                            };
                            transition_default_body = Some(format!(
                                "reopened {} -> in_progress (cleared {cleared_fields} {cleared_installs} recorded install(s))",
                                old_state.as_str(),
                            ));
                        }
                        (TaskState::Landed, TaskState::Blocked) => {}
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
                            let expected = effective_prev_state.unwrap_or(TaskState::Open);
                            if dst != expected {
                                if expected == TaskState::Open && dst == TaskState::InProgress {
                                    bail!(
                                        "cannot transition blocked -> {:?}: run `agent task update {} --state open` (or `--unblock`), then `agent task claim {}` (or `--state cancelled`)",
                                        dst.as_str(),
                                        ctx.item.id,
                                        ctx.item.id
                                    );
                                }
                                bail!(
                                    "cannot transition blocked -> {:?}: run `agent task update {} --state {}` (or `--unblock`) to restore prev_state {:?}, or `--state cancelled`",
                                    dst.as_str(),
                                    ctx.item.id,
                                    expected.as_str(),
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
                        ctx.item.prev_state = if old_state == TaskState::Green
                            && green_invalidated_reason.is_some()
                        {
                            TaskState::Review.as_str().to_string()
                        } else {
                            old_state.as_str().to_string()
                        };
                        ctx.item.blocked_by_decision = false;
                        if !req.note.trim().is_empty() {
                            ctx.item.blocked_reason = req.note.clone();
                        }
                        if green_invalidated_reason.is_some() {
                            ctx.item.green_revision.clear();
                            ctx.item.landed_revision.clear();
                        }
                    } else if old_state == TaskState::Blocked {
                        ctx.item.prev_state.clear();
                        ctx.item.blocked_reason.clear();
                        ctx.item.blocked_by_decision = false;
                    }
                    if !matches!(
                        target_state,
                        TaskState::Green
                            | TaskState::Blocked
                            | TaskState::Landed
                            | TaskState::Installed
                            | TaskState::Done
                    ) {
                        ctx.item.green_revision.clear();
                        ctx.item.landed_revision.clear();
                    }
                    if target_state == TaskState::Green {
                        ctx.item.landed_revision.clear();
                    }

                    if old_state == TaskState::InProgress && target_state == TaskState::Open {
                        clear_owner(ctx.item);
                    }
                    if target_state.is_terminal() {
                        ctx.item.closed_at = ctx.now;
                    } else if old_state.is_terminal() && target_state == TaskState::Open {
                        ctx.item.closed_at = StoreTime::zero();
                        clear_owner(ctx.item);
                    }
                    ctx.item.state = target_state.as_str().to_string();

                    let kind = if req.release && target_state == TaskState::Open {
                        TaskNoteKind::Release
                    } else {
                        TaskNoteKind::Transition
                    };
                    let body = if !req.note.trim().is_empty() {
                        note_consumed = true;
                        match transition_default_body {
                            Some(prefix) => format!("{prefix}: {}", req.note),
                            None => req.note.clone(),
                        }
                    } else {
                        transition_default_body.unwrap_or_else(|| {
                            format!("{} -> {}", old_state.as_str(), target_state.as_str())
                        })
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
                    let mut prev_reset = false;
                    if ctx.item.state == TaskState::Blocked.as_str()
                        && ctx.item.prev_state == TaskState::InProgress.as_str()
                    {
                        ctx.item.prev_state = TaskState::Open.as_str().to_string();
                        prev_reset = true;
                    }
                    if target_state == old_state && (had_owner || prev_reset) {
                        let body = if !req.note.trim().is_empty() {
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
                    ctx.item.self_claimed = false;
                    ctx.item.claim_run_id =
                        if agent_bus::canonical_host(self.cfg.bus_dir(), &store_host, h)
                            == store_host
                        {
                            ctx.open_run_id(ag)?
                        } else {
                            0
                        };
                } else if matches!(&req.owner, Some(o) if o.is_empty()) {
                    clear_owner(ctx.item);
                    if ctx.item.state == TaskState::Blocked.as_str()
                        && ctx.item.prev_state == TaskState::InProgress.as_str()
                    {
                        ctx.item.prev_state = TaskState::Open.as_str().to_string();
                    }
                }

                if !req.note.trim().is_empty() && !note_consumed {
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
        validate_single_line_text("reason", &req.reason)?;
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
            &store_host,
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
            blocked_by_decision: item.blocked_by_decision,
        }))
    }

    fn tasks_done(&self, caller: &TaskCaller, req: TaskDoneRequest) -> Result<TaskReply> {
        let author = vouch_actor(caller)?;
        let forced = !req.force_reason.trim().is_empty();
        let (item, _) = self.storage.mutate_task_item(&req.id, None, |ctx| {
            let old_state: TaskState = ctx.item.state.parse()?;
            if !matches!(
                old_state,
                TaskState::InProgress
                    | TaskState::Review
                    | TaskState::Green
                    | TaskState::Landed
                    | TaskState::Installed
            ) {
                bail!(
                    "cannot mark {} done from state {:?}: allowed from in_progress, review, green, landed or installed",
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
                if matches!(
                    old_state,
                    TaskState::InProgress | TaskState::Review | TaskState::Green
                ) && (!ctx.refs.is_empty() || !ctx.item.target_hosts.is_empty())
                {
                    bail!(
                        "cannot mark {} done directly from {:?}: task has unlanded revision refs or target_hosts (pass force_reason to override)",
                        ctx.item.id,
                        old_state.as_str()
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
        let store_host = self.store_host()?;
        let owner_filter = req.owner.trim().to_string();
        let owner_split = owner_filter
            .rsplit_once('@')
            .map(|(ag, h)| (ag.to_string(), self.canonicalize_owner_host(&store_host, h)));
        let rows = self.storage.list_task_items(&TaskItemFilter {
            state: req.state.map(|s| s.as_str().to_string()),
            owner: if owner_split.is_some() {
                String::new()
            } else {
                owner_filter
            },
            source: req.source,
            parent_id: req.parent_id,
            all: req.all,
            kind: req.kind.map(|k| k.as_str().to_string()).unwrap_or_default(),
            origin_host: req.origin_host,
        })?;
        let items = rows
            .into_iter()
            .filter(|row| match &owner_split {
                Some((want_ag, want_host)) => {
                    self.owner_matches(&store_host, &row.owner, want_ag, want_host)
                }
                None => true,
            })
            .map(to_wire_item)
            .collect::<Result<Vec<_>>>()?;
        Ok(TaskReply::Items(items))
    }

    fn tasks_ready(&self, req: TaskReadyRequest) -> Result<TaskReply> {
        let rows = self.storage.ready_task_items(&req.source, &req.parent_id)?;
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
            .ok_or_else(|| TaskNotFoundError { id: id.to_string() })?;
        let registered_check = self
            .effective_check_for_source(&detail.item.source)?
            .map(|c| TaskRegisteredCheck {
                name: c.name,
                sha256: c.sha256,
            });
        let registered_source_dir = self
            .effective_source_dir(&detail.item.source)?
            .unwrap_or_default();
        let mut install_skips: BTreeMap<String, String> = BTreeMap::new();
        for note in &detail.notes {
            let Some(skip_host) = note.meta.get("install_skip_host").and_then(|v| v.as_str())
            else {
                continue;
            };
            let Some(reason) = note
                .meta
                .get("install_skip_reason")
                .and_then(|v| v.as_str())
            else {
                continue;
            };
            if detail
                .installs
                .iter()
                .any(|ins| ins.host.eq_ignore_ascii_case(skip_host))
            {
                continue;
            }
            let key = detail
                .item
                .target_hosts
                .iter()
                .find(|h| h.eq_ignore_ascii_case(skip_host))
                .cloned()
                .unwrap_or_else(|| skip_host.to_string());
            install_skips.insert(key, reason.to_string());
        }
        Ok(TaskReply::Detail(to_wire_detail(
            detail,
            registered_check,
            registered_source_dir,
            install_skips,
        )?))
    }

    fn tasks_artifacts(&self, req: TaskArtifactsRequest) -> Result<TaskReply> {
        let rows = self.storage.list_task_artifacts(&TaskArtifactFilter {
            item_id: req.item_id,
            landed: req.landed,
            uncleaned: req.uncleaned,
            host: req.host,
            source: req.source,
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

    fn tasks_mark_artifacts_cleaned(
        &self,
        caller: &TaskCaller,
        req: TaskMarkArtifactsCleanedRequest,
    ) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let Some(verified_host) = &caller.verified_host else {
            bail!(
                "marking artifacts cleaned requires a verified caller host; unverified callers are refused"
            );
        };
        validate_host(verified_host)?;
        let actor = vouch_actor(caller)?;
        if req.kind != TaskArtifactKind::Agent {
            bail!(
                "bulk mark-artifacts-cleaned only supports kind \"agent\" (got {:?}); use `--mark-cleaned ID` for other kinds",
                req.kind.as_str()
            );
        }
        let ref_value = req.ref_value.trim();
        if ref_value.is_empty() {
            bail!("artifact ref_value cannot be empty");
        }
        validate_single_line_text("ref_value", ref_value)?;
        let verified_canon = self.canonicalize_owner_host(&store_host, verified_host);
        if !req.host.trim().is_empty() {
            let h = req.host.trim();
            validate_host(h)?;
            let req_canon = self.canonicalize_owner_host(&store_host, h);
            if !req_canon.eq_ignore_ascii_case(&verified_canon) {
                bail!(
                    "cannot mark artifacts cleaned for host {:?} from caller host {:?}",
                    h,
                    verified_host
                );
            }
        }
        let rows = self.storage.mark_task_artifacts_cleaned_by_ref(
            req.kind.as_str(),
            &verified_canon,
            ref_value,
            true,
            &actor,
        )?;
        let mut notified = BTreeSet::new();
        let mut arts = Vec::with_capacity(rows.len());
        for row in rows {
            if notified.insert(row.item_id.clone()) {
                self.publish_changed_id(CHANGED_TASKS, &row.item_id);
            }
            arts.push(to_wire_artifact(row)?);
        }
        Ok(TaskReply::Artifacts(arts))
    }

    fn tasks_record_check(
        &self,
        caller: &TaskCaller,
        req: TaskRecordCheckRequest,
    ) -> Result<TaskReply> {
        let Some(job_host) = &caller.verified_host else {
            bail!("recording a check requires a verified caller host");
        };
        validate_host(job_host)?;
        let checks = self.effective_checks()?;
        let item_id = req.item_id.trim();
        if item_id.is_empty() {
            bail!("record_check item_id cannot be empty");
        }
        if req.job_id <= 0 {
            bail!("record_check job_id must be positive, got {}", req.job_id);
        }
        validate_single_line_text("script", &req.script)?;
        if req.script.trim().is_empty() {
            bail!("record_check script cannot be empty");
        }
        validate_single_line_text("promoted_script", &req.promoted_script)?;
        validate_identity_text("sha256", &req.sha256)?;
        validate_single_line_text("cwd", &req.cwd)?;
        validate_single_line_text("source_dir", &req.source_dir)?;
        validate_single_line_text("source", &req.source)?;
        let revision = if req.revision.trim().is_empty() {
            String::new()
        } else {
            validate_revision(&req.revision)?
        };
        if !(-1..=1).contains(&req.local_changes) {
            bail!(
                "invalid local_changes {}: expected -1 (unknown), 0 (none), or 1 (some)",
                req.local_changes
            );
        }
        let author = vouch_actor(caller)?;
        let (item, moved_to_green, reason) = self.storage.record_task_check(
            &TaskCheckInput {
                item_id: item_id.to_string(),
                job_id: req.job_id,
                job_host: job_host.clone(),
                script: req.script.trim().to_string(),
                promoted_script: req.promoted_script.trim().to_string(),
                sha256: req.sha256.trim().to_string(),
                cwd: req.cwd.trim().to_string(),
                source_dir: req.source_dir.trim().to_string(),
                source: req.source.trim().to_string(),
                revision: revision.clone(),
                local_changes: req.local_changes,
                exit_code: req.exit_code,
                not_run: req.not_run,
                author: author.clone(),
            },
            |source| {
                lookup_check(&checks, source).map(|c| RegisteredCheck {
                    name: c.name.as_str(),
                    sha256: c.sha256.as_str(),
                })
            },
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);

        let mut batch_greened = Vec::new();
        let mut batch_skipped = Vec::new();
        if moved_to_green {
            let job_ref = format!("{job_host}:{}", req.job_id);
            let children = self.storage.list_task_items(&TaskItemFilter {
                parent_id: item.id.clone(),
                all: false,
                ..Default::default()
            })?;
            if !children.is_empty() {
                let parent_source = item.source.trim().to_string();
                let checked_rev = item.green_revision.trim().to_string();
                let parent_detail = self.storage.get_task_detail(&item.id)?;
                let parent_source_url = parent_detail
                    .as_ref()
                    .and_then(|d| head_ref_for_source(&d.refs, &parent_source))
                    .map(|r| r.source_url.trim().to_string())
                    .unwrap_or_default();

                let mut proofs: BTreeMap<String, BatchChildProof> = BTreeMap::new();
                for p in &req.batch_children {
                    let cid = p.item_id.trim();
                    if cid.is_empty() {
                        continue;
                    }
                    if let Ok(validated_rev) = validate_revision(&p.revision) {
                        proofs.insert(
                            cid.to_string(),
                            BatchChildProof {
                                item_id: cid.to_string(),
                                revision: validated_rev,
                                source_url: p.source_url.trim().to_string(),
                            },
                        );
                    }
                }

                let store_src = self
                    .open_store_source_containing(&parent_source, &checked_rev)
                    .ok()
                    .flatten();

                for child in children {
                    if child.state != "review" {
                        batch_skipped.push(BatchSkippedChild {
                            id: child.id,
                            reason: format!("state is {}, not review", child.state),
                        });
                        continue;
                    }
                    let child_source = child.source.trim();
                    if child_source.is_empty() || !child_source.eq_ignore_ascii_case(&parent_source)
                    {
                        batch_skipped.push(BatchSkippedChild {
                            id: child.id,
                            reason: format!(
                                "source {:?} does not match parent source {:?}",
                                child_source, parent_source
                            ),
                        });
                        continue;
                    }
                    let Some(child_detail) = self.storage.get_task_detail(&child.id)? else {
                        continue;
                    };
                    let Some(child_head) = head_ref_for_source(&child_detail.refs, &parent_source)
                    else {
                        batch_skipped.push(BatchSkippedChild {
                            id: child.id,
                            reason: format!("no head revision ref for source {parent_source:?}"),
                        });
                        continue;
                    };
                    let child_url = child_head.source_url.trim();
                    if !parent_source_url.is_empty()
                        && !child_url.is_empty()
                        && !child_url.eq_ignore_ascii_case(&parent_source_url)
                    {
                        batch_skipped.push(BatchSkippedChild {
                            id: child.id,
                            reason: format!(
                                "head ref source URL {:?} does not match parent URL {:?}",
                                child_url, parent_source_url
                            ),
                        });
                        continue;
                    }

                    let short_child: String = child_head.revision.chars().take(12).collect();
                    let short_parent: String = checked_rev.chars().take(12).collect();

                    let verified_ancestor = if let Some(ref src) = store_src {
                        match src.contains(&child_head.revision, &checked_rev) {
                            Ok(true) => Ok(true),
                            Ok(false) => Err(format!(
                                "head revision {short_child} is not an ancestor of checked revision {short_parent}"
                            )),
                            Err(e) => Err(format!(
                                "verifying ancestry of head revision {short_child} against {short_parent} on store checkout failed: {e:#}"
                            )),
                        }
                    } else {
                        Ok(false)
                    };

                    let ancestor_ok = match verified_ancestor {
                        Ok(true) => true,
                        Err(reason) => {
                            batch_skipped.push(BatchSkippedChild {
                                id: child.id,
                                reason,
                            });
                            continue;
                        }
                        Ok(false) => proofs.get(&child.id).is_some_and(|p| {
                            p.revision.eq_ignore_ascii_case(&child_head.revision)
                                && (child_url.is_empty()
                                    || p.source_url.is_empty()
                                    || p.source_url.eq_ignore_ascii_case(child_url))
                        }),
                    };
                    if !ancestor_ok {
                        batch_skipped.push(BatchSkippedChild {
                            id: child.id,
                            reason: format!(
                                "head revision {short_child} is not verified as an ancestor of checked revision {short_parent}"
                            ),
                        });
                        continue;
                    }

                    match self
                        .storage
                        .record_batch_child_green(&BatchChildGreenInput {
                            child_id: child.id.clone(),
                            batch_parent: item.id.clone(),
                            batch_revision: checked_rev.clone(),
                            expected_source: parent_source.clone(),
                            expected_revision: child_head.revision.clone(),
                            job_ref: job_ref.clone(),
                            job_id: Some(req.job_id),
                            job_host: job_host.clone(),
                            script: req.script.trim().to_string(),
                            promoted_script: req.promoted_script.trim().to_string(),
                            sha256: req.sha256.trim().to_string(),
                            author: author.clone(),
                            extra_note: String::new(),
                        })? {
                        Ok(updated) => {
                            self.publish_changed_id(CHANGED_TASKS, &updated.id);
                            batch_greened.push(BatchGreenedChild {
                                id: updated.id,
                                revision: updated.green_revision,
                                version: updated.version,
                            });
                        }
                        Err(skip_reason) => {
                            batch_skipped.push(BatchSkippedChild {
                                id: child.id,
                                reason: skip_reason,
                            });
                        }
                    }
                }
            }
        }

        Ok(TaskReply::CheckRecorded(TaskCheckReply {
            item: to_wire_item(item)?,
            moved_to_green,
            reason,
            batch_greened,
            batch_skipped,
        }))
    }

    fn tasks_record_install(
        &self,
        caller: &TaskCaller,
        req: TaskRecordInstallRequest,
    ) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let Some(checked_on) = &caller.verified_host else {
            bail!("recording an install requires a verified caller host");
        };
        validate_host(checked_on)?;
        validate_host(&req.host)?;
        validate_identity_text("build_revision", &req.build_revision)?;
        let rev = req.build_revision.trim();
        if rev.is_empty() {
            bail!("install build_revision cannot be empty");
        }
        if rev.ends_with("-dirty") {
            bail!("a build with local changes ({rev}) never satisfies installed");
        }
        let rev = validate_revision(rev)?;
        let author = vouch_actor(caller)?;

        // Source `fleet_build` is accepted ONLY from the store-host-local
        // install-watcher caller; everything else is forced to `manual`.
        let is_store_watcher = checked_on.eq_ignore_ascii_case(&store_host)
            && caller.agent.trim() == "install-watcher";
        let install_source = if req.source == TaskInstallSource::FleetBuild && is_store_watcher {
            TaskInstallSource::FleetBuild
        } else {
            TaskInstallSource::Manual
        };

        // A manual install must come from the target host itself or from the store host.
        if install_source == TaskInstallSource::Manual
            && !checked_on.eq_ignore_ascii_case(&req.host)
            && !checked_on.eq_ignore_ascii_case(&store_host)
        {
            bail!(
                "manual install for host {:?} must be recorded from {:?} or the store host {:?} (caller host is {:?})",
                req.host,
                req.host,
                store_host,
                checked_on,
            );
        }

        // Verify the task has a landed `green_revision`, and when this source
        // has a registered checkout on the store host, re-verify containment on
        // the store host's own checkout before recording.
        let current = self
            .storage
            .get_task_item(&req.item_id)?
            .ok_or_else(|| anyhow!("task {:?} not found", req.item_id))?;
        if current.state != "landed" && current.state != "installed" {
            bail!(
                "cannot record install on {}: state is {:?}, expected \"landed\" or \"installed\"",
                req.item_id,
                current.state
            );
        }
        if !current
            .target_hosts
            .iter()
            .any(|h| h.eq_ignore_ascii_case(&req.host))
        {
            bail!(
                "cannot record install for host {:?} on {}: not in target_hosts {:?}",
                req.host,
                req.item_id,
                current.target_hosts
            );
        }
        let has_rewritten_landed = !current.landed_revision.trim().is_empty();
        let target_rev_raw = current.effective_landed_revision();
        if target_rev_raw.is_empty() {
            bail!(
                "cannot record install on {}: task has no green_revision (re-land the task with a verified green revision first)",
                req.item_id,
            );
        }
        let target_rev = validate_revision(target_rev_raw)?;
        let rev_label = if has_rewritten_landed {
            "landed_revision"
        } else {
            "green_revision"
        };
        if let Some(checkout_dir) = self.effective_source_dir(&current.source)? {
            let src =
                agent_source::open(std::path::Path::new(&checkout_dir)).with_context(|| {
                    format!(
                        "opening store checkout {:?} for source {:?} to verify install containment",
                        checkout_dir, current.source
                    )
                })?;
            let contained = src.contains(&target_rev, &rev).with_context(|| {
                format!(
                    "checking whether build revision {} contains {rev_label} {} in store checkout {:?}",
                    &rev[..12],
                    &target_rev[..12],
                    checkout_dir,
                )
            })?;
            if !contained {
                bail!(
                    "build revision {} does not contain task {}'s {rev_label} {} (verified on store checkout {:?})",
                    &rev[..12],
                    req.item_id,
                    &target_rev[..12],
                    checkout_dir,
                );
            }
        }

        let item = self.storage.record_task_install_checked(
            &req.item_id,
            &req.host,
            &rev,
            install_source.as_str(),
            &author,
            checked_on,
            &target_rev,
        )?;
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        Ok(TaskReply::Item(to_wire_item(item)?))
    }

    /// Records a deduplicated install-check skip note for a waiting target host
    /// on a `landed` task (store-host-local only, called by `InstallWatcher`).
    pub fn record_task_install_skip(
        &self,
        caller: &TaskCaller,
        item_id: &str,
        host: &str,
        reason: &str,
    ) -> Result<bool> {
        self.storage.check_task_schema_parsable()?;
        let _ = self.require_store_host_caller(caller, "record_task_install_skip")?;
        validate_host(host)?;
        validate_single_line_text("install_skip_reason", reason)?;
        let author = vouch_actor(caller)?;
        let recorded = self
            .storage
            .record_task_install_skip(item_id, host, reason, &author)?;
        if recorded {
            self.publish_changed_id(CHANGED_TASKS, item_id);
        }
        Ok(recorded)
    }

    fn tasks_export(&self) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let snap = self.storage.export_task_snapshot(&store_host)?;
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

    fn tasks_import(&self, caller: &TaskCaller, req: TaskImportRequest) -> Result<TaskReply> {
        let store_host = self.require_store_host_caller(caller, "task import")?;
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
            validate_and_push_import_record(&mut snap, rec)
                .with_context(|| format!("validating import JSONL line {}", idx + 1))?;
        }
        let counts = self.storage.import_task_snapshot(&store_host, &snap)?;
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
            &store_host,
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
        if dec.blocking && !dec.item_id.is_empty() {
            self.publish_changed_id(CHANGED_TASKS, &dec.item_id);
        }
        Ok(TaskReply::Decision(to_wire_decision(dec)?))
    }

    fn decide_set_needs(
        &self,
        caller: &TaskCaller,
        req: DecisionSetNeedsRequest,
    ) -> Result<TaskReply> {
        let floors = self.configured_floors()?;
        validate_identity_text("caller.agent", &caller.agent)?;
        if req.needs == DecisionNeeds::Signed {
            bail!("cannot set needs = signed: no signing is configured");
        }
        let (updated, changed) = self.storage.update_decision_needs(&req.id, |current| {
            let kind: DecisionKind = current.kind.parse()?;
            let current_needs: DecisionNeeds = current.needs.parse()?;
            let floor = floors.floor_for(kind);

            if req.needs == current_needs {
                return Ok(None);
            }
            if req.needs < floor {
                bail!(
                    "cannot set decision {} below the configured floor for kind {:?} ({:?})",
                    req.id,
                    kind.as_str(),
                    floor.as_str()
                );
            }
            if req.needs < current_needs {
                // Lowering requires a verified non-legacy person caller supplying
                // direct proof >= the effective current level, and never below the floor.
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
                let required = current_needs.max(floor);
                match &caller.proof {
                    None => bail!(
                        "lowering decision {} from {:?} to {:?} requires person proof >= {:?}",
                        req.id,
                        current_needs.as_str(),
                        req.needs.as_str(),
                        required.as_str()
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
                        if !p.kind().satisfies(required) {
                            bail!(
                                "proof {:?} does not satisfy current needs {:?} to lower decision {}",
                                p.kind().as_str(),
                                required.as_str(),
                                req.id
                            );
                        }
                    }
                }
            }
            Ok(Some(req.needs.as_str().to_string()))
        })?;
        if changed {
            self.publish_changed_id(CHANGED_DECISIONS, &updated.id);
        }
        Ok(TaskReply::Decision(to_wire_decision(updated)?))
    }

    fn decide_answer(&self, caller: &TaskCaller, req: DecisionAnswerRequest) -> Result<TaskReply> {
        let floors = self.configured_floors()?;
        if req.answer_verbatim.trim().is_empty() {
            bail!("decision answer text cannot be empty");
        }
        let verified = validate_answer_proof(caller, &format!("answering decision {}", req.id))?;
        let answer_verbatim = req.answer_verbatim;
        let chosen_option = req.chosen_option;
        let dec_id = req.id;
        let (updated, unblocked) = self.storage.answer_decision_checked(&dec_id, |dec| {
            let kind: DecisionKind = dec.kind.parse()?;
            let stored_needs: DecisionNeeds = dec.needs.parse()?;
            let floor = floors.floor_for(kind);
            let effective_needs = stored_needs.max(floor);
            if !verified.proof_kind.satisfies(effective_needs) {
                let floor_note = if floor > stored_needs {
                    format!(
                        " (raised by configured {:?} floor from {:?})",
                        kind.as_str(),
                        stored_needs.as_str()
                    )
                } else {
                    String::new()
                };
                if verified.proof_kind == ProofKind::Relayed {
                    bail!(
                        "decision {dec_id} requires needs = {:?}{floor_note}, which relayed proof cannot satisfy (use `decide note` to record the relayed reply without closing)",
                        effective_needs.as_str()
                    );
                }
                bail!(
                    "decision {dec_id} requires needs = {:?}{floor_note}, which proof {:?} cannot satisfy",
                    effective_needs.as_str(),
                    verified.proof_kind.as_str()
                );
            }
            if let Some(msg_at) = verified.relayed_msg_created_at {
                // `messages.created_at` is stored at whole-second resolution,
                // so compare at second granularity to avoid false rejects
                // when a decision and its reply fall in the same second.
                if msg_at.0.timestamp() < dec.asked_at.0.timestamp() {
                    bail!(
                        "relayed message {} was created at {}, before decision {dec_id} was asked at {}",
                        verified.relayed_msg_ref,
                        msg_at.format_rfc3339_nano(),
                        dec.asked_at.format_rfc3339(),
                    );
                }
            }
            if !chosen_option.is_empty()
                && !dec.options.is_empty()
                && !dec.options.iter().any(|o| o.key == chosen_option)
            {
                let keys: Vec<&str> = dec.options.iter().map(|o| o.key.as_str()).collect();
                bail!(
                    "invalid option {:?} for decision {dec_id}: expected one of {}",
                    chosen_option,
                    keys.join(", ")
                );
            }
            Ok(DecisionAnswerUpdate {
                answer_verbatim,
                chosen_option,
                answered_by: verified.answered_by.clone(),
                answered_host: verified.verified_host.clone(),
                proof_kind: verified.proof_kind.as_str().to_string(),
                relayed_from_host: verified.relayed_from_host.clone(),
                relayed_msg_ref: verified.relayed_msg_ref.clone(),
                relayed_msg_at: verified
                    .relayed_msg_created_at
                    .map(|t| store_time(&t))
                    .unwrap_or_else(StoreTime::zero),
                proof_key_id: String::new(),
                proof_sig: String::new(),
            })
        })?;
        self.publish_changed_id(CHANGED_DECISIONS, &updated.id);
        for task_id in &unblocked {
            self.publish_changed_id(CHANGED_TASKS, task_id);
        }
        if updated.blocking
            && !updated.item_id.is_empty()
            && !unblocked.iter().any(|id| id == &updated.item_id)
        {
            self.publish_changed_id(CHANGED_TASKS, &updated.item_id);
        }
        Ok(TaskReply::DecisionAnswered(DecisionAnswerReply {
            decision: to_wire_decision(updated)?,
            unblocked,
        }))
    }

    fn decide_record(&self, caller: &TaskCaller, req: DecisionRecordRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let floors = self.configured_floors()?;
        let (needs, sha) = validate_decision_question(
            &req.question,
            &req.recommendation,
            &req.options,
            req.kind,
            req.needs,
            &floors,
        )?;
        if req.answer_verbatim.trim().is_empty() {
            bail!("decision answer text cannot be empty");
        }
        if !req.chosen_option.is_empty()
            && !req.options.is_empty()
            && !req.options.iter().any(|o| o.key == req.chosen_option)
        {
            let keys: Vec<&str> = req.options.iter().map(|o| o.key.as_str()).collect();
            bail!(
                "invalid option {:?}: expected one of {}",
                req.chosen_option,
                keys.join(", ")
            );
        }
        let verified = validate_answer_proof(caller, "recording decision")?;
        if verified.proof_kind == ProofKind::Relayed && req.kind != DecisionKind::Design {
            bail!(
                "decide record with --relayed-from is only allowed for kind \"design\" (kind {:?} requires direct person confirmation at a terminal, or the normal `decide ask` then `decide answer` flow so the answer is tied to an existing question)",
                req.kind.as_str()
            );
        }
        if !verified.proof_kind.satisfies(needs) {
            if verified.proof_kind == ProofKind::Relayed {
                bail!(
                    "decision kind {:?} requires needs = {:?}, which relayed proof cannot satisfy (confirm directly as a person at a terminal, or open with `decide ask` and add a `decide note`)",
                    req.kind.as_str(),
                    needs.as_str()
                );
            }
            bail!(
                "decision kind {:?} requires needs = {:?}, which proof {:?} cannot satisfy",
                req.kind.as_str(),
                needs.as_str(),
                verified.proof_kind.as_str()
            );
        }
        let asked_by = vouch_actor(caller)?;
        let note_body = req.relayer_note.trim();
        let relayer_note = (!note_body.is_empty()).then_some((
            verified.answered_by.as_str(),
            verified.verified_host.as_str(),
            note_body,
        ));
        let (dec, shared_msg_decisions) = self.storage.record_decision(
            &store_host,
            &NewDecision {
                item_id: req.item_id,
                kind: req.kind.as_str().to_string(),
                blocking: false,
                question: req.question,
                question_sha256: sha,
                options: req.options.into_iter().map(from_wire_option).collect(),
                recommendation: req.recommendation,
                needs: needs.as_str().to_string(),
                asked_by,
            },
            &DecisionAnswerUpdate {
                answer_verbatim: req.answer_verbatim,
                chosen_option: req.chosen_option,
                answered_by: verified.answered_by.clone(),
                answered_host: verified.verified_host.clone(),
                proof_kind: verified.proof_kind.as_str().to_string(),
                relayed_from_host: verified.relayed_from_host.clone(),
                relayed_msg_ref: verified.relayed_msg_ref.clone(),
                relayed_msg_at: verified
                    .relayed_msg_created_at
                    .map(|t| store_time(&t))
                    .unwrap_or_else(StoreTime::zero),
                proof_key_id: String::new(),
                proof_sig: String::new(),
            },
            relayer_note,
        )?;
        self.publish_changed_id(CHANGED_DECISIONS, &dec.id);
        Ok(TaskReply::DecisionRecorded(DecisionRecordReply {
            decision: to_wire_decision(dec)?,
            shared_msg_decisions,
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
        let store_host = self.store_host()?;
        let asked_filter = req.asked_by.trim().to_string();
        let asked_split = asked_filter
            .rsplit_once('@')
            .map(|(ag, h)| (ag.to_string(), self.canonicalize_owner_host(&store_host, h)));
        let answered_after =
            (!req.answered_after.is_zero()).then(|| store_time(&req.answered_after));
        let rows = self.storage.list_decisions(&DecisionFilter {
            all: req.all,
            item_id: req.item_id,
            needs: req.needs.map(|n| n.as_str().to_string()),
            kind: req.kind.map(|k| k.as_str().to_string()),
            asked_by: if asked_split.is_some() {
                String::new()
            } else {
                asked_filter
            },
            asked_by_agent: asked_split
                .as_ref()
                .map(|(ag, _)| ag.clone())
                .unwrap_or_default(),
            answered_after,
        })?;
        let decisions = rows
            .into_iter()
            .filter(|row| match &asked_split {
                Some((want_ag, want_host)) => {
                    self.owner_matches(&store_host, &row.asked_by, want_ag, want_host)
                }
                None => true,
            })
            .map(to_wire_decision)
            .collect::<Result<Vec<_>>>()?;
        Ok(TaskReply::Decisions(decisions))
    }

    fn decide_show(&self, id: &str) -> Result<TaskReply> {
        let det = self
            .storage
            .get_decision_detail(id)?
            .ok_or_else(|| anyhow!("decision {id:?} not found"))?;
        Ok(TaskReply::DecisionDetail(DecisionDetail {
            decision: to_wire_decision(det.decision)?,
            notes: det.notes.into_iter().map(to_wire_decision_note).collect(),
            shared_msg_decisions: det.shared_msg_decisions,
        }))
    }
}

fn validate_import_item(it: &TaskItem) -> Result<()> {
    let (prefix, _) = parse_task_id(&it.id)?;
    validate_host(prefix)?;
    if it.title.trim().is_empty() {
        bail!("imported task {} has an empty title", it.id);
    }
    validate_single_line_text("item.title", &it.title)?;
    validate_single_line_text("item.source", &it.source)?;
    validate_single_line_text("item.blocked_reason", &it.blocked_reason)?;
    validate_priority(it.priority)?;
    for h in &it.target_hosts {
        validate_host(h)?;
    }
    if !it.parent_id.is_empty() {
        let (parent_prefix, _) = parse_task_id(&it.parent_id)?;
        validate_host(parent_prefix)?;
    }
    if !it.owner.is_empty() {
        let _ = parse_owner_spec(&it.owner)?;
    } else if !it.claim_host.is_empty() || !it.claim_agent.is_empty() {
        bail!(
            "imported task {} has empty owner but non-empty claim_host/claim_agent",
            it.id
        );
    }
    if !it.claim_host.is_empty() {
        validate_host(&it.claim_host)?;
    }
    if !it.claim_agent.is_empty() {
        validate_identity_text("item.claim_agent", &it.claim_agent)?;
        validate_agent(&it.claim_agent)?;
    }
    if it.created_by.trim().is_empty() {
        bail!("imported task {} has an empty created_by", it.id);
    }
    validate_identity_text("item.created_by", &it.created_by)?;
    if !it.assigned_by.is_empty() {
        validate_identity_text("item.assigned_by", &it.assigned_by)?;
    }
    if !it.green_revision.is_empty() {
        validate_revision(&it.green_revision)?;
    }
    if !it.landed_revision.is_empty() {
        validate_revision(&it.landed_revision)?;
    }
    if it.blocked_by_decision && it.state != TaskState::Blocked {
        bail!(
            "imported task {} has blocked_by_decision = true while state is {:?}",
            it.id,
            it.state.as_str()
        );
    }
    Ok(())
}

fn validate_import_decision(d: &Decision) -> Result<()> {
    let (prefix, _) = parse_decision_id(&d.id)?;
    validate_host(prefix)?;
    if !d.item_id.is_empty() {
        let (item_prefix, _) = parse_task_id(&d.item_id)?;
        validate_host(item_prefix)?;
    }
    if d.question.trim().is_empty() {
        bail!("imported decision {} has an empty question", d.id);
    }
    validate_single_line_text("decision.question", &d.question)?;
    validate_single_line_text("decision.recommendation", &d.recommendation)?;
    let mut seen_keys = BTreeSet::new();
    for opt in &d.options {
        if opt.key.trim().is_empty() {
            bail!("imported decision {} has an empty option key", d.id);
        }
        validate_single_line_text("decision.option.key", &opt.key)?;
        validate_single_line_text("decision.option.label", &opt.label)?;
        validate_single_line_text("decision.option.detail", &opt.detail)?;
        if !seen_keys.insert(opt.key.as_str()) {
            bail!(
                "imported decision {} has duplicate option key {:?}",
                d.id,
                opt.key
            );
        }
    }
    if d.needs == DecisionNeeds::Signed {
        bail!(
            "cannot import decision {}: needs = signed is refused (no signing is configured)",
            d.id
        );
    }
    if d.proof_kind == Some(ProofKind::SignedPresence)
        || !d.proof_key_id.is_empty()
        || !d.proof_sig.is_empty()
    {
        bail!(
            "cannot import decision {}: signed proof is refused (no signing is configured)",
            d.id
        );
    }
    let expected_sha = question_sha256(&d.question, &d.options)?;
    if d.question_sha256 != expected_sha {
        bail!(
            "cannot import decision {}: question_sha256 mismatch (expected {expected_sha}, got {:?})",
            d.id,
            d.question_sha256
        );
    }
    if d.asked_by.trim().is_empty() {
        bail!("imported decision {} has an empty asked_by", d.id);
    }
    validate_identity_text("decision.asked_by", &d.asked_by)?;

    match d.status {
        DecisionStatus::Answered => {
            let Some(pk) = d.proof_kind else {
                bail!(
                    "cannot import answered decision {}: missing proof_kind",
                    d.id
                );
            };
            if !pk.satisfies(d.needs) {
                bail!(
                    "cannot import answered decision {}: proof_kind {:?} does not satisfy needs {:?}",
                    d.id,
                    pk.as_str(),
                    d.needs.as_str()
                );
            }
            if d.answered_by.trim().is_empty() {
                bail!(
                    "cannot import answered decision {}: missing answered_by",
                    d.id
                );
            }
            validate_identity_text("decision.answered_by", &d.answered_by)?;
            if d.answer_verbatim.trim().is_empty() {
                bail!(
                    "cannot import answered decision {}: missing answer_verbatim",
                    d.id
                );
            }
            if !d.answered_host.is_empty() {
                validate_host(&d.answered_host)?;
            }
            if !d.chosen_option.is_empty()
                && !d.options.is_empty()
                && !d.options.iter().any(|o| o.key == d.chosen_option)
            {
                bail!(
                    "cannot import answered decision {}: invalid chosen_option {:?}",
                    d.id,
                    d.chosen_option
                );
            }
            match pk {
                ProofKind::Relayed => {
                    validate_identity_text("decision.relayed_msg_ref", &d.relayed_msg_ref)?;
                    if d.relayed_msg_ref.trim().is_empty() {
                        bail!(
                            "cannot import relayed answered decision {}: missing relayed_msg_ref",
                            d.id
                        );
                    }
                    if !d.relayed_from_host.is_empty() {
                        validate_host(&d.relayed_from_host)?;
                    }
                }
                ProofKind::CliUnverifiedPerson | ProofKind::UiDirect => {
                    if !d.relayed_from_host.is_empty() || !d.relayed_msg_ref.is_empty() {
                        bail!(
                            "cannot import answered decision {}: relayed fields must be empty for {:?} proof",
                            d.id,
                            pk.as_str()
                        );
                    }
                }
                ProofKind::SignedPresence => {
                    bail!(
                        "cannot import decision {}: signed proof is refused (no signing is configured)",
                        d.id
                    );
                }
            }
        }
        DecisionStatus::Open | DecisionStatus::Withdrawn => {
            if !d.answer_verbatim.is_empty()
                || !d.chosen_option.is_empty()
                || !d.answered_by.is_empty()
                || !d.answered_host.is_empty()
                || !d.answered_at.is_zero()
                || d.proof_kind.is_some()
                || !d.relayed_from_host.is_empty()
                || !d.relayed_msg_ref.is_empty()
            {
                bail!(
                    "cannot import {:?} decision {}: answer fields must be empty",
                    d.status.as_str(),
                    d.id
                );
            }
        }
    }
    Ok(())
}

fn validate_and_push_import_record(snap: &mut TaskSnapshot, rec: TaskExportRecord) -> Result<()> {
    match rec {
        TaskExportRecord::Meta(m) => {
            let schema_version = if m.schema_version == 0 {
                TASK_SCHEMA_VERSION
            } else {
                m.schema_version
            };
            if schema_version > TASK_SCHEMA_VERSION {
                bail!(
                    "cannot import task snapshot with schema_version {schema_version} (binary supports version {TASK_SCHEMA_VERSION})"
                );
            }
            if !m.store_host.is_empty() {
                validate_host(&m.store_host)?;
            }
            for p in &m.prefixes {
                if !p.is_empty() {
                    validate_host(p)?;
                }
            }
            if m.next_task_seq < 0 || m.next_task_seq > MAX_TASK_SEQ + 1 {
                bail!(
                    "imported meta next_task_seq {} out of range",
                    m.next_task_seq
                );
            }
            if m.next_decision_seq < 0 || m.next_decision_seq > MAX_TASK_SEQ + 1 {
                bail!(
                    "imported meta next_decision_seq {} out of range",
                    m.next_decision_seq
                );
            }
            snap.meta = TaskMeta {
                schema_version,
                store_host: m.store_host,
                prefixes: m.prefixes,
                next_task_seq: m.next_task_seq,
                next_decision_seq: m.next_decision_seq,
            };
        }
        TaskExportRecord::Item(it) => {
            validate_import_item(&it)?;
            snap.items.push(from_wire_item(it));
        }
        TaskExportRecord::Dep(d) => {
            let (p1, _) = parse_task_id(&d.item_id)?;
            validate_host(p1)?;
            let (p2, _) = parse_task_id(&d.depends_on)?;
            validate_host(p2)?;
            snap.deps.push(from_wire_dep(d));
        }
        TaskExportRecord::Ref(mut r) => {
            let (p, _) = parse_task_id(&r.item_id)?;
            validate_host(p)?;
            if r.source.trim().is_empty() {
                bail!("imported ref for {} has empty source", r.item_id);
            }
            validate_single_line_text("ref.source", &r.source)?;
            validate_single_line_text("ref.line", &r.line)?;
            validate_single_line_text("ref.subject", &r.subject)?;
            validate_single_line_text("ref.source_url", &r.source_url)?;
            r.revision = validate_revision(&r.revision)?;
            validate_host(&r.verified_on)?;
            snap.refs.push(from_wire_ref(r));
        }
        TaskExportRecord::Install(mut ins) => {
            let (p, _) = parse_task_id(&ins.item_id)?;
            validate_host(p)?;
            validate_host(&ins.host)?;
            validate_identity_text("install.build_revision", &ins.build_revision)?;
            let rev = ins.build_revision.trim();
            if rev.is_empty() {
                bail!(
                    "imported install for {} has empty build_revision",
                    ins.item_id
                );
            }
            if rev.ends_with("-dirty") {
                bail!(
                    "cannot import -dirty install build_revision ({rev}) for {}",
                    ins.item_id
                );
            }
            ins.build_revision = validate_revision(rev)?;
            snap.installs.push(from_wire_install(ins));
        }
        TaskExportRecord::Note(n) => {
            let (p, _) = parse_task_id(&n.item_id)?;
            validate_host(p)?;
            if n.author.trim().is_empty() {
                bail!("imported note for {} has empty author", n.item_id);
            }
            validate_identity_text("note.author", &n.author)?;
            snap.notes.push(from_wire_note(n));
        }
        TaskExportRecord::Artifact(a) => {
            let (p, _) = parse_task_id(&a.item_id)?;
            validate_host(p)?;
            validate_host(&a.host)?;
            if a.ref_value.trim().is_empty() {
                bail!("imported artifact for {} has empty ref_value", a.item_id);
            }
            if a.created_by.trim().is_empty() {
                bail!("imported artifact for {} has empty created_by", a.item_id);
            }
            validate_identity_text("artifact.created_by", &a.created_by)?;
            snap.artifacts.push(from_wire_artifact(a));
        }
        TaskExportRecord::Decision(d) => {
            validate_import_decision(&d)?;
            snap.decisions.push(from_wire_decision(d));
        }
        TaskExportRecord::DecisionNote(dn) => {
            let (p, _) = parse_decision_id(&dn.decision_id)?;
            validate_host(p)?;
            if dn.author.trim().is_empty() {
                bail!(
                    "imported decision note for {} has empty author",
                    dn.decision_id
                );
            }
            validate_identity_text("decision_note.author", &dn.author)?;
            if dn.host != HOST_NOT_VERIFIED {
                validate_host(&dn.host)?;
            }
            if dn.body.trim().is_empty() {
                bail!(
                    "imported decision note for {} has empty body",
                    dn.decision_id
                );
            }
            snap.decision_notes.push(from_wire_decision_note(dn));
        }
    }
    Ok(())
}

fn clear_owner(item: &mut TaskItemRow) {
    item.owner.clear();
    item.claim_host.clear();
    item.claim_agent.clear();
    item.assigned_by.clear();
    item.claimed_at = StoreTime::zero();
    item.self_claimed = false;
    item.claim_run_id = 0;
}

struct ParentCheckEvidence {
    job_ref: String,
    job_id: Option<i64>,
    job_host: String,
    script: String,
    promoted_script: String,
    sha256: String,
}

fn head_ref_for_source<'a>(refs: &'a [TaskRefRow], source: &str) -> Option<&'a TaskRefRow> {
    let trimmed = source.trim();
    if trimmed.is_empty() {
        refs.iter().find(|r| r.is_head)
    } else {
        refs.iter()
            .find(|r| r.is_head && r.source.eq_ignore_ascii_case(trimmed))
    }
}

/// Finds the newest passing recorded `check` note on `parent` whose
/// `green_revision` matches `expected_revision` and carries a non-empty
/// `job_ref`.
fn find_passing_parent_check(
    parent: &TaskDetailRow,
    expected_revision: &str,
) -> Option<ParentCheckEvidence> {
    let want = expected_revision.trim();
    if want.is_empty() {
        return None;
    }
    for n in parent.notes.iter().rev() {
        if n.kind != "check" {
            continue;
        }
        if n.meta.get("passed") != Some(&serde_json::Value::Bool(true)) {
            continue;
        }
        let rev_ok = n
            .meta
            .get("green_revision")
            .and_then(|v| v.as_str())
            .is_some_and(|r| r.eq_ignore_ascii_case(want));
        if !rev_ok {
            continue;
        }
        let job_ref = n
            .meta
            .get("job_ref")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if job_ref.is_empty() {
            continue;
        }
        let job_id = n.meta.get("job_id").and_then(|v| v.as_i64());
        let job_host = n
            .meta
            .get("job_host")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let script = n
            .meta
            .get("script")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let promoted_script = n
            .meta
            .get("promoted_script")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let sha256 = n
            .meta
            .get("sha256")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        return Some(ParentCheckEvidence {
            job_ref: job_ref.to_string(),
            job_id,
            job_host,
            script,
            promoted_script,
            sha256,
        });
    }
    None
}

/// Converts a stored [`PracticeProposalRecord`] to its [`PracticeProposal`] wire form.
pub fn practice_proposal_to_wire(rec: PracticeProposalRecord) -> PracticeProposal {
    PracticeProposal {
        id: rec.id,
        status: rec.status,
        path: rec.path,
        what: rec.what,
        why: rec.why,
        patch: rec.patch,
        base_blob: rec.base_blob,
        proposed_by: rec.proposed_by,
        created_at: rec.created_at.format_rfc3339(),
        loosens_boundary_candidate: rec.loosens_boundary_candidate,
        notes: rec
            .notes
            .into_iter()
            .map(|n| ProposalNote {
                by: n.by,
                at: n.created_at.format_rfc3339(),
                kind: n.kind,
                text: n.text,
            })
            .collect(),
        commit: rec.commit_rev,
    }
}

fn scrub_practice_proposal(p: &mut PracticeProposal) {
    let scrub = |s: &mut String| {
        if !s.is_empty() {
            *s = agent_dream::scrub::redact(s);
        }
    };
    scrub(&mut p.what);
    scrub(&mut p.why);
    scrub(&mut p.patch);
    scrub(&mut p.proposed_by);
    for note in &mut p.notes {
        scrub(&mut note.by);
        scrub(&mut note.text);
    }
}

impl AgentService {
    fn host_practice_config(&self) -> Option<agent_practice::snapshot::HostPracticeConfig> {
        let ddir = self.data_dir();
        if ddir.is_empty() {
            return None;
        }
        agent_practice::snapshot::load_host_config(&ddir).ok()
    }

    fn configured_practice_store_root(&self) -> Option<std::path::PathBuf> {
        let hcfg = self.host_practice_config()?;
        if hcfg.source.trim().is_empty() {
            return None;
        }
        let home = std::env::var_os("HOME")
            .map(std::path::PathBuf::from)
            .unwrap_or_default();
        Some(agent_practice::expand_home(&hcfg.source, &home))
    }

    fn practice_store_host(&self) -> Result<String> {
        if let Some(hcfg) = self.host_practice_config() {
            let h = hcfg.store_host.trim();
            if !h.is_empty() {
                validate_host(h)?;
                return Ok(h.to_string());
            }
        }
        self.store_host()
    }

    fn is_local_task_caller(&self, caller: &TaskCaller) -> bool {
        let Ok(local_host) = self.store_host() else {
            return false;
        };
        caller
            .verified_host
            .as_deref()
            .is_some_and(|h| h.eq_ignore_ascii_case(&local_host))
    }

    fn practice_proposal_create(
        &self,
        caller: &TaskCaller,
        req: PracticeProposeRequest,
    ) -> Result<TaskReply> {
        let path = req.path.trim();
        if !agent_practice::view::is_editable_store_path(path) {
            bail!("path: {path:?} is not an editable practice store file");
        }
        let ddir = std::path::PathBuf::from(self.data_dir());
        let store_root = self.configured_practice_store_root();
        agent_practice::view::validate_existing_store_path(store_root.as_deref(), &ddir, path)?;

        let what = req.what.trim();
        if what.is_empty() || what.contains('\n') || what.contains('\r') {
            bail!("practice proposal requires a non-empty single-line summary (what)");
        }
        let why = req.why.trim();
        if why.is_empty() {
            bail!("practice proposal requires a non-empty why");
        }
        if req.patch.len() > 512 * 1024 {
            bail!("patch: proposal patch exceeds 512 KiB limit");
        }

        let proposed_by = vouch_actor(caller)?;
        let proposed_host = caller.verified_host.clone().unwrap_or_default();
        let base_blob = if !req.base_blob.trim().is_empty() {
            req.base_blob.trim().to_string()
        } else if let Some(ref root) = store_root {
            agent_practice::view::current_blob_at_head(root, path).unwrap_or_default()
        } else {
            String::new()
        };
        let loosens_boundary_candidate = agent_practice::view::is_boundary_path(path);

        let rec = self.storage.add_practice_proposal(&NewPracticeProposal {
            path: path.to_string(),
            what: what.to_string(),
            why: why.to_string(),
            patch: req.patch,
            base_blob,
            proposed_by,
            proposed_host,
            loosens_boundary_candidate,
            now: StoreTime::now(),
        })?;
        self.publish_changed_id(CHANGED_PRACTICE, &rec.id.to_string());
        let mut wire = practice_proposal_to_wire(rec);
        if !self.is_local_task_caller(caller) {
            scrub_practice_proposal(&mut wire);
        }
        Ok(TaskReply::PracticeProposal(Box::new(wire)))
    }

    fn practice_proposal_list(
        &self,
        caller: &TaskCaller,
        include_closed: bool,
        limit_closed: usize,
    ) -> Result<TaskReply> {
        let cap = if limit_closed == 0 {
            50
        } else {
            limit_closed.min(200)
        };
        let rows = self.storage.list_practice_proposals(include_closed, cap)?;
        let proposals_seq = self.storage.practice_proposals_seq()?;
        let scrub = !self.is_local_task_caller(caller);
        let proposals = rows
            .into_iter()
            .map(|r| {
                let mut w = practice_proposal_to_wire(r);
                if scrub {
                    scrub_practice_proposal(&mut w);
                }
                w
            })
            .collect();
        Ok(TaskReply::PracticeProposals(PracticeProposalsReply {
            proposals,
            proposals_seq,
        }))
    }

    fn practice_proposal_show(&self, caller: &TaskCaller, id: i64) -> Result<TaskReply> {
        if id < 1 {
            bail!("invalid practice proposal id {id}: expected >= 1");
        }
        let Some(rec) = self.storage.get_practice_proposal(id)? else {
            bail!("practice proposal #{id} not found");
        };
        let mut wire = practice_proposal_to_wire(rec);
        if !self.is_local_task_caller(caller) {
            scrub_practice_proposal(&mut wire);
        }
        Ok(TaskReply::PracticeProposal(Box::new(wire)))
    }

    fn practice_proposal_answer(
        &self,
        caller: &TaskCaller,
        id: i64,
        action: &str,
        note: &str,
        commit: &str,
    ) -> Result<TaskReply> {
        if id < 1 {
            bail!("invalid practice proposal id {id}: expected >= 1");
        }
        let action = action.trim();
        let by = vouch_actor(caller)?;
        let is_agent = !caller.agent.trim().is_empty();
        let practice_host = self.practice_store_host()?;
        let is_practice_store_host = caller
            .verified_host
            .as_deref()
            .is_some_and(|h| h.eq_ignore_ascii_case(&practice_host));

        let mut verified_commit = String::new();
        match action {
            PRACTICE_PROPOSAL_ACTION_ACCEPT => {
                if is_agent {
                    bail!("agent-caller: only a person may accept practice proposals");
                }
                if !is_practice_store_host {
                    bail!(
                        "not-store-host: accepting practice proposals is only allowed from the practice store host ({practice_host})"
                    );
                }
                let sha = agent_source::check_revision_id(commit, "practice commit")
                    .map_err(|e| anyhow::anyhow!("patch: accepting a practice proposal requires a valid 40-hex commit SHA ({e})"))?;
                if let Some(root) = self.configured_practice_store_root() {
                    let git = agent_source::GitSource::open(&root)?;
                    if git.resolve_commit(&sha)?.is_none() {
                        bail!("patch: commit {sha} does not exist in practice store");
                    }
                }
                verified_commit = sha;
            }
            PRACTICE_PROPOSAL_ACTION_DECLINE => {
                if is_agent {
                    bail!("agent-caller: only a person may decline practice proposals");
                }
            }
            PRACTICE_PROPOSAL_ACTION_WITHDRAW => {
                let Some(existing) = self.storage.get_practice_proposal(id)? else {
                    bail!("practice proposal #{id} not found");
                };
                if is_agent && !existing.proposed_by.eq_ignore_ascii_case(&by) {
                    bail!(
                        "agent-caller: only the proposer ({}) or a person may withdraw proposal #{id}",
                        existing.proposed_by
                    );
                }
            }
            PRACTICE_PROPOSAL_ACTION_COMMENT => {
                if note.trim().is_empty() {
                    bail!("comment on practice proposal #{id} requires a non-empty note");
                }
            }
            other => bail!(
                "invalid practice proposal action {other:?}: expected accept, decline, comment, or withdraw"
            ),
        }

        let rec = self.storage.answer_practice_proposal(
            id,
            action,
            &by,
            note.trim(),
            &verified_commit,
            StoreTime::now(),
        )?;
        self.publish_changed_id(CHANGED_PRACTICE, &rec.id.to_string());
        let mut wire = practice_proposal_to_wire(rec);
        if !self.is_local_task_caller(caller) {
            scrub_practice_proposal(&mut wire);
        }
        Ok(TaskReply::PracticeProposal(Box::new(wire)))
    }
}
