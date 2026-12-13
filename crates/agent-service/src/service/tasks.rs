//! Single write path for the fleet task layer (`docs/TASKS.md`).
//!
//! Both the local CLI on the store host and remote bus calls (`OP_TASKS`)
//! dispatch through [`AgentService::tasks`], carrying a [`TaskCaller`] that
//! separates the verified caller host from the caller's self-reported agent
//! name and optional person proof.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;

use anyhow::{Context, Result, anyhow, bail};
use sha2::{Digest, Sha256};

use agent_base::config::{TaskCheckConfig, scripts_dir, validate_task_check_entry};
use agent_base::gostd::filepath;
use agent_bus::{
    AnswerProof, BatchChildProof, BatchGreenedChild, BatchSkippedChild, CHANGED_PRACTICE,
    CHANGED_TASKS, Caller, HOST_NOT_VERIFIED, LAND_MATCH_BATCH, LAND_MATCH_CONTAINED,
    LAND_MATCH_EXPLICIT, LAND_MATCH_PATCH_ID, LAND_MATCH_RECORD, LAND_MATCH_SQUASH_PATCH_ID,
    LAND_MATCH_TRAILER, MAX_CHECK_SCRIPT_BYTES, TASK_CLIENT_SCHEMA, TASK_DEFAULT_PRIORITY,
    TASK_SCHEMA_VERSION, TaskAction, TaskArtifact, TaskArtifactKind, TaskArtifactsRequest,
    TaskBlockReply, TaskBlockRequest, TaskCheckReply, TaskCheckScriptReply, TaskClaimRequest,
    TaskConfigReply, TaskConfigSetCheckRequest, TaskConfigSetSourceRequest, TaskCreateRequest,
    TaskDep, TaskDetail, TaskDoneRequest, TaskExportMeta, TaskExportRecord, TaskExportReply,
    TaskImportReply, TaskImportRequest, TaskInstall, TaskInstallSource, TaskItem, TaskKind,
    TaskLandCheck, TaskLandScanRequest, TaskLink, TaskLinkKind, TaskListRequest,
    TaskMarkArtifactsCleanedRequest, TaskNote, TaskNoteKind, TaskOutcome, TaskRecordCheckRequest,
    TaskRecordInstallRequest, TaskRef, TaskRegisteredCheck, TaskReply, TaskRequest, TaskState,
    TaskStoreInfo, TaskUpdateRequest, TaskWhereReply, Time as BusTime, pre_v3_client_refusal,
    validate_agent, validate_host,
};
use agent_source::Source as _;
use agent_store::Time as StoreTime;
use agent_store::task_items::{
    BatchChildGreenInput, MAX_RESOLUTION_CHARS, MAX_TASK_SEQ, NewTaskArtifact, NewTaskItem,
    NewTaskNote, NewTaskRef, RegisteredCheck, TaskArtifactFilter, TaskArtifactRow, TaskCheckInput,
    TaskDepRow, TaskDetailRow, TaskInstallRow, TaskItemFilter, TaskItemRow, TaskLinkRow, TaskMeta,
    TaskNoteRow, TaskRefRow, TaskSnapshot, parse_task_id,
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
        source: r.source,
        target_hosts: r.target_hosts,
        installed_hosts: r.installed_hosts,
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
        links: r
            .links
            .into_iter()
            .map(|l| {
                Ok(TaskLink {
                    task_id: l.task_id,
                    report_id: l.report_id,
                    kind: l.kind.parse()?,
                    created_at: bus_time(&l.created_at),
                })
            })
            .collect::<Result<Vec<_>>>()?,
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
        parent_id: w.parent_id,
        source: w.source,
        target_hosts: w.target_hosts,
        installed_hosts: w.installed_hosts,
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
        links: w
            .links
            .into_iter()
            .map(|l| TaskLinkRow {
                task_id: l.task_id,
                report_id: l.report_id,
                kind: l.kind.as_str().to_string(),
                created_at: store_time(&l.created_at),
            })
            .collect(),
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
        // A store whose v3 migration failed refuses everything with the
        // recorded reason, reads included (design S0 §2).
        self.storage.check_task_schema_current()?;
        // The client-schema gate (design S0 §3.1): a client that predates
        // schema v3 is answered only where the shape did not change.
        if req.schema < TASK_CLIENT_SCHEMA && !answered_for_pre_v3_client(&req.action) {
            let hub = self.store_host().unwrap_or_default();
            bail!("{}", pre_v3_client_refusal(&hub));
        }
        match req.action {
            TaskAction::Info => self.tasks_info(),
            TaskAction::Where { id } => self.tasks_where(&id),
            TaskAction::Create(c) => self.tasks_create(caller, c).map_err(refusal),
            TaskAction::Claim(c) => self.tasks_claim(caller, c),
            TaskAction::Update(u) => self.tasks_update(caller, *u).map_err(refusal),
            TaskAction::Block(b) => self.tasks_block(caller, b),
            TaskAction::Done(d) => self.tasks_done(caller, d).map_err(refusal),
            TaskAction::List(l) => self.tasks_list(l),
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
            TaskAction::Vote(v) => self.tasks_vote(caller, v),
            TaskAction::OutboxApply(a) => self.tasks_outbox_apply(caller, a),
            TaskAction::LandScan(req) => self.tasks_land_scan(caller, req).map_err(refusal),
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
        let land_scans = self.storage.get_land_scans()?;
        let land_urls = self.storage.get_land_urls()?;
        Ok(TaskConfigReply {
            store_host,
            checks,
            sources,
            install_watcher_status,
            land_scans,
            land_urls,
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

    fn tasks_info(&self) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let meta = self.storage.task_meta(&store_host)?;
        Ok(TaskReply::Info(TaskStoreInfo {
            store_host: meta.store_host,
            schema_version: meta.schema_version,
            prefixes: meta.prefixes,
            features: vec![agent_wire::TASK_FEATURE_PRACTICE_PROPOSALS.to_string()],
        }))
    }

    fn tasks_where(&self, id: &str) -> Result<TaskReply> {
        let found = self.storage.get_task_item(id)?.is_some();
        let store_host = self.store_host()?;
        let meta = self.storage.task_meta(&store_host)?;
        Ok(TaskReply::Where(TaskWhereReply {
            id: id.to_string(),
            found,
            store_host: if found {
                meta.store_host
            } else {
                String::new()
            },
            kind: if found { "task" } else { "" }.to_string(),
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

    /// The `(agent, host)` a claim by this caller records: the vouched agent on
    /// its verified host, or `person` for a person at a terminal.
    fn caller_owner(&self, store_host: &str, caller: &TaskCaller) -> Result<(String, String)> {
        let Some(raw_host) = &caller.verified_host else {
            bail!(
                "cannot claim task without a verified host (pass --as <agent@host> or upgrade caller)"
            );
        };
        validate_host(raw_host)?;
        let host = self.canonicalize_owner_host(store_host, raw_host);
        let agent = if caller.agent.trim().is_empty() {
            "person".to_string()
        } else {
            let raw = caller.agent.trim();
            let name = raw.rsplit_once('@').map_or(raw, |(n, _)| n);
            validate_agent(name)?;
            name.to_string()
        };
        Ok((agent, host))
    }

    fn tasks_claim(&self, caller: &TaskCaller, req: TaskClaimRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let author = vouch_actor(caller)?;
        let (owner, claim_host, claim_agent, assigned_by) = if !req.as_owner.is_empty() {
            let (ag, h) = self.canonicalize_owner_spec(&store_host, &req.as_owner)?;
            (format!("{ag}@{h}"), h, ag, author.clone())
        } else {
            let (ag, h) = self.caller_owner(&store_host, caller)?;
            (format!("{ag}@{h}"), h, ag, String::new())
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
        let store_host = self.store_host()?;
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
            && req.land_check.is_none()
            && req.resolution.is_none()
            && req.outcome.is_none()
            && req.add_deps.is_empty()
            && req.rm_deps.is_empty()
            && req.add_resolves.is_empty()
            && req.rm_resolves.is_empty()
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

        // A note alone does not bump the version (design S0 §1.2), the same
        // as a note delivered through the outbox.
        if validated_artifacts.is_empty()
            && !req.note.trim().is_empty()
            && req
                == (TaskUpdateRequest {
                    id: req.id.clone(),
                    note: req.note.clone(),
                    expected_version: req.expected_version,
                    ..Default::default()
                })
        {
            let item = self.storage.add_task_note(
                &req.id,
                req.expected_version,
                &NewTaskNote {
                    kind: TaskNoteKind::Note.as_str().into(),
                    author: author.clone(),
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
            &author,
            |ctx| {
                let old_state: TaskState = ctx.item.state.parse()?;
                let prev_state: Option<TaskState> = if ctx.item.prev_state.is_empty() {
                    None
                } else {
                    Some(ctx.item.prev_state.parse()?)
                };
                let short = ctx.short_id(&ctx.item.id.clone());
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
                    if old_state == TaskState::Done && !ctx.item.landed_rev.is_empty() {
                        note_consumed |= note_landed_target_change(ctx, caller, &author, &req, hosts)?;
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
                for r in &req.add_resolves {
                    let Some(rid) = ctx.add_link(r, TaskLinkKind::Resolves.as_str())? else {
                        continue;
                    };
                    ctx.add_note(&NewTaskNote {
                        kind: TaskNoteKind::Note.as_str().into(),
                        author: author.clone(),
                        body: format!("resolves {}", ctx.short_id(&rid)),
                        meta: BTreeMap::from([("resolves".to_string(), serde_json::json!(rid))]),
                    })?;
                }
                for r in &req.rm_resolves {
                    let rid = ctx.remove_link(r, TaskLinkKind::Resolves.as_str())?;
                    ctx.add_note(&NewTaskNote {
                        kind: TaskNoteKind::Note.as_str().into(),
                        author: author.clone(),
                        body: format!("no longer resolves {}", ctx.short_id(&rid)),
                        meta: BTreeMap::from([("unresolves".to_string(), serde_json::json!(rid))]),
                    })?;
                }

                if let Some(new_ref) = &validated_ref {
                    if old_state.is_terminal() {
                        bail!(
                            "cannot attach a revision ref while {short} is {}: reopen it (`agent task update {short} --state open --note \"...\"`) to change its revision",
                            old_state.as_str(),
                        );
                    }
                    ctx.attach_ref(new_ref)?;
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

                let clearing_owner = req.release || matches!(&req.owner, Some(o) if o.is_empty());
                let effective_prev_state =
                    if clearing_owner && prev_state == Some(TaskState::Active) {
                        Some(TaskState::Open)
                    } else {
                        prev_state
                    };

                let target_state = if req.unblock {
                    if old_state != TaskState::Blocked {
                        bail!(
                            "cannot unblock {short}: state is {:?}, expected \"blocked\"",
                            old_state.as_str()
                        );
                    }
                    let restored = effective_prev_state.unwrap_or(TaskState::Open);
                    if let Some(explicit) = req.state
                        && explicit != restored
                    {
                        bail!(
                            "`--unblock` restores prev_state {:?}, conflicting with `--state {}`; run `agent task update {short} --state {}` or `agent task update {short} --unblock`",
                            restored.as_str(),
                            explicit.as_str(),
                            restored.as_str(),
                        );
                    }
                    restored
                } else if clearing_owner && req.state.is_none() && old_state == TaskState::Active {
                    TaskState::Open
                } else {
                    req.state.unwrap_or(old_state)
                };

                if clearing_owner && target_state == TaskState::Active {
                    bail!(
                        "cannot clear owner on {short} while it stays active; release it or move it to open"
                    );
                }
                if req.outcome.is_some() && !target_state.is_terminal() {
                    bail!(
                        "--outcome is set when {short} closes: pass it with --state done or cancelled (or agent task done {short})"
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
                        (TaskState::Open, TaskState::Active) => {
                            bail!(
                                "cannot move {short} open -> active with update: claim it (`agent task claim {short}`)"
                            );
                        }
                        (TaskState::Open | TaskState::Active, TaskState::Blocked) => {}
                        (TaskState::Active, TaskState::Open) => {}
                        (
                            TaskState::Open | TaskState::Active | TaskState::Blocked,
                            TaskState::Done | TaskState::Cancelled,
                        ) => {
                            let resolution = match &verified_land {
                                // Land-check's resolution precedence starts
                                // with one the task already has (design S0 §9).
                                Some(_) if !ctx.item.resolution.trim().is_empty() => {
                                    ctx.item.resolution.clone()
                                }
                                _ => req
                                    .resolution
                                    .clone()
                                    .filter(|r| !r.trim().is_empty())
                                    .unwrap_or_else(|| ctx.item.resolution.clone()),
                            };
                            if let Some(land) = &verified_land {
                                apply_landing(ctx, land, &mut transition_meta)?;
                                transition_default_body = Some(land.note_body.clone());
                            }
                            close_item(
                                ctx,
                                &short,
                                target_state,
                                &resolution,
                                req.outcome,
                                &mut transition_meta,
                            )?;
                        }
                        (TaskState::Blocked, dst) => {
                            let expected = effective_prev_state.unwrap_or(TaskState::Open);
                            if dst != expected {
                                if expected == TaskState::Open && dst == TaskState::Active {
                                    bail!(
                                        "cannot move {short} blocked -> active: run `agent task update {short} --unblock` (it returns to open), then `agent task claim {short}`"
                                    );
                                }
                                bail!(
                                    "cannot move {short} blocked -> {}: run `agent task update {short} --unblock` to restore {}, or close it with a resolution",
                                    dst.as_str(),
                                    expected.as_str(),
                                );
                            }
                        }
                        (TaskState::Done | TaskState::Cancelled, TaskState::Open) => {
                            if req.note.trim().is_empty() {
                                bail!(
                                    "reopening {short} ({}) needs a note saying why: agent task update {short} --state open --note \"...\"",
                                    old_state.as_str()
                                );
                            }
                            reopen_item(ctx, &mut transition_meta)?;
                        }
                        (TaskState::Done | TaskState::Cancelled, to) => {
                            bail!(
                                "cannot move {short} {} -> {}: reopen it first (`agent task update {short} --state open --note \"...\"`)",
                                old_state.as_str(),
                                to.as_str()
                            );
                        }
                        (from, to) => {
                            bail!(
                                "invalid state transition {:?} -> {:?} on {short}",
                                from.as_str(),
                                to.as_str()
                            );
                        }
                    }

                    if target_state == TaskState::Blocked {
                        ctx.item.prev_state = old_state.as_str().to_string();
                        if !req.note.trim().is_empty() {
                            ctx.item.blocked_reason = req.note.clone();
                        }
                    } else if old_state == TaskState::Blocked {
                        ctx.item.prev_state.clear();
                        ctx.item.blocked_reason.clear();
                    }
                    if old_state == TaskState::Active && target_state == TaskState::Open {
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
                    } else if target_state.is_terminal() {
                        transition_default_body.unwrap_or_else(|| ctx.item.resolution.clone())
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
                } else {
                    if verified_land.is_some() {
                        bail!("{short} is already {}: land-check lands open, active or blocked tasks", old_state.as_str());
                    }
                    // A resolution recorded ahead of the close (land-check
                    // prefers it), or an outcome fixed on a closed item.
                    if let Some(r) = &req.resolution {
                        if r.trim().is_empty() && old_state.is_terminal() {
                            bail!(
                                "{short} is {}: it keeps a resolution; pass the new one with --resolution \"...\"",
                                old_state.as_str()
                            );
                        }
                        ctx.item.resolution = r.trim().to_string();
                    }
                    if let Some(o) = req.outcome {
                        ctx.item.outcome = o.as_str().to_string();
                    }
                }

                if req.release {
                    let had_owner = !ctx.item.owner.is_empty();
                    clear_owner(ctx.item);
                    let mut prev_reset = false;
                    if ctx.item.state == TaskState::Blocked.as_str()
                        && ctx.item.prev_state == TaskState::Active.as_str()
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
                } else if matches!(&req.owner, Some(o) if o.is_empty()) {
                    clear_owner(ctx.item);
                    if ctx.item.state == TaskState::Blocked.as_str()
                        && ctx.item.prev_state == TaskState::Active.as_str()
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
            },
        )?;
        self.publish_item_change(item, &touched)
    }

    /// Publishes the change events for `item` and the reports its write
    /// settled, and replies with the item (with the parent's open-children
    /// count when it just closed as done under a parent: the S1 seam).
    fn publish_item_change(&self, item: TaskItemRow, touched: &[String]) -> Result<TaskReply> {
        self.publish_changed_id(CHANGED_TASKS, &item.id);
        for rid in touched {
            self.publish_changed_id(CHANGED_TASKS, rid);
        }
        let parent_open = if item.state == TaskState::Done.as_str() && !item.parent_id.is_empty() {
            Some(self.storage.open_children_count(&item.parent_id)?)
        } else {
            None
        };
        let mut wire = to_wire_item(item)?;
        wire.parent_open_children = parent_open;
        Ok(TaskReply::Item(wire))
    }

    /// Verifies land-check's evidence for moving `id` to done with a landing
    /// (design S0 §9), outside the write transaction.
    fn verify_landing(
        &self,
        caller: &TaskCaller,
        id: &str,
        lc: &TaskLandCheck,
    ) -> Result<VerifiedLanding> {
        let Some(vh) = &caller.verified_host else {
            bail!("landing {id} requires a verified caller host");
        };
        validate_host(vh)?;
        validate_identity_text("land_check.published_line", &lc.published_line)?;
        let published_line = lc.published_line.trim().to_string();
        if published_line.is_empty() {
            bail!("landing {id} requires land_check with a non-empty published_line");
        }
        let source_url = lc.source_url.trim().to_string();
        if source_url.is_empty() {
            bail!("landing {id} requires land_check with a non-empty source_url");
        }
        validate_identity_text("land_check.source_url", &source_url)?;
        let match_kind = match lc.match_kind.trim() {
            "" | LAND_MATCH_CONTAINED => LAND_MATCH_CONTAINED,
            LAND_MATCH_PATCH_ID => LAND_MATCH_PATCH_ID,
            LAND_MATCH_SQUASH_PATCH_ID => LAND_MATCH_SQUASH_PATCH_ID,
            LAND_MATCH_EXPLICIT => LAND_MATCH_EXPLICIT,
            LAND_MATCH_BATCH => LAND_MATCH_BATCH,
            LAND_MATCH_TRAILER => LAND_MATCH_TRAILER,
            LAND_MATCH_RECORD => LAND_MATCH_RECORD,
            other => bail!(
                "landing {id} refused: invalid land_check.match_kind {other:?} (expected contained, patch_id, squash_patch_id, explicit, batch, trailer, or record)"
            ),
        };
        let raw_landed = lc.landed_revision.trim();
        if raw_landed.is_empty() {
            bail!(
                "landing {id} refused: land_check.landed_revision (the published commit) is required"
            );
        }
        let landed_rev = validate_revision(raw_landed)?;
        if let Some(jid) = lc.check_job_id {
            if jid <= 0 {
                bail!("landing {id} refused: check_job_id must be positive, got {jid}");
            }
            if match_kind != LAND_MATCH_EXPLICIT {
                bail!(
                    "landing {id} refused: check_job_id is only allowed with --landed-via (explicit match)"
                );
            }
        }
        let published_tip = if lc.published_tip.trim().is_empty() {
            String::new()
        } else {
            validate_revision(&lc.published_tip)?
        };
        let scan_source = lc.scan_source.trim().to_string();
        if !scan_source.is_empty() {
            validate_single_line_text("land_check.scan_source", &scan_source)?;
            if published_tip.is_empty() {
                bail!(
                    "landing {id} refused: recording a scanned tip needs land_check.published_tip"
                );
            }
        }
        let detail = self
            .storage
            .get_task_detail(id)?
            .ok_or_else(|| TaskNotFoundError { id: id.to_string() })?;
        let item_source = detail.item.source.trim().to_string();
        if !scan_source.is_empty() && !scan_source.eq_ignore_ascii_case(&item_source) {
            bail!(
                "landing {id} refused: it records the scan of source {scan_source:?}, but {id} is for {item_source:?}"
            );
        }
        // A wrong-checkout guard: a source land-check has scanned is pinned to
        // the remote it scanned, and a landing for it from another remote is
        // refused (the URL is the caller's word, as every landing is).
        if !item_source.is_empty() {
            self.check_land_url(&format!("landing {id}"), &item_source, &source_url)?;
        }
        let head = if item_source.is_empty() {
            detail.refs.iter().find(|r| r.is_head)
        } else {
            head_ref_for_source(&detail.refs, &item_source)
        };
        // A trailer names the task itself and a batch record stands for
        // commits no task claimed, so neither needs a head revision; every
        // other match proves the task's own head revision landed.
        if match_kind != LAND_MATCH_TRAILER && match_kind != LAND_MATCH_RECORD {
            let Some(head) = head else {
                bail!(
                    "landing {id} via {match_kind} requires a head revision{}",
                    if item_source.is_empty() {
                        String::new()
                    } else {
                        format!(" for source {item_source:?}")
                    }
                );
            };
            let head_url = head.source_url.trim();
            if head_url.is_empty() {
                bail!(
                    "landing {id} refused: head revision ref has no source_url (re-attach the revision from a checkout with a configured remote)"
                );
            }
            if !head_url.eq_ignore_ascii_case(&source_url) {
                bail!(
                    "landing {id} refused: land check checkout source URL {source_url:?} does not match head revision source URL {head_url:?}"
                );
            }
            if match_kind == LAND_MATCH_CONTAINED
                && !landed_rev.eq_ignore_ascii_case(&head.revision)
            {
                bail!(
                    "landing {id} refused: match_kind \"contained\" lands the head revision itself, not {}",
                    &landed_rev[..12]
                );
            }
        }
        let mut batch_parent = String::new();
        if match_kind == LAND_MATCH_BATCH {
            let parent_id = lc.batch_parent.trim();
            if parent_id.is_empty() {
                bail!("landing {id} via a batch requires land_check.batch_parent");
            }
            if detail.item.parent_id != parent_id {
                bail!(
                    "landing {id} via batch parent {parent_id} refused: its parent is {:?}",
                    detail.item.parent_id
                );
            }
            let parent = self
                .storage
                .get_task_detail(parent_id)?
                .ok_or_else(|| anyhow!("batch parent task {parent_id:?} not found"))?;
            if parent.item.state != TaskState::Done.as_str() || parent.item.landed_rev.is_empty() {
                bail!(
                    "landing {id} via batch parent {parent_id} refused: the parent is {} without a landing",
                    parent.item.state
                );
            }
            if !parent.item.landed_rev.eq_ignore_ascii_case(&landed_rev) {
                bail!(
                    "landing {id} via batch parent {parent_id} refused: landed revision {} is not the parent's {}",
                    &landed_rev[..12],
                    short_rev(&parent.item.landed_rev)
                );
            }
            let parent_source = parent.item.source.trim();
            if !parent_source.is_empty() && !parent_source.eq_ignore_ascii_case(&item_source) {
                bail!(
                    "landing {id} via batch parent {parent_id} refused: source {item_source:?} does not match parent source {parent_source:?}"
                );
            }
            if let (Some(child_head), Some(parent_head)) =
                (head, head_ref_for_source(&parent.refs, parent_source))
                && let Some(store_src) =
                    self.open_store_source_containing(parent_source, &parent_head.revision)?
            {
                match store_src.contains(&child_head.revision, &parent_head.revision) {
                    Ok(true) => {}
                    Ok(false) => bail!(
                        "landing {id} via batch parent {parent_id} refused: its head revision {} is not an ancestor of the parent's {}",
                        short_rev(&child_head.revision),
                        short_rev(&parent_head.revision)
                    ),
                    // `.context` keeps the git error in the chain, so a
                    // timeout stays retryable (see `refusal`).
                    Err(e) => {
                        return Err(e.context(format!(
                            "landing {id} via batch parent {parent_id}: verifying ancestry on the store checkout failed"
                        )));
                    }
                }
            }
            batch_parent = parent_id.to_string();
        }
        let head_rev = head.map(|h| h.revision.clone()).unwrap_or_default();
        let check_passed =
            !head_rev.is_empty() && detail.item.check_rev.eq_ignore_ascii_case(&head_rev);
        let short = short_rev(&landed_rev);
        let note_body = match (match_kind, lc.check_job_id) {
            (LAND_MATCH_EXPLICIT, Some(jid)) => format!("landed via {short} (check job {jid})"),
            (LAND_MATCH_EXPLICIT, None) => format!("landed via {short}"),
            (LAND_MATCH_BATCH, _) => format!("landed via batch {batch_parent} ({short})"),
            (LAND_MATCH_CONTAINED, _) => format!("landed {short}"),
            (kind, _) => format!("landed via {kind} ({short})"),
        };
        Ok(VerifiedLanding {
            published_line,
            published_tip,
            source_url,
            match_kind,
            landed_rev,
            check_job_id: lc.check_job_id,
            batch_parent,
            checked_on: vh.clone(),
            check_passed,
            note_body,
            scan_source,
            previous_tip: lc.previous_tip.trim().to_string(),
        })
    }

    fn tasks_block(&self, caller: &TaskCaller, req: TaskBlockRequest) -> Result<TaskReply> {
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

    fn tasks_done(&self, caller: &TaskCaller, req: TaskDoneRequest) -> Result<TaskReply> {
        let author = vouch_actor(caller)?;
        // `force_reason` predates resolutions; it reads as one.
        let resolution = if req.resolution.trim().is_empty() {
            req.force_reason.trim().to_string()
        } else {
            req.resolution.trim().to_string()
        };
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
            .collect::<Result<Vec<TaskItem>>>()?;
        // The head revision beside each check badge, so a list can say stale.
        let heads = if items.iter().any(|it| !it.check_rev.is_empty()) {
            self.storage.head_revisions()?
        } else {
            Default::default()
        };
        let items = items
            .into_iter()
            .map(|mut it| {
                if !it.check_rev.is_empty()
                    && let Some(refs) = heads.get(&it.id)
                {
                    let src = it.source.trim();
                    it.head_rev = refs
                        .iter()
                        .find(|(s, _)| src.is_empty() || s.eq_ignore_ascii_case(src))
                        .map(|(_, r)| r.clone())
                        .unwrap_or_default();
                }
                it
            })
            .collect();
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
                expected_version: req.expected_version,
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
                let checked_rev = item.check_rev.trim().to_string();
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

                // `list_task_items` without `all` leaves out closed children;
                // the store re-checks each one inside its write.
                for child in children {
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
                        .record_batch_child_check(&BatchChildGreenInput {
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
                                revision: updated.check_rev,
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
            passed: moved_to_green,
            reason,
            batch_checked: batch_greened,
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

        // Verify the task landed (done with `landed_rev`), and when this source
        // has a registered checkout on the store host, re-verify containment on
        // the store host's own checkout before recording.
        let current = self
            .storage
            .get_task_item(&req.item_id)?
            .ok_or_else(|| anyhow!("task {:?} not found", req.item_id))?;
        if current.state != TaskState::Done.as_str() || current.landed_rev.trim().is_empty() {
            bail!(
                "cannot record install on {}: it is {} without a landing (installs are recorded on done tasks that land-check stamped with landed_rev)",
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
        let target_rev = validate_revision(current.landed_rev.trim())?;
        let rev_label = "landed_rev";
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
        // An older snapshot carries states this build no longer parses: name
        // its schema before any row fails to decode.
        for line in req.jsonl.lines().map(str::trim).filter(|l| !l.is_empty()) {
            let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            if v.get("record").and_then(|r| r.as_str()) == Some("meta")
                && let Some(ver) = v.get("schema_version").and_then(|s| s.as_u64())
                && ver != 0
                && ver < u64::from(TASK_SCHEMA_VERSION)
            {
                bail!(
                    "cannot import a schema v{ver} task snapshot into a v{TASK_SCHEMA_VERSION} store: import it with the agent that exported it, then open the store with this one so its migration converts it"
                );
            }
        }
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
        if task_rows > 0 {
            self.publish_changed_id(CHANGED_TASKS, "");
        }
        Ok(TaskReply::Import(TaskImportReply {
            items: counts.items,
            deps: counts.deps,
            refs: counts.refs,
            installs: counts.installs,
            notes: counts.notes,
            artifacts: counts.artifacts,
            prefixes_added: counts.prefixes_added,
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
    if !it.check_rev.is_empty() {
        validate_revision(&it.check_rev)?;
    }
    if !it.landed_rev.is_empty() {
        validate_revision(&it.landed_rev)?;
    }
    if it.resolution.chars().count() > MAX_RESOLUTION_CHARS {
        bail!(
            "imported task {} has a resolution over {MAX_RESOLUTION_CHARS} characters",
            it.id
        );
    }
    if !it.legacy_ref.is_empty() && !agent_store::task_items::is_legacy_ref(&it.legacy_ref) {
        bail!(
            "imported task {} has legacy_ref {:?}: expected friction: or finding:",
            it.id,
            it.legacy_ref
        );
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
            snap.meta = TaskMeta {
                schema_version,
                store_host: m.store_host,
                prefixes: m.prefixes,
                next_task_seq: m.next_task_seq,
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
    }
    Ok(())
}

fn clear_owner(item: &mut TaskItemRow) {
    item.owner.clear();
    item.claim_host.clear();
    item.claim_agent.clear();
    item.assigned_by.clear();
    item.claimed_at = StoreTime::zero();
}

/// Whether a client that predates schema v3 (`TaskRequest.schema < 3`) is
/// answered for `action` (design S0 §3.1): store info and lookups, practice
/// proposals and store config, whose shapes did not change. Everything that
/// carries a task item or state is refused.
/// Marks a write's error as the store's refusal ([`TaskRefused`], carried
/// across the bus as `refused`) unless it is a failure a retry may get past:
/// a storage or I/O error, a version conflict, a moved scan tip, or a git
/// timeout on the store checkout. Land-check withholds its scan tip on
/// anything not refused (design S0 §9).
///
/// It reads the error's types, so a write path that wraps an underlying
/// error must keep it in the chain (`.context(...)`), never format it into
/// a new message (`bail!("... failed: {e:#}")` would turn a retryable
/// failure into a refusal).
pub(crate) fn refusal(err: anyhow::Error) -> anyhow::Error {
    if agent_store::task_items::is_retryable_store_error(&err) || agent_source::is_timeout_err(&err)
    {
        err
    } else {
        anyhow::Error::new(agent_bus::TaskRefused(format!("{err:#}")))
    }
}

pub fn answered_for_pre_v3_client(action: &TaskAction) -> bool {
    matches!(
        action,
        TaskAction::Info
            | TaskAction::Where { .. }
            | TaskAction::PracticeProposalCreate(_)
            | TaskAction::PracticeProposalList { .. }
            | TaskAction::PracticeProposalShow { .. }
            | TaskAction::PracticeProposalAnswer { .. }
            | TaskAction::ConfigShow
            | TaskAction::ConfigCheckScript { .. }
            | TaskAction::ConfigSetCheck(_)
            | TaskAction::ConfigRmCheck { .. }
            | TaskAction::ConfigSetSource(_)
            | TaskAction::ConfigRmSource { .. }
            | TaskAction::Artifacts(_)
            | TaskAction::MarkArtifactCleaned { .. }
            | TaskAction::MarkArtifactsCleaned(_)
    )
}

/// Refuses a resolution longer than the store keeps.
fn validate_resolution_len(id: &str, resolution: &str) -> Result<()> {
    let n = resolution.trim().chars().count();
    if n > MAX_RESOLUTION_CHARS {
        bail!("{id}: the resolution is {n} characters; at most {MAX_RESOLUTION_CHARS}");
    }
    Ok(())
}

/// Records a close into done or cancelled on `ctx.item` (design S0 §6): a
/// non-empty resolution is required; the outcome defaults to `commit` for a
/// landed done item and `note` for any other done item, and stays unset for a
/// cancel unless given. The caller sets the state and writes the note.
fn close_item(
    ctx: &mut agent_store::task_items::TaskMutateContext<'_>,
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
    meta.insert("resolution".into(), serde_json::json!(resolution));
    if !outcome.is_empty() {
        meta.insert("outcome".into(), serde_json::json!(outcome));
    }
    Ok(())
}

/// Reopening clears what the close and any landing recorded, keeping them in
/// the transition note (design S0 §8): a later landing stamps afresh.
fn reopen_item(
    ctx: &mut agent_store::task_items::TaskMutateContext<'_>,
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
    if had_landing {
        let n = ctx.clear_installs()?;
        if n > 0 {
            meta.insert("cleared_installs".into(), serde_json::json!(n));
        }
    }
    Ok(())
}

/// Land-check's verified evidence for one landing (design S0 §9).
struct VerifiedLanding {
    published_line: String,
    published_tip: String,
    source_url: String,
    match_kind: &'static str,
    landed_rev: String,
    check_job_id: Option<i64>,
    batch_parent: String,
    checked_on: String,
    /// Whether the check badge matches the head revision that landed.
    check_passed: bool,
    note_body: String,
    /// Source whose scanned tip this landing records (`published_tip`).
    scan_source: String,
    /// The scanned tip the run started from.
    previous_tip: String,
}

/// Stamps a verified landing on `ctx.item`: `landed_rev`, the head refs
/// published, and the evidence in the transition note. A landing without a
/// passing check is still a landing; the note says `check: none`.
fn apply_landing(
    ctx: &mut agent_store::task_items::TaskMutateContext<'_>,
    land: &VerifiedLanding,
    meta: &mut BTreeMap<String, serde_json::Value>,
) -> Result<()> {
    ctx.item.landed_rev = land.landed_rev.clone();
    ctx.mark_head_refs_published()?;
    meta.insert("landed_rev".into(), serde_json::json!(land.landed_rev));
    meta.insert("match_kind".into(), serde_json::json!(land.match_kind));
    meta.insert(
        "published_line".into(),
        serde_json::json!(land.published_line),
    );
    meta.insert("source_url".into(), serde_json::json!(land.source_url));
    meta.insert("checked_on".into(), serde_json::json!(land.checked_on));
    if !land.published_tip.is_empty() {
        meta.insert(
            "published_tip".into(),
            serde_json::json!(land.published_tip),
        );
    }
    if let Some(jid) = land.check_job_id {
        meta.insert("check_job_id".into(), serde_json::json!(jid));
    }
    if !land.batch_parent.is_empty() {
        meta.insert("batch_parent".into(), serde_json::json!(land.batch_parent));
    }
    meta.insert(
        "check".into(),
        serde_json::json!(if land.check_passed { "passed" } else { "none" }),
    );
    if !land.scan_source.is_empty() {
        ctx.set_land_scan(
            &land.scan_source,
            &land.published_tip,
            &land.source_url,
            &land.previous_tip,
        )?;
    }
    Ok(())
}

/// The note for a change to a landed item's install targets. Removing a
/// target is goodwill-guarded, not secured: an agent says why in `--note`; a
/// person at a terminal may without one. Returns whether it used `req.note`.
fn note_landed_target_change(
    ctx: &mut agent_store::task_items::TaskMutateContext<'_>,
    caller: &TaskCaller,
    author: &str,
    req: &TaskUpdateRequest,
    hosts: &[String],
) -> Result<bool> {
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
    if removed.is_empty() && added.is_empty() {
        return Ok(false);
    }
    let mut meta = BTreeMap::new();
    if !removed.is_empty() {
        if !caller.agent.trim().is_empty() {
            if req.note.trim().is_empty() {
                bail!(
                    "removing target host(s) {} from landed task {} needs --note saying why (it goes in the task's timeline)",
                    removed.join(", "),
                    ctx.item.id,
                );
            }
            meta.insert(
                "removed_by_agent".into(),
                serde_json::json!(caller.agent.trim()),
            );
        } else {
            match &caller.proof {
                Some(p @ (AnswerProof::Person | AnswerProof::UiDirect)) => {
                    meta.insert("proof_kind".into(), serde_json::json!(p.kind().as_str()));
                }
                Some(AnswerProof::Relayed { .. }) => bail!(
                    "relayed proof cannot remove target host(s) {} from landed task {}; confirm directly as a person at an interactive terminal",
                    removed.join(", "),
                    ctx.item.id,
                ),
                Some(AnswerProof::Signed { .. }) => bail!(
                    "cannot verify signed proof on {}: no signing is configured",
                    ctx.item.id
                ),
                None => bail!(
                    "removing target host(s) {} from landed task {} requires a person at an interactive terminal",
                    removed.join(", "),
                    ctx.item.id,
                ),
            }
        }
    }
    meta.insert("old_targets".into(), serde_json::json!(&old_targets));
    meta.insert("new_targets".into(), serde_json::json!(hosts));
    let mut parts = Vec::new();
    if !added.is_empty() {
        meta.insert("added".into(), serde_json::json!(&added));
        parts.push(format!("added {}", added.join(", ")));
    }
    if !removed.is_empty() {
        meta.insert("removed".into(), serde_json::json!(&removed));
        parts.push(format!("removed {}", removed.join(", ")));
    }
    let mut body = format!("updated target_hosts while landed ({})", parts.join("; "));
    let used_note = !req.note.trim().is_empty();
    if used_note {
        body.push_str(": ");
        body.push_str(req.note.trim());
    }
    ctx.add_note(&NewTaskNote {
        kind: TaskNoteKind::Note.as_str().into(),
        author: author.to_string(),
        body,
        meta,
    })?;
    Ok(used_note)
}

/// A revision shortened for messages (12 characters).
fn short_rev(rev: &str) -> String {
    rev.chars().take(12).collect()
}

impl AgentService {
    /// Refuses `what` when `source` is pinned to another source URL.
    fn check_land_url(&self, what: &str, source: &str, source_url: &str) -> Result<()> {
        let land_urls = self.storage.get_land_urls()?;
        if let Some((_, pinned)) = land_urls
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(source))
            && !pinned.eq_ignore_ascii_case(source_url)
        {
            bail!(
                "{what} refused: checkout source URL {source_url:?} is not {pinned:?}, the URL source {source:?} is landed from"
            );
        }
        Ok(())
    }

    /// Records land-check's scanned tip for a run that had nothing to land.
    fn tasks_land_scan(&self, caller: &TaskCaller, req: TaskLandScanRequest) -> Result<TaskReply> {
        let store_host = self.store_host()?;
        let _ = self.caller_owner(&store_host, caller)?;
        let source = req.source.trim();
        let url = req.source_url.trim();
        validate_single_line_text("source", source)?;
        validate_single_line_text("source_url", url)?;
        if source.is_empty() || url.is_empty() {
            bail!("recording a land scan needs a source and a source URL");
        }
        let tip = validate_revision(&req.published_tip)?;
        self.check_land_url(&format!("recording the scan of {source}"), source, url)?;
        self.storage
            .record_land_scan(source, &tip, url, req.previous_tip.trim())?;
        self.tasks_config_show()
    }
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
