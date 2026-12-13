//! Hub-side service handlers for schema v3 report voting (`TaskAction::Vote`)
//! and outbox delivery / legacy import (`TaskAction::OutboxApply`), design S0
//! §4-§5.
//!
//! Each outbox entry is applied in its own `BEGIN IMMEDIATE` transaction and
//! recorded in `task_applied(idem_key)`. Replays return
//! `OutboxOutcome::AlreadyApplied` with the original item id. Duplicate links
//! among imported legacy records are resolved after the batch finishes.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, bail};
use serde_json::Value;

use agent_bus::{
    CHANGED_TASKS, LegacyRecord, LegacySource, OutboxAction, OutboxApplyRequest, OutboxEntry,
    OutboxEntryResult, OutboxOutcome, TASK_DEFAULT_PRIORITY, TaskAction, TaskKind, TaskReply,
    TaskRequest, TaskVoteRequest, Time as BusTime, validate_agent, validate_host,
};
use agent_store::{
    LegacyImportInput, LegacyVoteInsert, OutboxApplyStoreOutcome, OutboxCreateReportInput,
    OutboxNoteInput, OutboxVoteInput, TaskOutboxNotFoundError, Time as StoreTime,
};

use super::agent_service::AgentService;
use super::tasks::{TaskCaller, TaskNotFoundError, is_disallowed_identity_char};

/// Largest `error_signature` accepted on a new vote or queued report (16 KiB).
const MAX_ERROR_SIGNATURE_LEN: usize = 16 * 1024;

/// Larger ceiling for historical legacy records so an existing attached
/// command is never silently dropped on migration.
const MAX_LEGACY_ERROR_SIGNATURE_LEN: usize = 64 * 1024;

const MAX_IDENTITY_LEN: usize = 128;

fn store_time(t: &BusTime) -> StoreTime {
    StoreTime(t.0)
}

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

fn validate_single_line(field: &str, value: &str) -> Result<()> {
    if let Some(bad) = value.chars().find(|&c| is_disallowed_identity_char(c)) {
        bail!(
            "invalid {field}: disallowed newline, control, or format character U+{:04X}",
            bad as u32
        );
    }
    Ok(())
}

fn vouch_vote_actor(caller: &TaskCaller) -> Result<String> {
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
        None => bail!("voting on a report requires a verified caller host"),
    };
    validate_identity_text("caller", &actor)?;
    Ok(actor)
}

fn normalize_legacy_actor(raw: &str, host: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return format!("person@{host}");
    }
    if let Some((actor, _)) = trimmed.rsplit_once('@') {
        let actor = actor.trim();
        if actor.is_empty() {
            format!("person@{host}")
        } else {
            format!("{actor}@{host}")
        }
    } else {
        format!("{trimmed}@{host}")
    }
}

fn normalize_optional_owner(raw: &str, host: &str) -> (String, String, String) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (String::new(), String::new(), String::new());
    }
    let (agent, owner_host) = match trimmed.rsplit_once('@') {
        Some((a, h)) if !a.trim().is_empty() && !h.trim().is_empty() => (a.trim(), h.trim()),
        Some((a, _)) if !a.trim().is_empty() => (a.trim(), host),
        _ => (trimmed, host),
    };
    (
        format!("{agent}@{owner_host}"),
        owner_host.to_string(),
        agent.to_string(),
    )
}

fn collapse_single_line(s: &str) -> String {
    s.trim()
        .chars()
        .map(|c| match c {
            '\n' | '\r' | '\t' | '\u{2028}' | '\u{2029}' => ' ',
            other => other,
        })
        .collect()
}

fn fallback_resolution(raw: &str, fallback: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.to_string()
    }
}

fn parse_meta_time(meta: &BTreeMap<String, String>, key: &str) -> Option<StoreTime> {
    let raw = meta.get(key)?.trim();
    if raw.is_empty() {
        return None;
    }
    let t = agent_store::gotime::Time::parse_rfc3339(raw).ok()?;
    if t.is_zero() { None } else { Some(t) }
}

impl AgentService {
    fn outbox_store_host(&self) -> Result<String> {
        let host =
            agent_bus::identity_host(self.cfg.bus_dir()).unwrap_or_else(|| self.cfg.host.clone());
        validate_host(&host)?;
        Ok(host)
    }

    fn outbox_canonical_host(&self, store_host: &str, host: &str) -> String {
        agent_bus::canonical_host(self.cfg.bus_dir(), store_host, host)
    }

    /// Handles `TaskAction::Vote` (`agent friction +1`): appends a `vote` note
    /// to an open report (redirecting one hop if the target is a duplicate) and
    /// returns the updated `TaskReply::Detail`.
    pub(super) fn tasks_vote(
        &self,
        caller: &TaskCaller,
        req: TaskVoteRequest,
    ) -> Result<TaskReply> {
        let id = req.id.trim();
        if id.is_empty() {
            bail!("vote requires a report id");
        }
        if req.error_signature.len() > MAX_ERROR_SIGNATURE_LEN {
            bail!("error signature exceeds {MAX_ERROR_SIGNATURE_LEN} bytes");
        }
        let voter = vouch_vote_actor(caller)?;
        let Some(target) = self.storage.get_task_item(id)? else {
            return Err(anyhow::Error::new(TaskNotFoundError { id: id.to_string() }));
        };
        let outcome = self
            .storage
            .record_report_vote(&OutboxVoteInput {
                target_id: target.id,
                voter,
                note: req.note.trim().to_string(),
                error_signature: req.error_signature,
                expected_version: req.expected_version,
                idem_key: None,
                created_at: None,
            })
            .map_err(|e| {
                if let Some(nf) = e.downcast_ref::<TaskOutboxNotFoundError>() {
                    anyhow::Error::new(TaskNotFoundError { id: nf.id.clone() })
                } else {
                    e
                }
            })?;
        let item_id = match outcome {
            OutboxApplyStoreOutcome::Applied { item_id }
            | OutboxApplyStoreOutcome::AlreadyApplied { item_id, .. } => item_id,
        };
        self.publish_changed_id(CHANGED_TASKS, &item_id);
        self.tasks(caller, TaskRequest::new(TaskAction::Show { id: item_id }))
    }

    /// Handles `TaskAction::OutboxApply`: applies each queued entry in its own
    /// transaction, checking `created_by`'s host against the verified caller
    /// host, recording each applied key in `task_applied(idem_key)`, and
    /// linking imported duplicates after the batch.
    pub(super) fn tasks_outbox_apply(
        &self,
        caller: &TaskCaller,
        req: OutboxApplyRequest,
    ) -> Result<TaskReply> {
        let Some(verified_host) = caller.verified_host.as_deref() else {
            bail!("outbox apply requires a verified caller host; unverified callers are refused");
        };
        validate_host(verified_host)?;
        let store_host = self.outbox_store_host()?;
        let canon_verified = self.outbox_canonical_host(&store_host, verified_host);

        let mut results = Vec::with_capacity(req.entries.len());
        let mut pending_dups: Vec<(String, LegacySource, String)> = Vec::new();
        let mut changed_ids: BTreeSet<String> = BTreeSet::new();

        for entry in req.entries {
            let idem_key = entry.idem_key.trim().to_string();
            let res = self.apply_one_outbox_entry(
                &store_host,
                verified_host,
                &canon_verified,
                entry,
                &mut pending_dups,
                &mut changed_ids,
            );
            match res {
                Ok(r) => results.push(r),
                Err(err) => results.push(OutboxEntryResult {
                    idem_key,
                    outcome: OutboxOutcome::Refused,
                    item_id: String::new(),
                    detail: format!("{err:#}"),
                }),
            }
        }

        // Resolve duplicate links for imported legacy rows after the batch so
        // order within a batch never drops a duplicate link.
        let link_at = StoreTime::now();
        for (dup_item_id, source, target_uid) in pending_dups {
            let target_key = format!("{}:{}", source.as_str(), target_uid);
            if let Ok(Some(target_id)) =
                self.storage
                    .link_legacy_duplicate_by_idem_key(&dup_item_id, &target_key, &link_at)
            {
                changed_ids.insert(dup_item_id);
                changed_ids.insert(target_id);
            }
        }

        for id in changed_ids {
            self.publish_changed_id(CHANGED_TASKS, &id);
        }

        Ok(TaskReply::OutboxApplied(results))
    }

    fn apply_one_outbox_entry(
        &self,
        store_host: &str,
        verified_host: &str,
        canon_verified: &str,
        entry: OutboxEntry,
        pending_dups: &mut Vec<(String, LegacySource, String)>,
        changed_ids: &mut BTreeSet<String>,
    ) -> Result<OutboxEntryResult> {
        let idem_key = entry.idem_key.trim().to_string();
        if idem_key.is_empty() {
            bail!("outbox entry idem_key cannot be empty");
        }
        validate_single_line("idem_key", &idem_key)?;

        validate_identity_text("created_by", &entry.created_by)?;
        let Some((actor_raw, host_raw)) = entry.created_by.trim().rsplit_once('@') else {
            bail!(
                "outbox entry created_by {:?} must be <actor>@<host>",
                entry.created_by
            );
        };
        let actor = actor_raw.trim();
        let entry_host = host_raw.trim();
        if actor.is_empty() || entry_host.is_empty() {
            bail!(
                "outbox entry created_by {:?} must be <actor>@<host>",
                entry.created_by
            );
        }
        validate_host(entry_host)?;
        let canon_entry_host = self.outbox_canonical_host(store_host, entry_host);
        if !canon_entry_host.eq_ignore_ascii_case(canon_verified) {
            bail!(
                "outbox entry created_by host {:?} does not match verified caller host {:?}",
                entry_host,
                verified_host
            );
        }
        let created_by = format!("{actor}@{canon_verified}");
        let entry_time = store_time(&entry.created_at);

        // Short-circuit replays before item lookup so a replayed vote or note
        // on a subsequently closed report still returns AlreadyApplied.
        if let Some(prev) = self.storage.get_task_applied(&idem_key)? {
            if let OutboxAction::ImportLegacy(rec) = &entry.action {
                let dup_uid = rec.duplicate_of.trim();
                if !dup_uid.is_empty() && !prev.item_id.is_empty() {
                    pending_dups.push((prev.item_id.clone(), rec.source, dup_uid.to_string()));
                }
            }
            return Ok(OutboxEntryResult {
                idem_key,
                outcome: OutboxOutcome::AlreadyApplied,
                item_id: prev.item_id,
                detail: prev.reply,
            });
        }

        match entry.action {
            OutboxAction::Create(c) => {
                if c.kind != TaskKind::Report {
                    bail!("outbox create only accepts kind=report (got {})", c.kind);
                }
                let title = c.title.trim().to_string();
                if title.is_empty() {
                    bail!("report title cannot be empty");
                }
                validate_single_line("title", &title)?;
                let source = c.source.trim().to_string();
                validate_single_line("source", &source)?;
                if c.error_signature.len() > MAX_ERROR_SIGNATURE_LEN {
                    bail!("error signature exceeds {MAX_ERROR_SIGNATURE_LEN} bytes");
                }
                let origin_host = match c.origin_host.trim() {
                    "" => canon_verified.to_string(),
                    h => {
                        validate_host(h)?;
                        let ch = self.outbox_canonical_host(store_host, h);
                        if !ch.eq_ignore_ascii_case(canon_verified) {
                            bail!(
                                "origin host {h:?} is not the verified caller host {verified_host:?}"
                            );
                        }
                        canon_verified.to_string()
                    }
                };
                let priority = c.priority.unwrap_or(TASK_DEFAULT_PRIORITY);
                if !(0..=3).contains(&priority) {
                    bail!("invalid priority {priority}: expected 0..=3");
                }
                let (owner, claim_host, claim_agent, assigned_by) = if c.owner.trim().is_empty() {
                    (String::new(), String::new(), String::new(), String::new())
                } else {
                    let (a, h) = c
                        .owner
                        .trim()
                        .rsplit_once('@')
                        .ok_or_else(|| anyhow::anyhow!("invalid owner {:?}", c.owner))?;
                    validate_agent(a)?;
                    let ch = self.outbox_canonical_host(store_host, h);
                    validate_host(&ch)?;
                    (format!("{a}@{ch}"), ch, a.to_string(), created_by.clone())
                };

                let out = self
                    .storage
                    .apply_outbox_create_report(&OutboxCreateReportInput {
                        store_host: store_host.to_string(),
                        idem_key: idem_key.clone(),
                        title,
                        body: c.body,
                        source,
                        owner,
                        claim_host,
                        claim_agent,
                        assigned_by,
                        priority,
                        created_by,
                        created_at: entry_time,
                        error_signature: c.error_signature,
                        origin_host,
                    })?;
                Ok(finish_outbox_outcome(idem_key, out, changed_ids))
            }
            OutboxAction::Vote(v) => {
                let target_ref = v.id.trim();
                if target_ref.is_empty() {
                    bail!("outbox vote requires a report id");
                }
                if v.expected_version.is_some() {
                    bail!("outbox vote does not accept expected_version");
                }
                if v.error_signature.len() > MAX_ERROR_SIGNATURE_LEN {
                    bail!("error signature exceeds {MAX_ERROR_SIGNATURE_LEN} bytes");
                }
                let Some(row) = self.storage.get_task_item(target_ref)? else {
                    bail!("task {target_ref:?} not found");
                };
                let out = self.storage.record_report_vote(&OutboxVoteInput {
                    target_id: row.id,
                    voter: created_by,
                    note: v.note.trim().to_string(),
                    error_signature: v.error_signature,
                    expected_version: None,
                    idem_key: Some(idem_key.clone()),
                    created_at: Some(entry_time),
                })?;
                Ok(finish_outbox_outcome(idem_key, out, changed_ids))
            }
            OutboxAction::Note { id, note } => {
                let target_ref = id.trim();
                if target_ref.is_empty() {
                    bail!("outbox note requires a task id");
                }
                let body = note.trim().to_string();
                if body.is_empty() {
                    bail!("outbox note cannot be empty");
                }
                let Some(row) = self.storage.get_task_item(target_ref)? else {
                    bail!("task {target_ref:?} not found");
                };
                let out = self.storage.apply_outbox_note(&OutboxNoteInput {
                    idem_key: idem_key.clone(),
                    target_id: row.id,
                    author: created_by,
                    note: body,
                    created_at: entry_time,
                })?;
                Ok(finish_outbox_outcome(idem_key, out, changed_ids))
            }
            OutboxAction::ImportLegacy(rec) => {
                let dup_uid = rec.duplicate_of.trim().to_string();
                let source = rec.source;
                let input = self.map_legacy_record(
                    store_host,
                    verified_host,
                    canon_verified,
                    &idem_key,
                    &created_by,
                    *rec,
                )?;
                let out = self.storage.apply_outbox_import_legacy(&input)?;
                let item_id = match &out {
                    OutboxApplyStoreOutcome::Applied { item_id }
                    | OutboxApplyStoreOutcome::AlreadyApplied { item_id, .. } => item_id.clone(),
                };
                if !dup_uid.is_empty() && !item_id.is_empty() {
                    pending_dups.push((item_id, source, dup_uid));
                }
                Ok(finish_outbox_outcome(idem_key, out, changed_ids))
            }
        }
    }

    fn map_legacy_record(
        &self,
        store_host: &str,
        verified_host: &str,
        canon_verified: &str,
        idem_key: &str,
        entry_created_by: &str,
        rec: LegacyRecord,
    ) -> Result<LegacyImportInput> {
        let uid = rec.uid.trim();
        if uid.is_empty() {
            bail!("legacy record uid cannot be empty");
        }
        if rec.number < 1 {
            bail!("legacy record number must be >= 1 (got {})", rec.number);
        }
        if rec.command.len() > MAX_LEGACY_ERROR_SIGNATURE_LEN {
            bail!("legacy error signature exceeds {MAX_LEGACY_ERROR_SIGNATURE_LEN} bytes");
        }
        let origin_host = match rec.host.trim() {
            "" => canon_verified.to_string(),
            h => {
                validate_host(h)?;
                let ch = self.outbox_canonical_host(store_host, h);
                if !ch.eq_ignore_ascii_case(canon_verified) {
                    bail!(
                        "legacy record host {h:?} does not match verified caller host {verified_host:?}"
                    );
                }
                canon_verified.to_string()
            }
        };

        let created_at = store_time(&rec.created_at);
        let updated_at = store_time(&rec.updated_at);
        let resolved_at = store_time(&rec.resolved_at);
        let closed_ts = if !resolved_at.is_zero() {
            Some(resolved_at)
        } else if !updated_at.is_zero() {
            Some(updated_at)
        } else if !created_at.is_zero() {
            Some(created_at)
        } else {
            Some(StoreTime::now())
        };

        let status_raw = rec.status.trim();
        let (state, outcome, resolution, owner_raw, closed_at, claimed_at) = match rec.source {
            LegacySource::Friction => match status_raw {
                "open" => (
                    "open".to_string(),
                    String::new(),
                    String::new(),
                    String::new(),
                    None,
                    None,
                ),
                "accepted" => (
                    "active".to_string(),
                    String::new(),
                    String::new(),
                    rec.owner.clone(),
                    None,
                    parse_meta_time(&rec.meta, "accepted_at"),
                ),
                "resolved" => (
                    "done".to_string(),
                    "note".to_string(),
                    fallback_resolution(
                        &rec.resolution,
                        "closed before v3; no resolution recorded",
                    ),
                    String::new(),
                    closed_ts,
                    None,
                ),
                "wontfix" => (
                    "done".to_string(),
                    "wontfix".to_string(),
                    fallback_resolution(
                        &rec.resolution,
                        "closed before v3; no resolution recorded",
                    ),
                    String::new(),
                    closed_ts,
                    None,
                ),
                "duplicate" => (
                    "done".to_string(),
                    "duplicate".to_string(),
                    fallback_resolution(&rec.resolution, "closed before v3; duplicate"),
                    String::new(),
                    closed_ts,
                    None,
                ),
                other => bail!("unknown legacy friction status {other:?}"),
            },
            LegacySource::Finding => {
                let claimed = parse_meta_time(&rec.meta, "routed_at");
                match status_raw {
                    "pending" | "open" => (
                        "open".to_string(),
                        String::new(),
                        String::new(),
                        rec.owner.clone(),
                        None,
                        claimed,
                    ),
                    "fixed" => (
                        "done".to_string(),
                        "note".to_string(),
                        fallback_resolution(
                            &rec.resolution,
                            "closed before v3; no resolution recorded",
                        ),
                        rec.owner.clone(),
                        closed_ts,
                        claimed,
                    ),
                    "wontfix" => (
                        "done".to_string(),
                        "wontfix".to_string(),
                        fallback_resolution(
                            &rec.resolution,
                            "closed before v3; no resolution recorded",
                        ),
                        rec.owner.clone(),
                        closed_ts,
                        claimed,
                    ),
                    "duplicate" => (
                        "done".to_string(),
                        "duplicate".to_string(),
                        fallback_resolution(&rec.resolution, "closed before v3; duplicate"),
                        rec.owner.clone(),
                        closed_ts,
                        claimed,
                    ),
                    "dropped" => (
                        "cancelled".to_string(),
                        String::new(),
                        fallback_resolution(&rec.resolution, "dropped by dream"),
                        rec.owner.clone(),
                        closed_ts,
                        claimed,
                    ),
                    other => bail!("unknown legacy finding status {other:?}"),
                }
            }
        };

        let legacy_ref = format!("{}:{}#{}", rec.source.as_str(), origin_host, rec.number);
        let source = match rec.source {
            LegacySource::Friction => "rmuxai".to_string(),
            LegacySource::Finding => rec
                .meta
                .get("project")
                .map(|p| collapse_single_line(p))
                .unwrap_or_default(),
        };
        let title_clean = collapse_single_line(&rec.summary);
        let title = if title_clean.is_empty() {
            format!("imported {legacy_ref}")
        } else {
            title_clean
        };
        let (owner, claim_host, claim_agent) = normalize_optional_owner(&owner_raw, &origin_host);
        let created_by = normalize_legacy_actor(&rec.filed_by, &origin_host);

        let mut import_note_meta = BTreeMap::new();
        import_note_meta.insert(
            "legacy_source".into(),
            Value::String(rec.source.as_str().to_string()),
        );
        import_note_meta.insert("legacy_uid".into(), Value::String(uid.to_string()));
        import_note_meta.insert("legacy_ref".into(), Value::String(legacy_ref.clone()));
        import_note_meta.insert(
            "legacy_status".into(),
            Value::String(status_raw.to_string()),
        );
        if !rec.resolved_by.trim().is_empty() {
            import_note_meta.insert(
                "resolved_by".into(),
                Value::String(rec.resolved_by.trim().to_string()),
            );
        }
        if !rec.duplicate_of.trim().is_empty() {
            import_note_meta.insert(
                "duplicate_of_uid".into(),
                Value::String(rec.duplicate_of.trim().to_string()),
            );
        }
        for (k, v) in &rec.meta {
            if !v.is_empty() {
                import_note_meta.insert(k.clone(), Value::String(v.clone()));
            }
        }

        let votes = rec
            .votes
            .into_iter()
            .map(|v| {
                let mut vmeta = BTreeMap::new();
                if !v.uid.trim().is_empty() {
                    vmeta.insert("legacy_vote_uid".into(), Value::String(v.uid.trim().into()));
                }
                if !v.command.is_empty() {
                    vmeta.insert("error_signature".into(), Value::String(v.command));
                }
                LegacyVoteInsert {
                    author: normalize_legacy_actor(&v.voter, &origin_host),
                    body: v.note,
                    meta: vmeta,
                    created_at: store_time(&v.created_at),
                }
            })
            .collect();

        Ok(LegacyImportInput {
            store_host: store_host.to_string(),
            idem_key: idem_key.to_string(),
            legacy_ref: legacy_ref.clone(),
            title,
            body: rec.detail,
            state,
            outcome,
            resolution,
            source,
            owner,
            claim_host,
            claim_agent,
            claimed_at,
            error_signature: rec.command,
            origin_host,
            created_by,
            created_at,
            updated_at,
            closed_at,
            import_note_author: entry_created_by.to_string(),
            import_note_body: format!("imported from {legacy_ref} (status: {status_raw})"),
            import_note_meta,
            votes,
        })
    }
}

fn finish_outbox_outcome(
    idem_key: String,
    out: OutboxApplyStoreOutcome,
    changed_ids: &mut BTreeSet<String>,
) -> OutboxEntryResult {
    match out {
        OutboxApplyStoreOutcome::Applied { item_id } => {
            changed_ids.insert(item_id.clone());
            OutboxEntryResult {
                idem_key,
                outcome: OutboxOutcome::Applied,
                item_id,
                detail: String::new(),
            }
        }
        OutboxApplyStoreOutcome::AlreadyApplied { item_id, reply } => OutboxEntryResult {
            idem_key,
            outcome: OutboxOutcome::AlreadyApplied,
            item_id,
            detail: reply,
        },
    }
}
