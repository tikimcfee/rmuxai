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
    TaskRequest, TaskVoteRequest, Time as BusTime, encode_report_body_headers, validate_agent,
    validate_host,
};
use agent_store::{
    LegacyImportInput, LegacyVoteInsert, OutboxApplyStoreOutcome, OutboxCreateReportInput,
    OutboxNoteInput, OutboxVoteInput, TaskOutboxNotFoundError, TaskUpdateConflictError,
    Time as StoreTime, is_outbox_validation_error, outbox_validation_err,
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

fn is_outbox_refusal_err(err: &anyhow::Error) -> bool {
    is_outbox_validation_error(err)
        || err.downcast_ref::<TaskOutboxNotFoundError>().is_some()
        || err.downcast_ref::<TaskUpdateConflictError>().is_some()
}

fn validate_identity_text(field: &str, value: &str) -> Result<()> {
    if value.chars().count() > MAX_IDENTITY_LEN {
        return Err(outbox_validation_err(format!(
            "invalid {field}: exceeds maximum length of {MAX_IDENTITY_LEN} characters"
        )));
    }
    if let Some(bad) = value.chars().find(|&c| is_disallowed_identity_char(c)) {
        return Err(outbox_validation_err(format!(
            "invalid {field}: disallowed control or format character U+{:04X}",
            bad as u32
        )));
    }
    Ok(())
}

fn validate_single_line(field: &str, value: &str) -> Result<()> {
    if let Some(bad) = value.chars().find(|&c| is_disallowed_identity_char(c)) {
        return Err(outbox_validation_err(format!(
            "invalid {field}: disallowed newline, control, or format character U+{:04X}",
            bad as u32
        )));
    }
    Ok(())
}

fn validate_outbox_agent(name: &str) -> Result<()> {
    validate_agent(name).map_err(|e| outbox_validation_err(format!("{e:#}")))
}

fn validate_outbox_host(host: &str) -> Result<()> {
    validate_host(host).map_err(|e| outbox_validation_err(format!("{e:#}")))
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
                applied_by_host: String::new(),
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
    /// transaction, checking host vouching (`Create`/`Vote`/`Note`) or verified
    /// delivering host (`ImportLegacy`), recording each applied key in
    /// `task_applied(idem_key, applied_by_host)`, and linking imported
    /// duplicates atomically.
    ///
    /// Only typed validation/domain errors become `OutboxOutcome::Refused`; any
    /// other error (SQLite busy/I/O, unexpected store failure) fails the RPC so
    /// entries remain pending for the next wake (O2).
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

        let total = req.entries.len();
        let mut results: Vec<Option<OutboxEntryResult>> = vec![None; total];
        let mut changed_ids: BTreeSet<String> = BTreeSet::new();

        // Track ImportLegacy keys (both the entry's `idem_key` and its natural
        // `<source>:<uid>` key, so requeued originals under a fresh key still
        // match duplicates in the same batch — O1 + O6 + S3 + C7) pending in
        // this batch so an out-of-order `[dup, orig]` waits for its target to
        // commit first, then links atomically in its own transaction.
        let mut pending_import_keys: BTreeSet<String> = BTreeSet::new();
        for e in &req.entries {
            if let OutboxAction::ImportLegacy(rec) = &e.action {
                let k = e.idem_key.trim();
                if !k.is_empty() {
                    pending_import_keys.insert(k.to_string());
                }
                let uid = rec.uid.trim();
                if !uid.is_empty() {
                    pending_import_keys.insert(format!("{}:{}", rec.source.as_str(), uid));
                }
            }
        }

        // Run the batch inside a closure so every item committed before a
        // mid-batch untyped error STILL gets its `CHANGED_TASKS` event
        // published before returning `Err` (C15).
        let mut pending: Vec<(usize, OutboxEntry)> = req.entries.into_iter().enumerate().collect();
        let batch_res: Result<()> = (|| {
            loop {
                let mut deferred: Vec<(usize, OutboxEntry)> = Vec::new();
                let mut progressed = false;

                for (idx, entry) in pending {
                    let idem_key = entry.idem_key.trim().to_string();
                    let natural_key = match &entry.action {
                        OutboxAction::ImportLegacy(rec) => {
                            let uid = rec.uid.trim();
                            (!uid.is_empty()).then(|| format!("{}:{}", rec.source.as_str(), uid))
                        }
                        _ => None,
                    };
                    if let OutboxAction::ImportLegacy(rec) = &entry.action {
                        let dup_uid = rec.duplicate_of.trim();
                        if !dup_uid.is_empty() {
                            let target_key = format!("{}:{}", rec.source.as_str(), dup_uid);
                            if target_key != idem_key
                                && Some(target_key.as_str()) != natural_key.as_deref()
                                && pending_import_keys.contains(&target_key)
                                && self.storage.get_task_applied(&target_key)?.is_none()
                            {
                                deferred.push((idx, entry));
                                continue;
                            }
                        }
                    }

                    let res = self.apply_one_outbox_entry(
                        &store_host,
                        verified_host,
                        &canon_verified,
                        entry,
                        &mut changed_ids,
                    );
                    pending_import_keys.remove(&idem_key);
                    if let Some(nk) = &natural_key {
                        pending_import_keys.remove(nk);
                    }
                    match res {
                        Ok(r) => {
                            results[idx] = Some(r);
                            progressed = true;
                        }
                        Err(err) if is_outbox_refusal_err(&err) => {
                            results[idx] = Some(OutboxEntryResult {
                                idem_key,
                                outcome: OutboxOutcome::Refused,
                                item_id: String::new(),
                                detail: format!("{err:#}"),
                            });
                            progressed = true;
                        }
                        Err(err) => return Err(err),
                    }
                }

                if deferred.is_empty() {
                    break;
                }
                if !progressed {
                    // Remaining deferred entries form a cycle or point to an entry
                    // that did not apply; run each once so the store produces a
                    // clean typed refusal (or propagates any transient store error).
                    for (idx, entry) in deferred {
                        let idem_key = entry.idem_key.trim().to_string();
                        match self.apply_one_outbox_entry(
                            &store_host,
                            verified_host,
                            &canon_verified,
                            entry,
                            &mut changed_ids,
                        ) {
                            Ok(r) => results[idx] = Some(r),
                            Err(err) if is_outbox_refusal_err(&err) => {
                                results[idx] = Some(OutboxEntryResult {
                                    idem_key,
                                    outcome: OutboxOutcome::Refused,
                                    item_id: String::new(),
                                    detail: format!("{err:#}"),
                                });
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    break;
                }
                pending = deferred;
            }
            Ok(())
        })();

        for id in changed_ids {
            self.publish_changed_id(CHANGED_TASKS, &id);
        }
        batch_res?;

        Ok(TaskReply::OutboxApplied(
            results
                .into_iter()
                .map(|r| r.expect("every outbox entry produces a result"))
                .collect(),
        ))
    }

    fn vouch_entry_created_by(
        &self,
        store_host: &str,
        verified_host: &str,
        canon_verified: &str,
        raw: &str,
    ) -> Result<String> {
        validate_identity_text("created_by", raw)?;
        let Some((actor_raw, host_raw)) = raw.trim().rsplit_once('@') else {
            return Err(outbox_validation_err(format!(
                "outbox entry created_by {raw:?} must be <actor>@<host>"
            )));
        };
        let actor = actor_raw.trim();
        let entry_host = host_raw.trim();
        if actor.is_empty() || entry_host.is_empty() {
            return Err(outbox_validation_err(format!(
                "outbox entry created_by {raw:?} must be <actor>@<host>"
            )));
        }
        validate_outbox_agent(actor)?;
        validate_outbox_host(entry_host)?;
        let canon_entry_host = self.outbox_canonical_host(store_host, entry_host);
        if !canon_entry_host.eq_ignore_ascii_case(canon_verified) {
            return Err(outbox_validation_err(format!(
                "outbox entry created_by host {entry_host:?} does not match verified caller host {verified_host:?}"
            )));
        }
        Ok(format!("{actor}@{canon_verified}"))
    }

    fn apply_one_outbox_entry(
        &self,
        store_host: &str,
        verified_host: &str,
        canon_verified: &str,
        entry: OutboxEntry,
        changed_ids: &mut BTreeSet<String>,
    ) -> Result<OutboxEntryResult> {
        let idem_key = entry.idem_key.trim().to_string();
        if idem_key.is_empty() {
            return Err(outbox_validation_err(
                "outbox entry idem_key cannot be empty",
            ));
        }
        validate_single_line("idem_key", &idem_key)?;
        let entry_time = store_time(&entry.created_at);

        // Short-circuit replays before item lookup so a replayed vote or note
        // on a subsequently closed report still returns AlreadyApplied.
        // Scoped to the applying host (O1); replays never attach new links.
        if let Some(prev) = self.storage.get_task_applied(&idem_key)? {
            if !prev.applied_by_host.is_empty()
                && !prev.applied_by_host.eq_ignore_ascii_case(canon_verified)
            {
                return Err(outbox_validation_err(format!(
                    "outbox idem_key {idem_key:?} was already applied by host {:?}",
                    prev.applied_by_host
                )));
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
                let created_by = self.vouch_entry_created_by(
                    store_host,
                    verified_host,
                    canon_verified,
                    &entry.created_by,
                )?;
                if c.kind != TaskKind::Report {
                    return Err(outbox_validation_err(format!(
                        "outbox create only accepts kind=report (got {})",
                        c.kind
                    )));
                }
                let title = c.title.trim().to_string();
                if title.is_empty() {
                    return Err(outbox_validation_err("report title cannot be empty"));
                }
                validate_single_line("title", &title)?;
                let source = c.source.trim().to_string();
                validate_single_line("source", &source)?;
                if c.error_signature.len() > MAX_ERROR_SIGNATURE_LEN {
                    return Err(outbox_validation_err(format!(
                        "error signature exceeds {MAX_ERROR_SIGNATURE_LEN} bytes"
                    )));
                }
                let origin_host = match c.origin_host.trim() {
                    "" => canon_verified.to_string(),
                    h => {
                        validate_outbox_host(h)?;
                        let ch = self.outbox_canonical_host(store_host, h);
                        if !ch.eq_ignore_ascii_case(canon_verified) {
                            return Err(outbox_validation_err(format!(
                                "origin host {h:?} is not the verified caller host {verified_host:?}"
                            )));
                        }
                        canon_verified.to_string()
                    }
                };
                let priority = c.priority.unwrap_or(TASK_DEFAULT_PRIORITY);
                if !(0..=3).contains(&priority) {
                    return Err(outbox_validation_err(format!(
                        "invalid priority {priority}: expected 0..=3"
                    )));
                }
                let (owner, claim_host, claim_agent, assigned_by) = if c.owner.trim().is_empty() {
                    (String::new(), String::new(), String::new(), String::new())
                } else {
                    let (a, h) = c.owner.trim().rsplit_once('@').ok_or_else(|| {
                        outbox_validation_err(format!("invalid owner {:?}", c.owner))
                    })?;
                    validate_outbox_agent(a)?;
                    let ch = self.outbox_canonical_host(store_host, h);
                    validate_outbox_host(&ch)?;
                    (format!("{a}@{ch}"), ch, a.to_string(), created_by.clone())
                };

                let out = self
                    .storage
                    .apply_outbox_create_report(&OutboxCreateReportInput {
                        store_host: store_host.to_string(),
                        idem_key: idem_key.clone(),
                        applied_by_host: canon_verified.to_string(),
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
                let created_by = self.vouch_entry_created_by(
                    store_host,
                    verified_host,
                    canon_verified,
                    &entry.created_by,
                )?;
                let target_ref = v.id.trim();
                if target_ref.is_empty() {
                    return Err(outbox_validation_err("outbox vote requires a report id"));
                }
                if v.expected_version.is_some() {
                    return Err(outbox_validation_err(
                        "outbox vote does not accept expected_version",
                    ));
                }
                if v.error_signature.len() > MAX_ERROR_SIGNATURE_LEN {
                    return Err(outbox_validation_err(format!(
                        "error signature exceeds {MAX_ERROR_SIGNATURE_LEN} bytes"
                    )));
                }
                let lookup_id = expand_outbox_short_id(store_host, target_ref);
                let Some(row) = self.storage.get_task_item(&lookup_id)? else {
                    return Err(anyhow::Error::new(TaskOutboxNotFoundError {
                        id: lookup_id,
                    }));
                };
                let out = self.storage.record_report_vote(&OutboxVoteInput {
                    target_id: row.id,
                    voter: created_by,
                    note: v.note.trim().to_string(),
                    error_signature: v.error_signature,
                    expected_version: None,
                    idem_key: Some(idem_key.clone()),
                    applied_by_host: canon_verified.to_string(),
                    created_at: Some(entry_time),
                })?;
                Ok(finish_outbox_outcome(idem_key, out, changed_ids))
            }
            OutboxAction::Note { id, note } => {
                let created_by = self.vouch_entry_created_by(
                    store_host,
                    verified_host,
                    canon_verified,
                    &entry.created_by,
                )?;
                let target_ref = id.trim();
                if target_ref.is_empty() {
                    return Err(outbox_validation_err("outbox note requires a task id"));
                }
                let body = note.trim().to_string();
                if body.is_empty() {
                    return Err(outbox_validation_err("outbox note cannot be empty"));
                }
                let lookup_id = expand_outbox_short_id(store_host, target_ref);
                let Some(row) = self.storage.get_task_item(&lookup_id)? else {
                    return Err(anyhow::Error::new(TaskOutboxNotFoundError {
                        id: lookup_id,
                    }));
                };
                let out = self.storage.apply_outbox_note(&OutboxNoteInput {
                    idem_key: idem_key.clone(),
                    applied_by_host: canon_verified.to_string(),
                    target_id: row.id,
                    author: created_by,
                    note: body,
                    created_at: entry_time,
                })?;
                Ok(finish_outbox_outcome(idem_key, out, changed_ids))
            }
            OutboxAction::ImportLegacy(rec) => {
                // O3: ImportLegacy is authorized by the verified delivering
                // host (`canon_verified`); the row's own historical host stays
                // in `legacy_ref` and `origin_host`.
                validate_identity_text("created_by", &entry.created_by)?;
                let import_author = {
                    let trimmed = entry.created_by.trim();
                    if trimmed.is_empty() {
                        format!("import@{canon_verified}")
                    } else {
                        trimmed.to_string()
                    }
                };
                let input = self.map_legacy_record(
                    store_host,
                    canon_verified,
                    &idem_key,
                    &import_author,
                    *rec,
                )?;
                let (out, linked_target) = self.storage.apply_outbox_import_legacy(&input)?;
                if let Some(target_id) = linked_target {
                    changed_ids.insert(target_id);
                }
                Ok(finish_outbox_outcome(idem_key, out, changed_ids))
            }
        }
    }

    fn map_legacy_record(
        &self,
        store_host: &str,
        canon_verified: &str,
        idem_key: &str,
        import_note_author: &str,
        rec: LegacyRecord,
    ) -> Result<LegacyImportInput> {
        let uid = rec.uid.trim();
        if uid.is_empty() {
            return Err(outbox_validation_err("legacy record uid cannot be empty"));
        }
        if rec.number < 1 {
            return Err(outbox_validation_err(format!(
                "legacy record number must be >= 1 (got {})",
                rec.number
            )));
        }
        if rec.command.len() > MAX_LEGACY_ERROR_SIGNATURE_LEN {
            return Err(outbox_validation_err(format!(
                "legacy error signature exceeds {MAX_LEGACY_ERROR_SIGNATURE_LEN} bytes"
            )));
        }
        // O3: Preserve the row's own host in `legacy_ref` and `origin_host`
        // (mapping known aliases to canonical host while allowing historical
        // unaliased host names delivered by the verified host).
        let origin_host = match rec.host.trim() {
            "" => canon_verified.to_string(),
            h => {
                validate_identity_text("legacy host", h)?;
                if h.chars().any(|c| c.is_whitespace() || c == '#') {
                    return Err(outbox_validation_err(format!(
                        "invalid legacy host {h:?}: must not contain whitespace or '#'"
                    )));
                }
                self.outbox_canonical_host(store_host, h)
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
                other => {
                    return Err(outbox_validation_err(format!(
                        "unknown legacy friction status {other:?}"
                    )));
                }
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
                    other => {
                        return Err(outbox_validation_err(format!(
                            "unknown legacy finding status {other:?}"
                        )));
                    }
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
        import_note_meta.insert(
            "delivered_by_host".into(),
            Value::String(canon_verified.to_string()),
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

        // F2: Write leading `Kind:` / `Practice:` headers into `body` so every
        // list-shaped reader (`friction list --kind`, export, practice rubbing,
        // dream digest) sees imported reports the same way as newly filed ones.
        let legacy_kind = rec
            .meta
            .get("kind")
            .or_else(|| rec.meta.get("friction_kind"))
            .map(|s| s.trim())
            .filter(|s| !s.chars().any(char::is_whitespace))
            .unwrap_or("");
        let legacy_practice = rec
            .meta
            .get("practice_path")
            .map(|s| collapse_single_line(s))
            .unwrap_or_default();
        let body = encode_report_body_headers(legacy_kind, &legacy_practice, &rec.detail);
        let duplicate_of_idem_key = {
            let dup = rec.duplicate_of.trim();
            (!dup.is_empty()).then(|| format!("{}:{}", rec.source.as_str(), dup))
        };

        Ok(LegacyImportInput {
            store_host: store_host.to_string(),
            idem_key: idem_key.to_string(),
            applied_by_host: canon_verified.to_string(),
            legacy_ref: legacy_ref.clone(),
            duplicate_of_idem_key,
            title,
            body,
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
            import_note_author: import_note_author.to_string(),
            import_note_body: format!("imported from {legacy_ref} (status: {status_raw})"),
            import_note_meta,
            votes,
        })
    }
}

/// Expands a bare short task id (`t<N>`, `N >= 1`, no leading zero) against
/// `store_host` when applying queued outbox entries on the hub (C4).
/// Canonical ids, legacy refs, `T12`, `t0`, `t01`, and bare numbers are
/// returned unchanged.
fn expand_outbox_short_id(store_host: &str, raw: &str) -> String {
    let s = raw.trim();
    let is_short = s.strip_prefix('t').is_some_and(|seq| {
        !seq.is_empty()
            && seq.bytes().all(|b| b.is_ascii_digit())
            && !seq.starts_with('0')
            && seq.len() <= 18
    });
    if is_short && !store_host.is_empty() {
        format!("{store_host}-{s}")
    } else {
        s.to_string()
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
