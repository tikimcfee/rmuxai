//! Hub-side service handlers for schema v3 report voting (`TaskAction::Vote`)
//! and outbox delivery (`TaskAction::OutboxApply`), design S0 §4-§5.
//!
//! Each outbox entry is applied in its own `BEGIN IMMEDIATE` transaction and
//! recorded in `task_applied(idem_key)`. Replays return
//! `OutboxOutcome::AlreadyApplied` with the original item id.

use std::collections::BTreeSet;

use anyhow::{Result, bail};

use agent_bus::{
    CHANGED_TASKS, OutboxAction, OutboxApplyRequest, OutboxEntry, OutboxEntryResult, OutboxOutcome,
    TASK_DEFAULT_PRIORITY, TaskAction, TaskKind, TaskReply, TaskRequest, TaskVoteRequest,
    Time as BusTime, validate_agent, validate_host,
};
use agent_store::{
    OutboxApplyStoreOutcome, OutboxCreateReportInput, OutboxNoteInput, OutboxVoteInput,
    TaskOutboxNotFoundError, TaskUpdateConflictError, Time as StoreTime,
    is_outbox_validation_error, outbox_validation_err,
};

use super::agent_service::AgentService;
use super::tasks::{TaskCaller, TaskNotFoundError, is_disallowed_identity_char};

/// Largest `error_signature` accepted on a new vote or queued report (16 KiB).
const MAX_ERROR_SIGNATURE_LEN: usize = 16 * 1024;

const MAX_IDENTITY_LEN: usize = 128;

fn store_time(t: &BusTime) -> StoreTime {
    StoreTime::from_timestamp_offset(t.timestamp(), t.offset())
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
    /// transaction, checking host vouching (`Create`/`Vote`/`Note`) and
    /// recording each applied key in `task_applied(idem_key, applied_by_host)`.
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

        let mut results: Vec<OutboxEntryResult> = Vec::with_capacity(req.entries.len());
        let mut changed_ids: BTreeSet<String> = BTreeSet::new();

        // Run the batch inside a closure so every item committed before a
        // mid-batch untyped error STILL gets its `CHANGED_TASKS` event
        // published before returning `Err` (C15).
        let batch_res: Result<()> = (|| {
            for entry in req.entries {
                let idem_key = entry.idem_key.trim().to_string();
                match self.apply_one_outbox_entry(
                    &store_host,
                    verified_host,
                    &canon_verified,
                    entry,
                    &mut changed_ids,
                ) {
                    Ok(r) => results.push(r),
                    Err(err) if is_outbox_refusal_err(&err) => {
                        results.push(OutboxEntryResult {
                            idem_key,
                            outcome: OutboxOutcome::Refused,
                            item_id: String::new(),
                            detail: format!("{err:#}"),
                        });
                    }
                    Err(err) => return Err(err),
                }
            }
            Ok(())
        })();

        for id in changed_ids {
            self.publish_changed_id(CHANGED_TASKS, &id);
        }
        batch_res?;

        Ok(TaskReply::OutboxApplied(results))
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
        }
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
