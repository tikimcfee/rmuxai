//! Land-check verification, landing application, source-URL pinning, and scan-tip recording.

use std::collections::BTreeMap;

use anyhow::{Result, anyhow, bail};

use agent_bus::{
    AnswerProof, LAND_MATCH_BATCH, LAND_MATCH_CONTAINED, LAND_MATCH_EXPLICIT, LAND_MATCH_PATCH_ID,
    LAND_MATCH_RECORD, LAND_MATCH_SQUASH_PATCH_ID, LAND_MATCH_TRAILER, TaskLandCheck,
    TaskLandScanRequest, TaskNoteKind, TaskReply, TaskState, TaskUpdateRequest, validate_host,
};
use agent_source::Source as _;
use agent_store::task_items::{NewTaskNote, TaskDetailRow, TaskMutateContext, TaskRefRow};

use super::super::agent_service::AgentService;
use super::wire::{
    head_ref_for_source, short_rev, validate_identity_text, validate_revision,
    validate_single_line_text,
};
use super::{TaskCaller, TaskNotFoundError};

/// Land-check's verified evidence for one landing (design S0 §9).
pub(super) struct VerifiedLanding {
    pub(super) published_line: String,
    pub(super) published_tip: String,
    pub(super) source_url: String,
    pub(super) match_kind: &'static str,
    pub(super) landed_rev: String,
    pub(super) check_job_id: Option<i64>,
    pub(super) batch_parent: String,
    pub(super) checked_on: String,
    /// Whether the check badge matches the head revision that landed.
    pub(super) check_passed: bool,
    pub(super) note_body: String,
    /// Source whose scanned tip this landing records (`published_tip`).
    pub(super) scan_source: String,
    /// The scanned tip the run started from.
    pub(super) previous_tip: String,
}

/// Stamps a verified landing on `ctx.item`: `landed_rev`, the head refs
/// published, and the evidence in the transition note. A landing without a
/// passing check is still a landing; the note says `check: none`.
pub(super) fn apply_landing(
    ctx: &mut TaskMutateContext<'_>,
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
pub(super) fn note_landed_target_change(
    ctx: &mut TaskMutateContext<'_>,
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

impl AgentService {
    /// Verifies land-check's evidence for moving `id` to done with a landing
    /// (design S0 §9), outside the write transaction.
    pub(super) fn verify_landing(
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
        let batch_parent = if match_kind == LAND_MATCH_BATCH {
            self.verify_batch_parent_landing(id, lc, &detail, &item_source, &landed_rev, head)?
        } else {
            String::new()
        };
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

    fn verify_batch_parent_landing(
        &self,
        id: &str,
        lc: &TaskLandCheck,
        detail: &TaskDetailRow,
        item_source: &str,
        landed_rev: &str,
        head: Option<&TaskRefRow>,
    ) -> Result<String> {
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
        if !parent.item.landed_rev.eq_ignore_ascii_case(landed_rev) {
            bail!(
                "landing {id} via batch parent {parent_id} refused: landed revision {} is not the parent's {}",
                &landed_rev[..12],
                short_rev(&parent.item.landed_rev)
            );
        }
        let parent_source = parent.item.source.trim();
        if !parent_source.is_empty() && !parent_source.eq_ignore_ascii_case(item_source) {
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
        Ok(parent_id.to_string())
    }

    /// Refuses `what` when `source` is pinned to another source URL.
    pub(super) fn check_land_url(&self, what: &str, source: &str, source_url: &str) -> Result<()> {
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
    pub(super) fn tasks_land_scan(
        &self,
        caller: &TaskCaller,
        req: TaskLandScanRequest,
    ) -> Result<TaskReply> {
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
