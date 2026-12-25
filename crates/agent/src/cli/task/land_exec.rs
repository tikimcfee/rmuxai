//! `land-check` Phase 5: executing planned landings, recording untracked
//! commits (on a shared parent or a new batch record), advancing the scan tip,
//! and resolution/text capping helpers.

use agent_bus::{
    LAND_MATCH_RECORD, TaskAction, TaskCreateRequest, TaskLandScanRequest, TaskReply, TaskState,
    TaskUpdateRequest,
};
use agent_source::CommitMessage;

use crate::cli::task_route::{call_task_op, clean_line};

use super::land_check::{LandCheckLanded, LandCheckLeft, LandContext, PlannedLanding, ScanStart};
use super::short_sha;

/// A task landed during Phase 5: its id, parent, and target hosts.
struct LandedItem {
    id: String,
    parent_id: String,
    target_hosts: Vec<String>,
}

/// Outcome returned by [`LandWriter::execute`].
pub(super) struct LandExecutionResult {
    pub scan_recorded: bool,
    pub recorded_on: String,
    pub untracked_lines: Vec<String>,
}

/// Executes Phase 5 landing writes, untracked-commit recording, and scan-tip
/// advancement for one `land-check` run.
pub(super) struct LandWriter<'a, 'b> {
    pub land: &'a LandContext<'a>,
    pub landed: &'b mut Vec<LandCheckLanded>,
    pub left: &'b mut Vec<LandCheckLeft>,
    pub transient_failure: bool,
}

impl LandWriter<'_, '_> {
    /// Executes every planned landing, records untracked commits on a shared
    /// parent or batch record when safe, and advances the scanned tip.
    pub(super) fn execute(
        &mut self,
        mut plan: Vec<PlannedLanding>,
        untracked: &[&CommitMessage],
        start: &ScanStart,
        commits: &[CommitMessage],
    ) -> LandExecutionResult {
        let mut scan_recorded = false;
        let mut landed_items: Vec<LandedItem> = Vec::new();
        let mut recorded_on = String::new();
        let mut untracked_withheld = false;

        let last = plan.pop();
        for p in plan {
            match self.land_one(p, false) {
                Ok((x, _)) => landed_items.push(x),
                Err(t) => self.transient_failure |= t,
            }
        }

        let untracked_lines: Vec<String> = untracked
            .iter()
            .map(|c| format!("{} {}", short_sha(&c.id, 12), clean_line(&c.subject)))
            .collect();
        let range_label = format!(
            "{}..{}",
            match start {
                ScanStart::From(x) => short_sha(x, 12),
                _ => commits
                    .last()
                    .map(|c| format!("{}^", short_sha(&c.id, 12)))
                    .unwrap_or_default(),
            },
            short_sha(&self.land.tip, 12)
        );

        // The last landing carries the tip only when no untracked commits wait
        // to be recorded; otherwise their note or record goes in after every
        // landing, and the tip with it (or by LandScan), so a landing that fails
        // for now never leaves a note a rerun would write again.
        if let Some(p) = last {
            let record_scan = !self.transient_failure && untracked.is_empty();
            match self.land_one(p, record_scan) {
                Ok((x, carried)) => {
                    landed_items.push(x);
                    scan_recorded = carried;
                }
                Err(t) => self.transient_failure |= t,
            }
        }

        let parent_for_note = if untracked.is_empty() {
            None
        } else {
            shared_parent(&landed_items)
        };
        if let Some(parent) = &parent_for_note {
            if self.transient_failure {
                untracked_withheld = true;
            } else if self.note_untracked_on_parent(parent, &range_label, &untracked_lines) {
                recorded_on = parent.clone();
            }
        }

        let needs_record = !untracked.is_empty() && parent_for_note.is_none();
        if needs_record && self.transient_failure {
            untracked_withheld = true;
        } else if needs_record
            && let Some((id, carried)) = self.record_untracked_batch(
                &landed_items,
                untracked,
                &untracked_lines,
                &range_label,
            )
        {
            scan_recorded = carried;
            recorded_on = id;
        }

        // No write carried the tip (nothing to land, or the last landing was
        // refused for good): it still moves once the untracked commits are
        // recorded (L8).
        if !scan_recorded
            && !self.transient_failure
            && (untracked.is_empty() || !recorded_on.is_empty())
            && !self.land.tip.is_empty()
            && self.land.old_tip.as_deref().map(str::trim) != Some(self.land.tip.as_str())
        {
            scan_recorded = self.record_scan_tip();
        }
        if untracked_withheld {
            let _ = writeln!(
                self.land.ctx.err(),
                "land-check: {} untracked commit(s) not recorded: a write failed and may succeed on a rerun",
                untracked.len()
            );
        }

        LandExecutionResult {
            scan_recorded,
            recorded_on,
            untracked_lines,
        }
    }

    /// Lands `p`: `Ok` also says whether it carried the scanned tip; `Err(true)`
    /// is a failure a rerun could fix.
    fn land_one(
        &mut self,
        p: PlannedLanding,
        record_scan: bool,
    ) -> Result<(LandedItem, bool), bool> {
        let mut req = p.req;
        let record_scan = record_scan && p.source.trim().eq_ignore_ascii_case(self.land.source);
        if record_scan && let Some(lc) = req.land_check.as_mut() {
            lc.scan_source = self.land.source.to_string();
            lc.previous_tip = self.land.old_tip.clone().unwrap_or_default();
        }
        let kind = req
            .land_check
            .as_ref()
            .map(|lc| lc.match_kind.clone())
            .unwrap_or_default();
        let landed_rev = req
            .land_check
            .as_ref()
            .map(|lc| lc.landed_revision.clone())
            .unwrap_or_default();
        match call_task_op(
            self.land.ctx,
            self.land.store,
            Some(&p.id),
            TaskAction::Update(Box::new(req)),
            None,
        ) {
            Ok(TaskReply::Item(it)) => {
                self.landed.push(LandCheckLanded {
                    id: it.id.clone(),
                    revision: p.revision,
                    match_kind: kind,
                    landed_revision: landed_rev,
                    version: it.version,
                });
                Ok((
                    LandedItem {
                        id: it.id,
                        parent_id: p.parent_id,
                        target_hosts: p.target_hosts,
                    },
                    record_scan,
                ))
            }
            Ok(other) => {
                self.left.push(LandCheckLeft {
                    id: p.id,
                    revision: p.revision,
                    reason: format!("unexpected task update reply: {other:?}"),
                });
                Err(true)
            }
            Err(e) => {
                let transient = land_write_is_transient(&e, &p.id);
                self.left.push(LandCheckLeft {
                    id: p.id,
                    revision: p.revision,
                    reason: format!("{e:#}"),
                });
                Err(transient)
            }
        }
    }

    fn note_untracked_on_parent(
        &mut self,
        parent: &str,
        range_label: &str,
        untracked_lines: &[String],
    ) -> bool {
        let note = format!(
            "landed with {} {range_label}: {} untracked commit(s): {}",
            self.land.source,
            untracked_lines.len(),
            join_capped(
                untracked_lines,
                "; ",
                agent_store::task_items::MAX_RESOLUTION_CHARS - 80
            )
        );
        match call_task_op(
            self.land.ctx,
            self.land.store,
            Some(parent),
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: parent.to_string(),
                note,
                ..Default::default()
            })),
            None,
        ) {
            Ok(_) => true,
            Err(e) => {
                self.transient_failure |= land_write_is_transient(&e, parent);
                self.left.push(LandCheckLeft {
                    id: parent.to_string(),
                    revision: String::new(),
                    reason: format!("noting untracked commits: {e:#}"),
                });
                false
            }
        }
    }

    fn record_untracked_batch(
        &mut self,
        landed_items: &[LandedItem],
        untracked: &[&CommitMessage],
        untracked_lines: &[String],
        range_label: &str,
    ) -> Option<(String, bool)> {
        let mut targets: Vec<String> = Vec::new();
        for item in landed_items {
            for h in &item.target_hosts {
                if !targets.iter().any(|x| x.eq_ignore_ascii_case(h)) {
                    targets.push(h.clone());
                }
            }
        }
        let landed_ids: Vec<String> = landed_items.iter().map(|i| i.id.clone()).collect();
        let subjects: Vec<String> = untracked.iter().map(|c| clean_line(&c.subject)).collect();
        let mut resolution = format!(
            "Landed {} untracked commit(s): {}",
            subjects.len(),
            join_capped(
                &subjects,
                "; ",
                agent_store::task_items::MAX_RESOLUTION_CHARS - 200
            )
        );
        if !landed_ids.is_empty() {
            resolution.push_str(&format!("; with {}", landed_ids.join(", ")));
        }
        let mut note_lines = untracked_lines.to_vec();
        if !landed_ids.is_empty() {
            note_lines.push(format!("landed in the same run: {}", landed_ids.join(", ")));
        }
        let created = call_task_op(
            self.land.ctx,
            self.land.store,
            None,
            TaskAction::Create(TaskCreateRequest {
                title: format!("Landed batch {} {range_label}", self.land.source),
                source: self.land.source.to_string(),
                target_hosts: targets,
                ..Default::default()
            }),
            None,
        );
        match created {
            Ok(TaskReply::Item(rec)) => {
                let mut req = self.land.build_land_request(
                    &rec.id,
                    Some(rec.version),
                    LAND_MATCH_RECORD,
                    &self.land.tip,
                    cap_text(&resolution, agent_store::task_items::MAX_RESOLUTION_CHARS),
                    "",
                );
                req.note = note_lines.join("\n");
                match self.land_one(
                    PlannedLanding {
                        id: rec.id.clone(),
                        revision: self.land.tip.clone(),
                        req,
                        source: self.land.source.to_string(),
                        parent_id: String::new(),
                        target_hosts: Vec::new(),
                        head: String::new(),
                        matched: Vec::new(),
                    },
                    true,
                ) {
                    Ok((_, carried)) => Some((rec.id, carried)),
                    Err(t) => {
                        self.transient_failure |= t;
                        // Cancel the record its landing left open, so no
                        // stray open batch record stays behind.
                        if let Err(e) = call_task_op(
                            self.land.ctx,
                            self.land.store,
                            Some(&rec.id),
                            TaskAction::Update(Box::new(TaskUpdateRequest {
                                id: rec.id.clone(),
                                state: Some(TaskState::Cancelled),
                                resolution: Some(
                                    "the batch record's landing failed; the next land-check run records these commits"
                                        .into(),
                                ),
                                ..Default::default()
                            })),
                            None,
                        ) {
                            self.left.push(LandCheckLeft {
                                id: rec.id.clone(),
                                revision: self.land.tip.clone(),
                                reason: format!(
                                    "cancelling the batch record its landing left open: {e:#}"
                                ),
                            });
                        }
                        None
                    }
                }
            }
            Ok(other) => {
                self.left.push(LandCheckLeft {
                    id: "(batch record)".into(),
                    revision: self.land.tip.clone(),
                    reason: format!("unexpected task create reply: {other:?}"),
                });
                None
            }
            Err(e) => {
                self.left.push(LandCheckLeft {
                    id: "(batch record)".into(),
                    revision: self.land.tip.clone(),
                    reason: format!("creating the batch record: {e:#}"),
                });
                None
            }
        }
    }

    fn record_scan_tip(&mut self) -> bool {
        match call_task_op(
            self.land.ctx,
            self.land.store,
            None,
            TaskAction::LandScan(TaskLandScanRequest {
                source: self.land.source.to_string(),
                published_tip: self.land.tip.clone(),
                source_url: self.land.checkout_url.clone(),
                previous_tip: self.land.old_tip.clone().unwrap_or_default(),
            }),
            None,
        ) {
            Ok(_) => true,
            Err(e) => {
                self.left.push(LandCheckLeft {
                    id: "(scan tip)".into(),
                    revision: self.land.tip.clone(),
                    reason: format!("recording the scanned tip: {e:#}"),
                });
                false
            }
        }
    }
}

/// The parent every landed task shares, when there is one: untracked commits
/// then go in a note on it.
fn shared_parent(items: &[LandedItem]) -> Option<String> {
    let mut parents = items.iter().map(|i| i.parent_id.as_str());
    let first = parents.next()?;
    if first.is_empty() || !parents.all(|p| p == first) {
        return None;
    }
    Some(first.to_string())
}

/// Whether a failed write may succeed on a rerun (the store was unavailable,
/// or the item changed under the run) rather than being refused for good.
/// Anything else, unknown errors included, may succeed on a rerun: only the
/// store's typed refusal, or `id` not existing, is permanent.
pub(super) fn land_write_is_transient(e: &anyhow::Error, id: &str) -> bool {
    !(agent_bus::is_refused(e) || crate::cli::task_route::is_task_not_found(e, id))
}

/// Lines joined under `max` characters, ending with "… and N more" when
/// they don't all fit.
fn join_capped(lines: &[String], sep: &str, max: usize) -> String {
    let mut out = String::new();
    for (i, line) in lines.iter().enumerate() {
        let piece = if i == 0 {
            line.clone()
        } else {
            format!("{sep}{line}")
        };
        let rest = lines.len() - i - 1;
        let tail = if rest > 0 {
            format!("{sep}… and {rest} more").chars().count()
        } else {
            0
        };
        if out.chars().count() + piece.chars().count() + tail > max {
            if !out.is_empty() {
                out.push_str(sep);
            }
            out.push_str(&format!("… and {} more", lines.len() - i));
            return out;
        }
        out.push_str(&piece);
    }
    out
}

/// A commit's resolution: its body without trailers, else its subject,
/// capped at what the store keeps.
pub(super) fn commit_resolution(c: &CommitMessage) -> String {
    let text = if c.body.trim().is_empty() {
        c.subject.trim()
    } else {
        c.body.trim()
    };
    cap_text(text, agent_store::task_items::MAX_RESOLUTION_CHARS)
}

fn cap_text(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}
