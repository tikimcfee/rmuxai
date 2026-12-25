//! Host install recording, install-skip notes, check evaluation, and batch child check propagation.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use rusqlite::params;

use crate::gotime::Time;
use crate::sqlite::{Store, query_all};
use crate::tree::time_nanos;

use super::schema::{
    TASK_NOTE_COLUMNS, TASK_REF_COLUMNS, check_schema_version_tx, scan_task_note, scan_task_ref,
};
use super::tx_ops::{add_note_tx, conflict_error, list_installs_tx, require_item_tx};
use super::types::{
    BatchChildGreenInput, NewTaskNote, RegisteredCheck, TaskCheckInput, TaskItemRow, TaskRefRow,
};

/// Parameters for recording a host install inside a write transaction.
struct InstallRecord<'a> {
    item_id: &'a str,
    host: &'a str,
    build_revision: &'a str,
    source: &'a str,
    author: &'a str,
    checked_on: &'a str,
    expected_landed_revision: Option<&'a str>,
}

/// Result of evaluating a check run against a task item and its head refs.
struct CheckEvaluation<'a> {
    matching_ref: Option<&'a TaskRefRow>,
    failures: Vec<String>,
}

impl<'a> CheckEvaluation<'a> {
    fn evaluate<'c>(
        item: &TaskItemRow,
        head_refs: &'a [TaskRefRow],
        input: &TaskCheckInput,
        check_for_source: impl Fn(&str) -> Option<RegisteredCheck<'c>>,
    ) -> Self {
        let item_source = item.source.trim();
        let matching_ref = (!item_source.is_empty())
            .then(|| {
                head_refs
                    .iter()
                    .find(|r| r.source.eq_ignore_ascii_case(item_source))
            })
            .flatten();

        let mut failures = Vec::new();
        if item_source.is_empty() {
            failures.push(
                "task has no source set (set --source before running a registered check)"
                    .to_string(),
            );
        } else {
            match check_for_source(item_source) {
                None => {
                    failures.push(format!(
                        "no registered check for source {item_source:?} (promote a script with `agent run --promote <file> --as <name>` and register it with `agent task config checks set {item_source} <name>` on the store host)"
                    ));
                }
                Some(expected) => {
                    if input.promoted_script.is_empty() {
                        failures.push(format!(
                            "job ran plain script {:?}, not registered promoted check {:?} for source {item_source:?}",
                            input.script, expected.name
                        ));
                    } else if input.promoted_script != expected.name {
                        failures.push(format!(
                            "promoted script {:?} does not match registered check {:?} for source {item_source:?}",
                            input.promoted_script, expected.name
                        ));
                    } else if !expected.sha256.is_empty()
                        && !input.sha256.eq_ignore_ascii_case(expected.sha256)
                    {
                        let got: String = input.sha256.chars().take(12).collect();
                        let want: String = expected.sha256.chars().take(12).collect();
                        failures.push(format!(
                            "promoted script {:?} sha256 {got:?} does not match pinned sha256 {want:?} for source {item_source:?}",
                            input.promoted_script
                        ));
                    }
                }
            }
        }

        if input.not_run {
            failures.push("job did not run".to_string());
        } else {
            match input.exit_code {
                Some(0) => {}
                Some(code) => failures.push(format!("exit code {code}")),
                None => failures.push("exit code unknown".to_string()),
            }
        }
        match input.local_changes {
            0 => {}
            1 => failures.push("local changes present or revision changed".to_string()),
            _ => failures.push("no source directory sampled".to_string()),
        }
        if !item_source.is_empty() {
            match matching_ref {
                None => {
                    if head_refs.is_empty() {
                        if input.source.is_empty() {
                            failures.push(format!(
                                "task has no head revision for source {item_source:?}"
                            ));
                        } else {
                            failures.push(format!(
                                "task has no head revision for source {item_source:?} (check ran in source {:?})",
                                input.source
                            ));
                        }
                    } else {
                        let seen_refs: Vec<&str> =
                            head_refs.iter().map(|r| r.source.as_str()).collect();
                        if input.source.is_empty() {
                            failures.push(format!(
                                "task has no head revision for source {item_source:?} (head revisions present for: {})",
                                seen_refs.join(", ")
                            ));
                        } else {
                            failures.push(format!(
                                "task has no head revision for source {item_source:?} (head revisions present for: {}; check ran in source {:?})",
                                seen_refs.join(", "),
                                input.source
                            ));
                        }
                    }
                }
                Some(r) => {
                    if input.revision.is_empty() {
                        failures.push("no revision recorded".to_string());
                    } else if !input.revision.eq_ignore_ascii_case(&r.revision) {
                        let got: String = input.revision.chars().take(12).collect();
                        let want: String = r.revision.chars().take(12).collect();
                        if !input.source.is_empty()
                            && !input.source.eq_ignore_ascii_case(item_source)
                        {
                            failures.push(format!(
                                "revision {got} (from source {:?}) does not match head revision {want} for source {item_source:?}",
                                input.source
                            ));
                        } else {
                            failures.push(format!(
                                "revision {got} does not match head revision {want} for source {item_source:?}"
                            ));
                        }
                    }
                }
            }
        }
        if matches!(item.state.as_str(), "done" | "cancelled") {
            failures.push(format!(
                "task is {} (reopen it to check it again)",
                item.state
            ));
        }

        Self {
            matching_ref,
            failures,
        }
    }

    fn passed(&self) -> bool {
        self.failures.is_empty()
    }

    fn reason(&self) -> String {
        self.failures.join("; ")
    }
}

fn check_note_meta(
    input: &TaskCheckInput,
    job_ref: &str,
    passed: bool,
) -> BTreeMap<String, serde_json::Value> {
    let mut meta = BTreeMap::new();
    meta.insert("job_id".into(), serde_json::json!(input.job_id));
    meta.insert("job_host".into(), serde_json::json!(input.job_host));
    meta.insert("job_ref".into(), serde_json::json!(job_ref));
    meta.insert("script".into(), serde_json::json!(input.script));
    if !input.promoted_script.is_empty() {
        meta.insert(
            "promoted_script".into(),
            serde_json::json!(input.promoted_script),
        );
    }
    meta.insert("sha256".into(), serde_json::json!(input.sha256));
    meta.insert("cwd".into(), serde_json::json!(input.cwd));
    if !input.source_dir.is_empty() {
        meta.insert("source_dir".into(), serde_json::json!(input.source_dir));
    }
    if !input.source.is_empty() {
        meta.insert("source".into(), serde_json::json!(input.source));
    }
    if !input.revision.is_empty() {
        meta.insert("revision".into(), serde_json::json!(input.revision));
    }
    meta.insert(
        "local_changes".into(),
        serde_json::json!(input.local_changes),
    );
    if let Some(code) = input.exit_code {
        meta.insert("exit_code".into(), serde_json::json!(code));
    }
    meta.insert("not_run".into(), serde_json::json!(input.not_run));
    meta.insert("passed".into(), serde_json::json!(passed));
    meta
}

impl Store {
    /// Upserts a host install row in `task_installs`. Refuses any `host` not
    /// in `target_hosts`, inserts under the matching `target_hosts` spelling,
    /// records `checked_on` in the note's metadata, and transitions
    /// `landed -> installed` once every target host has an install row.
    pub fn record_task_install(
        &self,
        item_id: &str,
        host: &str,
        build_revision: &str,
        source: &str,
        author: &str,
        checked_on: &str,
    ) -> Result<TaskItemRow> {
        self.record_task_install_inner(&InstallRecord {
            item_id,
            host,
            build_revision,
            source,
            author,
            checked_on,
            expected_landed_revision: None,
        })
    }

    /// Like [`Self::record_task_install`], but atomically verifies inside the
    /// write transaction that `item.effective_landed_revision()` still equals
    /// `expected_landed_revision` (closing any TOCTOU window after checkout
    /// containment verification).
    #[allow(clippy::too_many_arguments)]
    pub fn record_task_install_checked(
        &self,
        item_id: &str,
        host: &str,
        build_revision: &str,
        source: &str,
        author: &str,
        checked_on: &str,
        expected_landed_revision: &str,
    ) -> Result<TaskItemRow> {
        self.record_task_install_inner(&InstallRecord {
            item_id,
            host,
            build_revision,
            source,
            author,
            checked_on,
            expected_landed_revision: Some(expected_landed_revision),
        })
    }

    fn record_task_install_inner(&self, rec: &InstallRecord<'_>) -> Result<TaskItemRow> {
        if rec.checked_on.trim().is_empty() {
            bail!("recording an install requires a non-empty checked_on host");
        }
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, rec.item_id)?;
            let item_id = item.id.as_str();
            if item.state != "done" || item.landed_rev.trim().is_empty() {
                bail!(
                    "cannot record install on {item_id}: it is {} without a landing (installs are recorded on done tasks that land-check stamped with landed_rev)",
                    item.state
                );
            }
            if let Some(expected_rev) = rec.expected_landed_revision
                && !item.landed_rev.trim().eq_ignore_ascii_case(expected_rev)
            {
                bail!(
                    "cannot record install on {item_id}: landed revision changed concurrently (expected {:?}, store has {:?})",
                    expected_rev,
                    item.landed_rev,
                );
            }
            let Some(canonical_target) = item
                .target_hosts
                .iter()
                .find(|h| h.eq_ignore_ascii_case(rec.host))
                .cloned()
            else {
                bail!(
                    "cannot record install for host {:?} on {item_id}: not in target_hosts {:?}",
                    rec.host,
                    item.target_hosts
                );
            };
            let now = Time::now();
            let now_str = time_nanos(&now);
            // Collapse any prior case-variant row so (item_id, host) never duplicates by case.
            tx.execute(
                "DELETE FROM task_installs WHERE item_id = ? AND lower(host) = lower(?) AND host <> ?",
                params![item_id, &canonical_target, &canonical_target],
            )
            .with_context(|| format!("deduplicating install rows for {item_id} on {canonical_target}"))?;
            tx.execute(
                "INSERT INTO task_installs (item_id, host, build_revision, installed_at, source)
                 VALUES (?, ?, ?, ?, ?)
                 ON CONFLICT(item_id, host) DO UPDATE SET
                     build_revision = excluded.build_revision,
                     installed_at = excluded.installed_at,
                     source = excluded.source",
                params![item_id, &canonical_target, rec.build_revision, now_str, rec.source],
            )
            .with_context(|| format!("recording install for {item_id} on {canonical_target}"))?;

            let installs = list_installs_tx(tx, item_id)?;
            // The install badge is part of the item: bump its version so views
            // re-read it (schema v3: no state moves).
            tx.execute(
                "UPDATE task_items SET updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
                params![now_str, item_id, item.version],
            )
            .with_context(|| format!("updating task {item_id} after install"))?;

            let mut meta = BTreeMap::new();
            meta.insert("host".into(), serde_json::json!(&canonical_target));
            meta.insert("build_revision".into(), serde_json::json!(rec.build_revision));
            meta.insert("source".into(), serde_json::json!(rec.source));
            meta.insert("checked_on".into(), serde_json::json!(rec.checked_on));
            add_note_tx(
                tx,
                item_id,
                &NewTaskNote {
                    kind: "note".into(),
                    author: rec.author.to_string(),
                    body: format!(
                        "installed {} on {canonical_target} ({})",
                        rec.build_revision, rec.source
                    ),
                    meta,
                },
                now,
            )?;
            let mut updated = require_item_tx(tx, item_id)?;
            updated.installed_hosts = installs.into_iter().map(|i| i.host).collect();
            Ok(updated)
        })
    }

    /// Records a deduplicated install-check skip note for a still-waiting
    /// target host on a landed (done, `landed_rev` set) task. Returns
    /// `Ok(true)` when a new note was recorded, or `Ok(false)` when the item is
    /// no longer landed, the host is already installed (or not a target), or
    /// the latest skip note for that host already carried the exact same
    /// `reason`.
    pub fn record_task_install_skip(
        &self,
        item_id: &str,
        host: &str,
        reason: &str,
        author: &str,
    ) -> Result<bool> {
        let host = host.trim();
        let reason = reason.trim();
        if host.is_empty() || reason.is_empty() {
            return Ok(false);
        }
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, item_id)?;
            let item_id = item.id.as_str();
            if item.state != "done" || item.landed_rev.trim().is_empty() {
                return Ok(false);
            }
            let Some(target_host) = item
                .target_hosts
                .iter()
                .find(|h| h.eq_ignore_ascii_case(host))
                .cloned()
            else {
                return Ok(false);
            };
            let installs = list_installs_tx(tx, item_id)?;
            if installs
                .iter()
                .any(|ins| ins.host.eq_ignore_ascii_case(&target_host))
            {
                return Ok(false);
            }
            let existing_notes = query_all(
                tx,
                &format!(
                    "SELECT {TASK_NOTE_COLUMNS} FROM task_notes WHERE item_id = ? ORDER BY id DESC"
                ),
                [item_id],
                scan_task_note,
            )
            .with_context(|| format!("reading notes for {item_id}"))?;
            for note in existing_notes {
                let Some(skip_host) = note.meta.get("install_skip_host").and_then(|v| v.as_str())
                else {
                    continue;
                };
                if skip_host.eq_ignore_ascii_case(&target_host) {
                    if note
                        .meta
                        .get("install_skip_reason")
                        .and_then(|v| v.as_str())
                        == Some(reason)
                    {
                        return Ok(false);
                    }
                    break;
                }
            }
            let now = Time::now();
            let mut meta = BTreeMap::new();
            meta.insert("install_skip_host".into(), serde_json::json!(target_host));
            meta.insert("install_skip_reason".into(), serde_json::json!(reason));
            add_note_tx(
                tx,
                item_id,
                &NewTaskNote {
                    kind: "note".into(),
                    author: author.to_string(),
                    body: format!("install check skipped for {target_host}: {reason}"),
                    meta,
                },
                now,
            )?;
            Ok(true)
        })
    }

    /// Records an `agent run --task` job check inside one transaction.
    ///
    /// Stamps `check_rev` iff ALL of these hold:
    /// - `item.source` is non-empty
    /// - `!input.not_run`
    /// - `input.exit_code == Some(0)`
    /// - `input.local_changes == 0`
    /// - `!input.revision.is_empty()` and equals the head ref whose source matches `item.source`
    /// - the job ran a promoted script by name (`!input.promoted_script.is_empty()`)
    ///   equal to the registered check configured for `item.source` (and matching its
    ///   pinned `sha256` when configured)
    /// - `item.state` is not `done` or `cancelled`
    ///
    /// Otherwise appends a `check` note with the evidence (including script name
    /// and sha256) and leaves `check_rev` untouched. Returns
    /// `(item, passed, reason)`.
    pub fn record_task_check<'a>(
        &self,
        input: &TaskCheckInput,
        check_for_source: impl Fn(&str) -> Option<RegisteredCheck<'a>>,
    ) -> Result<(TaskItemRow, bool, String)> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, &input.item_id)?;
            if let Some(v) = input.expected_version
                && item.version != v
            {
                return Err(conflict_error(tx, &item, v).into());
            }
            let head_refs = query_all(
                tx,
                &format!(
                    "SELECT {TASK_REF_COLUMNS} FROM task_refs WHERE item_id = ? AND is_head = 1 ORDER BY id DESC"
                ),
                [&input.item_id],
                scan_task_ref,
            )
            .with_context(|| format!("reading head refs for task {}", input.item_id))?;

            let eval = CheckEvaluation::evaluate(&item, &head_refs, input, check_for_source);
            let passed = eval.passed();
            let reason = eval.reason();
            let job_ref = format!("{}:{}", input.job_host, input.job_id);
            let now = Time::now();
            let now_str = time_nanos(&now);
            let mut meta = check_note_meta(input, &job_ref, passed);

            let short_sha256: String = input.sha256.chars().take(12).collect();
            let script_desc = if !input.promoted_script.is_empty() {
                format!("promoted {} sha256={short_sha256}", input.promoted_script)
            } else {
                format!("{} sha256={short_sha256}", input.script)
            };

            let body = if passed {
                let checked_revision = eval
                    .matching_ref
                    .map(|r| r.revision.as_str())
                    .unwrap_or(input.revision.as_str());
                let n = tx
                    .execute(
                        "UPDATE task_items SET check_rev = ?, updated_at = ?, last_evidence_at = ?, check_runs = check_runs + 1, version = version + 1 WHERE id = ? AND version = ?",
                        params![checked_revision, now_str, now_str, item.id, item.version],
                    )
                    .with_context(|| format!("stamping the check badge on {}", item.id))?;
                if n != 1 {
                    bail!("check conflict on {}: item was modified concurrently", item.id);
                }
                meta.insert("check_rev".into(), serde_json::json!(checked_revision));
                let short_rev: String = checked_revision.chars().take(12).collect();
                format!(
                    "check passed (job {job_ref}, {script_desc}, revision {short_rev}, no local changes)"
                )
            } else {
                tx.execute(
                    "UPDATE task_items SET last_evidence_at = ?, check_runs = check_runs + 1 WHERE id = ?",
                    params![now_str, item.id],
                )
                .with_context(|| format!("counting check run on {}", item.id))?;
                meta.insert("reason".into(), serde_json::json!(reason));
                format!("check did not pass (job {job_ref}, {script_desc}): {reason}")
            };

            add_note_tx(
                tx,
                &item.id,
                &NewTaskNote {
                    kind: "check".into(),
                    author: input.author.clone(),
                    body,
                    meta,
                },
                now,
            )?;

            let updated = require_item_tx(tx, &item.id)?;
            Ok((updated, passed, reason))
        })
    }

    /// Stamps the check badge (`check_rev`) on a direct child of
    /// `input.batch_parent` citing the parent batch task's passing recorded
    /// check job (schema v3: no state moves).
    ///
    /// Re-verifies inside the write transaction that the child is still open,
    /// active or blocked, still has `parent_id == input.batch_parent`, matches
    /// `input.expected_source`, and still has head revision
    /// `input.expected_revision`. Returns `Ok(Err(reason))` without mutating
    /// when a precondition no longer holds (e.g. concurrent edit), or
    /// `Ok(Ok(updated))` when stamped.
    pub fn record_batch_child_check(
        &self,
        input: &BatchChildGreenInput,
    ) -> Result<std::result::Result<TaskItemRow, String>> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, &input.child_id)?;
            if item.parent_id != input.batch_parent {
                return Ok(Err(format!(
                    "parent_id is {:?}, not {:?}",
                    item.parent_id, input.batch_parent
                )));
            }
            if matches!(item.state.as_str(), "done" | "cancelled") {
                return Ok(Err(format!("state is {}", item.state)));
            }
            let item_source = item.source.trim();
            if item_source.is_empty()
                || !item_source.eq_ignore_ascii_case(input.expected_source.trim())
            {
                return Ok(Err(format!(
                    "source is {item_source:?}, not {:?}",
                    input.expected_source
                )));
            }
            let head_refs = query_all(
                tx,
                &format!(
                    "SELECT {TASK_REF_COLUMNS} FROM task_refs WHERE item_id = ? AND is_head = 1 ORDER BY id DESC"
                ),
                [&input.child_id],
                scan_task_ref,
            )
            .with_context(|| format!("reading head refs for batch child {}", input.child_id))?;
            let Some(head) = head_refs
                .iter()
                .find(|r| r.source.eq_ignore_ascii_case(item_source))
            else {
                return Ok(Err(format!(
                    "no head revision ref for source {item_source:?}"
                )));
            };
            if !head.revision.eq_ignore_ascii_case(&input.expected_revision) {
                let got: String = head.revision.chars().take(12).collect();
                let want: String = input.expected_revision.chars().take(12).collect();
                return Ok(Err(format!(
                    "head revision changed to {got} (expected {want})"
                )));
            }

            let now = Time::now();
            let now_str = time_nanos(&now);
            let changed = tx
                .execute(
                    "UPDATE task_items SET check_rev = ?, updated_at = ?, last_evidence_at = ?, check_runs = check_runs + 1, version = version + 1 WHERE id = ? AND version = ?",
                    params![head.revision, now_str, now_str, item.id, item.version],
                )
                .with_context(|| format!("stamping the check badge on batch child {}", item.id))?;
            if changed == 0 {
                return Ok(Err("concurrent state/version change".to_string()));
            }

            let mut meta = BTreeMap::new();
            meta.insert("batch_parent".into(), serde_json::json!(input.batch_parent));
            meta.insert(
                "batch_revision".into(),
                serde_json::json!(input.batch_revision),
            );
            meta.insert("check_rev".into(), serde_json::json!(head.revision));
            meta.insert("passed".into(), serde_json::json!(true));
            if !input.job_ref.is_empty() {
                meta.insert("job_ref".into(), serde_json::json!(input.job_ref));
            }
            if let Some(jid) = input.job_id {
                meta.insert("job_id".into(), serde_json::json!(jid));
            }
            if !input.job_host.is_empty() {
                meta.insert("job_host".into(), serde_json::json!(input.job_host));
            }
            if !input.script.is_empty() {
                meta.insert("script".into(), serde_json::json!(input.script));
            }
            if !input.promoted_script.is_empty() {
                meta.insert(
                    "promoted_script".into(),
                    serde_json::json!(input.promoted_script),
                );
            }
            if !input.sha256.is_empty() {
                meta.insert("sha256".into(), serde_json::json!(input.sha256));
            }

            let short_parent: String = input.batch_revision.chars().take(12).collect();
            let short_child: String = head.revision.chars().take(12).collect();
            let short_sha256: String = input.sha256.chars().take(12).collect();
            let script_desc = if !input.promoted_script.is_empty() {
                if short_sha256.is_empty() {
                    format!("promoted {}", input.promoted_script)
                } else {
                    format!("promoted {} sha256={short_sha256}", input.promoted_script)
                }
            } else if !input.script.is_empty() {
                if short_sha256.is_empty() {
                    input.script.clone()
                } else {
                    format!("{} sha256={short_sha256}", input.script)
                }
            } else {
                String::new()
            };
            let mut details = Vec::new();
            if !input.job_ref.is_empty() {
                details.push(format!("job {}", input.job_ref));
            }
            if !script_desc.is_empty() {
                details.push(script_desc);
            }
            if !short_parent.is_empty() {
                details.push(format!("parent revision {short_parent}"));
            }
            details.push(format!("child revision {short_child} is ancestor"));
            let mut body = format!(
                "batch check passed via {} ({})",
                input.batch_parent,
                details.join(", "),
            );
            if !input.extra_note.trim().is_empty() {
                body.push_str(": ");
                body.push_str(input.extra_note.trim());
            }

            add_note_tx(
                tx,
                &input.child_id,
                &NewTaskNote {
                    kind: "check".into(),
                    author: input.author.clone(),
                    body,
                    meta,
                },
                now,
            )?;

            let updated = require_item_tx(tx, &input.child_id)?;
            Ok(Ok(updated))
        })
    }
}
