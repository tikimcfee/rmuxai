//! Transaction-scoped primitives for items, links, deps, refs, artifacts, notes, and report settlement.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, params};

use crate::gotime::Time;
use crate::sqlite::{int, query_all, query_one, text};
use crate::tree::time_nanos;

use super::meta::get_meta_key;
use super::schema::{
    TASK_INSTALL_COLUMNS, TASK_ITEM_COLUMNS, TASK_REF_COLUMNS, scan_task_install, scan_task_item,
    scan_task_link, scan_task_ref,
};
use super::types::{
    MAX_RESOLUTION_CHARS, NewTaskArtifact, NewTaskNote, NewTaskRef, TaskInstallRow, TaskItemRow,
    TaskLinkRow, TaskRefRow, TaskUpdateConflictError, cap_chars, parse_task_id, short12,
};

/// Bumps `id`'s version and `updated_at` for a change outside its own row
/// (a link to or from it), so version-gated views refresh.
pub(crate) fn bump_item_tx(tx: &Connection, id: &str, now: Time) -> Result<()> {
    tx.execute(
        "UPDATE task_items SET version = version + 1, updated_at = ? WHERE id = ?",
        params![time_nanos(&now), id],
    )
    .with_context(|| format!("bumping task {id} for a link change"))?;
    Ok(())
}

/// Reads one item by id with its links.
pub(super) fn get_item_tx(tx: &Connection, id: &str) -> Result<Option<TaskItemRow>> {
    let row = query_one(
        tx,
        &format!("SELECT {TASK_ITEM_COLUMNS} FROM task_items WHERE id = ?"),
        [id],
        scan_task_item,
    )
    .with_context(|| format!("reading task {id}"))?;
    let Some(mut row) = row else {
        return Ok(None);
    };
    row.links = list_links_tx(tx, &row.id)?;
    Ok(Some(row))
}

pub(crate) fn require_item_tx(tx: &Connection, id: &str) -> Result<TaskItemRow> {
    get_item_tx(tx, id)?.ok_or_else(|| anyhow!("task {id:?} not found"))
}

/// Every link naming `id`, either end.
pub(super) fn list_links_tx(tx: &Connection, id: &str) -> Result<Vec<TaskLinkRow>> {
    query_all(
        tx,
        "SELECT task_id, report_id, kind, created_at FROM task_links
         WHERE task_id = ?1 OR report_id = ?1
         ORDER BY created_at, task_id, report_id, kind",
        [id],
        scan_task_link,
    )
    .with_context(|| format!("reading links of {id}"))
}

/// Adds a `resolves` (task -> report) or `duplicate` (report -> report) link.
/// The far end must be a report (design S0 §6); an existing link is kept.
/// Returns the report's id and whether the link is new.
pub fn add_link_tx(
    tx: &Connection,
    task_id: &str,
    report_id: &str,
    kind: &str,
    now: Time,
) -> Result<(String, bool)> {
    let report = require_item_tx(tx, report_id)?;
    if !report.is_report() {
        bail!(
            "{} is not a report: {} links only to a report (kind=report)",
            report.id,
            if kind == "duplicate" {
                "--dup"
            } else {
                "--resolves"
            }
        );
    }
    if report.id == task_id {
        bail!("{task_id} cannot link to itself");
    }
    let n = tx
        .execute(
            "INSERT OR IGNORE INTO task_links (task_id, report_id, kind, created_at) VALUES (?, ?, ?, ?)",
            params![task_id, report.id, kind, time_nanos(&now)],
        )
        .with_context(|| format!("linking {task_id} {kind} {}", report.id))?;
    Ok((report.id, n == 1))
}

/// Removes a link; refuses one that does not exist.
pub fn remove_link_tx(
    tx: &Connection,
    task_id: &str,
    report_id: &str,
    kind: &str,
) -> Result<String> {
    let n = tx
        .execute(
            "DELETE FROM task_links WHERE task_id = ? AND report_id = ? AND kind = ?",
            params![task_id, report_id, kind],
        )
        .with_context(|| format!("unlinking {task_id} {kind} {report_id}"))?;
    if n == 0 {
        bail!("{task_id} has no {kind} link to {report_id}");
    }
    Ok(report_id.to_string())
}

/// How many of `parent`'s children are neither done nor cancelled (the S1
/// router's seam, design S0 §6).
pub fn open_children_count_tx(tx: &Connection, parent: &str) -> Result<u32> {
    let n: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM task_items WHERE parent_id = ? AND state NOT IN ('done', 'cancelled')",
            [parent],
            |r| int(r, 0),
        )
        .with_context(|| format!("counting open children of {parent}"))?;
    Ok(u32::try_from(n).unwrap_or(u32::MAX))
}

/// The `--if-version` refusal for `item`, which is not at `expected`.
pub(crate) fn conflict_error(
    tx: &Connection,
    item: &TaskItemRow,
    expected: i64,
) -> TaskUpdateConflictError {
    TaskUpdateConflictError {
        id: item.id.clone(),
        expected,
        actual: Some(item.version),
        short_id: short_item_id(tx, &item.id),
        state: item.state.clone(),
        owner: item.owner.clone(),
    }
}

/// `t12` for an id on this store's own host, the full id otherwise.
pub(super) fn short_item_id(tx: &Connection, id: &str) -> String {
    let host = get_meta_key(tx, "store_host")
        .ok()
        .flatten()
        .unwrap_or_default();
    match parse_task_id(id) {
        Ok((h, seq)) if !host.is_empty() && h.eq_ignore_ascii_case(&host) => format!("t{seq}"),
        _ => id.to_string(),
    }
}

/// Settles reports linked to a mutated task inside the same write transaction.
struct ReportSettler<'a> {
    tx: &'a Connection,
    author: &'a str,
    now: Time,
    touched: Vec<String>,
}

impl<'a> ReportSettler<'a> {
    fn new(tx: &'a Connection, author: &'a str, now: Time) -> Self {
        Self {
            tx,
            author,
            now,
            touched: Vec::new(),
        }
    }

    fn resolves_of(&self, task_id: &str) -> Result<Vec<String>> {
        query_all(
            self.tx,
            "SELECT report_id FROM task_links WHERE task_id = ? AND kind = 'resolves' ORDER BY report_id",
            [task_id],
            |r| text(r, 0),
        )
        .with_context(|| format!("reading reports {task_id} resolves"))
    }

    fn notify_cancel_or_reopen(&mut self, task: &TaskItemRow, reopened: bool) -> Result<()> {
        let short_task = short_item_id(self.tx, &task.id);
        for rid in self.resolves_of(&task.id)? {
            let Some(report) = get_item_tx(self.tx, &rid)? else {
                continue;
            };
            let report_closed = matches!(report.state.as_str(), "done" | "cancelled");
            let body = if reopened {
                if !report_closed {
                    continue;
                }
                format!(
                    "{short_task} was reopened; this report stays {} (reopen it if the fix no longer holds)",
                    report.state
                )
            } else {
                if report_closed {
                    continue;
                }
                format!(
                    "{short_task} was cancelled ({}); this report stays open",
                    task.resolution.trim()
                )
            };
            add_note_tx(
                self.tx,
                &rid,
                &NewTaskNote {
                    kind: "note".into(),
                    author: self.author.to_string(),
                    body,
                    meta: BTreeMap::from([("linked_task".to_string(), serde_json::json!(task.id))]),
                },
                self.now,
            )?;
            self.touched.push(rid);
        }
        Ok(())
    }

    fn close_resolved_reports(&mut self, candidates: BTreeSet<String>) -> Result<()> {
        for rid in candidates {
            let Some(report) = get_item_tx(self.tx, &rid)? else {
                continue;
            };
            if matches!(report.state.as_str(), "done" | "cancelled") {
                continue;
            }
            let tasks: Vec<TaskItemRow> = query_all(
                self.tx,
                &format!(
                    "SELECT {TASK_ITEM_COLUMNS} FROM task_items
                     WHERE id IN (SELECT task_id FROM task_links WHERE report_id = ? AND kind = 'resolves')
                     ORDER BY id"
                ),
                [&rid],
                scan_task_item,
            )
            .with_context(|| format!("reading tasks that resolve {rid}"))?;
            if tasks.is_empty() || tasks.iter().any(|t| t.state != "done") {
                continue;
            }
            let parts: Vec<String> = tasks
                .iter()
                .map(|t| {
                    let s = short_item_id(self.tx, &t.id);
                    let res = t.resolution.trim();
                    if t.landed_rev.is_empty() {
                        format!("{s}: {res}")
                    } else {
                        format!("{s} (landed {}): {res}", short12(&t.landed_rev))
                    }
                })
                .collect();
            let resolution = cap_chars(
                &format!("Resolved by {}", parts.join("; ")),
                MAX_RESOLUTION_CHARS,
            );
            let outcome = if tasks.iter().any(|t| !t.landed_rev.is_empty()) {
                "commit"
            } else {
                "note"
            };
            let now_str = time_nanos(&self.now);
            let n = self
                .tx
                .execute(
                    "UPDATE task_items
                     SET state = 'done', prev_state = '', blocked_reason = '', resolution = ?,
                         outcome = ?, closed_at = ?, updated_at = ?, version = version + 1
                     WHERE id = ? AND version = ?",
                    params![resolution, outcome, now_str, now_str, rid, report.version],
                )
                .with_context(|| format!("closing report {rid}"))?;
            if n != 1 {
                bail!("closing report {rid}: it was modified concurrently");
            }
            let mut meta = BTreeMap::new();
            meta.insert("old_state".into(), serde_json::json!(report.state));
            meta.insert("new_state".into(), serde_json::json!("done"));
            meta.insert(
                "resolved_by".into(),
                serde_json::json!(tasks.iter().map(|t| t.id.as_str()).collect::<Vec<_>>()),
            );
            add_note_tx(
                self.tx,
                &rid,
                &NewTaskNote {
                    kind: "transition".into(),
                    author: self.author.to_string(),
                    body: resolution,
                    meta,
                },
                self.now,
            )?;
            self.touched.push(rid);
        }
        Ok(())
    }
}

/// The report closing and noting a task's change sets off, inside the
/// transaction that made it (design S0 §6), returning the reports it changed:
/// - each open report in `candidates` whose `resolves` tasks are now all done
///   closes as done: outcome `commit` if any of them landed, else `note`, and a
///   resolution naming each task and its resolution;
/// - a report linked to a task that just entered cancelled gets a note and
///   stays open;
/// - a done report linked to a task that just reopened gets a note only.
pub(super) fn settle_linked_reports_tx(
    tx: &Connection,
    task: &TaskItemRow,
    old_state: &str,
    candidates: &BTreeSet<String>,
    author: &str,
    now: Time,
) -> Result<Vec<String>> {
    let mut settler = ReportSettler::new(tx, author, now);
    let entered = |s: &str| task.state == s && old_state != s;
    let reopened = matches!(old_state, "done" | "cancelled") && task.state == "open";
    if entered("cancelled") || reopened {
        settler.notify_cancel_or_reopen(task, reopened)?;
    }
    let mut all_candidates = candidates.clone();
    if entered("done") {
        all_candidates.extend(settler.resolves_of(&task.id)?);
    }
    settler.close_resolved_reports(all_candidates)?;
    Ok(settler.touched)
}

/// A dependency is satisfied once it is done (schema v3: a landing is done, and
/// installs are a badge, so stacked work can be claimed while a lead batches
/// installs, friction #100).
pub(super) fn list_unsatisfied_deps_tx(
    tx: &Connection,
    item_id: &str,
) -> Result<Vec<(String, String)>> {
    query_all(
        tx,
        "SELECT d.depends_on, t.state
         FROM task_deps d
         JOIN task_items t ON t.id = d.depends_on
         WHERE d.item_id = ?
           AND t.state <> 'done'
         ORDER BY d.depends_on ASC",
        [item_id],
        |r| Ok((text(r, 0)?, text(r, 1)?)),
    )
    .with_context(|| format!("checking dependencies for {item_id}"))
}

pub(super) fn list_refs_tx(tx: &Connection, item_id: &str) -> Result<Vec<TaskRefRow>> {
    query_all(
        tx,
        &format!("SELECT {TASK_REF_COLUMNS} FROM task_refs WHERE item_id = ? ORDER BY id ASC"),
        [item_id],
        scan_task_ref,
    )
    .with_context(|| format!("reading refs for {item_id}"))
}

pub(super) fn list_installs_tx(tx: &Connection, item_id: &str) -> Result<Vec<TaskInstallRow>> {
    query_all(
        tx,
        &format!(
            "SELECT {TASK_INSTALL_COLUMNS} FROM task_installs WHERE item_id = ? ORDER BY host ASC"
        ),
        [item_id],
        scan_task_install,
    )
    .with_context(|| format!("reading installs for {item_id}"))
}

/// Ensures adding `item_id -> depends_on` introduces no cycle in `task_deps`.
pub fn check_dep_acyclic_tx(tx: &Connection, item_id: &str, depends_on: &str) -> Result<()> {
    if item_id == depends_on {
        bail!("task {item_id} cannot depend on itself");
    }
    if get_item_tx(tx, depends_on)?.is_none() {
        bail!("dependency target {depends_on:?} not found");
    }
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    visited.insert(depends_on.to_string());
    queue.push_back(depends_on.to_string());
    while let Some(cur) = queue.pop_front() {
        let nexts = query_all(
            tx,
            "SELECT depends_on FROM task_deps WHERE item_id = ?",
            [cur.as_str()],
            |r| text(r, 0),
        )
        .context("checking dependency graph for cycles")?;
        for next in nexts {
            if next == item_id {
                bail!(
                    "adding dependency {item_id} -> {depends_on} would create a dependency cycle"
                );
            }
            if visited.insert(next.clone()) {
                queue.push_back(next);
            }
        }
    }
    Ok(())
}

/// Ensures setting `item_id.parent_id = new_parent` introduces no parent cycle.
pub fn check_parent_acyclic_tx(tx: &Connection, item_id: &str, new_parent: &str) -> Result<()> {
    if new_parent.is_empty() {
        return Ok(());
    }
    if item_id == new_parent {
        bail!("task {item_id} cannot be its own parent");
    }
    let mut cur = new_parent.to_string();
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert(cur.clone()) {
            bail!("parent chain from {new_parent:?} contains a cycle");
        }
        let parent = require_item_tx(tx, &cur)
            .with_context(|| format!("parent task {cur:?} not found"))?
            .parent_id;
        if parent.is_empty() {
            return Ok(());
        }
        if parent == item_id {
            bail!("setting parent of {item_id} to {new_parent} would create a parent cycle");
        }
        cur = parent;
    }
}

/// Inserts a dependency edge after checking acyclicity in the same transaction.
pub fn add_dep_tx(tx: &Connection, item_id: &str, depends_on: &str, now: Time) -> Result<()> {
    check_dep_acyclic_tx(tx, item_id, depends_on)?;
    tx.execute(
        "INSERT OR IGNORE INTO task_deps (item_id, depends_on, created_at) VALUES (?, ?, ?)",
        params![item_id, depends_on, time_nanos(&now)],
    )
    .with_context(|| format!("adding dependency {item_id} -> {depends_on}"))?;
    Ok(())
}

/// Removes a dependency edge inside a transaction.
pub fn remove_dep_tx(tx: &Connection, item_id: &str, depends_on: &str) -> Result<()> {
    tx.execute(
        "DELETE FROM task_deps WHERE item_id = ? AND depends_on = ?",
        params![item_id, depends_on],
    )
    .with_context(|| format!("removing dependency {item_id} -> {depends_on}"))?;
    Ok(())
}

/// Atomically clears `is_head = 0` on prior refs for `(item_id, source)` and
/// inserts a new `is_head = 1` row in the same transaction.
pub fn attach_ref_tx(
    tx: &Connection,
    item_id: &str,
    new_ref: &NewTaskRef,
    now: Time,
) -> Result<TaskRefRow> {
    tx.execute(
        "UPDATE task_refs SET is_head = 0 WHERE item_id = ? AND source = ? AND is_head = 1",
        params![item_id, new_ref.source],
    )
    .with_context(|| {
        format!(
            "clearing previous head ref for {item_id}/{}",
            new_ref.source
        )
    })?;
    let now_str = time_nanos(&now);
    tx.execute(
        "INSERT INTO task_refs (item_id, source, line, revision, subject, verified_on, verified_at, published, source_url, is_head)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)",
        params![
            item_id,
            new_ref.source,
            new_ref.line,
            new_ref.revision,
            new_ref.subject,
            new_ref.verified_on,
            now_str,
            i64::from(new_ref.published),
            new_ref.source_url,
        ],
    )
    .with_context(|| format!("attaching revision ref to {item_id}"))?;
    let id = tx.last_insert_rowid();
    Ok(TaskRefRow {
        id,
        item_id: item_id.to_string(),
        source: new_ref.source.clone(),
        line: new_ref.line.clone(),
        revision: new_ref.revision.clone(),
        subject: new_ref.subject.clone(),
        verified_on: new_ref.verified_on.clone(),
        verified_at: now,
        published: new_ref.published,
        source_url: new_ref.source_url.clone(),
        is_head: true,
    })
}

/// Inserts (or keeps existing) artifact row for `item_id` inside a transaction.
pub fn add_artifact_tx(
    tx: &Connection,
    item_id: &str,
    art: &NewTaskArtifact,
    now: Time,
) -> Result<()> {
    tx.execute(
        "INSERT INTO task_artifacts (item_id, kind, host, ref_value, created_by, created_at, cleaned_at)
         VALUES (?, ?, ?, ?, ?, ?, '')
         ON CONFLICT(item_id, kind, host, ref_value) DO UPDATE SET
             cleaned_at = '',
             created_by = excluded.created_by,
             created_at = excluded.created_at",
        params![
            item_id,
            art.kind,
            art.host,
            art.ref_value,
            art.created_by,
            time_nanos(&now),
        ],
    )
    .with_context(|| format!("attaching artifact to {item_id}"))?;
    Ok(())
}

/// Appends a note row to `task_notes` inside a transaction.
pub fn add_note_tx(tx: &Connection, item_id: &str, note: &NewTaskNote, now: Time) -> Result<i64> {
    let meta_json = serde_json::to_string(&note.meta).context("encoding task note meta")?;
    tx.execute(
        "INSERT INTO task_notes (item_id, kind, author, body, meta, created_at)
         VALUES (?, ?, ?, ?, ?, ?)",
        params![
            item_id,
            note.kind,
            note.author,
            note.body,
            meta_json,
            time_nanos(&now),
        ],
    )
    .with_context(|| format!("recording note on {item_id}"))?;
    Ok(tx.last_insert_rowid())
}

/// Marks all current head refs of `item_id` as `published = 1` (used on `green -> landed`).
pub fn mark_head_refs_published_tx(tx: &Connection, item_id: &str) -> Result<()> {
    tx.execute(
        "UPDATE task_refs SET published = 1 WHERE item_id = ? AND is_head = 1",
        [item_id],
    )
    .with_context(|| format!("marking head refs published for {item_id}"))?;
    Ok(())
}
