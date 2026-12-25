//! Read queries for tasks, details, notes, head revisions, and artifact queries/cleanup.

use std::collections::{BTreeMap, HashMap};

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, params};

use crate::gotime::Time;
use crate::jobs::has_table;
use crate::sqlite::{Store, int, query_all, query_one, text};
use crate::tree::time_nanos;

use super::schema::{
    TASK_ARTIFACT_COLUMNS, TASK_INSTALL_COLUMNS, TASK_ITEM_COLUMNS, TASK_NOTE_COLUMNS,
    TASK_REF_COLUMNS, check_schema_version_tx, scan_task_artifact, scan_task_dep,
    scan_task_install, scan_task_item, scan_task_note, scan_task_ref,
};
use super::tx_ops::{add_note_tx, list_links_tx};
use super::types::{
    NewTaskNote, TaskArtifactFilter, TaskArtifactRow, TaskDetailRow, TaskItemFilter, TaskItemRow,
    TaskNoteRow,
};

/// Populates `installed_hosts` on each item that has `target_hosts` (or any
/// recorded install rows) without changing the schema.
pub(super) fn attach_installed_hosts(
    store: &Store,
    conn: &Connection,
    items: &mut [TaskItemRow],
) -> Result<()> {
    if items.is_empty() || !has_table(store, conn, "task_installs")? {
        return Ok(());
    }
    let indices: Vec<usize> = items
        .iter()
        .enumerate()
        .filter(|(_, it)| !it.target_hosts.is_empty())
        .map(|(i, _)| i)
        .collect();
    if indices.is_empty() {
        return Ok(());
    }
    let mut by_id: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for chunk in indices.chunks(400) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let sql = format!(
            "SELECT item_id, host FROM task_installs WHERE item_id IN ({placeholders}) ORDER BY host ASC"
        );
        let params: Vec<rusqlite::types::Value> =
            chunk.iter().map(|&i| items[i].id.clone().into()).collect();
        let rows = query_all(conn, &sql, rusqlite::params_from_iter(params), |r| {
            Ok((text(r, 0)?, text(r, 1)?))
        })
        .context("reading installed hosts for task items")?;
        for (item_id, host) in rows {
            by_id.entry(item_id).or_default().push(host);
        }
    }
    for &i in &indices {
        if let Some(hosts) = by_id.remove(&items[i].id) {
            items[i].installed_hosts = hosts;
        }
    }
    Ok(())
}

/// Populates `links` (both ends) on each item, when the store has links.
pub(super) fn attach_links(
    store: &Store,
    conn: &Connection,
    items: &mut [TaskItemRow],
) -> Result<()> {
    if items.is_empty() || !has_table(store, conn, "task_links")? {
        return Ok(());
    }
    let n: i64 = conn
        .query_row("SELECT COUNT(*) FROM task_links", [], |r| int(r, 0))
        .context("counting task links")?;
    if n == 0 {
        return Ok(());
    }
    for it in items.iter_mut() {
        it.links = list_links_tx(conn, &it.id)?;
    }
    Ok(())
}

impl Store {
    /// Head revisions per item: `(source, revision)` for each `is_head = 1`
    /// ref, newest first.
    pub fn head_revisions(&self) -> Result<HashMap<String, Vec<(String, String)>>> {
        let conn = self.conn();
        let rows = query_all(
            &conn,
            "SELECT item_id, source, revision FROM task_refs WHERE is_head = 1 ORDER BY id DESC",
            [],
            |r| Ok((text(r, 0)?, text(r, 1)?, text(r, 2)?)),
        )
        .context("reading head revisions")?;
        let mut out: HashMap<String, Vec<(String, String)>> = HashMap::new();
        for (item, source, rev) in rows {
            out.entry(item).or_default().push((source, rev));
        }
        Ok(out)
    }

    /// Reads one task item by id (None on a pre-task read-only store).
    pub fn get_task_item(&self, id: &str) -> Result<Option<TaskItemRow>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_items")? {
            return Ok(None);
        }
        let Some(mut item) = query_one(
            &conn,
            &format!("SELECT {TASK_ITEM_COLUMNS} FROM task_items WHERE id = ?"),
            [id],
            scan_task_item,
        )
        .with_context(|| format!("reading task {id}"))?
        else {
            return Ok(None);
        };
        attach_installed_hosts(self, &conn, std::slice::from_mut(&mut item))?;
        attach_links(self, &conn, std::slice::from_mut(&mut item))?;
        Ok(Some(item))
    }

    /// Lists task items matching `filter` (empty on a pre-task read-only store).
    pub fn list_task_items(&self, filter: &TaskItemFilter) -> Result<Vec<TaskItemRow>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_items")? {
            return Ok(Vec::new());
        }
        let mut q = format!("SELECT {TASK_ITEM_COLUMNS} FROM task_items WHERE 1 = 1");
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(st) = &filter.state {
            q += " AND state = ?";
            args.push(st.clone().into());
        } else if !filter.all {
            q += " AND state NOT IN ('done', 'cancelled')";
        }
        if !filter.owner.is_empty() {
            q += " AND owner = ?";
            args.push(filter.owner.clone().into());
        }
        if !filter.source.is_empty() {
            q += " AND source = ?";
            args.push(filter.source.clone().into());
        }
        if !filter.parent_id.is_empty() {
            q += " AND parent_id = ?";
            args.push(filter.parent_id.clone().into());
        }
        if !filter.kind.is_empty() {
            q += " AND kind = ?";
            args.push(filter.kind.clone().into());
        }
        if !filter.origin_host.is_empty() {
            q += " AND origin_host = ?";
            args.push(filter.origin_host.clone().into());
        }
        q += " ORDER BY priority ASC, created_at ASC, id ASC";
        let mut items = query_all(&conn, &q, rusqlite::params_from_iter(args), scan_task_item)
            .context("listing task items")?;
        attach_installed_hosts(self, &conn, &mut items)?;
        attach_links(self, &conn, &mut items)?;
        Ok(items)
    }

    /// Full item detail: metadata, refs, deps, children, notes,
    /// installs, and artifacts.
    pub fn get_task_detail(&self, id: &str) -> Result<Option<TaskDetailRow>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_items")? {
            return Ok(None);
        }
        let Some(mut item) = query_one(
            &conn,
            &format!("SELECT {TASK_ITEM_COLUMNS} FROM task_items WHERE id = ?"),
            [id],
            scan_task_item,
        )
        .with_context(|| format!("reading task {id}"))?
        else {
            return Ok(None);
        };
        attach_links(self, &conn, std::slice::from_mut(&mut item))?;
        let id = item.id.clone();
        let id = id.as_str();
        let refs = query_all(
            &conn,
            &format!("SELECT {TASK_REF_COLUMNS} FROM task_refs WHERE item_id = ? ORDER BY id ASC"),
            [id],
            scan_task_ref,
        )
        .with_context(|| format!("reading refs for {id}"))?;
        let deps = query_all(
            &conn,
            "SELECT item_id, depends_on, created_at FROM task_deps WHERE item_id = ? ORDER BY depends_on ASC",
            [id],
            scan_task_dep,
        )
        .with_context(|| format!("reading deps for {id}"))?;
        let mut children = query_all(
            &conn,
            &format!(
                "SELECT {TASK_ITEM_COLUMNS} FROM task_items WHERE parent_id = ? ORDER BY priority ASC, created_at ASC, id ASC"
            ),
            [id],
            scan_task_item,
        )
        .with_context(|| format!("reading children for {id}"))?;
        attach_installed_hosts(self, &conn, &mut children)?;
        let notes = query_all(
            &conn,
            &format!(
                "SELECT {TASK_NOTE_COLUMNS} FROM task_notes WHERE item_id = ? ORDER BY id ASC"
            ),
            [id],
            scan_task_note,
        )
        .with_context(|| format!("reading notes for {id}"))?;
        let installs = query_all(
            &conn,
            &format!(
                "SELECT {TASK_INSTALL_COLUMNS} FROM task_installs WHERE item_id = ? ORDER BY host ASC"
            ),
            [id],
            scan_task_install,
        )
        .with_context(|| format!("reading installs for {id}"))?;
        item.installed_hosts = installs.iter().map(|ins| ins.host.clone()).collect();
        let artifacts = query_all(
            &conn,
            &format!(
                "SELECT {TASK_ARTIFACT_COLUMNS} FROM task_artifacts WHERE item_id = ? ORDER BY id ASC"
            ),
            [id],
            scan_task_artifact,
        )
        .with_context(|| format!("reading artifacts for {id}"))?;
        Ok(Some(TaskDetailRow {
            item,
            refs,
            deps,
            children,
            notes,
            installs,
            artifacts,
        }))
    }

    /// Whether the store holds any work item (false on a pre-task store).
    pub fn has_task_items(&self) -> Result<bool> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_items")? {
            return Ok(false);
        }
        Ok(
            query_one(&conn, "SELECT 1 FROM task_items LIMIT 1", [], |r| int(r, 0))
                .context("reading task_items")?
                .is_some(),
        )
    }

    /// The notes of one kind (`note`: the ones people and agents wrote), by
    /// item, oldest first: of the items `ids` names, or every item's when it
    /// is empty (empty on a pre-task read-only store).
    pub fn list_task_notes_of_kind(
        &self,
        kind: &str,
        ids: &[String],
    ) -> Result<HashMap<String, Vec<TaskNoteRow>>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_notes")? {
            return Ok(HashMap::new());
        }
        let rows = if ids.is_empty() {
            query_all(
                &conn,
                &format!(
                    "SELECT {TASK_NOTE_COLUMNS} FROM task_notes WHERE kind = ? ORDER BY id ASC"
                ),
                [kind],
                scan_task_note,
            )
        } else {
            let ids_json = serde_json::to_string(ids)?;
            query_all(
                &conn,
                &format!(
                    "SELECT {TASK_NOTE_COLUMNS} FROM task_notes
                     WHERE kind = ?1 AND item_id IN (SELECT value FROM json_each(?2))
                     ORDER BY id ASC"
                ),
                params![kind, ids_json],
                scan_task_note,
            )
        }
        .with_context(|| format!("reading {kind} notes"))?;
        let mut out: HashMap<String, Vec<TaskNoteRow>> = HashMap::new();
        for n in rows {
            out.entry(n.item_id.clone()).or_default().push(n);
        }
        Ok(out)
    }

    /// Queries task artifacts matching `filter`.
    pub fn list_task_artifacts(&self, filter: &TaskArtifactFilter) -> Result<Vec<TaskArtifactRow>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_artifacts")? {
            return Ok(Vec::new());
        }
        let mut q = String::from(
            "SELECT a.id, a.item_id, a.kind, a.host, a.ref_value, a.created_by, a.created_at, a.cleaned_at
             FROM task_artifacts a
             JOIN task_items t ON t.id = a.item_id
             WHERE 1 = 1",
        );
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        if !filter.item_id.is_empty() {
            q += " AND a.item_id = ?";
            args.push(filter.item_id.clone().into());
        }
        if filter.landed {
            q += " AND t.state = 'done'";
        }
        if filter.uncleaned {
            q += " AND a.cleaned_at = ''";
        }
        if !filter.host.is_empty() {
            q += " AND LOWER(a.host) = LOWER(?)";
            args.push(filter.host.clone().into());
        }
        if !filter.source.is_empty() {
            q += " AND LOWER(t.source) = LOWER(?)";
            args.push(filter.source.clone().into());
        }
        if let Some(kind) = &filter.kind {
            match kind.as_str() {
                "checkout" | "worktree" => q += " AND a.kind IN ('checkout', 'worktree')",
                "line" | "branch" => q += " AND a.kind IN ('line', 'branch')",
                _ => {
                    q += " AND a.kind = ?";
                    args.push(kind.clone().into());
                }
            }
        }
        q += " ORDER BY a.id ASC";
        query_all(
            &conn,
            &q,
            rusqlite::params_from_iter(args),
            scan_task_artifact,
        )
        .context("listing task artifacts")
    }

    /// Marks artifact `artifact_id` cleaned with the current timestamp.
    pub fn mark_task_artifact_cleaned(&self, artifact_id: i64) -> Result<TaskArtifactRow> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let now = Time::now();
            let now_str = time_nanos(&now);
            let n = tx
                .execute(
                    "UPDATE task_artifacts SET cleaned_at = ? WHERE id = ?",
                    params![now_str, artifact_id],
                )
                .with_context(|| format!("marking artifact #{artifact_id} cleaned"))?;
            if n == 0 {
                bail!("task artifact #{artifact_id} not found");
            }
            query_one(
                tx,
                &format!("SELECT {TASK_ARTIFACT_COLUMNS} FROM task_artifacts WHERE id = ?"),
                [artifact_id],
                scan_task_artifact,
            )?
            .ok_or_else(|| anyhow!("task artifact #{artifact_id} vanished"))
        })
    }

    /// Marks every uncleaned artifact matching `(kind, host, ref_value)` cleaned
    /// in one transaction, appending an audit note naming `actor` on each
    /// affected task, and returning the newly-cleaned rows (empty if none matched).
    ///
    /// When `match_agent_host_icase` is true (for agent artifacts whose `ref_value`
    /// is `<name>@<host>`), the host suffix of `ref_value` is compared
    /// case-insensitively while the agent name stays exact.
    pub fn mark_task_artifacts_cleaned_by_ref(
        &self,
        kind: &str,
        host: &str,
        ref_value: &str,
        match_agent_host_icase: bool,
        actor: &str,
    ) -> Result<Vec<TaskArtifactRow>> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let candidates: Vec<(i64, String)> = query_all(
                tx,
                "SELECT id, ref_value FROM task_artifacts
                 WHERE kind = ?
                   AND LOWER(host) = LOWER(?)
                   AND cleaned_at = ''
                 ORDER BY id ASC",
                params![kind, host],
                |r| Ok((int(r, 0)?, text(r, 1)?)),
            )
            .context("querying matching uncleaned task artifacts")?;

            let wanted_pair = match_agent_host_icase
                .then(|| ref_value.rsplit_once('@'))
                .flatten();
            let matched: Vec<i64> = candidates
                .into_iter()
                .filter(|(_, rv)| {
                    if rv == ref_value {
                        return true;
                    }
                    if let Some((want_name, want_host)) = wanted_pair
                        && let Some((got_name, got_host)) = rv.rsplit_once('@')
                    {
                        return got_name == want_name && got_host.eq_ignore_ascii_case(want_host);
                    }
                    false
                })
                .map(|(id, _)| id)
                .collect();

            if matched.is_empty() {
                return Ok(Vec::new());
            }

            let now = Time::now();
            let now_str = time_nanos(&now);
            let mut rows = Vec::with_capacity(matched.len());
            let mut refs_by_item: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for id in matched {
                tx.execute(
                    "UPDATE task_artifacts SET cleaned_at = ? WHERE id = ? AND cleaned_at = ''",
                    params![now_str, id],
                )
                .with_context(|| format!("marking artifact #{id} cleaned"))?;
                if let Some(row) = query_one(
                    tx,
                    &format!("SELECT {TASK_ARTIFACT_COLUMNS} FROM task_artifacts WHERE id = ?"),
                    [id],
                    scan_task_artifact,
                )? {
                    refs_by_item
                        .entry(row.item_id.clone())
                        .or_default()
                        .push(row.ref_value.clone());
                    rows.push(row);
                }
            }
            if !actor.is_empty() {
                for (item_id, cleaned_refs) in refs_by_item {
                    let mut meta = BTreeMap::new();
                    meta.insert("kind".into(), serde_json::json!(kind));
                    meta.insert("host".into(), serde_json::json!(host));
                    meta.insert("refs".into(), serde_json::json!(cleaned_refs));
                    add_note_tx(
                        tx,
                        &item_id,
                        &NewTaskNote {
                            kind: "note".into(),
                            author: actor.to_string(),
                            body: format!(
                                "marked {kind} artifact(s) {} cleaned (by {actor})",
                                cleaned_refs.join(", ")
                            ),
                            meta,
                        },
                        now,
                    )?;
                }
            }
            Ok(rows)
        })
    }
}
