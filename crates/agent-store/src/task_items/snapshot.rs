//! Consistent full-store snapshot export and transactional import for task tables.

use std::collections::BTreeSet;

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::jobs::has_table;
use crate::sqlite::{Store, int, query_all, text};
use crate::tree::time_nanos;

use super::meta::{ensure_meta_initialized_tx, get_meta_key, read_meta_conn, set_meta_key};
use super::queries::attach_links;
use super::schema::{
    TASK_ARTIFACT_COLUMNS, TASK_INSTALL_COLUMNS, TASK_ITEM_COLUMNS, TASK_NOTE_COLUMNS,
    TASK_REF_COLUMNS, check_schema_version_tx, scan_task_artifact, scan_task_dep,
    scan_task_install, scan_task_item, scan_task_note, scan_task_ref, time_or_empty,
};
use super::tx_ops::{check_dep_acyclic_tx, check_parent_acyclic_tx};
use super::types::{
    MAX_TASK_SEQ, TASK_STORE_SCHEMA_VERSION, TaskImportCounts, TaskMeta, TaskSnapshot,
    is_valid_host_prefix, parse_task_id,
};

/// Transactional state for importing a [`TaskSnapshot`] into the local store.
struct SnapshotImporter<'a> {
    tx: &'a Connection,
    local_host: String,
    existing_prefixes: Vec<String>,
    imported_prefixes: BTreeSet<String>,
    max_local_task_seq: i64,
    counts: TaskImportCounts,
}

impl<'a> SnapshotImporter<'a> {
    fn begin(tx: &'a Connection, store_host: &str) -> Result<Self> {
        let local_host = ensure_meta_initialized_tx(tx, store_host)?;
        let existing_prefixes: Vec<String> = get_meta_key(tx, "prefixes")?
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();
        let max_local_task_seq = get_meta_key(tx, "next_task_seq")?
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(1)
            .saturating_sub(1);
        Ok(Self {
            tx,
            local_host,
            existing_prefixes,
            imported_prefixes: BTreeSet::new(),
            max_local_task_seq,
            counts: TaskImportCounts::default(),
        })
    }

    fn collect_meta_prefixes(&mut self, meta: &TaskMeta) -> Result<()> {
        if !meta.store_host.is_empty() {
            if !is_valid_host_prefix(&meta.store_host) {
                bail!(
                    "invalid store_host {:?} in imported metadata",
                    meta.store_host
                );
            }
            self.imported_prefixes.insert(meta.store_host.clone());
        }
        for p in &meta.prefixes {
            if !p.is_empty() {
                if !is_valid_host_prefix(p) {
                    bail!("invalid prefix {p:?} in imported metadata");
                }
                self.imported_prefixes.insert(p.clone());
            }
        }
        Ok(())
    }

    fn import_items_and_links(&mut self, snapshot: &TaskSnapshot) -> Result<()> {
        // Pass 1: insert task_items with parent_id = NULL so arbitrary row order
        // cannot trip the self-referencing parent_id foreign key.
        for item in &snapshot.items {
            let (prefix, seq) = parse_task_id(&item.id)?;
            self.imported_prefixes.insert(prefix.to_string());
            if prefix == self.local_host && seq > self.max_local_task_seq {
                self.max_local_task_seq = seq;
            }
            let targets_json =
                serde_json::to_string(&item.target_hosts).context("encoding target_hosts")?;
            self.tx
                .execute(
                    "INSERT INTO task_items (
                        id, title, body, state, prev_state, blocked_reason,
                        parent_id, source, target_hosts, owner, claim_host, claim_agent, assigned_by,
                        claimed_at, priority, created_by, created_at, updated_at, closed_at, version,
                        kind, resolution, outcome, error_signature, origin_host,
                        check_rev, landed_rev, budget_secs, last_evidence_at, check_runs, awaiting_review
                    ) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    params![
                        item.id,
                        item.title,
                        item.body,
                        item.state,
                        item.prev_state,
                        item.blocked_reason,
                        item.source,
                        targets_json,
                        item.owner,
                        item.claim_host,
                        item.claim_agent,
                        item.assigned_by,
                        time_or_empty(&item.claimed_at),
                        item.priority,
                        item.created_by,
                        time_nanos(&item.created_at),
                        time_nanos(&item.updated_at),
                        time_or_empty(&item.closed_at),
                        item.version.max(1),
                        if item.kind.is_empty() {
                            "task"
                        } else {
                            item.kind.as_str()
                        },
                        item.resolution,
                        item.outcome,
                        item.error_signature,
                        item.origin_host,
                        item.check_rev,
                        item.landed_rev,
                        item.budget_secs.max(0),
                        time_or_empty(&item.last_evidence_at),
                        item.check_runs.max(0),
                        i64::from(item.awaiting_review),
                    ],
                )
                .with_context(|| format!("importing task item {}", item.id))?;
            self.counts.items += 1;
        }
        // Links, once every item exists (each link is carried on its
        // `task_id` end).
        for item in &snapshot.items {
            for l in item.links.iter().filter(|l| l.task_id == item.id) {
                self.tx
                    .execute(
                        "INSERT OR IGNORE INTO task_links (task_id, report_id, kind, created_at) VALUES (?, ?, ?, ?)",
                        params![l.task_id, l.report_id, l.kind, time_nanos(&l.created_at)],
                    )
                    .with_context(|| {
                        format!("importing link {} {} {}", l.task_id, l.kind, l.report_id)
                    })?;
            }
        }
        // Pass 2: wire parent_id links and validate acyclicity.
        for item in &snapshot.items {
            if !item.parent_id.is_empty() {
                check_parent_acyclic_tx(self.tx, &item.id, &item.parent_id)?;
                self.tx
                    .execute(
                        "UPDATE task_items SET parent_id = ? WHERE id = ?",
                        params![item.parent_id, item.id],
                    )
                    .with_context(|| {
                        format!("linking parent {} for {}", item.parent_id, item.id)
                    })?;
            }
        }
        Ok(())
    }

    fn import_deps(&mut self, snapshot: &TaskSnapshot) -> Result<()> {
        for dep in &snapshot.deps {
            check_dep_acyclic_tx(self.tx, &dep.item_id, &dep.depends_on)?;
            self.tx
                .execute(
                    "INSERT INTO task_deps (item_id, depends_on, created_at) VALUES (?, ?, ?)",
                    params![dep.item_id, dep.depends_on, time_nanos(&dep.created_at)],
                )
                .with_context(|| format!("importing dep {} -> {}", dep.item_id, dep.depends_on))?;
            self.counts.deps += 1;
        }
        Ok(())
    }

    fn import_refs(&mut self, snapshot: &TaskSnapshot) -> Result<()> {
        for r in &snapshot.refs {
            self.tx
                .execute(
                    "INSERT INTO task_refs (item_id, source, line, revision, subject, verified_on, verified_at, published, source_url, is_head)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    params![
                        r.item_id,
                        r.source,
                        r.line,
                        r.revision,
                        r.subject,
                        r.verified_on,
                        time_nanos(&r.verified_at),
                        i64::from(r.published),
                        r.source_url,
                        i64::from(r.is_head),
                    ],
                )
                .with_context(|| format!("importing ref for {}", r.item_id))?;
            self.counts.refs += 1;
        }
        // Enforce the at-most-one-head-per-(item_id, source) invariant across
        // both pre-existing and newly imported refs before committing.
        let dup_head: Option<(String, String, i64)> = self
            .tx
            .query_row(
                "SELECT item_id, source, COUNT(*) FROM task_refs WHERE is_head = 1 GROUP BY item_id, source HAVING COUNT(*) > 1 LIMIT 1",
                [],
                |r| Ok((text(r, 0)?, text(r, 1)?, int(r, 2)?)),
            )
            .optional()
            .context("checking single-head invariant after ref import")?;
        if let Some((item_id, source, count)) = dup_head {
            bail!(
                "import would leave {count} head refs for ({item_id}, {source}); at most one head ref per (item, source) is allowed"
            );
        }
        Ok(())
    }

    fn import_installs(&mut self, snapshot: &TaskSnapshot) -> Result<()> {
        for ins in &snapshot.installs {
            self.tx
                .execute(
                    "INSERT INTO task_installs (item_id, host, build_revision, installed_at, source)
                     VALUES (?, ?, ?, ?, ?)",
                    params![
                        ins.item_id,
                        ins.host,
                        ins.build_revision,
                        time_nanos(&ins.installed_at),
                        ins.source,
                    ],
                )
                .with_context(|| format!("importing install for {}/{}", ins.item_id, ins.host))?;
            self.counts.installs += 1;
        }
        Ok(())
    }

    fn import_notes(&mut self, snapshot: &TaskSnapshot) -> Result<()> {
        for note in &snapshot.notes {
            let meta_json =
                serde_json::to_string(&note.meta).context("encoding imported note meta")?;
            self.tx
                .execute(
                    "INSERT INTO task_notes (item_id, kind, author, body, meta, created_at)
                     VALUES (?, ?, ?, ?, ?, ?)",
                    params![
                        note.item_id,
                        note.kind,
                        note.author,
                        note.body,
                        meta_json,
                        time_nanos(&note.created_at),
                    ],
                )
                .with_context(|| format!("importing note for {}", note.item_id))?;
            self.counts.notes += 1;
        }
        Ok(())
    }

    fn import_artifacts(&mut self, snapshot: &TaskSnapshot) -> Result<()> {
        for art in &snapshot.artifacts {
            self.tx
                .execute(
                    "INSERT INTO task_artifacts (item_id, kind, host, ref_value, created_by, created_at, cleaned_at)
                     VALUES (?, ?, ?, ?, ?, ?, ?)",
                    params![
                        art.item_id,
                        art.kind,
                        art.host,
                        art.ref_value,
                        art.created_by,
                        time_nanos(&art.created_at),
                        time_or_empty(&art.cleaned_at),
                    ],
                )
                .with_context(|| format!("importing artifact for {}", art.item_id))?;
            self.counts.artifacts += 1;
        }
        Ok(())
    }

    fn finalize_meta(mut self) -> Result<TaskImportCounts> {
        let mut added = Vec::new();
        for p in self.imported_prefixes {
            if !self.existing_prefixes.iter().any(|e| e == &p) {
                self.existing_prefixes.push(p.clone());
                added.push(p);
            }
        }
        let next_task_seq = self
            .max_local_task_seq
            .checked_add(1)
            .filter(|&n| (1..=MAX_TASK_SEQ + 1).contains(&n))
            .ok_or_else(|| anyhow!("next_task_seq overflow after import"))?;
        set_meta_key(
            self.tx,
            "prefixes",
            &serde_json::to_string(&self.existing_prefixes)?,
        )?;
        set_meta_key(self.tx, "next_task_seq", &next_task_seq.to_string())?;
        self.counts.prefixes_added = added;
        Ok(self.counts)
    }
}

impl Store {
    /// Exports all task tables consistently (works on read-only and
    /// pre-task stores).
    pub fn export_task_snapshot(&self, default_store_host: &str) -> Result<TaskSnapshot> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_items")? {
            return Ok(TaskSnapshot {
                meta: TaskMeta {
                    schema_version: TASK_STORE_SCHEMA_VERSION,
                    store_host: default_store_host.to_string(),
                    prefixes: Vec::new(),
                    next_task_seq: 1,
                },
                ..Default::default()
            });
        }
        let meta = read_meta_conn(&conn, default_store_host)?;
        let mut items = query_all(
            &conn,
            &format!("SELECT {TASK_ITEM_COLUMNS} FROM task_items ORDER BY created_at ASC, id ASC"),
            [],
            scan_task_item,
        )
        .context("exporting task_items")?;
        attach_links(self, &conn, &mut items)?;
        let deps = query_all(
            &conn,
            "SELECT item_id, depends_on, created_at FROM task_deps ORDER BY item_id ASC, depends_on ASC",
            [],
            scan_task_dep,
        )
        .context("exporting task_deps")?;
        let refs = query_all(
            &conn,
            &format!("SELECT {TASK_REF_COLUMNS} FROM task_refs ORDER BY id ASC"),
            [],
            scan_task_ref,
        )
        .context("exporting task_refs")?;
        let installs = query_all(
            &conn,
            &format!(
                "SELECT {TASK_INSTALL_COLUMNS} FROM task_installs ORDER BY item_id ASC, host ASC"
            ),
            [],
            scan_task_install,
        )
        .context("exporting task_installs")?;
        let notes = query_all(
            &conn,
            &format!("SELECT {TASK_NOTE_COLUMNS} FROM task_notes ORDER BY id ASC"),
            [],
            scan_task_note,
        )
        .context("exporting task_notes")?;
        let artifacts = query_all(
            &conn,
            &format!("SELECT {TASK_ARTIFACT_COLUMNS} FROM task_artifacts ORDER BY id ASC"),
            [],
            scan_task_artifact,
        )
        .context("exporting task_artifacts")?;
        Ok(TaskSnapshot {
            meta,
            items,
            deps,
            refs,
            installs,
            notes,
            artifacts,
        })
    }

    /// Imports a snapshot inside one transaction, keeping original immutable IDs,
    /// adding source host prefixes to `task_meta.prefixes`, and advancing local
    /// sequence counters past any imported IDs sharing this store's host prefix.
    pub fn import_task_snapshot(
        &self,
        store_host: &str,
        snapshot: &TaskSnapshot,
    ) -> Result<TaskImportCounts> {
        if snapshot.meta.schema_version > TASK_STORE_SCHEMA_VERSION {
            bail!(
                "cannot import task snapshot with schema_version {} (binary supports version {TASK_STORE_SCHEMA_VERSION})",
                snapshot.meta.schema_version
            );
        }
        if snapshot.meta.schema_version < TASK_STORE_SCHEMA_VERSION {
            bail!(
                "cannot import a schema v{} task snapshot into a v{TASK_STORE_SCHEMA_VERSION} store: re-export it from a v{TASK_STORE_SCHEMA_VERSION} store",
                snapshot.meta.schema_version
            );
        }
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let mut importer = SnapshotImporter::begin(tx, store_host)?;
            importer.collect_meta_prefixes(&snapshot.meta)?;
            importer.import_items_and_links(snapshot)?;
            importer.import_deps(snapshot)?;
            importer.import_refs(snapshot)?;
            importer.import_installs(snapshot)?;
            importer.import_notes(snapshot)?;
            importer.import_artifacts(snapshot)?;
            importer.finalize_meta()
        })
    }
}
