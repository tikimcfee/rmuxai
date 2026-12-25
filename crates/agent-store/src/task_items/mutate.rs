//! Lifecycle write operations on task items: create, claim, mutate, block, artifacts, and notes.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use rusqlite::{Transaction, params};

use crate::gotime::Time;
use crate::sqlite::{Store, query_all};
use crate::tree::time_nanos;

use super::bump_item_tx;
use super::meta::{alloc_id_tx, set_land_scan_tx};
use super::schema::{
    TASK_REF_COLUMNS, check_schema_version_tx, opt_fk, scan_task_ref, time_or_empty,
};
use super::tx_ops::{
    add_artifact_tx, add_dep_tx, add_link_tx, add_note_tx, attach_ref_tx, check_parent_acyclic_tx,
    conflict_error, get_item_tx, list_installs_tx, list_refs_tx, list_unsatisfied_deps_tx,
    mark_head_refs_published_tx, open_children_count_tx, remove_dep_tx, remove_link_tx,
    require_item_tx, settle_linked_reports_tx, short_item_id,
};
use super::types::{
    NewTaskArtifact, NewTaskItem, NewTaskNote, NewTaskRef, TaskInstallRow, TaskItemRow, TaskRefRow,
    TaskUpdateConflictError,
};

/// Context handed to the validation/mutation callback inside [`Store::mutate_task_item`].
pub struct TaskMutateContext<'a> {
    pub item: &'a mut TaskItemRow,
    pub refs: &'a [TaskRefRow],
    pub installs: &'a [TaskInstallRow],
    pub tx: &'a Transaction<'a>,
    pub now: Time,
    /// Reports whose `resolves` links this mutation changed: the store checks
    /// each for closing after the callback (design S0 §6).
    relinked: BTreeSet<String>,
    /// The far end of every link this mutation added or removed: bumped and
    /// announced with the item (design S0 §1.2).
    link_ends: BTreeSet<String>,
}

impl TaskMutateContext<'_> {
    /// Checks that changing `self.item.parent_id` to `new_parent` introduces no cycle.
    pub fn check_parent_acyclic(&self, new_parent: &str) -> Result<()> {
        check_parent_acyclic_tx(self.tx, &self.item.id, new_parent)
    }

    /// Adds a dependency edge after checking acyclicity in the same transaction.
    pub fn add_dep(&self, depends_on: &str) -> Result<()> {
        add_dep_tx(self.tx, &self.item.id, depends_on, self.now)
    }

    /// Removes a dependency edge in the same transaction.
    pub fn remove_dep(&self, depends_on: &str) -> Result<()> {
        remove_dep_tx(self.tx, &self.item.id, depends_on)
    }

    /// Atomically flips prior head refs for `(item_id, source)` to `is_head = 0`
    /// and inserts `new_ref` with `is_head = 1`.
    pub fn attach_ref(&self, new_ref: &NewTaskRef) -> Result<TaskRefRow> {
        attach_ref_tx(self.tx, &self.item.id, new_ref, self.now)
    }

    /// Inserts (or preserves) an artifact row for this item.
    pub fn add_artifact(&self, art: &NewTaskArtifact) -> Result<()> {
        add_artifact_tx(self.tx, &self.item.id, art, self.now)
    }

    /// Appends a note row to `task_notes`.
    pub fn add_note(&self, note: &NewTaskNote) -> Result<i64> {
        add_note_tx(self.tx, &self.item.id, note, self.now)
    }

    /// Marks all current head refs of this item as `published = 1`.
    pub fn mark_head_refs_published(&self) -> Result<()> {
        mark_head_refs_published_tx(self.tx, &self.item.id)
    }

    /// Removes every `task_installs` row for this task inside the active
    /// transaction (used when reopening a landed task). Returns the number of
    /// rows removed.
    pub fn clear_installs(&mut self) -> Result<usize> {
        let n = self
            .tx
            .execute(
                "DELETE FROM task_installs WHERE item_id = ?",
                [&self.item.id],
            )
            .with_context(|| format!("clearing installs for task {}", self.item.id))?;
        self.item.installed_hosts.clear();
        Ok(n)
    }

    /// Links this item to `report_id` (`resolves` or `duplicate`); returns the
    /// report's id when the link is new, None when it already existed (then
    /// nothing changes). The report must be `kind = 'report'`.
    pub fn add_link(&mut self, report_id: &str, kind: &str) -> Result<Option<String>> {
        let (rid, added) = add_link_tx(self.tx, &self.item.id, report_id, kind, self.now)?;
        if !added {
            return Ok(None);
        }
        if kind == "resolves" {
            self.relinked.insert(rid.clone());
        }
        self.link_ends.insert(rid.clone());
        Ok(Some(rid))
    }

    /// Removes this item's `kind` link to `report_id`; returns the report's id.
    pub fn remove_link(&mut self, report_id: &str, kind: &str) -> Result<String> {
        let rid = remove_link_tx(self.tx, &self.item.id, report_id, kind)?;
        if kind == "resolves" {
            self.relinked.insert(rid.clone());
        }
        self.link_ends.insert(rid.clone());
        Ok(rid)
    }

    /// `t12` for an id on this store's own host, the full id otherwise.
    pub fn short_id(&self, id: &str) -> String {
        short_item_id(self.tx, id)
    }

    /// Records `tip` as land-check's last scanned tip for `source`
    /// (`task_meta.land_scan:<source>`) and `url` as the source URL it was
    /// scanned from (`task_meta.land_url:<source>`), in this mutation's
    /// transaction.
    pub fn set_land_scan(&self, source: &str, tip: &str, url: &str, previous: &str) -> Result<()> {
        set_land_scan_tx(self.tx, source, tip, url, previous)
    }

    /// Reads the current `is_head = 1` revision refs for this task inside the active
    /// transaction (reflecting any [`Self::attach_ref`] already performed).
    pub fn head_refs(&self) -> Result<Vec<TaskRefRow>> {
        query_all(
            self.tx,
            &format!(
                "SELECT {TASK_REF_COLUMNS} FROM task_refs WHERE item_id = ? AND is_head = 1 ORDER BY id DESC"
            ),
            [&self.item.id],
            scan_task_ref,
        )
        .with_context(|| format!("reading head refs for task {}", self.item.id))
    }
}

/// Parameters for an atomic claim write transaction.
struct ClaimParams<'a> {
    id: &'a str,
    owner: &'a str,
    claim_host: &'a str,
    claim_agent: &'a str,
    assigned_by: &'a str,
    expected_version: Option<i64>,
    budget_secs: Option<i64>,
    author: &'a str,
}

impl Store {
    /// Creates a new `open` task item, allocating `<store_host>-t<seq>` atomically.
    pub fn create_task_item(&self, store_host: &str, new: &NewTaskItem) -> Result<TaskItemRow> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            if !new.parent_id.is_empty() && get_item_tx(tx, &new.parent_id)?.is_none() {
                bail!("parent task {:?} not found", new.parent_id);
            }
            for dep in &new.depends_on {
                if get_item_tx(tx, dep)?.is_none() {
                    bail!("dependency task {dep:?} not found");
                }
            }
            if new.claim && new.owner.is_empty() {
                bail!("creating a claimed task needs an owner");
            }
            if new.claim && !new.depends_on.is_empty() {
                let unsatisfied: Vec<String> = new
                    .depends_on
                    .iter()
                    .filter_map(|d| match get_item_tx(tx, d) {
                        Ok(Some(dep)) if dep.state != "done" => {
                            Some(Ok(format!("{} ({})", dep.id, dep.state)))
                        }
                        Ok(_) => None,
                        Err(e) => Some(Err(e)),
                    })
                    .collect::<Result<_>>()?;
                if !unsatisfied.is_empty() {
                    bail!(
                        "cannot create it claimed: unsatisfied dependenc(y/ies) {} (create it open and claim it once they are done)",
                        unsatisfied.join(", ")
                    );
                }
            }
            let id = alloc_id_tx(tx, store_host, "next_task_seq", "-t")?;
            let now = Time::now();
            let now_str = time_nanos(&now);
            let targets_json =
                serde_json::to_string(&new.target_hosts).context("encoding target_hosts")?;
            let (state, claimed_at) = if new.claim {
                ("active", now_str.as_str())
            } else {
                ("open", "")
            };
            tx.execute(
                "INSERT INTO task_items (
                    id, title, body, state, prev_state, blocked_reason,
                    parent_id, source, target_hosts, owner, claim_host, claim_agent, assigned_by,
                    claimed_at, priority, created_by, created_at, updated_at, closed_at, version,
                    kind, error_signature, origin_host, budget_secs, last_evidence_at
                ) VALUES (?, ?, ?, ?, '', '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', 1, ?, ?, ?, ?, ?)",
                params![
                    id,
                    new.title,
                    new.body,
                    state,
                    opt_fk(&new.parent_id),
                    new.source,
                    targets_json,
                    new.owner,
                    new.claim_host,
                    new.claim_agent,
                    new.assigned_by,
                    claimed_at,
                    new.priority,
                    new.created_by,
                    now_str,
                    now_str,
                    if new.kind.is_empty() { "task" } else { new.kind.as_str() },
                    new.error_signature,
                    new.origin_host,
                    new.budget_secs.max(0),
                    claimed_at,
                ],
            )
            .with_context(|| format!("creating task {id}"))?;
            for dep in &new.depends_on {
                add_dep_tx(tx, &id, dep, now)?;
            }
            for r in &new.resolves {
                let (rid, added) = add_link_tx(tx, &id, r, "resolves", now)?;
                if added {
                    bump_item_tx(tx, &rid, now)?;
                }
            }
            if new.claim {
                let mut meta = BTreeMap::new();
                meta.insert("old_state".into(), serde_json::json!("open"));
                meta.insert("new_state".into(), serde_json::json!("active"));
                meta.insert("owner".into(), serde_json::json!(new.owner));
                add_note_tx(
                    tx,
                    &id,
                    &NewTaskNote {
                        kind: "claim".into(),
                        author: new.created_by.clone(),
                        body: format!("created claimed by {}", new.owner),
                        meta,
                    },
                    now,
                )?;
            }
            require_item_tx(tx, &id)
        })
    }

    /// Atomically claims an `open` task (unowned, or pre-assigned to `owner`)
    /// whose dependencies are all done, moving it to `active` with an
    /// optimistic-lock CAS on `version` (schema v3, design S0 §8).
    #[allow(clippy::too_many_arguments)]
    pub fn claim_task_item(
        &self,
        id: &str,
        owner: &str,
        claim_host: &str,
        claim_agent: &str,
        assigned_by: &str,
        expected_version: Option<i64>,
        author: &str,
    ) -> Result<TaskItemRow> {
        self.claim_task_item_inner(&ClaimParams {
            id,
            owner,
            claim_host,
            claim_agent,
            assigned_by,
            expected_version,
            budget_secs: None,
            author,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn claim_task_item_with_budget(
        &self,
        id: &str,
        owner: &str,
        claim_host: &str,
        claim_agent: &str,
        assigned_by: &str,
        expected_version: Option<i64>,
        budget_secs: Option<i64>,
        author: &str,
    ) -> Result<TaskItemRow> {
        self.claim_task_item_inner(&ClaimParams {
            id,
            owner,
            claim_host,
            claim_agent,
            assigned_by,
            expected_version,
            budget_secs,
            author,
        })
    }

    fn claim_task_item_inner(&self, p: &ClaimParams<'_>) -> Result<TaskItemRow> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, p.id)?;
            let id = item.id.as_str();
            if let Some(v) = p.expected_version
                && item.version != v
            {
                return Err(conflict_error(tx, &item, v).into());
            }
            if item.state != "open" {
                bail!(
                    "cannot claim {id}: state is {:?}, expected \"open\"",
                    item.state
                );
            }
            if !item.owner.is_empty() && item.owner != p.owner {
                bail!("cannot claim {id}: already owned by {}", item.owner);
            }
            let unsatisfied = list_unsatisfied_deps_tx(tx, id)?;
            if !unsatisfied.is_empty() {
                let list: Vec<String> = unsatisfied
                    .iter()
                    .map(|(dep, st)| format!("{dep} ({st})"))
                    .collect();
                bail!(
                    "cannot claim {id}: unsatisfied dependenc(y/ies) {}",
                    list.join(", ")
                );
            }
            let effective_assigned_by = if !p.assigned_by.is_empty() {
                p.assigned_by
            } else {
                item.assigned_by.as_str()
            };
            let effective_budget = match p.budget_secs {
                Some(b) => b.max(0),
                None => item.budget_secs.max(0),
            };
            let now = Time::now();
            let now_str = time_nanos(&now);
            let n = tx
                .execute(
                    "UPDATE task_items
                     SET state = 'active', owner = ?, claim_host = ?, claim_agent = ?,
                         assigned_by = ?, claimed_at = ?, updated_at = ?,
                         budget_secs = ?, last_evidence_at = ?, awaiting_review = 0, version = version + 1
                     WHERE id = ? AND state = 'open' AND (owner = '' OR owner = ?) AND version = ?",
                    params![
                        p.owner,
                        p.claim_host,
                        p.claim_agent,
                        effective_assigned_by,
                        now_str,
                        now_str,
                        effective_budget,
                        now_str,
                        id,
                        p.owner,
                        item.version,
                    ],
                )
                .with_context(|| format!("claiming task {id}"))?;
            if n != 1 {
                bail!("claim conflict on {id}: item was modified concurrently");
            }
            let mut meta = BTreeMap::new();
            meta.insert("old_state".into(), serde_json::json!("open"));
            meta.insert("new_state".into(), serde_json::json!("active"));
            meta.insert("owner".into(), serde_json::json!(p.owner));
            if !effective_assigned_by.is_empty() {
                meta.insert(
                    "assigned_by".into(),
                    serde_json::json!(effective_assigned_by),
                );
            }
            add_note_tx(
                tx,
                id,
                &NewTaskNote {
                    kind: "claim".into(),
                    author: p.author.to_string(),
                    body: format!("claimed by {}", p.owner),
                    meta,
                },
                now,
            )?;
            require_item_tx(tx, id)
        })
    }

    /// Attaches (or re-activates) cleanup artifacts on `id` in one transaction
    /// without bumping `task_items.version`, so concurrent CAS mutations are
    /// unaffected by artifact-only updates (such as `spawn --task-id`).
    pub fn add_task_artifacts(
        &self,
        id: &str,
        expected_version: Option<i64>,
        artifacts: &[NewTaskArtifact],
    ) -> Result<TaskItemRow> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, id)?;
            if let Some(v) = expected_version
                && item.version != v
            {
                return Err(conflict_error(tx, &item, v).into());
            }
            let now = Time::now();
            for art in artifacts {
                add_artifact_tx(tx, &item.id, art, now)?;
            }
            Ok(item)
        })
    }

    /// Appends a note to `id` without bumping its version (design S0 §1.2: a
    /// note alone is no change a `--if-version` fence guards), fenced on
    /// `expected_version` when given.
    pub fn add_task_note(
        &self,
        id: &str,
        expected_version: Option<i64>,
        note: &NewTaskNote,
    ) -> Result<TaskItemRow> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, id)?;
            if let Some(v) = expected_version
                && item.version != v
            {
                return Err(conflict_error(tx, &item, v).into());
            }
            let now = Time::now();
            add_note_tx(tx, &item.id, note, now)?;
            tx.execute(
                "UPDATE task_items SET last_evidence_at = ? WHERE id = ?",
                params![time_nanos(&now), item.id],
            )
            .with_context(|| format!("updating last_evidence_at on {}", item.id))?;
            require_item_tx(tx, &item.id)
        })
    }

    /// Runs a validated mutation over `id` inside a single `BEGIN IMMEDIATE`
    /// transaction with optimistic-lock CAS (`version = version + 1`).
    pub fn mutate_task_item<R>(
        &self,
        id: &str,
        expected_version: Option<i64>,
        f: impl FnOnce(&mut TaskMutateContext<'_>) -> Result<R>,
    ) -> Result<(TaskItemRow, R)> {
        self.mutate_task_item_settling(id, expected_version, "", f)
            .map(|(item, r, _)| (item, r))
    }

    /// Like [`Self::mutate_task_item`], then settles the reports linked to the
    /// item in the same transaction (closing a report on its last done task, a
    /// note when a linked task is cancelled or reopened; design S0 §6). Returns
    /// the reports it changed, for their change events; `author` signs their
    /// notes.
    pub fn mutate_task_item_settling<R>(
        &self,
        id: &str,
        expected_version: Option<i64>,
        author: &str,
        f: impl FnOnce(&mut TaskMutateContext<'_>) -> Result<R>,
    ) -> Result<(TaskItemRow, R, Vec<String>)> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let mut item = require_item_tx(tx, id)?;
            let id = item.id.clone();
            let id = id.as_str();
            let old_version = item.version;
            let old_state = item.state.clone();
            if let Some(v) = expected_version
                && old_version != v
            {
                return Err(conflict_error(tx, &item, v).into());
            }
            let refs = list_refs_tx(tx, id)?;
            let installs = list_installs_tx(tx, id)?;
            let now = Time::now();
            let (result, relinked, link_ends) = {
                let mut ctx = TaskMutateContext {
                    item: &mut item,
                    refs: &refs,
                    installs: &installs,
                    tx,
                    now,
                    relinked: BTreeSet::new(),
                    link_ends: BTreeSet::new(),
                };
                let r = f(&mut ctx)?;
                (r, ctx.relinked, ctx.link_ends)
            };
            let targets_json =
                serde_json::to_string(&item.target_hosts).context("encoding target_hosts")?;
            let now_str = time_nanos(&now);
            let n = tx
                .execute(
                    "UPDATE task_items
                     SET title = ?, body = ?, state = ?, prev_state = ?, blocked_reason = ?,
                         parent_id = ?, source = ?, target_hosts = ?,
                         owner = ?, claim_host = ?, claim_agent = ?, assigned_by = ?,
                         claimed_at = ?, priority = ?, updated_at = ?, closed_at = ?,
                         kind = ?, resolution = ?, outcome = ?, error_signature = ?,
                         origin_host = ?, check_rev = ?, landed_rev = ?,
                         budget_secs = ?, last_evidence_at = ?, check_runs = ?,
                         awaiting_review = ?,
                         version = version + 1
                     WHERE id = ? AND version = ?",
                    params![
                        item.title,
                        item.body,
                        item.state,
                        item.prev_state,
                        item.blocked_reason,
                        opt_fk(&item.parent_id),
                        item.source,
                        targets_json,
                        item.owner,
                        item.claim_host,
                        item.claim_agent,
                        item.assigned_by,
                        time_or_empty(&item.claimed_at),
                        item.priority,
                        now_str,
                        time_or_empty(&item.closed_at),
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
                        id,
                        old_version,
                    ],
                )
                .with_context(|| format!("updating task {id}"))?;
            if n != 1 {
                return Err(TaskUpdateConflictError {
                    id: id.to_string(),
                    expected: old_version,
                    actual: None,
                    ..Default::default()
                }
                .into());
            }
            let updated = require_item_tx(tx, id)?;
            let mut touched =
                settle_linked_reports_tx(tx, &updated, &old_state, &relinked, author, now)?;
            for end in &link_ends {
                if *end != updated.id && !touched.contains(end) {
                    bump_item_tx(tx, end, now)?;
                    touched.push(end.clone());
                }
            }
            let updated = if touched.is_empty() {
                updated
            } else {
                require_item_tx(tx, id)?
            };
            Ok((updated, result, touched))
        })
    }

    /// Blocks `id` (open or active; an already blocked item keeps its
    /// `prev_state` and takes the new reason), fenced on `expected_version`.
    pub fn block_task_item(
        &self,
        id: &str,
        reason: &str,
        expected_version: Option<i64>,
        author: &str,
    ) -> Result<TaskItemRow> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, id)?;
            let id = item.id.as_str();
            if let Some(v) = expected_version
                && item.version != v
            {
                return Err(conflict_error(tx, &item, v).into());
            }
            let prev_state = match item.state.as_str() {
                "open" | "active" => item.state.clone(),
                "blocked" => item.prev_state.clone(),
                other => bail!(
                    "cannot block {id}: state {other:?} cannot transition to \"blocked\" (reopen it first)"
                ),
            };
            let now = Time::now();
            let blocked_reason = if !reason.is_empty() {
                reason.to_string()
            } else {
                item.blocked_reason.clone()
            };
            let now_str = time_nanos(&now);
            let n = tx
                .execute(
                    "UPDATE task_items
                     SET state = 'blocked', prev_state = ?, blocked_reason = ?,
                         updated_at = ?, version = version + 1
                     WHERE id = ? AND version = ?",
                    params![prev_state, blocked_reason, now_str, id, item.version],
                )
                .with_context(|| format!("blocking task {id}"))?;
            if n != 1 {
                bail!("block conflict on {id}: item was modified concurrently");
            }
            let mut meta = BTreeMap::new();
            meta.insert("old_state".into(), serde_json::json!(item.state));
            meta.insert("new_state".into(), serde_json::json!("blocked"));
            let note_body = if !blocked_reason.is_empty() {
                format!("blocked: {blocked_reason}")
            } else {
                "blocked".to_string()
            };
            add_note_tx(
                tx,
                id,
                &NewTaskNote {
                    kind: "transition".into(),
                    author: author.to_string(),
                    body: note_body,
                    meta,
                },
                now,
            )?;
            require_item_tx(tx, id)
        })
    }

    /// How many of `parent`'s children are neither done nor cancelled (the S1
    /// router's seam, design S0 §6).
    pub fn open_children_count(&self, parent: &str) -> Result<u32> {
        let conn = self.conn();
        open_children_count_tx(&conn, parent)
    }
}
