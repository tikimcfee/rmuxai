//! This host's task outbox and hub-side outbox apply/vote/import store helpers
//! (schema v3, design S0 §4-§5).
//!
//! While the hub's task store is unreachable, a host appends the writes that
//! need no fresh read (a report, a vote, a note) to `task_outbox`; the v3
//! migration also appends every pre-v3 `friction` and `findings` row here as an
//! `ImportLegacy` entry. The host's `serve_bus` OutboxWatcher is the only
//! deliverer: it sends pending entries in `seq` order and appends one row to
//! `task_outbox_acks` per entry the store answered. Both tables are
//! append-only; an entry is pending while it has no ack.
//!
//! Writers: the CLI (and migration) appends entries; the OutboxWatcher appends
//! acks. Nothing else writes either table.

use std::collections::{BTreeMap, HashMap};

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde_json::{Map, Value};

use crate::commands::time_key;
use crate::gotime::Time;
use crate::jobs::has_table;
use crate::sqlite::{Store, int, parse_time, query_all, query_one, text};
use crate::task_items::{NewTaskNote, add_note_tx, alloc_id_tx};

/// Ack outcome recorded in `task_outbox_acks` when the hub applied (or
/// previously applied) an outbox entry.
pub const OUTBOX_ACK_APPLIED: &str = "applied";

/// Ack outcome recorded in `task_outbox_acks` when the hub refused an outbox
/// entry (validation/domain error; never retried silently).
pub const OUTBOX_ACK_REFUSED: &str = "refused";

/// Schema for this host's outbox. Created on every host by `Store::migrate`.
pub(crate) const TASK_OUTBOX_SCHEMA: &str = r#"
	CREATE TABLE IF NOT EXISTS task_outbox (
		seq        INTEGER PRIMARY KEY AUTOINCREMENT,
		idem_key   TEXT NOT NULL UNIQUE,
		action     TEXT NOT NULL,
		created_by TEXT NOT NULL,
		created_at TEXT NOT NULL,
		requeue_of INTEGER NOT NULL DEFAULT 0
	);

	CREATE TABLE IF NOT EXISTS task_outbox_acks (
		seq     INTEGER PRIMARY KEY REFERENCES task_outbox(seq),
		outcome TEXT NOT NULL,
		item_id TEXT NOT NULL DEFAULT '',
		detail  TEXT NOT NULL DEFAULT '',
		at      TEXT NOT NULL
	);
"#;

/// Additive columns on outbox/applied tables applied during `Store::migrate`
/// so existing v3 databases gain `requeue_of` (R6/V6) and `applied_by_host`
/// (O1) in place.
pub(crate) const TASK_OUTBOX_ADDED_COLUMNS: &[(&str, &str, &str)] = &[
    ("task_outbox", "requeue_of", "INTEGER NOT NULL DEFAULT 0"),
    (
        "task_applied",
        "applied_by_host",
        "TEXT NOT NULL DEFAULT ''",
    ),
];

/// One row of `task_outbox`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutboxRow {
    pub seq: i64,
    pub idem_key: String,
    pub action: String,
    pub created_by: String,
    pub created_at: Time,
    /// Original refused `seq` when this row was created by `task requeue`
    /// (`0` for normal entries).
    pub requeue_of: i64,
}

/// One row of `task_outbox_acks`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutboxAckRow {
    pub seq: i64,
    pub outcome: String,
    pub item_id: String,
    pub detail: String,
    pub at: Time,
}

/// An outbox entry joined with its optional ack (`None` means waiting).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutboxEntryView {
    pub entry: TaskOutboxRow,
    pub ack: Option<TaskOutboxAckRow>,
}

/// Pending and refused counts for `agent fleet` and `agent task outbox`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TaskOutboxCounts {
    pub waiting: i64,
    pub refused: i64,
}

/// One row of `task_links`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskLinkRow {
    pub task_id: String,
    pub report_id: String,
    pub kind: String,
    pub created_at: Time,
}

/// One row of `task_applied` on the hub store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskAppliedRow {
    pub idem_key: String,
    pub item_id: String,
    pub reply: String,
    pub applied_at: Time,
    pub applied_by_host: String,
}

/// Typed validation/domain error for outbox entry application.
///
/// Only errors carrying [`OutboxValidationError`] (plus typed not-found and
/// version-conflict errors) are acked `refused` by the hub; any other error
/// (SQLite busy/locked, I/O, unexpected bugs) leaves the entry pending for
/// retry (S0 fix-round decision 1 / O2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxValidationError(pub String);

impl std::fmt::Display for OutboxValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for OutboxValidationError {}

/// Wraps a domain/validation refusal message in [`OutboxValidationError`].
pub fn outbox_validation_err(msg: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(OutboxValidationError(msg.into()))
}

/// Returns `true` when `err` (anywhere in its chain) is a typed
/// [`OutboxValidationError`].
pub fn is_outbox_validation_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<OutboxValidationError>().is_some()
}

/// Typed not-found error returned by outbox/vote store helpers so the service
/// layer can map it to `TaskNotFoundError`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutboxNotFoundError {
    pub id: String,
}

impl std::fmt::Display for TaskOutboxNotFoundError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "task {:?} not found", self.id)
    }
}

impl std::error::Error for TaskOutboxNotFoundError {}

/// Result of applying a single idempotent hub write (`Vote`, `Create`, `Note`,
/// or `ImportLegacy`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboxApplyStoreOutcome {
    Applied { item_id: String },
    AlreadyApplied { item_id: String, reply: String },
}

/// Input for recording a `vote` note on a report.
#[derive(Debug, Clone)]
pub struct OutboxVoteInput {
    pub target_id: String,
    pub voter: String,
    pub note: String,
    pub error_signature: String,
    pub expected_version: Option<i64>,
    pub idem_key: Option<String>,
    pub applied_by_host: String,
    pub created_at: Option<Time>,
}

/// Input for creating a report from a queued outbox entry.
#[derive(Debug, Clone)]
pub struct OutboxCreateReportInput {
    pub store_host: String,
    pub idem_key: String,
    pub applied_by_host: String,
    pub title: String,
    pub body: String,
    pub source: String,
    pub owner: String,
    pub claim_host: String,
    pub claim_agent: String,
    pub assigned_by: String,
    pub priority: i32,
    pub created_by: String,
    pub created_at: Time,
    pub error_signature: String,
    pub origin_host: String,
}

/// Input for appending a note from a queued outbox entry.
#[derive(Debug, Clone)]
pub struct OutboxNoteInput {
    pub idem_key: String,
    pub applied_by_host: String,
    pub target_id: String,
    pub author: String,
    pub note: String,
    pub created_at: Time,
}

/// One legacy vote to insert as a `vote` note during `ImportLegacy`.
#[derive(Debug, Clone)]
pub struct LegacyVoteInsert {
    pub author: String,
    pub body: String,
    pub meta: BTreeMap<String, Value>,
    pub created_at: Time,
}

/// Mapped v3 item + notes ready to insert for one `ImportLegacy` outbox entry.
#[derive(Debug, Clone)]
pub struct LegacyImportInput {
    pub store_host: String,
    pub idem_key: String,
    pub applied_by_host: String,
    pub legacy_ref: String,
    pub duplicate_of_idem_key: Option<String>,
    pub title: String,
    pub body: String,
    pub state: String,
    pub outcome: String,
    pub resolution: String,
    pub source: String,
    pub owner: String,
    pub claim_host: String,
    pub claim_agent: String,
    pub claimed_at: Option<Time>,
    pub error_signature: String,
    pub origin_host: String,
    pub created_by: String,
    pub created_at: Time,
    pub updated_at: Time,
    pub closed_at: Option<Time>,
    pub import_note_author: String,
    pub import_note_body: String,
    pub import_note_meta: BTreeMap<String, Value>,
    pub votes: Vec<LegacyVoteInsert>,
}

fn time_or_empty(t: &Time) -> String {
    if t.is_zero() {
        String::new()
    } else {
        time_key(t)
    }
}

fn wire_time_or_none(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parsed = parse_time(trimmed);
    if parsed.is_zero() {
        None
    } else {
        Some(parsed.format_rfc3339_nano())
    }
}

fn table_exists_conn(conn: &Connection, table: &str) -> Result<bool> {
    let n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
            [table],
            |r| int(r, 0),
        )
        .with_context(|| format!("checking table {table}"))?;
    Ok(n > 0)
}

fn table_has_column(conn: &Connection, table: &str, col: &str) -> Result<bool> {
    let n: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name = ?"),
            [col],
            |r| int(r, 0),
        )
        .with_context(|| format!("checking column {table}.{col}"))?;
    Ok(n > 0)
}

fn format_legacy_created_by(filed_by: &str, host: &str) -> String {
    let trimmed = filed_by.trim();
    let actor = trimmed.rsplit_once('@').map_or(trimmed, |(a, _)| a);
    let actor = if actor.is_empty() { "person" } else { actor };
    let host = host.trim();
    if host.is_empty() {
        actor.to_string()
    } else {
        format!("{actor}@{host}")
    }
}

fn scan_outbox_row(row: &Row<'_>) -> rusqlite::Result<TaskOutboxRow> {
    Ok(TaskOutboxRow {
        seq: int(row, 0)?,
        idem_key: text(row, 1)?,
        action: text(row, 2)?,
        created_by: text(row, 3)?,
        created_at: parse_time(&text(row, 4)?),
        requeue_of: int(row, 5)?,
    })
}

fn scan_task_link_row(row: &Row<'_>) -> rusqlite::Result<TaskLinkRow> {
    Ok(TaskLinkRow {
        task_id: text(row, 0)?,
        report_id: text(row, 1)?,
        kind: text(row, 2)?,
        created_at: parse_time(&text(row, 3)?),
    })
}

struct LegacyFrictionRow {
    id: i64,
    uid: String,
    host: String,
    filed_by: String,
    parent: String,
    cwd: String,
    build: String,
    created_at: String,
    updated_at: String,
    kind: String,
    summary: String,
    detail: String,
    command: String,
    status: String,
    accepted_by: String,
    accepted_at: String,
    accept_note: String,
    resolved_by: String,
    resolved_at: String,
    resolution: String,
    duplicate_of: i64,
    practice_path: String,
}

struct LegacyVoteRow {
    friction_id: i64,
    uid: String,
    host: String,
    voter: String,
    created_at: String,
    note: String,
    command: String,
}

struct LegacyFindingRow {
    id: i64,
    uid: String,
    host: String,
    dream_id: i64,
    filed_by: String,
    project: String,
    kind: String,
    summary: String,
    detail: String,
    citations: String,
    status: String,
    owner: String,
    routed_at: String,
    created_at: String,
    updated_at: String,
    resolved_by: String,
    resolved_at: String,
    resolution: String,
    duplicate_of: i64,
}

/// Appends one `ImportLegacy` outbox entry per row of this host's pre-v3
/// `friction` (with its votes) and `findings` tables, keyed `friction:<uid>`
/// and `finding:<uid>`. Runs inside the v2 -> v3 migration transaction, before
/// those tables are dropped; returns how many entries it appended.
///
/// No-op when `friction` and `findings` are absent.
pub(crate) fn enqueue_legacy_rows_tx(tx: &Connection) -> Result<usize> {
    let has_friction = table_exists_conn(tx, "friction")?;
    let has_findings = table_exists_conn(tx, "findings")?;
    if !has_friction && !has_findings {
        return Ok(0);
    }

    // Ensure the outbox table exists even if a standalone migration test runs
    // on a raw SQLite connection without `Store::migrate`.
    tx.execute_batch(TASK_OUTBOX_SCHEMA)
        .context("ensuring task_outbox schema for legacy enqueue")?;

    let fallback_host: String = if table_exists_conn(tx, "task_meta")? {
        tx.query_row(
            "SELECT value FROM task_meta WHERE key = 'store_host'",
            [],
            |r| text(r, 0),
        )
        .optional()
        .context("reading task_meta.store_host")?
        .unwrap_or_default()
    } else {
        String::new()
    };

    let mut enqueued = 0usize;
    let now_fallback = time_key(&Time::now());

    if has_friction {
        let has_practice_path = table_has_column(tx, "friction", "practice_path")?;
        let practice_expr = if has_practice_path {
            "practice_path"
        } else {
            "''"
        };
        let rows = query_all(
            tx,
            &format!(
                "SELECT id, uid, host, filed_by, parent, cwd, build, created_at, updated_at,
                        kind, summary, detail, command, status,
                        accepted_by, accepted_at, accept_note,
                        resolved_by, resolved_at, resolution,
                        COALESCE(duplicate_of, 0), {practice_expr}
                 FROM friction
                 ORDER BY CASE WHEN COALESCE(duplicate_of, 0) = 0 THEN 0 ELSE 1 END, id ASC"
            ),
            [],
            |r| {
                Ok(LegacyFrictionRow {
                    id: int(r, 0)?,
                    uid: text(r, 1)?,
                    host: text(r, 2)?,
                    filed_by: text(r, 3)?,
                    parent: text(r, 4)?,
                    cwd: text(r, 5)?,
                    build: text(r, 6)?,
                    created_at: text(r, 7)?,
                    updated_at: text(r, 8)?,
                    kind: text(r, 9)?,
                    summary: text(r, 10)?,
                    detail: text(r, 11)?,
                    command: text(r, 12)?,
                    status: text(r, 13)?,
                    accepted_by: text(r, 14)?,
                    accepted_at: text(r, 15)?,
                    accept_note: text(r, 16)?,
                    resolved_by: text(r, 17)?,
                    resolved_at: text(r, 18)?,
                    resolution: text(r, 19)?,
                    duplicate_of: int(r, 20)?,
                    practice_path: text(r, 21)?,
                })
            },
        )
        .context("reading legacy friction rows")?;

        let mut id_to_uid: HashMap<i64, String> = HashMap::with_capacity(rows.len());
        for f in &rows {
            let host = if f.host.trim().is_empty() {
                fallback_host.as_str()
            } else {
                f.host.trim()
            };
            let uid = if f.uid.trim().is_empty() {
                format!("{host}-friction-{}", f.id)
            } else {
                f.uid.trim().to_string()
            };
            id_to_uid.insert(f.id, uid);
        }

        let mut votes_by_friction: HashMap<i64, Vec<LegacyVoteRow>> = HashMap::new();
        if table_exists_conn(tx, "friction_votes")? {
            let vote_rows = query_all(
                tx,
                "SELECT friction_id, uid, host, voter, created_at, note, command
                 FROM friction_votes
                 ORDER BY id ASC",
                [],
                |r| {
                    Ok(LegacyVoteRow {
                        friction_id: int(r, 0)?,
                        uid: text(r, 1)?,
                        host: text(r, 2)?,
                        voter: text(r, 3)?,
                        created_at: text(r, 4)?,
                        note: text(r, 5)?,
                        command: text(r, 6)?,
                    })
                },
            )
            .context("reading legacy friction_votes rows")?;
            for v in vote_rows {
                votes_by_friction.entry(v.friction_id).or_default().push(v);
            }
        }

        for f in rows {
            let host = if f.host.trim().is_empty() {
                fallback_host.clone()
            } else {
                f.host.trim().to_string()
            };
            let uid = id_to_uid
                .get(&f.id)
                .cloned()
                .unwrap_or_else(|| format!("{host}-friction-{}", f.id));
            let dup_uid = if f.duplicate_of > 0 && f.duplicate_of != f.id {
                id_to_uid.get(&f.duplicate_of).cloned().unwrap_or_default()
            } else {
                String::new()
            };

            let mut meta = Map::new();
            for (k, v) in [
                ("kind", f.kind.trim()),
                ("cwd", f.cwd.trim()),
                ("build", f.build.trim()),
                ("parent", f.parent.trim()),
                ("practice_path", f.practice_path.trim()),
                ("accept_note", f.accept_note.trim()),
                ("accepted_at", f.accepted_at.trim()),
            ] {
                if !v.is_empty() {
                    meta.insert(k.to_string(), Value::String(v.to_string()));
                }
            }

            let mut votes_json = Vec::new();
            if let Some(vs) = votes_by_friction.remove(&f.id) {
                for v in vs {
                    let mut obj = Map::new();
                    obj.insert("uid".into(), Value::String(v.uid));
                    let voter_host = if v.host.trim().is_empty() {
                        host.as_str()
                    } else {
                        v.host.trim()
                    };
                    let voter = if v.voter.trim().is_empty() {
                        format_legacy_created_by("", voter_host)
                    } else if v.voter.contains('@') || voter_host.is_empty() {
                        v.voter.trim().to_string()
                    } else {
                        format!("{}@{voter_host}", v.voter.trim())
                    };
                    obj.insert("voter".into(), Value::String(voter));
                    if !v.note.is_empty() {
                        obj.insert("note".into(), Value::String(v.note));
                    }
                    if !v.command.is_empty() {
                        obj.insert("command".into(), Value::String(v.command));
                    }
                    if let Some(ts) = wire_time_or_none(&v.created_at) {
                        obj.insert("created_at".into(), Value::String(ts));
                    }
                    votes_json.push(Value::Object(obj));
                }
            }

            let mut action = Map::new();
            action.insert("op".into(), Value::String("import_legacy".into()));
            action.insert("source".into(), Value::String("friction".into()));
            action.insert("uid".into(), Value::String(uid.clone()));
            action.insert("host".into(), Value::String(host.clone()));
            action.insert("number".into(), Value::Number(f.id.into()));
            action.insert("filed_by".into(), Value::String(f.filed_by.clone()));
            action.insert("summary".into(), Value::String(f.summary));
            if !f.detail.is_empty() {
                action.insert("detail".into(), Value::String(f.detail));
            }
            if !f.command.is_empty() {
                action.insert("command".into(), Value::String(f.command));
            }
            action.insert("status".into(), Value::String(f.status));
            if !f.accepted_by.is_empty() {
                action.insert("owner".into(), Value::String(f.accepted_by));
            }
            if !f.resolved_by.is_empty() {
                action.insert("resolved_by".into(), Value::String(f.resolved_by));
            }
            if let Some(ts) = wire_time_or_none(&f.resolved_at) {
                action.insert("resolved_at".into(), Value::String(ts));
            }
            if !f.resolution.is_empty() {
                action.insert("resolution".into(), Value::String(f.resolution));
            }
            if !dup_uid.is_empty() {
                action.insert("duplicate_of".into(), Value::String(dup_uid));
            }
            if let Some(ts) = wire_time_or_none(&f.created_at) {
                action.insert("created_at".into(), Value::String(ts));
            }
            if let Some(ts) = wire_time_or_none(&f.updated_at) {
                action.insert("updated_at".into(), Value::String(ts));
            }
            if !meta.is_empty() {
                action.insert("meta".into(), Value::Object(meta));
            }
            if !votes_json.is_empty() {
                action.insert("votes".into(), Value::Array(votes_json));
            }

            let idem_key = format!("friction:{uid}");
            let action_json = serde_json::to_string(&Value::Object(action))
                .context("encoding legacy friction outbox entry")?;
            let created_by = format_legacy_created_by(&f.filed_by, &host);
            let created_at_parsed = parse_time(&f.created_at);
            let created_at = if created_at_parsed.is_zero() {
                now_fallback.clone()
            } else {
                time_key(&created_at_parsed)
            };
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO task_outbox (idem_key, action, created_by, created_at)
                     VALUES (?, ?, ?, ?)",
                    params![idem_key, action_json, created_by, created_at],
                )
                .with_context(|| format!("enqueuing legacy friction {idem_key}"))?;
            enqueued += inserted;
        }
    }

    if has_findings {
        let rows = query_all(
            tx,
            "SELECT id, uid, host, dream_id, filed_by, project, kind, summary, detail,
                    citations, status, owner, routed_at, created_at, updated_at,
                    resolved_by, resolved_at, resolution, COALESCE(duplicate_of, 0)
             FROM findings
             ORDER BY CASE WHEN COALESCE(duplicate_of, 0) = 0 THEN 0 ELSE 1 END, id ASC",
            [],
            |r| {
                Ok(LegacyFindingRow {
                    id: int(r, 0)?,
                    uid: text(r, 1)?,
                    host: text(r, 2)?,
                    dream_id: int(r, 3)?,
                    filed_by: text(r, 4)?,
                    project: text(r, 5)?,
                    kind: text(r, 6)?,
                    summary: text(r, 7)?,
                    detail: text(r, 8)?,
                    citations: text(r, 9)?,
                    status: text(r, 10)?,
                    owner: text(r, 11)?,
                    routed_at: text(r, 12)?,
                    created_at: text(r, 13)?,
                    updated_at: text(r, 14)?,
                    resolved_by: text(r, 15)?,
                    resolved_at: text(r, 16)?,
                    resolution: text(r, 17)?,
                    duplicate_of: int(r, 18)?,
                })
            },
        )
        .context("reading legacy findings rows")?;

        let mut id_to_uid: HashMap<i64, String> = HashMap::with_capacity(rows.len());
        for f in &rows {
            let host = if f.host.trim().is_empty() {
                fallback_host.as_str()
            } else {
                f.host.trim()
            };
            let uid = if f.uid.trim().is_empty() {
                format!("{host}-finding-{}", f.id)
            } else {
                f.uid.trim().to_string()
            };
            id_to_uid.insert(f.id, uid);
        }

        for f in rows {
            let host = if f.host.trim().is_empty() {
                fallback_host.clone()
            } else {
                f.host.trim().to_string()
            };
            let uid = id_to_uid
                .get(&f.id)
                .cloned()
                .unwrap_or_else(|| format!("{host}-finding-{}", f.id));
            let dup_uid = if f.duplicate_of > 0 && f.duplicate_of != f.id {
                id_to_uid.get(&f.duplicate_of).cloned().unwrap_or_default()
            } else {
                String::new()
            };

            let mut meta = Map::new();
            for (k, v) in [
                ("project", f.project.trim()),
                ("kind", f.kind.trim()),
                ("routed_at", f.routed_at.trim()),
            ] {
                if !v.is_empty() {
                    meta.insert(k.to_string(), Value::String(v.to_string()));
                }
            }
            let cit = f.citations.trim();
            if !cit.is_empty() && cit != "[]" {
                meta.insert("citations".into(), Value::String(cit.to_string()));
            }
            if f.dream_id > 0 {
                meta.insert("dream_id".into(), Value::String(f.dream_id.to_string()));
            }

            let mut action = Map::new();
            action.insert("op".into(), Value::String("import_legacy".into()));
            action.insert("source".into(), Value::String("finding".into()));
            action.insert("uid".into(), Value::String(uid.clone()));
            action.insert("host".into(), Value::String(host.clone()));
            action.insert("number".into(), Value::Number(f.id.into()));
            action.insert("filed_by".into(), Value::String(f.filed_by.clone()));
            action.insert("summary".into(), Value::String(f.summary));
            if !f.detail.is_empty() {
                action.insert("detail".into(), Value::String(f.detail));
            }
            action.insert("status".into(), Value::String(f.status));
            if !f.owner.is_empty() {
                action.insert("owner".into(), Value::String(f.owner));
            }
            if !f.resolved_by.is_empty() {
                action.insert("resolved_by".into(), Value::String(f.resolved_by));
            }
            if let Some(ts) = wire_time_or_none(&f.resolved_at) {
                action.insert("resolved_at".into(), Value::String(ts));
            }
            if !f.resolution.is_empty() {
                action.insert("resolution".into(), Value::String(f.resolution));
            }
            if !dup_uid.is_empty() {
                action.insert("duplicate_of".into(), Value::String(dup_uid));
            }
            if let Some(ts) = wire_time_or_none(&f.created_at) {
                action.insert("created_at".into(), Value::String(ts));
            }
            if let Some(ts) = wire_time_or_none(&f.updated_at) {
                action.insert("updated_at".into(), Value::String(ts));
            }
            if !meta.is_empty() {
                action.insert("meta".into(), Value::Object(meta));
            }

            let idem_key = format!("finding:{uid}");
            let action_json = serde_json::to_string(&Value::Object(action))
                .context("encoding legacy finding outbox entry")?;
            let created_by = format_legacy_created_by(&f.filed_by, &host);
            let created_at_parsed = parse_time(&f.created_at);
            let created_at = if created_at_parsed.is_zero() {
                now_fallback.clone()
            } else {
                time_key(&created_at_parsed)
            };
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO task_outbox (idem_key, action, created_by, created_at)
                     VALUES (?, ?, ?, ?)",
                    params![idem_key, action_json, created_by, created_at],
                )
                .with_context(|| format!("enqueuing legacy finding {idem_key}"))?;
            enqueued += inserted;
        }
    }

    Ok(enqueued)
}

fn check_applied_tx(
    tx: &Connection,
    idem_key: &str,
    caller_host: &str,
) -> Result<Option<(String, String)>> {
    let row: Option<(String, String, String)> = tx
        .query_row(
            "SELECT item_id, reply, applied_by_host FROM task_applied WHERE idem_key = ?",
            [idem_key],
            |r| Ok((text(r, 0)?, text(r, 1)?, text(r, 2)?)),
        )
        .optional()
        .with_context(|| format!("checking task_applied for {idem_key}"))?;
    let Some((item_id, reply, applied_by_host)) = row else {
        return Ok(None);
    };
    if !applied_by_host.is_empty()
        && !caller_host.is_empty()
        && !applied_by_host.eq_ignore_ascii_case(caller_host)
    {
        return Err(outbox_validation_err(format!(
            "outbox idem_key {idem_key:?} was already applied by host {applied_by_host:?}"
        )));
    }
    Ok(Some((item_id, reply)))
}

fn record_applied_tx(
    tx: &Connection,
    idem_key: &str,
    item_id: &str,
    reply: &str,
    applied_by_host: &str,
    at: &Time,
) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO task_applied (idem_key, item_id, reply, applied_at, applied_by_host)
         VALUES (?, ?, ?, ?, ?)",
        params![idem_key, item_id, reply, time_key(at), applied_by_host],
    )
    .with_context(|| format!("recording task_applied for {idem_key}"))?;
    Ok(())
}

/// Returns the host that imported `item_id`, reading ONLY import rows in
/// `task_applied` (ignoring votes/notes/creates from other hosts — C14).
fn import_owner_host_tx(tx: &Connection, item_id: &str) -> Result<Option<String>> {
    tx.query_row(
        "SELECT applied_by_host FROM task_applied
         WHERE item_id = ?
           AND applied_by_host != ''
           AND (reply LIKE 'imported as %' OR reply LIKE 'already imported as %')
         ORDER BY applied_at ASC, rowid ASC
         LIMIT 1",
        [item_id],
        |r| text(r, 0),
    )
    .optional()
    .with_context(|| format!("checking import owner host for {item_id}"))
}

/// Computes the natural `<source>:<uid>` idempotency key of a legacy import
/// record from its import note metadata (and `legacy_ref` source prefix when
/// `legacy_source` is absent), so requeued `ImportLegacy` entries still bind
/// their natural key for duplicate target resolution (C7).
fn legacy_natural_idem_key(input: &LegacyImportInput) -> Option<String> {
    let uid = input
        .import_note_meta
        .get("legacy_uid")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let source = input
        .import_note_meta
        .get("legacy_source")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| input.legacy_ref.split_once(':').map(|(s, _)| s.trim()))
        .filter(|s| !s.is_empty())?;
    Some(format!("{source}:{uid}"))
}

/// Resolves a legacy duplicate's target item id, checking:
/// 1. `task_applied(target_key)` scoped to `caller_host`;
/// 2. `task_notes` (`kind = 'import'`) matching `legacy_uid` + source (C7,
///    when the original was imported under a fresh requeue key);
/// 3. `task_items.legacy_ref = target_key` directly.
///
/// Any fallback hit enforces O1 against [`import_owner_host_tx`] (C14).
fn resolve_legacy_target_tx(
    tx: &Connection,
    target_key: &str,
    caller_host: &str,
) -> Result<Option<String>> {
    if let Some((target_id, _)) = check_applied_tx(tx, target_key, caller_host)? {
        return Ok(Some(target_id));
    }
    let mut candidate: Option<String> = None;
    if let Some((source, uid)) = target_key.split_once(':')
        && !source.is_empty()
        && !uid.is_empty()
    {
        let ref_prefix = format!("{source}:%");
        candidate = tx
            .query_row(
                "SELECT n.item_id
                 FROM task_notes n
                 JOIN task_items i ON i.id = n.item_id
                 WHERE n.kind = 'import'
                   AND json_extract(n.meta, '$.legacy_uid') = ?
                   AND (
                       json_extract(n.meta, '$.legacy_source') = ?
                       OR (json_extract(n.meta, '$.legacy_source') IS NULL AND i.legacy_ref LIKE ?)
                   )
                 ORDER BY n.id ASC
                 LIMIT 1",
                params![uid, source, ref_prefix],
                |r| text(r, 0),
            )
            .optional()
            .with_context(|| {
                format!("looking up legacy duplicate target {target_key:?} by import note")
            })?;
    }
    if candidate.is_none() {
        candidate = tx
            .query_row(
                "SELECT id FROM task_items WHERE legacy_ref = ? LIMIT 1",
                [target_key],
                |r| text(r, 0),
            )
            .optional()
            .with_context(|| {
                format!("looking up legacy duplicate target {target_key:?} by legacy_ref")
            })?;
    }
    let Some(target_id) = candidate else {
        return Ok(None);
    };
    if let Some(host) = import_owner_host_tx(tx, &target_id)?
        && !caller_host.is_empty()
        && !host.eq_ignore_ascii_case(caller_host)
    {
        return Err(outbox_validation_err(format!(
            "outbox idem_key {target_key:?} was already applied by host {host:?}"
        )));
    }
    Ok(Some(target_id))
}

impl Store {
    /// Runs [`enqueue_legacy_rows_tx`] inside a `BEGIN IMMEDIATE` transaction
    /// (called by tests and standalone migration checks; the v2 -> v3 migration
    /// calls `enqueue_legacy_rows_tx` directly in its own transaction).
    pub fn enqueue_legacy_rows(&self) -> Result<usize> {
        self.in_tx(|tx| enqueue_legacy_rows_tx(tx))
    }

    /// Appends one entry to this host's `task_outbox` and returns its monotonic `seq`.
    pub fn append_task_outbox(
        &self,
        idem_key: &str,
        action_json: &str,
        created_by: &str,
        created_at: &Time,
    ) -> Result<i64> {
        if idem_key.trim().is_empty() {
            bail!("outbox idem_key cannot be empty");
        }
        let ts = if created_at.is_zero() {
            time_key(&Time::now())
        } else {
            time_key(created_at)
        };
        self.in_tx(|tx| {
            tx.execute(
                "INSERT INTO task_outbox (idem_key, action, created_by, created_at)
                 VALUES (?, ?, ?, ?)",
                params![idem_key, action_json, created_by, ts],
            )
            .with_context(|| format!("appending task_outbox {idem_key}"))?;
            Ok(tx.last_insert_rowid())
        })
    }

    /// Lists all pending (unacked) entries in `task_outbox` in ascending `seq` order.
    pub fn list_pending_task_outbox(&self) -> Result<Vec<TaskOutboxRow>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_outbox")? {
            return Ok(Vec::new());
        }
        query_all(
            &conn,
            "SELECT o.seq, o.idem_key, o.action, o.created_by, o.created_at, o.requeue_of
             FROM task_outbox o
             LEFT JOIN task_outbox_acks a ON a.seq = o.seq
             WHERE a.seq IS NULL
             ORDER BY o.seq ASC",
            [],
            scan_outbox_row,
        )
        .context("listing pending task_outbox rows")
    }

    /// Lists every entry that is either still waiting (no ack) or was refused
    /// (`outcome = 'refused'`) and has not yet been requeued, in ascending
    /// `seq` order (`agent task outbox`).
    pub fn list_task_outbox_waiting_and_refused(&self) -> Result<Vec<TaskOutboxEntryView>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_outbox")? {
            return Ok(Vec::new());
        }
        query_all(
            &conn,
            "SELECT o.seq, o.idem_key, o.action, o.created_by, o.created_at, o.requeue_of,
                    a.outcome, a.item_id, a.detail, a.at
             FROM task_outbox o
             LEFT JOIN task_outbox_acks a ON a.seq = o.seq
             WHERE a.seq IS NULL
                OR (
                    a.outcome = ?
                    AND NOT EXISTS (SELECT 1 FROM task_outbox r WHERE r.requeue_of = o.seq)
                )
             ORDER BY o.seq ASC",
            [OUTBOX_ACK_REFUSED],
            |r| {
                let entry = scan_outbox_row(r)?;
                let outcome: Option<String> = r.get(6)?;
                let ack = outcome.map(|outcome| -> rusqlite::Result<TaskOutboxAckRow> {
                    Ok(TaskOutboxAckRow {
                        seq: entry.seq,
                        outcome,
                        item_id: text(r, 7)?,
                        detail: text(r, 8)?,
                        at: parse_time(&text(r, 9)?),
                    })
                });
                Ok(TaskOutboxEntryView {
                    entry,
                    ack: ack.transpose()?,
                })
            },
        )
        .context("listing waiting and refused task_outbox rows")
    }

    /// Counts waiting entries and unrequeued refused entries in `task_outbox`
    /// (`agent fleet`).
    pub fn count_task_outbox(&self) -> Result<TaskOutboxCounts> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_outbox")? {
            return Ok(TaskOutboxCounts::default());
        }
        let (waiting, refused) = conn
            .query_row(
                "SELECT
                    COALESCE(SUM(CASE WHEN a.seq IS NULL THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE
                        WHEN a.outcome = ?
                         AND NOT EXISTS (SELECT 1 FROM task_outbox r WHERE r.requeue_of = o.seq)
                        THEN 1 ELSE 0 END), 0)
                 FROM task_outbox o
                 LEFT JOIN task_outbox_acks a ON a.seq = o.seq",
                [OUTBOX_ACK_REFUSED],
                |r| Ok((int(r, 0)?, int(r, 1)?)),
            )
            .context("counting task_outbox entries")?;
        Ok(TaskOutboxCounts { waiting, refused })
    }

    /// Requeues a previously refused outbox entry by appending a new row with
    /// the same action and `created_by`, a fresh `new_idem_key`, and
    /// `requeue_of = seq`. Both `task_outbox` and `task_outbox_acks` stay
    /// append-only; once requeued, `seq` is no longer counted as refused.
    pub fn requeue_task_outbox(
        &self,
        seq: i64,
        new_idem_key: &str,
        at: &Time,
    ) -> Result<TaskOutboxRow> {
        if seq < 1 {
            bail!("outbox seq must be >= 1 (got {seq})");
        }
        if new_idem_key.trim().is_empty() {
            bail!("requeue idem_key cannot be empty");
        }
        let fallback_ts = if at.is_zero() {
            time_key(&Time::now())
        } else {
            time_key(at)
        };
        self.in_tx(|tx| {
            let existing: Option<(String, String, String, Option<String>)> = tx
                .query_row(
                    "SELECT o.action, o.created_by, o.created_at, a.outcome
                     FROM task_outbox o
                     LEFT JOIN task_outbox_acks a ON a.seq = o.seq
                     WHERE o.seq = ?",
                    [seq],
                    |r| Ok((text(r, 0)?, text(r, 1)?, text(r, 2)?, r.get(3)?)),
                )
                .optional()
                .with_context(|| format!("reading task_outbox #{seq} for requeue"))?;
            let Some((action, created_by, orig_created_at, outcome)) = existing else {
                bail!("outbox entry #{seq} not found");
            };
            match outcome.as_deref() {
                None => bail!("outbox entry #{seq} is still waiting (not refused)"),
                Some(OUTBOX_ACK_APPLIED) => bail!("outbox entry #{seq} was already applied"),
                Some(OUTBOX_ACK_REFUSED) => {}
                Some(other) => bail!("outbox entry #{seq} has status {other:?}, not refused"),
            }
            if let Some(prev_requeue) = tx
                .query_row(
                    "SELECT seq FROM task_outbox WHERE requeue_of = ? LIMIT 1",
                    [seq],
                    |r| int(r, 0),
                )
                .optional()
                .with_context(|| format!("checking requeue status for task_outbox #{seq}"))?
            {
                bail!("outbox entry #{seq} was already requeued as #{prev_requeue}");
            }
            let created_at_str = if orig_created_at.trim().is_empty() {
                fallback_ts.clone()
            } else {
                orig_created_at
            };
            tx.execute(
                "INSERT INTO task_outbox (idem_key, action, created_by, created_at, requeue_of)
                 VALUES (?, ?, ?, ?, ?)",
                params![new_idem_key, action, created_by, created_at_str, seq],
            )
            .with_context(|| format!("requeuing task_outbox #{seq}"))?;
            let new_seq = tx.last_insert_rowid();
            Ok(TaskOutboxRow {
                seq: new_seq,
                idem_key: new_idem_key.to_string(),
                action,
                created_by,
                created_at: parse_time(&created_at_str),
                requeue_of: seq,
            })
        })
    }

    /// Appends one ack row to `task_outbox_acks` (`applied` or `refused`).
    pub fn ack_task_outbox(
        &self,
        seq: i64,
        outcome: &str,
        item_id: &str,
        detail: &str,
        at: &Time,
    ) -> Result<()> {
        if outcome != OUTBOX_ACK_APPLIED && outcome != OUTBOX_ACK_REFUSED {
            bail!("invalid task_outbox_acks outcome {outcome:?}");
        }
        let ts = if at.is_zero() {
            time_key(&Time::now())
        } else {
            time_key(at)
        };
        self.in_tx(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO task_outbox_acks (seq, outcome, item_id, detail, at)
                 VALUES (?, ?, ?, ?, ?)",
                params![seq, outcome, item_id, detail, ts],
            )
            .with_context(|| format!("acking task_outbox seq {seq}"))?;
            Ok(())
        })
    }

    /// Appends a batch of ack rows to `task_outbox_acks` in one transaction.
    pub fn ack_task_outbox_batch(
        &self,
        acks: &[(i64, String, String, String, Time)],
    ) -> Result<()> {
        if acks.is_empty() {
            return Ok(());
        }
        for (_, outcome, _, _, _) in acks {
            if outcome != OUTBOX_ACK_APPLIED && outcome != OUTBOX_ACK_REFUSED {
                bail!("invalid task_outbox_acks outcome {outcome:?}");
            }
        }
        self.in_tx(|tx| {
            for (seq, outcome, item_id, detail, at) in acks {
                let ts = if at.is_zero() {
                    time_key(&Time::now())
                } else {
                    time_key(at)
                };
                tx.execute(
                    "INSERT OR IGNORE INTO task_outbox_acks (seq, outcome, item_id, detail, at)
                     VALUES (?, ?, ?, ?, ?)",
                    params![seq, outcome, item_id, detail, ts],
                )
                .with_context(|| format!("acking task_outbox seq {seq}"))?;
            }
            Ok(())
        })
    }

    /// Reads one row of `task_applied` by `idem_key` (None if absent).
    pub fn get_task_applied(&self, idem_key: &str) -> Result<Option<TaskAppliedRow>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_applied")? {
            return Ok(None);
        }
        query_one(
            &conn,
            "SELECT idem_key, item_id, reply, applied_at, applied_by_host
             FROM task_applied WHERE idem_key = ?",
            [idem_key],
            |r| {
                Ok(TaskAppliedRow {
                    idem_key: text(r, 0)?,
                    item_id: text(r, 1)?,
                    reply: text(r, 2)?,
                    applied_at: parse_time(&text(r, 3)?),
                    applied_by_host: text(r, 4)?,
                })
            },
        )
        .with_context(|| format!("reading task_applied {idem_key}"))
    }

    /// Records a `vote` note on a report (following a one-hop `duplicate` link
    /// if the named report was closed as a duplicate).
    ///
    /// When `input.idem_key` is `Some`, checks and records `task_applied` in
    /// the same `BEGIN IMMEDIATE` transaction.
    pub fn record_report_vote(&self, input: &OutboxVoteInput) -> Result<OutboxApplyStoreOutcome> {
        let now = input.created_at.unwrap_or_else(Time::now);
        let now = if now.is_zero() { Time::now() } else { now };
        self.in_tx(|tx| {
            if let Some(key) = &input.idem_key
                && let Some((item_id, reply)) = check_applied_tx(tx, key, &input.applied_by_host)?
            {
                return Ok(OutboxApplyStoreOutcome::AlreadyApplied { item_id, reply });
            }

            struct VoteTargetRow {
                id: String,
                state: String,
                version: i64,
                kind: String,
                outcome: String,
                resolution: String,
            }

            let read_row = |id: &str| -> Result<Option<VoteTargetRow>> {
                tx.query_row(
                    "SELECT id, state, version, kind, outcome, resolution
                     FROM task_items WHERE id = ?",
                    [id],
                    |r| {
                        Ok(VoteTargetRow {
                            id: text(r, 0)?,
                            state: text(r, 1)?,
                            version: int(r, 2)?,
                            kind: text(r, 3)?,
                            outcome: text(r, 4)?,
                            resolution: text(r, 5)?,
                        })
                    },
                )
                .optional()
                .with_context(|| format!("reading task {id} for vote"))
            };

            let Some(mut row) = read_row(&input.target_id)? else {
                return Err(anyhow::Error::new(TaskOutboxNotFoundError {
                    id: input.target_id.clone(),
                }));
            };

            // Check `--if-version` against the report the caller named, before
            // following a duplicate redirect (F6).
            if let Some(expected) = input.expected_version
                && row.version != expected
            {
                let full = crate::task_items::require_item_tx(tx, &row.id)?;
                return Err(anyhow::Error::new(crate::task_items::conflict_error(
                    tx, &full, expected,
                )));
            }

            // Follow one-hop duplicate link so votes on a duplicate accrue to its original.
            let mut via_duplicate: Option<String> = None;
            if row.outcome == "duplicate"
                && let Some(orig_id) = tx
                    .query_row(
                        "SELECT report_id FROM task_links WHERE task_id = ? AND kind = 'duplicate' LIMIT 1",
                        [&row.id],
                        |r| text(r, 0),
                    )
                    .optional()
                    .context("checking duplicate link for vote")?
                && let Some(orig) = read_row(&orig_id)?
            {
                via_duplicate = Some(row.id.clone());
                row = orig;
            }

            let VoteTargetRow {
                id: item_id,
                state,
                version: _,
                kind,
                outcome,
                resolution,
            } = row;
            if kind != "report" {
                return Err(outbox_validation_err(format!(
                    "{item_id} is a {kind}, not a report; votes apply only to reports"
                )));
            }
            if state == "done" || state == "cancelled" {
                let how = if !outcome.is_empty() {
                    outcome.as_str()
                } else {
                    state.as_str()
                };
                let via = via_duplicate
                    .as_deref()
                    .map(|d| format!("; {d} is a duplicate of it"))
                    .unwrap_or_default();
                let res_part = if resolution.trim().is_empty() {
                    String::new()
                } else {
                    format!(" ({})", resolution.trim())
                };
                return Err(outbox_validation_err(format!(
                    "report {item_id} is closed as {how}{res_part}{via}; if it still gets in your way, file a new report with agent friction add"
                )));
            }

            let mut meta = BTreeMap::new();
            if !input.error_signature.is_empty() {
                meta.insert(
                    "error_signature".into(),
                    Value::String(input.error_signature.clone()),
                );
            }
            if let Some(dup_id) = via_duplicate {
                meta.insert("via_duplicate".into(), Value::String(dup_id));
            }
            add_note_tx(
                tx,
                &item_id,
                &NewTaskNote {
                    kind: "vote".into(),
                    author: input.voter.clone(),
                    body: input.note.clone(),
                    meta,
                },
                now,
            )?;

            if let Some(key) = &input.idem_key {
                record_applied_tx(
                    tx,
                    key,
                    &item_id,
                    &format!("voted on {item_id}"),
                    &input.applied_by_host,
                    &now,
                )?;
            }
            Ok(OutboxApplyStoreOutcome::Applied { item_id })
        })
    }

    /// Creates a report from a queued outbox `Create` entry in its own
    /// transaction, idempotent on `idem_key`.
    pub fn apply_outbox_create_report(
        &self,
        input: &OutboxCreateReportInput,
    ) -> Result<OutboxApplyStoreOutcome> {
        let ts = if input.created_at.is_zero() {
            Time::now()
        } else {
            input.created_at
        };
        let ts_str = time_key(&ts);
        let applied_at = Time::now();
        self.in_tx(|tx| {
            if let Some((item_id, reply)) =
                check_applied_tx(tx, &input.idem_key, &input.applied_by_host)?
            {
                return Ok(OutboxApplyStoreOutcome::AlreadyApplied { item_id, reply });
            }
            let id = alloc_id_tx(tx, &input.store_host, "next_task_seq", "-t")?;
            tx.execute(
                "INSERT INTO task_items (
                    id, title, body, state, prev_state, blocked_reason,
                    parent_id, source, target_hosts, owner, claim_host, claim_agent,
                    assigned_by, claimed_at, priority, created_by, created_at,
                    updated_at, closed_at, version,
                    kind, resolution, outcome, error_signature, origin_host,
                    legacy_ref, check_rev, landed_rev
                 ) VALUES (
                    ?, ?, ?, 'open', '', '',
                    NULL, ?, '[]', ?, ?, ?,
                    ?, '', ?, ?, ?,
                    ?, '', 1,
                    'report', '', '', ?, ?,
                    '', '', ''
                 )",
                params![
                    id,
                    input.title,
                    input.body,
                    input.source,
                    input.owner,
                    input.claim_host,
                    input.claim_agent,
                    input.assigned_by,
                    input.priority,
                    input.created_by,
                    ts_str,
                    ts_str,
                    input.error_signature,
                    input.origin_host,
                ],
            )
            .with_context(|| format!("inserting outbox report {id}"))?;
            record_applied_tx(
                tx,
                &input.idem_key,
                &id,
                &format!("created {id}"),
                &input.applied_by_host,
                &applied_at,
            )?;
            Ok(OutboxApplyStoreOutcome::Applied { item_id: id })
        })
    }

    /// Appends a note from a queued outbox `Note` entry in its own transaction,
    /// idempotent on `idem_key`. Does not bump `version`.
    pub fn apply_outbox_note(&self, input: &OutboxNoteInput) -> Result<OutboxApplyStoreOutcome> {
        let ts = if input.created_at.is_zero() {
            Time::now()
        } else {
            input.created_at
        };
        let applied_at = Time::now();
        self.in_tx(|tx| {
            if let Some((item_id, reply)) =
                check_applied_tx(tx, &input.idem_key, &input.applied_by_host)?
            {
                return Ok(OutboxApplyStoreOutcome::AlreadyApplied { item_id, reply });
            }
            let exists: Option<String> = tx
                .query_row(
                    "SELECT id FROM task_items WHERE id = ?",
                    [&input.target_id],
                    |r| text(r, 0),
                )
                .optional()
                .with_context(|| format!("checking task {} for outbox note", input.target_id))?;
            let Some(item_id) = exists else {
                return Err(anyhow::Error::new(TaskOutboxNotFoundError {
                    id: input.target_id.clone(),
                }));
            };
            add_note_tx(
                tx,
                &item_id,
                &NewTaskNote {
                    kind: "note".into(),
                    author: input.author.clone(),
                    body: input.note.clone(),
                    meta: BTreeMap::new(),
                },
                ts,
            )?;
            record_applied_tx(
                tx,
                &input.idem_key,
                &item_id,
                &format!("noted {item_id}"),
                &input.applied_by_host,
                &applied_at,
            )?;
            Ok(OutboxApplyStoreOutcome::Applied { item_id })
        })
    }

    /// Inserts one `ImportLegacy` report with its preserved timestamps, votes,
    /// `import` note, and optional `duplicate` link atomically in its own
    /// `BEGIN IMMEDIATE` transaction, idempotent on both
    /// `task_applied(idem_key)` (scoped to `applied_by_host`) and
    /// `task_items.legacy_ref`.
    ///
    /// Returns `(outcome, linked_target_id)`. When a `duplicate` link is added,
    /// the target report's `version` is bumped in the same transaction (S3).
    pub fn apply_outbox_import_legacy(
        &self,
        input: &LegacyImportInput,
    ) -> Result<(OutboxApplyStoreOutcome, Option<String>)> {
        let created_at = if input.created_at.is_zero() {
            Time::now()
        } else {
            input.created_at
        };
        let updated_at = if input.updated_at.is_zero() {
            created_at
        } else {
            input.updated_at
        };
        let closed_at_str = input
            .closed_at
            .as_ref()
            .map(time_or_empty)
            .unwrap_or_default();
        let claimed_at_str = input
            .claimed_at
            .as_ref()
            .map(time_or_empty)
            .unwrap_or_default();
        let applied_at = Time::now();

        let natural_key = legacy_natural_idem_key(input);

        self.in_tx(|tx| {
            if let Some((item_id, reply)) =
                check_applied_tx(tx, &input.idem_key, &input.applied_by_host)?
            {
                return Ok((
                    OutboxApplyStoreOutcome::AlreadyApplied { item_id, reply },
                    None,
                ));
            }
            if let Some(nk) = natural_key.as_deref()
                && nk != input.idem_key
                && let Some((item_id, reply)) = check_applied_tx(tx, nk, &input.applied_by_host)?
            {
                record_applied_tx(
                    tx,
                    &input.idem_key,
                    &item_id,
                    &reply,
                    &input.applied_by_host,
                    &applied_at,
                )?;
                return Ok((
                    OutboxApplyStoreOutcome::AlreadyApplied { item_id, reply },
                    None,
                ));
            }
            if !input.legacy_ref.is_empty()
                && let Some(existing_id) = tx
                    .query_row(
                        "SELECT id FROM task_items WHERE legacy_ref = ?",
                        [&input.legacy_ref],
                        |r| text(r, 0),
                    )
                    .optional()
                    .with_context(|| format!("checking legacy_ref {}", input.legacy_ref))?
            {
                // Verify the existing legacy item was not imported by another host (O1 + C14).
                if let Some(host) = import_owner_host_tx(tx, &existing_id)?
                    && !input.applied_by_host.is_empty()
                    && !host.eq_ignore_ascii_case(&input.applied_by_host)
                {
                    return Err(outbox_validation_err(format!(
                        "legacy record {:?} was already imported by host {host:?}",
                        input.legacy_ref
                    )));
                }
                let reply = format!("already imported as {existing_id}");
                record_applied_tx(
                    tx,
                    &input.idem_key,
                    &existing_id,
                    &reply,
                    &input.applied_by_host,
                    &applied_at,
                )?;
                if let Some(nk) = natural_key.as_deref()
                    && nk != input.idem_key
                {
                    record_applied_tx(
                        tx,
                        nk,
                        &existing_id,
                        &reply,
                        &input.applied_by_host,
                        &applied_at,
                    )?;
                }
                return Ok((
                    OutboxApplyStoreOutcome::AlreadyApplied {
                        item_id: existing_id,
                        reply,
                    },
                    None,
                ));
            }

            // Resolve optional duplicate target BEFORE allocating or inserting
            // anything so a missing/invalid target refuses cleanly with no
            // unlinked orphan item (O1 + O6 + C7).
            let mut linked_target: Option<String> = None;
            if let Some(target_key) = input.duplicate_of_idem_key.as_deref() {
                if target_key == input.idem_key || Some(target_key) == natural_key.as_deref() {
                    return Err(outbox_validation_err(
                        "legacy duplicate cannot reference itself".to_string(),
                    ));
                }
                let Some(target_id) =
                    resolve_legacy_target_tx(tx, target_key, &input.applied_by_host)?
                else {
                    return Err(outbox_validation_err(format!(
                        "legacy duplicate target {target_key:?} has not been imported yet"
                    )));
                };
                let target_kind: Option<String> = tx
                    .query_row(
                        "SELECT kind FROM task_items WHERE id = ?",
                        [&target_id],
                        |r| text(r, 0),
                    )
                    .optional()
                    .with_context(|| format!("checking target {target_id} for duplicate link"))?;
                if target_kind.as_deref() != Some("report") {
                    return Err(outbox_validation_err(format!(
                        "legacy duplicate target {target_id} is not a report"
                    )));
                }
                linked_target = Some(target_id);
            }

            let id = alloc_id_tx(tx, &input.store_host, "next_task_seq", "-t")?;
            tx.execute(
                "INSERT INTO task_items (
                    id, title, body, state, prev_state, blocked_reason,
                    parent_id, source, target_hosts, owner, claim_host, claim_agent,
                    assigned_by, claimed_at, priority, created_by, created_at,
                    updated_at, closed_at, version,
                    kind, resolution, outcome, error_signature, origin_host,
                    legacy_ref, check_rev, landed_rev
                 ) VALUES (
                    ?, ?, ?, ?, '', '',
                    NULL, ?, '[]', ?, ?, ?,
                    '', ?, 2, ?, ?,
                    ?, ?, 1,
                    'report', ?, ?, ?, ?,
                    ?, '', ''
                 )",
                params![
                    id,
                    input.title,
                    input.body,
                    input.state,
                    input.source,
                    input.owner,
                    input.claim_host,
                    input.claim_agent,
                    claimed_at_str,
                    input.created_by,
                    time_key(&created_at),
                    time_key(&updated_at),
                    closed_at_str,
                    input.resolution,
                    input.outcome,
                    input.error_signature,
                    input.origin_host,
                    input.legacy_ref,
                ],
            )
            .with_context(|| format!("importing legacy item {} as {id}", input.legacy_ref))?;

            add_note_tx(
                tx,
                &id,
                &NewTaskNote {
                    kind: "import".into(),
                    author: input.import_note_author.clone(),
                    body: input.import_note_body.clone(),
                    meta: input.import_note_meta.clone(),
                },
                created_at,
            )?;

            for v in &input.votes {
                let vts = if v.created_at.is_zero() {
                    created_at
                } else {
                    v.created_at
                };
                add_note_tx(
                    tx,
                    &id,
                    &NewTaskNote {
                        kind: "vote".into(),
                        author: v.author.clone(),
                        body: v.body.clone(),
                        meta: v.meta.clone(),
                    },
                    vts,
                )?;
            }

            if let Some(target_id) = &linked_target {
                let link_ts = time_key(&applied_at);
                let inserted = tx
                    .execute(
                        "INSERT OR IGNORE INTO task_links (task_id, report_id, kind, created_at)
                         VALUES (?, ?, 'duplicate', ?)",
                        params![id, target_id, link_ts],
                    )
                    .with_context(|| format!("linking duplicate {id} -> {target_id}"))?;
                if inserted > 0 {
                    crate::task_items::bump_item_tx(tx, &id, applied_at)?;
                    crate::task_items::bump_item_tx(tx, target_id, applied_at)?;
                }
            }

            let reply = format!("imported as {id}");
            record_applied_tx(
                tx,
                &input.idem_key,
                &id,
                &reply,
                &input.applied_by_host,
                &applied_at,
            )?;
            if let Some(nk) = natural_key.as_deref()
                && nk != input.idem_key
            {
                record_applied_tx(tx, nk, &id, &reply, &input.applied_by_host, &applied_at)?;
            }
            Ok((
                OutboxApplyStoreOutcome::Applied { item_id: id },
                linked_target,
            ))
        })
    }

    /// Resolves `target_idem_key` via `task_applied` (scoped to `caller_host`)
    /// and adds a `duplicate` link from `dup_item_id` to that report in
    /// `task_links` (`INSERT OR IGNORE`), bumping `version` on both ends when
    /// a new link is inserted (S3).
    ///
    /// Returns `Ok(Some(target_id))` if linked (or already linked), `Ok(None)`
    /// if the target has not been imported yet.
    pub fn link_legacy_duplicate_by_idem_key(
        &self,
        dup_item_id: &str,
        target_idem_key: &str,
        caller_host: &str,
        at: &Time,
    ) -> Result<Option<String>> {
        let link_time = if at.is_zero() { Time::now() } else { *at };
        let ts = time_key(&link_time);
        self.in_tx(|tx| {
            let Some(target_id) = resolve_legacy_target_tx(tx, target_idem_key, caller_host)?
            else {
                return Ok(None);
            };
            if target_id == dup_item_id {
                return Ok(None);
            }
            let target_kind: Option<String> = tx
                .query_row(
                    "SELECT kind FROM task_items WHERE id = ?",
                    [&target_id],
                    |r| text(r, 0),
                )
                .optional()
                .with_context(|| format!("checking target {target_id} for duplicate link"))?;
            if target_kind.as_deref() != Some("report") {
                return Ok(None);
            }
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO task_links (task_id, report_id, kind, created_at)
                     VALUES (?, ?, 'duplicate', ?)",
                    params![dup_item_id, target_id, ts],
                )
                .with_context(|| format!("linking duplicate {dup_item_id} -> {target_id}"))?;
            if inserted > 0 {
                crate::task_items::bump_item_tx(tx, dup_item_id, link_time)?;
                crate::task_items::bump_item_tx(tx, &target_id, link_time)?;
            }
            Ok(Some(target_id))
        })
    }

    /// Lists links involving `item_id` in either direction (or all links when
    /// `item_id` is empty).
    pub fn list_task_links(&self, item_id: &str) -> Result<Vec<TaskLinkRow>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_links")? {
            return Ok(Vec::new());
        }
        if item_id.is_empty() {
            query_all(
                &conn,
                "SELECT task_id, report_id, kind, created_at
                 FROM task_links
                 ORDER BY created_at ASC, task_id ASC, report_id ASC",
                [],
                scan_task_link_row,
            )
            .context("listing all task_links")
        } else {
            query_all(
                &conn,
                "SELECT task_id, report_id, kind, created_at
                 FROM task_links
                 WHERE task_id = ? OR report_id = ?
                 ORDER BY created_at ASC, task_id ASC, report_id ASC",
                params![item_id, item_id],
                scan_task_link_row,
            )
            .with_context(|| format!("listing task_links for {item_id}"))
        }
    }

    /// Computes effective vote counts per report `item_id`: own `vote` notes,
    /// plus each `duplicate`-linked report's own `vote` notes and 1 for the
    /// duplicate filing itself.
    pub fn list_report_vote_counts(&self) -> Result<HashMap<String, i64>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_notes")? {
            return Ok(HashMap::new());
        }
        let own_rows = query_all(
            &conn,
            "SELECT item_id, COUNT(*) FROM task_notes WHERE kind = 'vote' GROUP BY item_id",
            [],
            |r| Ok((text(r, 0)?, int(r, 1)?)),
        )
        .context("counting report votes")?;
        let mut own: HashMap<String, i64> = own_rows.into_iter().collect();
        let mut totals = own.clone();
        if has_table(self, &conn, "task_links")? {
            let dups = query_all(
                &conn,
                "SELECT task_id, report_id FROM task_links WHERE kind = 'duplicate'",
                [],
                |r| Ok((text(r, 0)?, text(r, 1)?)),
            )
            .context("reading duplicate links for vote counts")?;
            for (dup_id, orig_id) in dups {
                let dup_votes = own.get(&dup_id).copied().unwrap_or(0);
                *totals.entry(orig_id).or_insert(0) += dup_votes + 1;
                own.entry(dup_id).or_insert(0);
            }
        }
        Ok(totals)
    }

    /// Reads the `import` note metadata (oldest `kind = 'import'` note) per
    /// report item, for compat views and index corpus metadata (legacy `kind`,
    /// `practice_path`, `cwd`, `legacy_uid`).
    pub fn list_report_import_meta(&self) -> Result<HashMap<String, BTreeMap<String, Value>>> {
        self.list_report_import_meta_of(&[])
    }

    /// [`Self::list_report_import_meta`] of the reports `ids` names (every
    /// report's when it is empty).
    pub fn list_report_import_meta_of(
        &self,
        ids: &[String],
    ) -> Result<HashMap<String, BTreeMap<String, Value>>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_notes")? || !has_table(self, &conn, "task_items")? {
            return Ok(HashMap::new());
        }
        let ids_json = serde_json::to_string(ids)?;
        let rows = query_all(
            &conn,
            "SELECT n.item_id, n.meta
             FROM task_notes n
             JOIN task_items i ON i.id = n.item_id
             WHERE i.kind = 'report' AND n.kind = 'import'
               AND (?1 = '[]' OR n.item_id IN (SELECT value FROM json_each(?1)))
             ORDER BY n.id ASC",
            [ids_json],
            |r| Ok((text(r, 0)?, text(r, 1)?)),
        )
        .context("reading report import note metadata")?;
        let mut out: HashMap<String, BTreeMap<String, Value>> = HashMap::new();
        for (item_id, raw) in rows {
            if out.contains_key(&item_id) {
                continue;
            }
            if let Ok(map) = serde_json::from_str::<BTreeMap<String, Value>>(&raw) {
                out.insert(item_id, map);
            }
        }
        Ok(out)
    }

    /// Looks up a single item's canonical id by `legacy_ref` (helper for tests
    /// and internal checks; service callers use `get_task_item`).
    pub fn find_item_id_by_legacy_ref(&self, legacy_ref: &str) -> Result<Option<String>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_items")? {
            return Ok(None);
        }
        tx_find_by_legacy_ref(&conn, legacy_ref)
    }

    /// Records a `duplicate` link between two reports in `task_links` (used by
    /// `OutboxApply` and tests).
    pub fn add_duplicate_link_for_test(&self, dup_id: &str, orig_id: &str) -> Result<()> {
        let ts = time_key(&Time::now());
        self.in_tx(|tx| {
            let n = tx.execute(
                "INSERT OR IGNORE INTO task_links (task_id, report_id, kind, created_at)
                 VALUES (?, ?, 'duplicate', ?)",
                params![dup_id, orig_id, ts],
            )?;
            let _ = n;
            Ok(())
        })
        .map_err(|e| anyhow!("adding duplicate link {dup_id} -> {orig_id}: {e}"))
    }
}

fn tx_find_by_legacy_ref(conn: &Connection, legacy_ref: &str) -> Result<Option<String>> {
    conn.query_row(
        "SELECT id FROM task_items WHERE legacy_ref = ?",
        [legacy_ref],
        |r| text(r, 0),
    )
    .optional()
    .with_context(|| format!("looking up legacy_ref {legacy_ref}"))
}
