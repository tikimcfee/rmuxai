//! This host's task outbox and hub-side outbox apply/vote/note store helpers
//! (schema v3, design S0 §4-§5).
//!
//! While the hub's task store is unreachable, a host appends the writes that
//! need no fresh read (a report, a vote, a note) to `task_outbox`. The host's
//! `serve_bus` OutboxWatcher is the only deliverer: it sends pending entries in
//! `seq` order and appends one row to `task_outbox_acks` per entry the store
//! answered. Both tables are append-only; an entry is pending while it has no
//! ack.
//!
//! Writers: the CLI appends entries; the OutboxWatcher appends acks. Nothing
//! else writes either table.

use std::collections::{BTreeMap, HashMap};

use anyhow::{Context, Result, bail};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde_json::Value;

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

/// Result of applying a single idempotent hub write (`Vote`, `Create`, or `Note`).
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

impl Store {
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
                    check_rev, landed_rev
                 ) VALUES (
                    ?, ?, ?, 'open', '', '',
                    NULL, ?, '[]', ?, ?, ?,
                    ?, '', ?, ?, ?,
                    ?, '', 1,
                    'report', '', '', ?, ?,
                    '', ''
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
    /// report item, for `HostView` projections and index corpus metadata.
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
}
