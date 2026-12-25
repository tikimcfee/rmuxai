//! SQLite schema, column lists, row scanners, and schema version checks for task tables.

use anyhow::{Context, Result, bail};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior};

use crate::gotime::Time;
use crate::jobs::has_table;
use crate::sqlite::{Store, int, null_text, parse_time, text};
use crate::tree::time_nanos;

use super::meta::get_meta_key;
use super::types::{
    TASK_STORE_SCHEMA_VERSION, TaskArtifactRow, TaskDepRow, TaskInstallRow, TaskItemRow,
    TaskLinkRow, TaskNoteRow, TaskRefRow,
};

/// SQLite schema for the fleet task layer.
pub(crate) const TASK_ITEMS_SCHEMA: &str = r#"
	CREATE TABLE IF NOT EXISTS task_meta (
		key   TEXT PRIMARY KEY,
		value TEXT NOT NULL
	);

	CREATE TABLE IF NOT EXISTS task_items (
		id                  TEXT PRIMARY KEY,
		title               TEXT NOT NULL,
		body                TEXT NOT NULL DEFAULT '',
		state               TEXT NOT NULL,
		prev_state          TEXT NOT NULL DEFAULT '',
		blocked_reason      TEXT NOT NULL DEFAULT '',
		parent_id           TEXT REFERENCES task_items(id) ON DELETE SET NULL,
		source              TEXT NOT NULL DEFAULT '',
		target_hosts        TEXT NOT NULL DEFAULT '[]',
		owner               TEXT NOT NULL DEFAULT '',
		claim_host          TEXT NOT NULL DEFAULT '',
		claim_agent         TEXT NOT NULL DEFAULT '',
		assigned_by         TEXT NOT NULL DEFAULT '',
		claimed_at          TEXT NOT NULL DEFAULT '',
		priority            INTEGER NOT NULL DEFAULT 2,
		created_by          TEXT NOT NULL,
		created_at          TEXT NOT NULL,
		updated_at          TEXT NOT NULL,
		closed_at           TEXT NOT NULL DEFAULT '',
		version             INTEGER NOT NULL DEFAULT 1,
		kind                TEXT NOT NULL DEFAULT 'task',
		resolution          TEXT NOT NULL DEFAULT '',
		outcome             TEXT NOT NULL DEFAULT '',
		error_signature     TEXT NOT NULL DEFAULT '',
		origin_host         TEXT NOT NULL DEFAULT '',
		check_rev           TEXT NOT NULL DEFAULT '',
		landed_rev          TEXT NOT NULL DEFAULT '',
		budget_secs         INTEGER NOT NULL DEFAULT 0,
		last_evidence_at    TEXT NOT NULL DEFAULT '',
		check_runs          INTEGER NOT NULL DEFAULT 0,
		awaiting_review     INTEGER NOT NULL DEFAULT 0
	);
	CREATE INDEX IF NOT EXISTS idx_task_items_state   ON task_items(state);
	CREATE INDEX IF NOT EXISTS idx_task_items_claim   ON task_items(claim_host, claim_agent);
	CREATE INDEX IF NOT EXISTS idx_task_items_parent  ON task_items(parent_id);
	CREATE INDEX IF NOT EXISTS idx_task_items_repo    ON task_items(source, state);

	CREATE TABLE IF NOT EXISTS task_deps (
		item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		depends_on TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		created_at TEXT NOT NULL,
		PRIMARY KEY (item_id, depends_on),
		CHECK (item_id <> depends_on)
	);

	CREATE TABLE IF NOT EXISTS task_refs (
		id          INTEGER PRIMARY KEY AUTOINCREMENT,
		item_id     TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		source      TEXT NOT NULL,
		line        TEXT NOT NULL DEFAULT '',
		revision    TEXT NOT NULL,
		subject     TEXT NOT NULL DEFAULT '',
		verified_on TEXT NOT NULL,
		verified_at TEXT NOT NULL,
		published   INTEGER NOT NULL DEFAULT 0,
		source_url  TEXT NOT NULL DEFAULT '',
		is_head     INTEGER NOT NULL DEFAULT 1
	);
	CREATE INDEX IF NOT EXISTS idx_task_refs_item ON task_refs(item_id, is_head);

	CREATE TABLE IF NOT EXISTS task_installs (
		item_id        TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		host           TEXT NOT NULL,
		build_revision TEXT NOT NULL,
		installed_at   TEXT NOT NULL,
		source         TEXT NOT NULL,
		PRIMARY KEY (item_id, host)
	);

	CREATE TABLE IF NOT EXISTS task_notes (
		id         INTEGER PRIMARY KEY AUTOINCREMENT,
		item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		kind       TEXT NOT NULL,
		author     TEXT NOT NULL,
		body       TEXT NOT NULL,
		meta       TEXT NOT NULL DEFAULT '{}',
		created_at TEXT NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_task_notes_item ON task_notes(item_id, id);

	CREATE TABLE IF NOT EXISTS task_artifacts (
		id         INTEGER PRIMARY KEY AUTOINCREMENT,
		item_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		kind       TEXT NOT NULL,
		host       TEXT NOT NULL,
		ref_value  TEXT NOT NULL,
		created_by TEXT NOT NULL,
		created_at TEXT NOT NULL,
		cleaned_at TEXT NOT NULL DEFAULT '',
		UNIQUE (item_id, kind, host, ref_value)
	);

	-- Schema v3 (S0): links between items (report_id is always kind = 'report')
	-- and the hub's record of applied outbox keys (one reply per idem_key).
	CREATE TABLE IF NOT EXISTS task_links (
		task_id    TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		report_id  TEXT NOT NULL REFERENCES task_items(id) ON DELETE CASCADE,
		kind       TEXT NOT NULL,
		created_at TEXT NOT NULL,
		PRIMARY KEY (task_id, report_id, kind),
		CHECK (task_id <> report_id)
	);
	CREATE INDEX IF NOT EXISTS idx_task_links_report ON task_links(report_id, kind);

	CREATE TABLE IF NOT EXISTS task_applied (
		idem_key        TEXT PRIMARY KEY,
		item_id         TEXT NOT NULL DEFAULT '',
		reply           TEXT NOT NULL DEFAULT '{}',
		applied_at      TEXT NOT NULL,
		applied_by_host TEXT NOT NULL DEFAULT ''
	);

	INSERT OR IGNORE INTO task_meta (key, value) VALUES ('schema_version', '3');
"#;

/// Additive columns added to `task_items` after schema v3 shipped (auto-migrated
/// via `add_column` on open, matching `JOBS_ADDED_COLUMNS` / `DREAMS_ADDED_COLUMNS`).
pub(crate) const TASK_ITEMS_ADDED_COLUMNS: &[(&str, &str, &str)] = &[
    ("task_items", "budget_secs", "INTEGER NOT NULL DEFAULT 0"),
    ("task_items", "last_evidence_at", "TEXT NOT NULL DEFAULT ''"),
    ("task_items", "check_runs", "INTEGER NOT NULL DEFAULT 0"),
    (
        "task_items",
        "awaiting_review",
        "INTEGER NOT NULL DEFAULT 0",
    ),
];

pub(super) const TASK_ITEM_COLUMNS: &str = "id, title, body, state, prev_state, blocked_reason, parent_id, source, target_hosts, owner, claim_host, claim_agent, assigned_by, claimed_at, priority, created_by, created_at, updated_at, closed_at, version, kind, resolution, outcome, error_signature, origin_host, check_rev, landed_rev, budget_secs, last_evidence_at, check_runs, awaiting_review";

pub(super) const TASK_REF_COLUMNS: &str = "id, item_id, source, line, revision, subject, verified_on, verified_at, published, source_url, is_head";

pub(super) const TASK_INSTALL_COLUMNS: &str = "item_id, host, build_revision, installed_at, source";

pub(super) const TASK_NOTE_COLUMNS: &str = "id, item_id, kind, author, body, meta, created_at";

pub(super) const TASK_ARTIFACT_COLUMNS: &str =
    "id, item_id, kind, host, ref_value, created_by, created_at, cleaned_at";

pub(super) fn opt_time(s: &str) -> Time {
    if s.is_empty() {
        Time::zero()
    } else {
        parse_time(s)
    }
}

pub(super) fn time_or_empty(t: &Time) -> String {
    if t.is_zero() {
        String::new()
    } else {
        time_nanos(t)
    }
}

pub(super) fn opt_fk(s: &str) -> Option<&str> {
    if s.is_empty() { None } else { Some(s) }
}

pub(super) fn scan_task_item(row: &Row<'_>) -> rusqlite::Result<TaskItemRow> {
    let targets_raw = text(row, 8)?;
    Ok(TaskItemRow {
        id: text(row, 0)?,
        title: text(row, 1)?,
        body: text(row, 2)?,
        state: text(row, 3)?,
        prev_state: text(row, 4)?,
        blocked_reason: text(row, 5)?,
        parent_id: null_text(row, 6)?,
        source: text(row, 7)?,
        target_hosts: serde_json::from_str(&targets_raw).unwrap_or_default(),
        installed_hosts: Vec::new(),
        owner: text(row, 9)?,
        claim_host: text(row, 10)?,
        claim_agent: text(row, 11)?,
        assigned_by: text(row, 12)?,
        claimed_at: opt_time(&text(row, 13)?),
        priority: int(row, 14)? as i32,
        created_by: text(row, 15)?,
        created_at: parse_time(&text(row, 16)?),
        updated_at: parse_time(&text(row, 17)?),
        closed_at: opt_time(&text(row, 18)?),
        version: int(row, 19)?,
        kind: text(row, 20)?,
        resolution: text(row, 21)?,
        outcome: text(row, 22)?,
        error_signature: text(row, 23)?,
        origin_host: text(row, 24)?,
        check_rev: text(row, 25)?,
        landed_rev: text(row, 26)?,
        budget_secs: int(row, 27)?,
        last_evidence_at: opt_time(&text(row, 28)?),
        check_runs: int(row, 29)?,
        awaiting_review: int(row, 30)? != 0,
        links: Vec::new(),
    })
}

pub(super) fn scan_task_dep(row: &Row<'_>) -> rusqlite::Result<TaskDepRow> {
    Ok(TaskDepRow {
        item_id: text(row, 0)?,
        depends_on: text(row, 1)?,
        created_at: parse_time(&text(row, 2)?),
    })
}

pub(super) fn scan_task_ref(row: &Row<'_>) -> rusqlite::Result<TaskRefRow> {
    Ok(TaskRefRow {
        id: int(row, 0)?,
        item_id: text(row, 1)?,
        source: text(row, 2)?,
        line: text(row, 3)?,
        revision: text(row, 4)?,
        subject: text(row, 5)?,
        verified_on: text(row, 6)?,
        verified_at: parse_time(&text(row, 7)?),
        published: int(row, 8)? != 0,
        source_url: text(row, 9)?,
        is_head: int(row, 10)? != 0,
    })
}

pub(super) fn scan_task_install(row: &Row<'_>) -> rusqlite::Result<TaskInstallRow> {
    Ok(TaskInstallRow {
        item_id: text(row, 0)?,
        host: text(row, 1)?,
        build_revision: text(row, 2)?,
        installed_at: parse_time(&text(row, 3)?),
        source: text(row, 4)?,
    })
}

pub(super) fn scan_task_note(row: &Row<'_>) -> rusqlite::Result<TaskNoteRow> {
    let meta_raw = text(row, 5)?;
    Ok(TaskNoteRow {
        id: int(row, 0)?,
        item_id: text(row, 1)?,
        kind: text(row, 2)?,
        author: text(row, 3)?,
        body: text(row, 4)?,
        meta: serde_json::from_str(&meta_raw).unwrap_or_default(),
        created_at: parse_time(&text(row, 6)?),
    })
}

pub(super) fn scan_task_artifact(row: &Row<'_>) -> rusqlite::Result<TaskArtifactRow> {
    Ok(TaskArtifactRow {
        id: int(row, 0)?,
        item_id: text(row, 1)?,
        kind: text(row, 2)?,
        host: text(row, 3)?,
        ref_value: text(row, 4)?,
        created_by: text(row, 5)?,
        created_at: parse_time(&text(row, 6)?),
        cleaned_at: opt_time(&text(row, 7)?),
    })
}

pub(super) fn scan_task_link(row: &Row<'_>) -> rusqlite::Result<TaskLinkRow> {
    Ok(TaskLinkRow {
        task_id: text(row, 0)?,
        report_id: text(row, 1)?,
        kind: text(row, 2)?,
        created_at: parse_time(&text(row, 3)?),
    })
}

pub(super) fn parse_major_version(raw: &str) -> Result<u32> {
    let major = raw.split('.').next().unwrap_or("");
    major
        .parse::<u32>()
        .with_context(|| format!("invalid task_meta.schema_version {raw:?}"))
}

/// Refuses pre-v3 task stores before `TASK_ITEMS_SCHEMA` runs (or on
/// read-only open), so opening one produces an actionable error naming the DB
/// path instead of a raw SQLite error on missing v3 columns.
pub(crate) fn check_pre_v3_task_store(
    conn: &Connection,
    db_path: Option<&std::path::Path>,
) -> Result<()> {
    let where_str = db_path
        .map(|p| format!(" ({})", p.display()))
        .unwrap_or_default();
    let has_meta: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'task_meta'",
            [],
            |_| Ok(()),
        )
        .optional()
        .context("checking for task_meta table")?
        .is_some();
    if has_meta
        && let Some(raw) = conn
            .query_row(
                "SELECT value FROM task_meta WHERE key = 'schema_version'",
                [],
                |r| text(r, 0),
            )
            .optional()
            .context("reading task_meta.schema_version")?
    {
        if let Ok(store_major) = parse_major_version(&raw)
            && store_major < TASK_STORE_SCHEMA_VERSION
        {
            bail!(
                "task store{where_str} is schema v{store_major}; discard it, or drain it on rmuxai build f532c23 against an f532c23 hub before upgrading to v{TASK_STORE_SCHEMA_VERSION}"
            );
        }
        return Ok(());
    }
    let has_items: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'task_items'",
            [],
            |_| Ok(()),
        )
        .optional()
        .context("checking for task_items table")?
        .is_some();
    if has_items {
        let has_landed_rev: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('task_items') WHERE name = 'landed_rev'",
                [],
                |r| r.get(0),
            )
            .context("checking task_items.landed_rev column")?;
        if has_landed_rev == 0 {
            bail!(
                "task store{where_str} is pre-v{TASK_STORE_SCHEMA_VERSION}; discard it, or drain it on rmuxai build f532c23 against an f532c23 hub before upgrading to v{TASK_STORE_SCHEMA_VERSION}"
            );
        }
    }
    Ok(())
}

pub(super) fn check_schema_version_tx(tx: &Connection) -> Result<()> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT value FROM task_meta WHERE key = 'schema_version'",
            [],
            |r| text(r, 0),
        )
        .optional()
        .context("reading task_meta.schema_version")?;
    let Some(raw) = raw else {
        tx.execute(
            "INSERT INTO task_meta (key, value) VALUES ('schema_version', ?)",
            [TASK_STORE_SCHEMA_VERSION.to_string()],
        )
        .context("initializing task_meta.schema_version")?;
        return Ok(());
    };
    let store_major = parse_major_version(&raw)?;
    if store_major > TASK_STORE_SCHEMA_VERSION {
        bail!(
            "task store schema_version is {raw} (major {store_major}), which is newer than this binary supports (binary version {TASK_STORE_SCHEMA_VERSION}); upgrade agent before writing tasks"
        );
    }
    if store_major < TASK_STORE_SCHEMA_VERSION {
        bail!(
            "task store is schema v{store_major} ({raw}); discard it, or drain it on rmuxai build f532c23 against an f532c23 hub before upgrading to v{TASK_STORE_SCHEMA_VERSION}"
        );
    }
    Ok(())
}

impl Store {
    /// Runs `f` inside a `BEGIN IMMEDIATE` write transaction so concurrent
    /// connections wait on `busy_timeout` instead of hitting deferred-upgrade
    /// `SQLITE_BUSY` deadlocks.
    pub(crate) fn in_write_tx<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut conn = self.conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .context("beginning immediate write transaction")?;
        let v = f(&tx)?;
        tx.commit().context("committing write transaction")?;
        Ok(v)
    }

    /// Verifies `task_meta.schema_version` (when present) is syntactically valid.
    /// Called before task commands so an unparsable `schema_version` refuses
    /// task operations loudly without breaking `Store::open` for non-task tables.
    pub fn check_task_schema_parsable(&self) -> Result<()> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_meta")? {
            return Ok(());
        }
        if let Some(raw) = get_meta_key(&conn, "schema_version")? {
            let _ = parse_major_version(&raw)?;
        }
        Ok(())
    }

    /// Refuses unless the task store is at this binary's schema (`TASK_STORE_SCHEMA_VERSION`).
    pub fn check_task_schema_current(&self) -> Result<()> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_meta")? {
            return Ok(());
        }
        if get_meta_key(&conn, "schema_version")?.is_none() {
            return Ok(());
        }
        check_schema_version_tx(&conn)
    }
}
