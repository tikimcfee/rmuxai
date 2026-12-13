//! This host's task outbox (schema v3, design S0 §4-§5).
//!
//! While the hub's task store is unreachable, a host appends the writes that
//! need no fresh read (a report, a vote, a note) to `task_outbox`; the v3
//! migration also appends every pre-v3 `friction` and `findings` row here as an
//! `ImportLegacy` entry. The host's `serve_bus` OutboxWatcher is the only
//! deliverer: it sends pending entries in `seq` order and appends one row to
//! `task_outbox_acks` per entry the store answered. Both tables are
//! append-only; an entry is pending while it has no ack.
//!
//! Writers: the CLI appends entries; the OutboxWatcher appends acks. Nothing
//! else writes either table.

use anyhow::Result;
use rusqlite::Connection;

/// Schema for this host's outbox. Created on every host by `Store::migrate`.
pub(crate) const TASK_OUTBOX_SCHEMA: &str = r#"
	CREATE TABLE IF NOT EXISTS task_outbox (
		seq        INTEGER PRIMARY KEY AUTOINCREMENT,
		idem_key   TEXT NOT NULL UNIQUE,
		action     TEXT NOT NULL,
		created_by TEXT NOT NULL,
		created_at TEXT NOT NULL
	);

	CREATE TABLE IF NOT EXISTS task_outbox_acks (
		seq     INTEGER PRIMARY KEY REFERENCES task_outbox(seq),
		outcome TEXT NOT NULL,
		item_id TEXT NOT NULL DEFAULT '',
		detail  TEXT NOT NULL DEFAULT '',
		at      TEXT NOT NULL
	);
"#;

/// Appends one `ImportLegacy` outbox entry per row of this host's pre-v3
/// `friction` (with its votes) and `findings` tables, keyed `friction:<uid>`
/// and `finding:<uid>`. Runs inside the v2 -> v3 migration transaction, before
/// those tables are dropped; returns how many entries it appended.
///
/// Lane B (S0) implements it; until then it appends nothing.
#[allow(dead_code)] // called by lane A's v2 -> v3 migration
pub(crate) fn enqueue_legacy_rows_tx(_tx: &Connection) -> Result<usize> {
    Ok(0)
}
