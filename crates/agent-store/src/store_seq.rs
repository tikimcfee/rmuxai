//! Trigger-maintained monotonic write sequence (`store_meta.seq`) and
//! dedicated read-only sequence reader for the bus version-funnel backstop.
//!
//! Every committed `INSERT`, `UPDATE`, or `DELETE` on a tracked table advances
//! `store_meta.seq` atomically inside the same SQLite transaction. Excluded:
//! - `store_meta` itself (prevents self-recursion);
//! - `session_usage` (read-side transcript scan cache written by
//!   `agent manage view`, which must never bump `host_ver`);
//! - `session_reports` inserts/updates whose `NEW.event` is outside
//!   [`PUBLISHED_SESSION_EVENTS`] (high-frequency `PreToolUse`/`PostToolUse`
//!   hooks for unowned interactive sessions).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension};

use crate::session_reports::PUBLISHED_SESSION_EVENTS;
use crate::sqlite::{Store, int, query_all, text};

/// Internal single-row metadata table holding the monotonic write sequence.
/// Excluded from [`Store::table_counts`] and write-sequence triggers.
pub const STORE_META_TABLE: &str = "store_meta";

const TRIGGER_PREFIX: &str = "_rmux_seq_";

/// Tables whose mutations never advance `store_meta.seq`.
const EXCLUDED_TABLES: &[&str] = &[STORE_META_TABLE, "session_usage"];

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn published_events_in_list() -> String {
    PUBLISHED_SESSION_EVENTS
        .iter()
        .map(|ev| format!("'{}'", ev.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ")
}

fn desired_triggers(conn: &Connection) -> Result<BTreeMap<String, String>> {
    let tables = query_all(
        conn,
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        [],
        |row| text(row, 0),
    )
    .context("listing tables for write-sequence triggers")?;

    let published_list = published_events_in_list();
    let mut out = BTreeMap::new();
    for table in tables {
        if EXCLUDED_TABLES.contains(&table.as_str()) {
            continue;
        }
        let qt = quote_ident(&table);
        for (tag, op) in [("ins", "INSERT"), ("upd", "UPDATE"), ("del", "DELETE")] {
            let trig_name = format!("{TRIGGER_PREFIX}{tag}_{table}");
            let qtrig = quote_ident(&trig_name);
            let when_clause = if table == "session_reports" && op != "DELETE" {
                format!(" WHEN NEW.event IN ({published_list})")
            } else {
                String::new()
            };
            let sql = format!(
                "CREATE TRIGGER {qtrig} AFTER {op} ON {qt}{when_clause} \
                 BEGIN UPDATE store_meta SET seq = seq + 1 WHERE id = 1; END"
            );
            out.insert(trig_name, sql);
        }
    }
    Ok(out)
}

fn existing_seq_triggers(conn: &Connection) -> Result<BTreeMap<String, String>> {
    let rows = query_all(
        conn,
        "SELECT name, COALESCE(sql, '') FROM sqlite_master \
         WHERE type = 'trigger' AND name LIKE '_rmux_seq_%' ORDER BY name",
        [],
        |row| Ok((text(row, 0)?, text(row, 1)?)),
    )
    .context("reading existing write-sequence triggers")?;
    Ok(rows.into_iter().collect())
}

fn has_store_meta_row(conn: &Connection) -> Result<bool> {
    let table_exists: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [STORE_META_TABLE],
            |r| int(r, 0),
        )
        .context("checking store_meta table")?;
    if table_exists == 0 {
        return Ok(false);
    }
    let has_row: Option<i64> = conn
        .query_row("SELECT 1 FROM store_meta WHERE id = 1", [], |r| int(r, 0))
        .optional()
        .context("checking store_meta seed row")?;
    Ok(has_row.is_some())
}

/// Ensures `store_meta` and all `_rmux_seq_*` triggers exist and match the
/// current schema.
///
/// On an already-migrated database this performs only read queries against
/// `sqlite_master` and `store_meta`, opening zero write transactions and
/// producing zero WAL writes / OS file notifications.
pub(crate) fn install_write_seq(conn: &Connection) -> Result<()> {
    // Fast read-only check so normal `Store::open` produces zero writes.
    if has_store_meta_row(conn)? && existing_seq_triggers(conn)? == desired_triggers(conn)? {
        return Ok(());
    }

    // Serialize concurrent upgraders on `BEGIN IMMEDIATE` + `busy_timeout`.
    conn.execute_batch("BEGIN IMMEDIATE;")
        .context("starting store_meta write-sequence migration")?;
    let res: Result<()> = (|| {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS store_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                seq INTEGER NOT NULL DEFAULT 0
            );
            INSERT OR IGNORE INTO store_meta (id, seq) VALUES (1, 0);",
        )
        .context("creating store_meta table")?;

        let desired = desired_triggers(conn)?;
        let existing = existing_seq_triggers(conn)?;

        // Drop orphaned or stale triggers first.
        for (name, old_sql) in &existing {
            if desired.get(name) != Some(old_sql) {
                let qname = quote_ident(name);
                conn.execute_batch(&format!("DROP TRIGGER IF EXISTS {qname};"))
                    .with_context(|| format!("dropping stale trigger {name}"))?;
            }
        }
        // Create missing or updated triggers.
        for (name, new_sql) in &desired {
            if existing.get(name) != Some(new_sql) {
                conn.execute_batch(&format!("{new_sql};"))
                    .with_context(|| format!("creating trigger {name}"))?;
            }
        }
        Ok(())
    })();

    match res {
        Ok(()) => {
            conn.execute_batch("COMMIT;")
                .context("committing store_meta write-sequence migration")?;
            Ok(())
        }
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(err)
        }
    }
}

fn query_seq_on_conn(conn: &Connection) -> Result<Option<i64>> {
    match conn.prepare_cached("SELECT seq FROM store_meta WHERE id = 1") {
        Ok(mut stmt) => stmt
            .query_row([], |r| int(r, 0))
            .optional()
            .context("reading store_meta.seq"),
        Err(rusqlite::Error::SqliteFailure(_, Some(ref msg))) if msg.contains("no such table") => {
            Ok(None)
        }
        Err(e) => Err(e).context("preparing store_meta.seq query"),
    }
}

impl Store {
    /// Returns the monotonic write sequence from `store_meta.seq`, or `None`
    /// when reading a pre-migration read-only store that predates `store_meta`.
    pub fn write_seq(&self) -> Result<Option<i64>> {
        let conn = self.conn();
        query_seq_on_conn(&conn)
    }

    /// Runs `PRAGMA wal_checkpoint(<mode>)` (`PASSIVE`, `FULL`, `RESTART`, or
    /// `TRUNCATE`) without advancing `store_meta.seq`.
    pub fn wal_checkpoint(&self, mode: &str) -> Result<()> {
        let sql = match mode {
            "PASSIVE" => "PRAGMA wal_checkpoint(PASSIVE)",
            "FULL" => "PRAGMA wal_checkpoint(FULL)",
            "RESTART" => "PRAGMA wal_checkpoint(RESTART)",
            "TRUNCATE" => "PRAGMA wal_checkpoint(TRUNCATE)",
            other => anyhow::bail!("unsupported wal_checkpoint mode: {other}"),
        };
        let conn = self.conn();
        conn.query_row(sql, [], |_| Ok(()))
            .with_context(|| format!("executing {sql}"))?;
        Ok(())
    }
}

#[cfg(unix)]
fn path_ino(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
fn path_ino(_path: &Path) -> Option<(u64, u64)> {
    None
}

fn open_seq_conn(db_path: &Path) -> Result<Connection> {
    let conn = Store::open_read_only_conn(db_path)
        .with_context(|| format!("opening read-only seq connection for {}", db_path.display()))?;
    conn.pragma_update(None, "query_only", 1)
        .context("enabling query_only on store seq reader")?;
    Ok(conn)
}

struct SeqReaderState {
    conn: Option<Connection>,
    ino: Option<(u64, u64)>,
}

/// Dedicated lightweight read-only SQLite connection for polling-free reads of
/// `store_meta.seq`.
///
/// Keeping a separate read-only connection ensures `HostVersionFunnel` never
/// contends on `Store`'s connection mutex during `OP_MANAGE`/`OP_FLEET` reads
/// and never writes WAL frames or triggers `IN_MODIFY` events.
pub struct StoreSeqReader {
    db_path: PathBuf,
    inner: Mutex<SeqReaderState>,
}

impl StoreSeqReader {
    /// Opens a dedicated read-only connection against `db_path`.
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self> {
        let db_path = db_path.as_ref().to_path_buf();
        let ino = path_ino(&db_path);
        let conn = open_seq_conn(&db_path)?;
        Ok(Self {
            db_path,
            inner: Mutex::new(SeqReaderState {
                conn: Some(conn),
                ino,
            }),
        })
    }

    /// Reads the current `store_meta.seq`, transparently reopening the
    /// read-only connection if `db_path` was replaced on disk (different
    /// `(dev, ino)`). Returns `Ok(None)` on a pre-migration store lacking
    /// `store_meta`.
    pub fn read_seq(&self) -> Result<Option<i64>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cur_ino = path_ino(&self.db_path);
        if guard.conn.is_none() || (cur_ino.is_some() && cur_ino != guard.ino) {
            // Drop the old handle BEFORE reopening so SQLite releases its
            // in-process WAL/SHM association for the replaced path.
            guard.conn = None;
            guard.ino = None;
            let conn = open_seq_conn(&self.db_path)?;
            guard.conn = Some(conn);
            guard.ino = cur_ino;
        }
        let conn = guard.conn.as_ref().expect("seq reader connection open");
        query_seq_on_conn(conn)
    }
}
