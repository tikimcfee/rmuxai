//! Trigger-maintained monotonic write sequence (`store_meta.seq` + per-slice
//! `store_slice_seq`), dedicated read-only sequence reader, and WAL
//! write-visibility barrier for the bus version-funnel backstop.
//!
//! Only tables explicitly listed in [`TRACKED_TABLE_SLICES`] (and mirrored in
//! [`TRACKED_SEQ_TABLES`]) advance `store_meta.seq` and their matching
//! `store_slice_seq` row on committed `INSERT`/`UPDATE`/`DELETE` (with
//! `session_reports` inserts/updates further filtered to
//! [`PUBLISHED_SESSION_EVENTS`]). New tables are untracked by default until
//! added intentionally alongside bumping [`TRIGGER_SCHEMA_VERSION`].

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags, OptionalExtension};

use crate::session_reports::PUBLISHED_SESSION_EVENTS;
use crate::sqlite::{Store, int, query_all, text};

/// Internal single-row metadata table holding the monotonic write sequence and
/// monotonic trigger-schema version. Excluded from [`Store::table_counts`] and
/// write-sequence triggers.
pub const STORE_META_TABLE: &str = "store_meta";

/// Internal per-slice monotonic write-sequence table (`slice -> seq`) updated
/// alongside `store_meta.seq` by every `_rmux_seq_*` trigger so the bus
/// version-funnel backstop can emit exact slice-level `ChangedEvent`s.
/// Excluded from [`Store::table_counts`] and write-sequence triggers.
pub const STORE_SLICE_SEQ_TABLE: &str = "store_slice_seq";

/// Monotonic version of the `_rmux_seq_*` trigger set stored in
/// `store_meta.trigger_ver`. Migrations only upgrade `trigger_ver` and never
/// downgrade it, so mixed old/new binaries sharing a store do not thrash
/// triggers on open.
///
/// Bump this whenever [`TRACKED_TABLE_SLICES`] or [`PUBLISHED_SESSION_EVENTS`]
/// changes.
pub const TRIGGER_SCHEMA_VERSION: i64 = 2;

/// Busy timeout used by [`StoreSeqReader`] and [`StoreWriteBarrier`] so a slow
/// writer or checkpoint cannot stall the version funnel or watcher thread for
/// long.
pub const SEQ_READER_BUSY_TIMEOUT: Duration = Duration::from_millis(200);

const TRIGGER_PREFIX: &str = "_rmux_seq_";

/// Per-slice names matching `agent_wire::CHANGED_*` / `Slice` names.
pub const SEQ_SLICE_AGENTS: &str = "agents";
pub const SEQ_SLICE_SESSIONS: &str = "sessions";
pub const SEQ_SLICE_FRICTION: &str = "friction";
pub const SEQ_SLICE_TASKS: &str = "tasks";
pub const SEQ_SLICE_DECISIONS: &str = "decisions";

/// All slice counters seeded in [`STORE_SLICE_SEQ_TABLE`].
pub const TRACKED_SEQ_SLICES: &[&str] = &[
    SEQ_SLICE_AGENTS,
    SEQ_SLICE_SESSIONS,
    SEQ_SLICE_FRICTION,
    SEQ_SLICE_TASKS,
    SEQ_SLICE_DECISIONS,
];

/// Explicit allowlist mapping each tracked table to its `OP_MANAGE` /
/// `OP_FLEET` slice name (`store_slice_seq.slice`).
///
/// **Important:** Any new table added to the SQLite schema is **untracked by
/// default** until added here intentionally (with a bump to
/// [`TRIGGER_SCHEMA_VERSION`]). Read-path caches (`session_usage`), per-CLI
/// audit rows (`command_log`, written on read-only commands like `list` and
/// `manage view`), and internal bookkeeping (`store_meta`, `store_slice_seq`)
/// are deliberately excluded so read commands never bump `host_ver`.
pub const TRACKED_TABLE_SLICES: &[(&str, &str)] = &[
    // Agents, runs, events, state, messages, host focus/metadata, jobs, findings.
    ("agents", SEQ_SLICE_AGENTS),
    ("runs", SEQ_SLICE_AGENTS),
    ("agent_events", SEQ_SLICE_AGENTS),
    ("state", SEQ_SLICE_AGENTS),
    ("messages", SEQ_SLICE_AGENTS),
    ("host_state", SEQ_SLICE_AGENTS),
    ("jobs", SEQ_SLICE_AGENTS),
    ("findings", SEQ_SLICE_AGENTS),
    // Sessions (session_reports INSERT/UPDATE filtered to PUBLISHED_SESSION_EVENTS).
    ("session_reports", SEQ_SLICE_SESSIONS),
    ("untracked_sessions", SEQ_SLICE_SESSIONS),
    // Friction.
    ("friction", SEQ_SLICE_FRICTION),
    ("friction_votes", SEQ_SLICE_FRICTION),
    ("friction_links", SEQ_SLICE_FRICTION),
    // Fleet task store.
    ("task_meta", SEQ_SLICE_TASKS),
    ("task_items", SEQ_SLICE_TASKS),
    ("task_deps", SEQ_SLICE_TASKS),
    ("task_refs", SEQ_SLICE_TASKS),
    ("task_installs", SEQ_SLICE_TASKS),
    ("task_notes", SEQ_SLICE_TASKS),
    ("task_artifacts", SEQ_SLICE_TASKS),
    // Fleet decisions.
    ("decisions", SEQ_SLICE_DECISIONS),
    ("decision_notes", SEQ_SLICE_DECISIONS),
];

/// Flat list of all tracked table names, matching [`TRACKED_TABLE_SLICES`].
pub const TRACKED_SEQ_TABLES: &[&str] = &[
    "agents",
    "runs",
    "agent_events",
    "state",
    "messages",
    "host_state",
    "jobs",
    "findings",
    "session_reports",
    "untracked_sessions",
    "friction",
    "friction_votes",
    "friction_links",
    "task_meta",
    "task_items",
    "task_deps",
    "task_refs",
    "task_installs",
    "task_notes",
    "task_artifacts",
    "decisions",
    "decision_notes",
];

/// Atomic snapshot of the monotonic total write sequence (`store_meta.seq`)
/// and per-slice write sequences (`store_slice_seq`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoreSeqSnapshot {
    /// Total monotonic write sequence (`store_meta.seq`).
    pub total: i64,
    /// Per-slice monotonic write sequences (`slice -> seq`). Empty when reading
    /// a pre-v2 store that has `store_meta` without `store_slice_seq`.
    pub slices: BTreeMap<String, i64>,
}

/// Lightweight read-only probe used by the OS file watcher to decide whether a
/// write event already observes a committed WAL transaction in `-shm` without
/// touching `WAL_WRITE_LOCK`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreSeqProbe {
    /// Current `store_meta.seq`, or `None` on a pre-migration store.
    pub seq: Option<i64>,
    /// Current `(dev, ino)` of the canonical database file, if known.
    pub ino: Option<(u64, u64)>,
    /// SQLite `PRAGMA data_version` read BEFORE `seq`, so any visible external
    /// commit (tracked or untracked) advances `data_version` and `seq` reads a
    /// WAL snapshot at least as new.
    pub data_version: i64,
}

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

fn existing_tables(conn: &Connection) -> Result<BTreeSet<String>> {
    let tables = query_all(
        conn,
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        [],
        |row| text(row, 0),
    )
    .context("listing tables for write-sequence triggers")?;
    Ok(tables.into_iter().collect())
}

fn desired_triggers(conn: &Connection) -> Result<BTreeMap<String, String>> {
    let present = existing_tables(conn)?;
    let published_list = published_events_in_list();
    let mut out = BTreeMap::new();
    for &(table, slice) in TRACKED_TABLE_SLICES {
        if !present.contains(table) {
            continue;
        }
        let qt = quote_ident(table);
        let qslice = slice.replace('\'', "''");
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
                 BEGIN UPDATE store_meta SET seq = seq + 1 WHERE id = 1; \
                 UPDATE store_slice_seq SET seq = seq + 1 WHERE slice = '{qslice}'; END"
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

fn store_meta_has_trigger_ver_col(conn: &Connection) -> Result<bool> {
    let n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('store_meta') WHERE name = 'trigger_ver'",
            [],
            |r| int(r, 0),
        )
        .context("checking store_meta.trigger_ver column")?;
    Ok(n > 0)
}

fn store_slice_seq_ready(conn: &Connection) -> Result<bool> {
    let table_exists: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [STORE_SLICE_SEQ_TABLE],
            |r| int(r, 0),
        )
        .context("checking store_slice_seq table")?;
    if table_exists == 0 {
        return Ok(false);
    }
    let present: BTreeSet<String> =
        query_all(conn, "SELECT slice FROM store_slice_seq", [], |row| {
            text(row, 0)
        })
        .context("reading store_slice_seq keys")?
        .into_iter()
        .collect();
    Ok(TRACKED_SEQ_SLICES.iter().all(|s| present.contains(*s)))
}

/// Reads the current `store_meta.trigger_ver` for `id = 1`, or `None` if
/// `store_meta`, its `trigger_ver` column, or its seed row is missing.
fn current_trigger_ver(conn: &Connection) -> Result<Option<i64>> {
    let table_exists: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [STORE_META_TABLE],
            |r| int(r, 0),
        )
        .context("checking store_meta table")?;
    if table_exists == 0 || !store_meta_has_trigger_ver_col(conn)? {
        return Ok(None);
    }
    conn.query_row("SELECT trigger_ver FROM store_meta WHERE id = 1", [], |r| {
        int(r, 0)
    })
    .optional()
    .context("reading store_meta.trigger_ver")
}

/// Ensures `store_meta`, `store_slice_seq`, and the [`TRACKED_TABLE_SLICES`]
/// `_rmux_seq_*` triggers exist and match [`TRIGGER_SCHEMA_VERSION`].
///
/// - When `store_meta.trigger_ver > TRIGGER_SCHEMA_VERSION`, this returns
///   immediately without touching the schema (never downgrades triggers
///   installed by a newer binary).
/// - When `store_meta.trigger_ver == TRIGGER_SCHEMA_VERSION`, `store_slice_seq`
///   is seeded, and triggers already match, this performs only read queries and
///   writes nothing (leaving SQLite `schema_version` and `data_version`
///   unchanged).
pub(crate) fn install_write_seq(conn: &Connection) -> Result<()> {
    match current_trigger_ver(conn)? {
        Some(v) if v > TRIGGER_SCHEMA_VERSION => return Ok(()),
        Some(v)
            if v == TRIGGER_SCHEMA_VERSION
                && store_slice_seq_ready(conn)?
                && existing_seq_triggers(conn)? == desired_triggers(conn)? =>
        {
            return Ok(());
        }
        _ => {}
    }

    // Serialize concurrent upgraders on `BEGIN IMMEDIATE` + `busy_timeout`.
    conn.execute_batch("BEGIN IMMEDIATE;")
        .context("starting store_meta write-sequence migration")?;
    let res: Result<()> = (|| {
        // Re-check under the write lock in case a newer binary upgraded concurrently.
        if let Some(v) = current_trigger_ver(conn)?
            && v > TRIGGER_SCHEMA_VERSION
        {
            return Ok(());
        }

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS store_meta (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                seq INTEGER NOT NULL DEFAULT 0,
                trigger_ver INTEGER NOT NULL DEFAULT 0
            );",
        )
        .context("creating store_meta table")?;

        if !store_meta_has_trigger_ver_col(conn)? {
            conn.execute_batch(
                "ALTER TABLE store_meta ADD COLUMN trigger_ver INTEGER NOT NULL DEFAULT 0;",
            )
            .context("adding store_meta.trigger_ver column")?;
        }
        conn.execute_batch(
            "INSERT OR IGNORE INTO store_meta (id, seq, trigger_ver) VALUES (1, 0, 0);",
        )
        .context("seeding store_meta row")?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS store_slice_seq (
                slice TEXT PRIMARY KEY,
                seq INTEGER NOT NULL DEFAULT 0
            );",
        )
        .context("creating store_slice_seq table")?;
        for &slice in TRACKED_SEQ_SLICES {
            conn.execute(
                "INSERT OR IGNORE INTO store_slice_seq (slice, seq) VALUES (?1, 0)",
                [slice],
            )
            .with_context(|| format!("seeding store_slice_seq row {slice}"))?;
        }

        let desired = desired_triggers(conn)?;
        let existing = existing_seq_triggers(conn)?;

        // Drop orphaned or stale triggers first (including triggers from an
        // older version that covered tables removed from the allowlist or only
        // updated `store_meta`).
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

        conn.execute(
            "UPDATE store_meta SET trigger_ver = ?1 WHERE id = 1 AND trigger_ver < ?1",
            [TRIGGER_SCHEMA_VERSION],
        )
        .context("recording store_meta.trigger_ver")?;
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

fn query_seq_snapshot_on_conn(conn: &Connection) -> Result<Option<StoreSeqSnapshot>> {
    const SQL: &str = "SELECT '' AS slice, seq FROM store_meta WHERE id = 1 \
                       UNION ALL \
                       SELECT slice, seq FROM store_slice_seq";
    match conn.prepare_cached(SQL) {
        Ok(mut stmt) => {
            let mut rows = stmt.query([]).context("reading store_seq snapshot")?;
            let mut total: Option<i64> = None;
            let mut slices = BTreeMap::new();
            while let Some(row) = rows.next().context("scanning store_seq snapshot")? {
                let slice = text(row, 0)?;
                let seq = int(row, 1)?;
                if slice.is_empty() {
                    total = Some(seq);
                } else {
                    slices.insert(slice, seq);
                }
            }
            Ok(total.map(|total| StoreSeqSnapshot { total, slices }))
        }
        Err(rusqlite::Error::SqliteFailure(_, Some(ref msg))) if msg.contains("no such table") => {
            // Fallback for pre-v2 stores that have `store_meta` without `store_slice_seq`.
            Ok(query_seq_on_conn(conn)?.map(|total| StoreSeqSnapshot {
                total,
                slices: BTreeMap::new(),
            }))
        }
        Err(e) => Err(e).context("preparing store_seq snapshot query"),
    }
}

impl Store {
    /// Returns the monotonic write sequence from `store_meta.seq`, or `None`
    /// when reading a pre-migration read-only store that predates `store_meta`.
    pub fn write_seq(&self) -> Result<Option<i64>> {
        let conn = self.conn();
        query_seq_on_conn(&conn)
    }

    /// Returns an atomic snapshot of `store_meta.seq` and `store_slice_seq`,
    /// or `None` when reading a pre-migration read-only store lacking
    /// `store_meta`.
    pub fn write_seq_snapshot(&self) -> Result<Option<StoreSeqSnapshot>> {
        let conn = self.conn();
        query_seq_snapshot_on_conn(&conn)
    }

    /// Returns the stored `store_meta.trigger_ver`, or `None` when reading a
    /// store that predates `store_meta.trigger_ver`.
    pub fn trigger_ver(&self) -> Result<Option<i64>> {
        let conn = self.conn();
        current_trigger_ver(&conn)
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

/// Resolves symlinks on `db_path` (or its parent directory if `db_path` does
/// not exist yet) so file watchers and SQLite handles agree on the real target
/// directory and file name even when `rmuxai.db` is symlinked.
pub fn canonicalize_db_path(db_path: impl AsRef<Path>) -> PathBuf {
    let db_path = db_path.as_ref();
    if let Ok(canon) = std::fs::canonicalize(db_path) {
        return canon;
    }
    if let (Some(parent), Some(name)) = (db_path.parent(), db_path.file_name()) {
        let dir = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(canon_dir) = std::fs::canonicalize(dir) {
            return canon_dir.join(name);
        }
    }
    db_path.to_path_buf()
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
    conn.busy_timeout(SEQ_READER_BUSY_TIMEOUT)
        .context("setting busy_timeout on store seq reader")?;
    conn.pragma_update(None, "query_only", 1)
        .context("enabling query_only on store seq reader")?;
    Ok(conn)
}

fn open_barrier_conn(db_path: &Path) -> Result<Connection> {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("opening write-barrier connection for {}", db_path.display()))?;
    conn.busy_timeout(SEQ_READER_BUSY_TIMEOUT)
        .context("setting busy_timeout on store write barrier")?;
    Ok(conn)
}

struct SeqReaderState {
    conn: Option<Connection>,
    ino: Option<(u64, u64)>,
}

/// Dedicated lightweight read-only SQLite connection for polling-free reads of
/// `store_meta.seq` and `store_slice_seq`.
///
/// Keeping a separate read-only connection ensures `HostVersionFunnel` never
/// contends on `Store`'s connection mutex during `OP_MANAGE`/`OP_FLEET` reads,
/// bounds lock waits to [`SEQ_READER_BUSY_TIMEOUT`] (200 ms), and never writes
/// WAL frames or triggers `IN_MODIFY` events.
pub struct StoreSeqReader {
    db_path: PathBuf,
    inner: Mutex<SeqReaderState>,
}

impl StoreSeqReader {
    /// Opens a dedicated read-only connection against the canonicalized
    /// `db_path`.
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self> {
        let db_path = canonicalize_db_path(db_path);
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

    fn ensure_conn<'a>(&self, guard: &'a mut SeqReaderState) -> Result<&'a Connection> {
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
        Ok(guard.conn.as_ref().expect("seq reader connection open"))
    }

    /// Reads the current `store_meta.seq`, transparently reopening the
    /// read-only connection if `db_path` was replaced on disk (different
    /// `(dev, ino)`). Returns `Ok(None)` on a pre-migration store lacking
    /// `store_meta`.
    pub fn read_seq(&self) -> Result<Option<i64>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.ensure_conn(&mut guard)?;
        query_seq_on_conn(conn)
    }

    /// Reads an atomic snapshot of `store_meta.seq` and `store_slice_seq`,
    /// transparently reopening on inode replacement. Returns `Ok(None)` on a
    /// pre-migration store lacking `store_meta`.
    pub fn read_snapshot(&self) -> Result<Option<StoreSeqSnapshot>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.ensure_conn(&mut guard)?;
        query_seq_snapshot_on_conn(conn)
    }

    /// Reads `(PRAGMA data_version, store_meta.seq, ino)` in that exact order
    /// so `seq` is guaranteed to observe a WAL snapshot at least as new as
    /// `data_version`. Used on the OS file-watcher thread to skip
    /// [`StoreWriteBarrier::wait`] whenever a commit is already visible in
    /// `-shm`.
    pub fn read_probe(&self) -> Result<StoreSeqProbe> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let conn = self.ensure_conn(&mut guard)?;
        let data_version: i64 = conn
            .query_row("PRAGMA data_version", [], |r| int(r, 0))
            .context("reading PRAGMA data_version on store seq probe")?;
        let seq = query_seq_on_conn(conn)?;
        let ino = guard.ino;
        Ok(StoreSeqProbe {
            seq,
            ino,
            data_version,
        })
    }
}

/// Dedicated lightweight read-write SQLite connection used strictly as a
/// zero-write WAL commit-visibility barrier (`BEGIN IMMEDIATE; ROLLBACK;`).
///
/// In SQLite WAL mode, a committing writer writes frames to `-wal` (firing
/// `IN_MODIFY` / `NOTE_WRITE`) **before** updating the wal-index header in
/// `-shm` and releasing the WAL write lock. Running [`Self::wait`] on the OS
/// watcher thread **only when a read-only probe observes an unchanged
/// `(seq, data_version)`** waits out an in-flight commit (bounded by
/// [`SEQ_READER_BUSY_TIMEOUT`], 200 ms) without blocking `HostVersionFunnel`'s
/// Zenoh loop, without writing WAL frames, and without taking `WAL_WRITE_LOCK`
/// on already-visible commits.
pub struct StoreWriteBarrier {
    db_path: PathBuf,
    inner: Mutex<SeqReaderState>,
}

impl StoreWriteBarrier {
    /// Opens a dedicated barrier connection against the canonicalized `db_path`.
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self> {
        let db_path = canonicalize_db_path(db_path);
        let ino = path_ino(&db_path);
        let conn = open_barrier_conn(&db_path)?;
        Ok(Self {
            db_path,
            inner: Mutex::new(SeqReaderState {
                conn: Some(conn),
                ino,
            }),
        })
    }

    /// Waits for any in-flight SQLite WAL writer to release its write lock
    /// (making its `-shm` wal-index header visible to readers) via
    /// `BEGIN IMMEDIATE; ROLLBACK;`, bounded by [`SEQ_READER_BUSY_TIMEOUT`].
    pub fn wait(&self) -> Result<()> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cur_ino = path_ino(&self.db_path);
        if guard.conn.is_none() || (cur_ino.is_some() && cur_ino != guard.ino) {
            guard.conn = None;
            guard.ino = None;
            let conn = open_barrier_conn(&self.db_path)?;
            guard.conn = Some(conn);
            guard.ino = cur_ino;
        }
        let conn = guard.conn.as_ref().expect("barrier connection open");
        conn.execute_batch("BEGIN IMMEDIATE;")
            .context("acquiring WAL commit barrier")?;
        if let Err(e) = conn.execute_batch("ROLLBACK;") {
            // Drop the handle if ROLLBACK ever fails so we never leak an open
            // connection still holding WAL_WRITE_LOCK.
            guard.conn = None;
            guard.ino = None;
            return Err(e).context("releasing WAL commit barrier");
        }
        Ok(())
    }

    /// Test-only helper that installs a custom SQLite `busy_handler` on the
    /// open barrier connection so unit tests can synchronize deterministically
    /// on `BEGIN IMMEDIATE` lock contention without sleeps.
    #[cfg(test)]
    pub(crate) fn set_busy_handler_for_test<F>(&self, handler: Option<F>) -> Result<()>
    where
        F: FnMut(i32) -> bool + Send + 'static,
    {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let conn = guard.conn.as_mut().expect("barrier connection open");
        conn.busy_handler(handler)
            .context("installing test busy handler on barrier")
    }
}
