//! Fleet task layer persistence (`docs/TASKS.md`, section 2).
//!
//! Named `task_items` to stay clearly separate from the legacy `tasks` table
//! (reusable spawn prompt snippets in `sqlite.rs`), which stays untouched.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};

use crate::gotime::Time;
use crate::jobs::has_table;
use crate::sqlite::{Store, int, null_text, parse_time, query_all, query_one, text};
use crate::tree::time_nanos;

/// Current major schema version recorded in `task_meta.schema_version`.
/// Schema v3 (S0): four states plus badges, reports, links (design S0 §2).
/// Additive tables (like `practice_proposals`) do not bump the major version.
pub const TASK_STORE_SCHEMA_VERSION: u32 = 3;

/// The major version [`migrate_task_items_v1_to_v2`] brings a v1 store to.
const TASK_STORE_SCHEMA_V2: u32 = 2;

/// Name of the copy of a v2 store that the v2 -> v3 migration makes first
/// (`<db>.pre-v3`): the real rollback for a broken v3 (design S0 §2.4).
pub const PRE_V3_BACKUP_SUFFIX: &str = ".pre-v3";

/// `task_meta` key holding why the v2 -> v3 migration did not run; every task
/// command on a store still at v2 refuses with it.
const V3_MIGRATION_ERROR_KEY: &str = "v3_migration_error";

/// `task_meta` key prefix for land-check's last scanned published tip per
/// source (`land_scan:<source>`, design S0 §9).
const LAND_SCAN_KEY_PREFIX: &str = "land_scan:";

/// Whether `err` is a failure a retry may get past: a storage or I/O error,
/// or a version conflict (the item changed under the caller).
pub fn is_retryable_store_error(err: &anyhow::Error) -> bool {
    err.chain().any(|e| {
        e.downcast_ref::<rusqlite::Error>().is_some()
            || e.downcast_ref::<std::io::Error>().is_some()
            || e.downcast_ref::<TaskUpdateConflictError>().is_some()
            || e.downcast_ref::<LandScanMovedError>().is_some()
    })
}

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

/// The recorded scan tip moved since the run read it (another run recorded
/// first): a rerun starts from the new one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandScanMovedError {
    pub source: String,
    pub expected: String,
    pub recorded: String,
}

impl std::fmt::Display for LandScanMovedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let short = |s: &str| -> String {
            if s.is_empty() {
                "none".to_string()
            } else {
                s.chars().take(12).collect()
            }
        };
        write!(
            f,
            "the last scan of {} moved to {} since this run read {}: run land-check again",
            self.source,
            short(&self.recorded),
            short(&self.expected)
        )
    }
}

impl std::error::Error for LandScanMovedError {}

/// Writes `land_scan:<source>` and `land_url:<source>` over `previous` (the
/// tip the run read, empty for none), the source name lowercased so every
/// spelling of it reads and writes one key.
fn set_land_scan_tx(
    tx: &Connection,
    source: &str,
    tip: &str,
    url: &str,
    previous: &str,
) -> Result<()> {
    let source = source.trim().to_ascii_lowercase();
    let key = format!("{LAND_SCAN_KEY_PREFIX}{source}");
    let recorded = get_meta_key(tx, &key)?.unwrap_or_default();
    if !recorded.trim().eq_ignore_ascii_case(previous.trim()) {
        return Err(LandScanMovedError {
            source,
            expected: previous.trim().to_string(),
            recorded,
        }
        .into());
    }
    set_meta_key(tx, &key, tip)?;
    set_meta_key(tx, &format!("{LAND_URL_KEY_PREFIX}{source}"), url)
}

/// `task_meta` key prefix for the source URL land-check scanned a source
/// from (`land_url:<source>`): later runs from another remote refuse.
const LAND_URL_KEY_PREFIX: &str = "land_url:";

/// Maximum sequence number accepted in `<host>-t<seq>` / `<host>-d<seq>` IDs
/// (`2^53 - 1`, matching JSON safe integer bounds and preventing `i64` overflow).
pub const MAX_TASK_SEQ: i64 = (1_i64 << 53) - 1;

/// Optimistic-lock conflict returned by [`Store::mutate_task_item`] when
/// `expected_version` does not match the current row version (or the row was
/// modified concurrently).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskUpdateConflictError {
    pub id: String,
    pub expected: i64,
    pub actual: Option<i64>,
    /// How the error names the item (`t12` on its own store host).
    pub short_id: String,
    /// The item's state and owner now (schema v3, design S0 §7).
    pub state: String,
    pub owner: String,
}

impl std::fmt::Display for TaskUpdateConflictError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = if self.short_id.is_empty() {
            &self.id
        } else {
            &self.short_id
        };
        match self.actual {
            Some(actual) => {
                let owner = if self.owner.is_empty() {
                    "no owner".to_string()
                } else {
                    format!("owner {}", self.owner)
                };
                write!(
                    f,
                    "{name} is at version {actual}, not {expected} (--if-version {expected}): it changed since you read it (now {state}, {owner}). Run agent task show {name} and retry with --if-version {actual}.",
                    expected = self.expected,
                    state = self.state,
                )
            }
            None => write!(
                f,
                "update conflict on {}: item was modified concurrently",
                self.id
            ),
        }
    }
}

impl std::error::Error for TaskUpdateConflictError {}

/// Columns added to task tables after initial table creation (handled
/// additively by `Store::migrate` and defaulted on read-only pre-column stores).
///
/// Schema v3 dropped `self_claimed`, `claim_run_id`, `blocked_by_decision`,
/// `green_revision` and `landed_revision`, and the `decisions` table; none may
/// come back here: every open would re-add them to a migrated store, and an
/// opener racing the migration would fail on the dropped table.
pub(crate) const TASK_ITEMS_ADDED_COLUMNS: &[(&str, &str, &str)] = &[
    // Schema v3 (S0, design §2.1): filled by the v2 -> v3 migration.
    ("task_items", "kind", "TEXT NOT NULL DEFAULT 'task'"),
    ("task_items", "resolution", "TEXT NOT NULL DEFAULT ''"),
    ("task_items", "outcome", "TEXT NOT NULL DEFAULT ''"),
    ("task_items", "error_signature", "TEXT NOT NULL DEFAULT ''"),
    ("task_items", "origin_host", "TEXT NOT NULL DEFAULT ''"),
    ("task_items", "legacy_ref", "TEXT NOT NULL DEFAULT ''"),
    ("task_items", "check_rev", "TEXT NOT NULL DEFAULT ''"),
    ("task_items", "landed_rev", "TEXT NOT NULL DEFAULT ''"),
];

/// Additive SQLite schema (v2 neutral column names) for the fleet task layer.
///
/// The `(source, state)` index is ensured inside [`migrate_task_items_v1_to_v2`]
/// under the historical name `idx_task_items_repo` so both existing v1 stores
/// migrating to v2 AND older v1 binaries rolling back onto a v2 store open
/// cleanly without failing `Store::open`.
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
		version             INTEGER NOT NULL DEFAULT 1
	);
	CREATE INDEX IF NOT EXISTS idx_task_items_state   ON task_items(state);
	CREATE INDEX IF NOT EXISTS idx_task_items_claim   ON task_items(claim_host, claim_agent);
	CREATE INDEX IF NOT EXISTS idx_task_items_parent  ON task_items(parent_id);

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
		idem_key   TEXT PRIMARY KEY,
		item_id    TEXT NOT NULL DEFAULT '',
		reply      TEXT NOT NULL DEFAULT '{}',
		applied_at TEXT NOT NULL
	);

	INSERT OR IGNORE INTO task_meta (key, value) VALUES ('schema_version', '3');
"#;

fn table_columns(conn: &Connection, table: &str) -> Result<BTreeSet<String>> {
    query_all(
        conn,
        &format!("SELECT name FROM pragma_table_info('{table}')"),
        [],
        |r| text(r, 0),
    )
    .with_context(|| format!("reading columns for {table}"))
    .map(|cols| cols.into_iter().collect())
}

/// Atomically migrates a v1 task store (git-named columns) to schema v2
/// (neutral columns: `source`, `line`, `revision`, `published`, `source_url`,
/// `build_revision`, `task_artifacts.kind` `'branch' -> 'line'` and
/// `'worktree' -> 'checkout'`), preserving the index name `idx_task_items_repo`
/// on `(source, state)` and bumping `task_meta.schema_version` to `'2'`.
///
/// Why the index keeps its historical name `idx_task_items_repo`:
/// Rolling back to the previous v1 binary runs
/// `CREATE INDEX IF NOT EXISTS idx_task_items_repo ON task_items(repo, state)`
/// inside `Store::open`. SQLite checks the index name first, so keeping
/// `idx_task_items_repo` (rewritten to `(source, state)` by `RENAME COLUMN`, or
/// created on `(source, state)` for fresh v2 stores) lets the old binary open
/// `rmuxai.db` cleanly for every non-task command (agents, messages, state).
///
/// Acquires `BEGIN IMMEDIATE` before reading `schema_version` or table columns
/// so concurrent openers racing on a v1 database serialize cleanly. Leaves
/// stores with `schema_version > 2` or an unparsable `schema_version` untouched
/// so non-task commands on `rmuxai.db` still open while task commands refuse
/// loudly.
pub(crate) fn migrate_task_items_v1_to_v2(conn: &Connection) -> Result<()> {
    conn.execute_batch("BEGIN IMMEDIATE;")
        .context("starting task store v1 -> v2 migration")?;
    let res: Result<()> = (|| {
        let cur_ver = match get_meta_key(conn, "schema_version")? {
            Some(raw) => match parse_major_version(&raw) {
                Ok(major) if major > TASK_STORE_SCHEMA_V2 => return Ok(()),
                Ok(major) => major,
                Err(_) => return Ok(()),
            },
            None => 0,
        };

        let item_cols = table_columns(conn, "task_items")?;
        let ref_cols = table_columns(conn, "task_refs")?;
        let install_cols = table_columns(conn, "task_installs")?;

        let needs_item_rename = item_cols.contains("repo") && !item_cols.contains("source");
        let needs_ref_rename = ref_cols.contains("repo")
            || ref_cols.contains("branch")
            || ref_cols.contains("commit_sha")
            || ref_cols.contains("pushed_origin")
            || ref_cols.contains("origin_url");
        let needs_install_rename =
            install_cols.contains("build_commit") && !install_cols.contains("build_revision");

        if needs_item_rename {
            // SQLite rewrites `idx_task_items_repo` in place to `(source, state)`
            // while preserving its name for rollback compatibility with v1 binaries.
            conn.execute_batch("ALTER TABLE task_items RENAME COLUMN repo TO source;")
                .context("renaming task_items.repo -> source")?;
        }
        if needs_item_rename || item_cols.contains("source") {
            // Keep index name `idx_task_items_repo` (on `(source, state)`) so a
            // rolled-back v1 binary's `CREATE INDEX IF NOT EXISTS idx_task_items_repo`
            // succeeds during Store::open; drop `idx_task_items_source` if an earlier
            // branch revision created it.
            conn.execute_batch(
                "DROP INDEX IF EXISTS idx_task_items_source;
                 CREATE INDEX IF NOT EXISTS idx_task_items_repo ON task_items(source, state);",
            )
            .context("ensuring rollback-compatible idx_task_items_repo on (source, state)")?;
        }

        if !needs_item_rename
            && !needs_ref_rename
            && !needs_install_rename
            && cur_ver >= TASK_STORE_SCHEMA_V2
        {
            return Ok(());
        }

        if ref_cols.contains("repo") && !ref_cols.contains("source") {
            conn.execute_batch("ALTER TABLE task_refs RENAME COLUMN repo TO source;")
                .context("renaming task_refs.repo -> source")?;
        }
        if ref_cols.contains("branch") && !ref_cols.contains("line") {
            conn.execute_batch("ALTER TABLE task_refs RENAME COLUMN branch TO line;")
                .context("renaming task_refs.branch -> line")?;
        }
        if ref_cols.contains("commit_sha") && !ref_cols.contains("revision") {
            conn.execute_batch("ALTER TABLE task_refs RENAME COLUMN commit_sha TO revision;")
                .context("renaming task_refs.commit_sha -> revision")?;
        }
        if ref_cols.contains("pushed_origin") && !ref_cols.contains("published") {
            conn.execute_batch("ALTER TABLE task_refs RENAME COLUMN pushed_origin TO published;")
                .context("renaming task_refs.pushed_origin -> published")?;
        }
        if ref_cols.contains("origin_url") && !ref_cols.contains("source_url") {
            conn.execute_batch("ALTER TABLE task_refs RENAME COLUMN origin_url TO source_url;")
                .context("renaming task_refs.origin_url -> source_url")?;
        }
        if needs_install_rename {
            conn.execute_batch(
                "ALTER TABLE task_installs RENAME COLUMN build_commit TO build_revision;",
            )
            .context("renaming task_installs.build_commit -> build_revision")?;
        }
        // Normalize legacy `branch` -> `line` and `worktree` -> `checkout` artifact kinds.
        conn.execute_batch(
            "UPDATE OR IGNORE task_artifacts SET kind = 'line' WHERE kind = 'branch';
             DELETE FROM task_artifacts WHERE kind = 'branch';
             UPDATE OR IGNORE task_artifacts SET kind = 'checkout' WHERE kind = 'worktree';
             DELETE FROM task_artifacts WHERE kind = 'worktree';",
        )
        .context("normalizing task_artifacts kinds branch -> line and worktree -> checkout")?;

        set_meta_key(conn, "schema_version", &TASK_STORE_SCHEMA_V2.to_string())?;
        Ok(())
    })();
    match res {
        Ok(()) => {
            conn.execute_batch("COMMIT;")
                .context("committing task store v1 -> v2 migration")?;
            Ok(())
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(e)
        }
    }
}

/// Migrates a v2 task store to schema v3 (design S0 §2): `VACUUM INTO
/// '<db>.pre-v3'` first (once), then inside one `BEGIN IMMEDIATE`: map every
/// item to the four states plus badges, fill resolutions for closed rows, turn
/// decisions into notes, append the legacy friction and findings rows to this
/// host's outbox (`task_outbox::enqueue_legacy_rows_tx`), drop the legacy
/// tables and columns, and set `schema_version = '3'`. Leaves stores above v3
/// or with an unparsable version untouched.
///
/// A failed backup or migration never fails `Store::open` (agents, messages and
/// the bus keep working): the store stays at v2 with the reason recorded in
/// `task_meta.v3_migration_error`, every task command refuses with it, and the
/// next open retries. Concurrent openers serialize on `BEGIN IMMEDIATE` and
/// re-read the version under the lock, so exactly one migrates.
pub(crate) fn migrate_task_items_v2_to_v3(conn: &Connection) -> Result<()> {
    ensure_v3_indexes(conn)?;
    let Some(raw) = get_meta_key(conn, "schema_version")? else {
        return Ok(());
    };
    match parse_major_version(&raw) {
        Ok(TASK_STORE_SCHEMA_V2) => {}
        _ => return Ok(()),
    }
    if let Err(e) = backup_pre_v3(conn).and_then(|()| migrate_v2_to_v3_tx(conn)) {
        set_meta_key(conn, V3_MIGRATION_ERROR_KEY, &format!("{e:#}"))
            .context("recording why the task store v2 -> v3 migration failed")?;
    }
    Ok(())
}

/// Indexes every v3 store has: the rollback-compatible `idx_task_items_repo`
/// on `(source, state)` (which [`migrate_task_items_v1_to_v2`] no longer
/// reaches on a store already at v3) and the uniqueness of non-empty
/// `legacy_ref`s (design S0 §2.1).
fn ensure_v3_indexes(conn: &Connection) -> Result<()> {
    let cols = table_columns(conn, "task_items")?;
    if cols.contains("source") {
        // `idx_task_items_source` came from an early v2 branch: the name a
        // rolled-back binary expects is `idx_task_items_repo`.
        conn.execute_batch(
            "DROP INDEX IF EXISTS idx_task_items_source;
             CREATE INDEX IF NOT EXISTS idx_task_items_repo ON task_items(source, state);",
        )
        .context("ensuring idx_task_items_repo on (source, state)")?;
    }
    if cols.contains("legacy_ref") {
        conn.execute_batch(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_task_items_legacy_ref
                 ON task_items(legacy_ref) WHERE legacy_ref <> '';",
        )
        .context("ensuring the unique legacy_ref index")?;
    }
    Ok(())
}

/// `VACUUM INTO '<db>.pre-v3'`, made once: skipped when the file exists, and
/// published with a hard link from a private temporary file so a racing opener
/// or an interrupted copy never leaves a partial backup under the real name.
///
/// After a failed attempt the store stayed v2 and may have taken writes: a
/// retry replaces the backup, but only when the v2 data changed since it was
/// made ([`V3_BACKUP_FINGERPRINT_KEY`]), so a migration that keeps failing does
/// not copy the whole store on every open. A copy that turns out to be past
/// v2 (another opener migrated meanwhile) is never published.
fn backup_pre_v3(conn: &Connection) -> Result<()> {
    let Some(path) = conn.path().filter(|p| !p.is_empty()) else {
        return Ok(());
    };
    let backup = format!("{path}{PRE_V3_BACKUP_SUFFIX}");
    let exists = std::path::Path::new(&backup).exists();
    let retry = get_meta_key(conn, V3_MIGRATION_ERROR_KEY)?.is_some();
    let fingerprint = v2_data_fingerprint(conn)?;
    if exists
        && (!retry
            || get_meta_key(conn, V3_BACKUP_FINGERPRINT_KEY)?.as_deref() == Some(&fingerprint))
    {
        return Ok(());
    }
    let tmp = format!(
        "{backup}.tmp-{}-{}",
        std::process::id(),
        time_nanos(&Time::now()).replace([':', '.'], "")
    );
    if let Err(e) = conn.execute("VACUUM INTO ?1", [&tmp]) {
        let _ = std::fs::remove_file(&tmp);
        return Err(anyhow!(e).context(format!("backing up the v2 task store to {backup}")));
    }
    let copied_version = Connection::open(&tmp)
        .ok()
        .and_then(|c| get_meta_key(&c, "schema_version").ok().flatten())
        .and_then(|raw| parse_major_version(&raw).ok());
    if copied_version != Some(TASK_STORE_SCHEMA_V2) {
        let _ = std::fs::remove_file(&tmp);
        return Ok(());
    }
    let published = if exists {
        std::fs::rename(&tmp, &backup)
    } else {
        std::fs::hard_link(&tmp, &backup)
    };
    let _ = std::fs::remove_file(&tmp);
    match published {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(()),
        Err(e) => {
            return Err(anyhow!(e).context(format!("publishing the v2 task store backup {backup}")));
        }
    }
    set_meta_key(conn, V3_BACKUP_FINGERPRINT_KEY, &fingerprint)
}

/// `task_meta` key: [`v2_data_fingerprint`] when `<db>.pre-v3` was made.
const V3_BACKUP_FINGERPRINT_KEY: &str = "v3_backup_fingerprint";

/// A fingerprint of the v2 data a backup holds: per table its row count and
/// a stable hash (FNV-1a) of every row's values, so any v2 write since the
/// backup (an insert, or an in-place update such as a friction resolve or a
/// decision answer) changes it. It reads the tables only while a v2 store's
/// migration is pending or failing.
fn v2_data_fingerprint(conn: &Connection) -> Result<String> {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    fn feed(h: &mut u64, bytes: &[u8]) {
        for b in bytes {
            *h ^= u64::from(*b);
            *h = h.wrapping_mul(FNV_PRIME);
        }
    }
    let mut parts = Vec::new();
    for table in [
        "task_items",
        "task_notes",
        "task_refs",
        "task_installs",
        "task_artifacts",
        "task_deps",
        "decisions",
        "decision_notes",
        "friction",
        "friction_votes",
        "friction_links",
        "findings",
    ] {
        if !has_table_conn(conn, table)? {
            continue;
        }
        let mut stmt = conn
            .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
            .with_context(|| format!("fingerprinting {table}"))?;
        let cols = stmt.column_count();
        let mut rows = stmt
            .query([])
            .with_context(|| format!("fingerprinting {table}"))?;
        let (mut n, mut h) = (0u64, FNV_OFFSET);
        while let Some(row) = rows
            .next()
            .with_context(|| format!("fingerprinting {table}"))?
        {
            n += 1;
            for i in 0..cols {
                use rusqlite::types::ValueRef;
                match row.get_ref(i)? {
                    ValueRef::Null => feed(&mut h, b"\x00n"),
                    ValueRef::Integer(v) => {
                        feed(&mut h, b"\x00i");
                        feed(&mut h, &v.to_le_bytes());
                    }
                    ValueRef::Real(v) => {
                        feed(&mut h, b"\x00r");
                        feed(&mut h, &v.to_le_bytes());
                    }
                    ValueRef::Text(v) => {
                        feed(&mut h, b"\x00t");
                        feed(&mut h, v);
                    }
                    ValueRef::Blob(v) => {
                        feed(&mut h, b"\x00b");
                        feed(&mut h, v);
                    }
                }
            }
        }
        parts.push(format!("{table}={n}:{h:016x}"));
    }
    Ok(parts.join(","))
}

/// One v2 `task_items` row, as the v2 -> v3 migration reads it.
struct V2ItemRow {
    id: String,
    title: String,
    state: String,
    prev_state: String,
    blocked_reason: String,
    blocked_by_decision: bool,
    source: String,
    green_revision: String,
    landed_revision: String,
    updated_at: String,
    closed_at: String,
}

/// One `task_notes` row, as the v2 -> v3 migration reads it.
struct V2NoteRow {
    kind: String,
    body: String,
    meta: BTreeMap<String, serde_json::Value>,
    created_at: String,
}

/// What a v2 item becomes in v3 (design S0 §2.2).
#[derive(Debug, Default, PartialEq, Eq)]
struct V3Mapping {
    state: &'static str,
    prev_state: &'static str,
    check_rev: String,
    landed_rev: String,
}

/// Maps a v2 state (and, for a block, its `prev_state`) to v3 (design S0
/// §2.2). `landed` is the revision an install must contain
/// (`landed_revision`, else `green_revision`); `ever_landed` is whether a
/// `done` task once moved to `landed`.
fn map_v2_state(
    state: &str,
    prev_state: &str,
    green: &str,
    landed: &str,
    ever_landed: bool,
) -> Result<V3Mapping> {
    let m = |state, check_rev: &str, landed_rev: &str| V3Mapping {
        state,
        prev_state: "",
        check_rev: check_rev.to_string(),
        landed_rev: landed_rev.to_string(),
    };
    Ok(match state {
        "open" => m("open", "", ""),
        "in_progress" | "review" => m("active", "", ""),
        "green" => m("active", green, ""),
        "landed" | "installed" => m("done", "", landed),
        "done" => m("done", "", if ever_landed { landed } else { "" }),
        "cancelled" => m("cancelled", "", ""),
        "blocked" => {
            // A blocked item keeps what its prev_state maps to; a prev that
            // maps to a closed state comes back as active instead.
            let (prev, check, lrev) = match prev_state {
                "" | "open" => ("open", "", ""),
                "in_progress" | "review" => ("active", "", ""),
                "green" => ("active", green, ""),
                "landed" | "installed" => ("active", "", landed),
                "done" => ("active", "", if ever_landed { landed } else { "" }),
                other => bail!("blocked item has unknown v2 prev_state {other:?}"),
            };
            V3Mapping {
                state: "blocked",
                prev_state: prev,
                check_rev: check.to_string(),
                landed_rev: lrev.to_string(),
            }
        }
        other => bail!("unknown v2 state {other:?}"),
    })
}

/// Shortens a revision for display (12 characters, as elsewhere in the store).
fn short12(rev: &str) -> String {
    rev.chars().take(12).collect()
}

/// Caps `s` at `max` characters, ending a cut text with an ellipsis.
fn cap_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// The default body a v2 transition note got when no `--note` was given
/// (`"<old> -> <new>"`): not a person's words.
fn is_default_transition_body(body: &str) -> bool {
    match body.trim().split_once(" -> ") {
        Some((a, b)) => {
            !a.is_empty()
                && !b.is_empty()
                && a.bytes().all(|c| c.is_ascii_lowercase() || c == b'_')
                && b.bytes().all(|c| c.is_ascii_lowercase() || c == b'_')
        }
        None => false,
    }
}

/// The resolution text for an item that closed before v3, and where it came
/// from (design S0 §2.2): the landing, else the last human note (a `note`, or
/// the `--note` given when it closed) longer than 20 characters, capped at 500,
/// else a fixed text.
fn v2_closed_resolution(
    v3_state: &str,
    landed_rev: &str,
    landed_subject: &str,
    notes: &[V2NoteRow],
) -> (String, &'static str) {
    if !landed_rev.is_empty() {
        return (
            cap_chars(
                &format!("landed {}: {}", short12(landed_rev), landed_subject.trim()),
                500,
            ),
            "landing",
        );
    }
    let human = notes.iter().rev().find(|n| {
        let body = n.body.trim();
        if body.chars().count() <= 20 {
            return false;
        }
        match n.kind.as_str() {
            "note" => true,
            "transition" => {
                let new_state = n.meta.get("new_state").and_then(|v| v.as_str());
                matches!(new_state, Some("done" | "cancelled")) && !is_default_transition_body(body)
            }
            _ => false,
        }
    });
    if let Some(n) = human {
        return (cap_chars(n.body.trim(), 500), "note");
    }
    if v3_state == "cancelled" {
        (
            "cancelled before v3; no reason recorded".to_string(),
            "default",
        )
    } else {
        (
            "closed before v3; no resolution recorded".to_string(),
            "default",
        )
    }
}

/// The v2 -> v3 migration proper, inside one `BEGIN IMMEDIATE`.
fn migrate_v2_to_v3_tx(conn: &Connection) -> Result<()> {
    conn.execute_batch("BEGIN IMMEDIATE;")
        .context("starting task store v2 -> v3 migration")?;
    let res: Result<()> = (|| {
        let still_v2 = get_meta_key(conn, "schema_version")?
            .and_then(|raw| parse_major_version(&raw).ok())
            == Some(TASK_STORE_SCHEMA_V2);
        if !still_v2 {
            return Ok(());
        }
        let now = Time::now();
        let author = "schema-v3-migration";
        migrate_v2_items_tx(conn, now, author)?;
        migrate_v2_decisions_tx(conn, author)?;
        crate::task_outbox::enqueue_legacy_rows_tx(conn)
            .context("queueing legacy friction and findings rows in this host's outbox")?;
        conn.execute_batch(
            "DROP TABLE IF EXISTS decision_notes;
             DROP TABLE IF EXISTS decisions;
             DROP TABLE IF EXISTS friction_votes;
             DROP TABLE IF EXISTS friction_links;
             DROP TABLE IF EXISTS friction;
             DROP TABLE IF EXISTS findings;",
        )
        .context("dropping the legacy decision, friction and findings tables")?;
        let cols = table_columns(conn, "task_items")?;
        for col in [
            "self_claimed",
            "claim_run_id",
            "blocked_by_decision",
            "green_revision",
            "landed_revision",
        ] {
            if cols.contains(col) {
                conn.execute_batch(&format!("ALTER TABLE task_items DROP COLUMN {col};"))
                    .with_context(|| format!("dropping task_items.{col}"))?;
            }
        }
        conn.execute(
            "DELETE FROM task_meta WHERE key IN (?, 'next_decision_seq', 'v3_backup_fingerprint')",
            [V3_MIGRATION_ERROR_KEY],
        )
        .context("clearing task_meta.v3_migration_error and next_decision_seq")?;
        set_meta_key(
            conn,
            "schema_version",
            &TASK_STORE_SCHEMA_VERSION.to_string(),
        )?;
        Ok(())
    })();
    match res {
        Ok(()) => {
            conn.execute_batch("COMMIT;")
                .context("committing task store v2 -> v3 migration")?;
            Ok(())
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(e.context("migrating the task store from schema v2 to v3"))
        }
    }
}

/// Maps every v2 item to v3 (state, badges, resolution, outcome) and records
/// one `import` note on each (design S0 §2.2).
fn migrate_v2_items_tx(conn: &Connection, now: Time, author: &str) -> Result<()> {
    let cols = table_columns(conn, "task_items")?;
    let col = |name: &str, default: &str| -> String {
        if cols.contains(name) {
            name.to_string()
        } else {
            format!("{default} AS {name}")
        }
    };
    let items = query_all(
        conn,
        &format!(
            "SELECT id, title, state, prev_state, blocked_reason, {}, source, {}, {}, updated_at, closed_at
             FROM task_items ORDER BY id",
            col("blocked_by_decision", "0"),
            col("green_revision", "''"),
            col("landed_revision", "''"),
        ),
        [],
        |r| {
            Ok(V2ItemRow {
                id: text(r, 0)?,
                title: text(r, 1)?,
                state: text(r, 2)?,
                prev_state: text(r, 3)?,
                blocked_reason: text(r, 4)?,
                blocked_by_decision: int(r, 5)? != 0,
                source: text(r, 6)?,
                green_revision: text(r, 7)?,
                landed_revision: text(r, 8)?,
                updated_at: text(r, 9)?,
                closed_at: text(r, 10)?,
            })
        },
    )
    .context("reading v2 task items")?;
    let has_decisions = has_table_conn(conn, "decisions")?;
    for it in items {
        let notes = query_all(
            conn,
            "SELECT kind, body, meta, created_at FROM task_notes WHERE item_id = ? ORDER BY id",
            [&it.id],
            |r| {
                let meta_raw = text(r, 2)?;
                Ok(V2NoteRow {
                    kind: text(r, 0)?,
                    body: text(r, 1)?,
                    meta: serde_json::from_str(&meta_raw).unwrap_or_default(),
                    created_at: text(r, 3)?,
                })
            },
        )
        .with_context(|| format!("reading notes of v2 task {}", it.id))?;
        let landing_note = notes.iter().rev().find(|n| {
            n.kind == "transition"
                && n.meta.get("new_state").and_then(|v| v.as_str()) == Some("landed")
        });
        let ever_landed = landing_note.is_some();
        let mut landed = if !it.landed_revision.trim().is_empty() {
            it.landed_revision.trim().to_string()
        } else {
            it.green_revision.trim().to_string()
        };
        if landed.is_empty()
            && let Some(n) = landing_note
        {
            landed = ["landed_revision", "green_revision"]
                .iter()
                .find_map(|k| n.meta.get(*k).and_then(|v| v.as_str()))
                .unwrap_or_default()
                .trim()
                .to_string();
        }
        let m = map_v2_state(
            &it.state,
            &it.prev_state,
            it.green_revision.trim(),
            &landed,
            ever_landed,
        )
        .with_context(|| format!("mapping v2 task {}", it.id))?;

        let mut blocked_reason = it.blocked_reason.clone();
        if it.state == "blocked" && it.blocked_by_decision && has_decisions {
            let dec: Option<(String, String)> = conn
                .query_row(
                    "SELECT id, question FROM decisions WHERE item_id = ? AND blocking = 1
                     ORDER BY (status = 'open') DESC, id DESC LIMIT 1",
                    [&it.id],
                    |r| Ok((text(r, 0)?, text(r, 1)?)),
                )
                .optional()
                .with_context(|| format!("reading the decision blocking v2 task {}", it.id))?;
            if let Some((d, q)) = dec {
                let tail = format!("(was waiting on decision {d}: {})", q.trim());
                blocked_reason = if blocked_reason.trim().is_empty() {
                    tail
                } else {
                    format!("{} {tail}", blocked_reason.trim())
                };
            }
        }

        let closed = matches!(m.state, "done" | "cancelled");
        let (resolution, resolution_from, outcome) = if closed {
            let subject = if m.landed_rev.is_empty() {
                String::new()
            } else {
                let s: Option<String> = conn
                    .query_row(
                        "SELECT subject FROM task_refs WHERE item_id = ? AND is_head = 1
                         ORDER BY (lower(source) = lower(?)) DESC, id DESC LIMIT 1",
                        params![it.id, it.source],
                        |r| text(r, 0),
                    )
                    .optional()
                    .with_context(|| format!("reading the head ref of v2 task {}", it.id))?;
                s.filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| it.title.clone())
            };
            let (res, from) = v2_closed_resolution(m.state, &m.landed_rev, &subject, &notes);
            let outcome = match (m.state, m.landed_rev.is_empty()) {
                ("done", false) => "commit",
                ("done", true) => "note",
                _ => "",
            };
            (res, from, outcome)
        } else {
            (String::new(), "", "")
        };
        let closed_at = if closed && it.closed_at.is_empty() {
            landing_note
                .map(|n| n.created_at.clone())
                .unwrap_or_else(|| it.updated_at.clone())
        } else if closed {
            it.closed_at.clone()
        } else {
            String::new()
        };

        conn.execute(
            "UPDATE task_items
             SET state = ?, prev_state = ?, blocked_reason = ?, check_rev = ?, landed_rev = ?,
                 outcome = ?, resolution = ?, closed_at = ?, version = version + 1
             WHERE id = ?",
            params![
                m.state,
                m.prev_state,
                if m.state == "blocked" {
                    blocked_reason.as_str()
                } else {
                    ""
                },
                m.check_rev,
                m.landed_rev,
                outcome,
                resolution,
                closed_at,
                it.id,
            ],
        )
        .with_context(|| format!("migrating v2 task {}", it.id))?;

        let mut meta = BTreeMap::new();
        meta.insert("v2_state".into(), serde_json::json!(it.state));
        meta.insert("v3_state".into(), serde_json::json!(m.state));
        if !it.prev_state.is_empty() {
            meta.insert("v2_prev_state".into(), serde_json::json!(it.prev_state));
        }
        if !m.prev_state.is_empty() {
            meta.insert("v3_prev_state".into(), serde_json::json!(m.prev_state));
        }
        if !m.check_rev.is_empty() {
            meta.insert("check_rev".into(), serde_json::json!(m.check_rev));
        }
        if !m.landed_rev.is_empty() {
            meta.insert("landed_rev".into(), serde_json::json!(m.landed_rev));
        }
        // A v2 revision the mapping did not carry (a done row with no
        // `-> landed` transition) is kept here, never dropped.
        for (key, v2) in [
            ("v2_landed_revision", it.landed_revision.trim()),
            ("v2_green_revision", it.green_revision.trim()),
        ] {
            if !v2.is_empty() && v2 != m.landed_rev && v2 != m.check_rev {
                meta.insert(key.into(), serde_json::json!(v2));
            }
        }
        if !resolution_from.is_empty() {
            meta.insert("resolution_from".into(), serde_json::json!(resolution_from));
        }
        add_note_tx(
            conn,
            &it.id,
            &NewTaskNote {
                kind: "import".into(),
                author: author.to_string(),
                body: format!("v2 state {} → {}", it.state, m.state),
                meta,
            },
            now,
        )?;
    }
    Ok(())
}

/// Turns each decision linked to an item into one `decision` note on it
/// (design S0 §2.3). Unlinked decisions live on only in `<db>.pre-v3` and the
/// landing lead's `task export`.
fn migrate_v2_decisions_tx(conn: &Connection, author: &str) -> Result<()> {
    if !has_table_conn(conn, "decisions")? {
        return Ok(());
    }
    struct Dec {
        id: String,
        item_id: String,
        kind: String,
        status: String,
        question: String,
        answer_verbatim: String,
        chosen_option: String,
        answered_by: String,
        answered_at: String,
        asked_by: String,
        asked_at: String,
        proof_kind: String,
        relayed_from_host: String,
        relayed_msg_ref: String,
    }
    let decs = query_all(
        conn,
        "SELECT d.id, d.item_id, d.kind, d.status, d.question, d.answer_verbatim, d.chosen_option,
                d.answered_by, d.answered_at, d.asked_by, d.asked_at, d.proof_kind,
                d.relayed_from_host, d.relayed_msg_ref
         FROM decisions d JOIN task_items t ON t.id = d.item_id
         ORDER BY d.id",
        [],
        |r| {
            Ok(Dec {
                id: text(r, 0)?,
                item_id: text(r, 1)?,
                kind: text(r, 2)?,
                status: text(r, 3)?,
                question: text(r, 4)?,
                answer_verbatim: text(r, 5)?,
                chosen_option: text(r, 6)?,
                answered_by: text(r, 7)?,
                answered_at: text(r, 8)?,
                asked_by: text(r, 9)?,
                asked_at: text(r, 10)?,
                proof_kind: text(r, 11)?,
                relayed_from_host: text(r, 12)?,
                relayed_msg_ref: text(r, 13)?,
            })
        },
    )
    .context("reading v2 decisions linked to items")?;
    let has_dec_notes = has_table_conn(conn, "decision_notes")?;
    for d in decs {
        let dnotes: Vec<String> = if has_dec_notes {
            query_all(
                conn,
                "SELECT author, body FROM decision_notes WHERE decision_id = ? ORDER BY id",
                [&d.id],
                |r| Ok(format!("{}: {}", text(r, 0)?, text(r, 1)?)),
            )
            .with_context(|| format!("reading notes of decision {}", d.id))?
        } else {
            Vec::new()
        };
        let mut body = format!("decision {} ({}): {}", d.id, d.status, d.question.trim());
        if !d.answer_verbatim.trim().is_empty() {
            body.push_str(&format!(" — answer: {}", d.answer_verbatim.trim()));
            let mut proof = Vec::new();
            if !d.proof_kind.is_empty() {
                proof.push(d.proof_kind.clone());
            }
            if !d.relayed_msg_ref.is_empty() {
                proof.push(format!("relayed {}", d.relayed_msg_ref));
            }
            if !proof.is_empty() {
                body.push_str(&format!(" ({})", proof.join(", ")));
            }
        }
        let mut meta = BTreeMap::new();
        for (k, v) in [
            ("decision_id", &d.id),
            ("decision_kind", &d.kind),
            ("status", &d.status),
            ("question", &d.question),
            ("answer_verbatim", &d.answer_verbatim),
            ("chosen_option", &d.chosen_option),
            ("answered_by", &d.answered_by),
            ("answered_at", &d.answered_at),
            ("asked_by", &d.asked_by),
            ("proof_kind", &d.proof_kind),
            ("relayed_from_host", &d.relayed_from_host),
            ("relayed_msg_ref", &d.relayed_msg_ref),
        ] {
            if !v.is_empty() {
                meta.insert(k.to_string(), serde_json::json!(v));
            }
        }
        if !dnotes.is_empty() {
            meta.insert("notes".into(), serde_json::json!(dnotes));
        }
        let at = if d.answered_at.is_empty() {
            &d.asked_at
        } else {
            &d.answered_at
        };
        add_note_tx(
            conn,
            &d.item_id,
            &NewTaskNote {
                kind: "decision".into(),
                author: author.to_string(),
                body,
                meta,
            },
            opt_time(at),
        )?;
    }
    Ok(())
}

/// Whether `table` exists, on a plain connection.
fn has_table_conn(conn: &Connection, table: &str) -> Result<bool> {
    let n: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
            [table],
            |r| int(r, 0),
        )
        .with_context(|| format!("checking for table {table}"))?;
    Ok(n > 0)
}

/// Matches `agent_bus::validate_host` (`^[A-Za-z0-9][A-Za-z0-9_-]*$`).
pub fn is_valid_host_prefix(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_alphanumeric()
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Parses `<origin_host>-t<seq>` from the right so hyphenated hostnames
/// (such as `Mac-Studio-t14`) parse cleanly.
pub fn parse_task_id(id: &str) -> Result<(&str, i64)> {
    parse_prefixed_id(id, "-t", "task")
}

fn parse_prefixed_id<'a>(id: &'a str, sep: &str, kind: &str) -> Result<(&'a str, i64)> {
    let Some((host, seq_str)) = id.rsplit_once(sep) else {
        bail!("invalid {kind} id {id:?}: expected <host>{sep}<number>");
    };
    if !is_valid_host_prefix(host) {
        bail!("invalid {kind} id {id:?}: invalid host prefix {host:?}");
    }
    if seq_str.is_empty() || !seq_str.bytes().all(|b| b.is_ascii_digit()) {
        bail!("invalid {kind} id {id:?}: sequence {seq_str:?} must be a positive integer");
    }
    let seq: i64 = seq_str
        .parse()
        .with_context(|| format!("invalid {kind} id {id:?}: sequence out of range"))?;
    if seq <= 0 || seq > MAX_TASK_SEQ || seq.to_string() != seq_str {
        bail!(
            "invalid {kind} id {id:?}: sequence {seq_str:?} must be a canonical integer in 1..={MAX_TASK_SEQ}"
        );
    }
    Ok((host, seq))
}

/// Metadata kept in `task_meta`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskMeta {
    pub schema_version: u32,
    pub store_host: String,
    pub prefixes: Vec<String>,
    pub next_task_seq: i64,
}

/// Stored row in `task_items`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskItemRow {
    pub id: String,
    pub title: String,
    pub body: String,
    pub state: String,
    pub prev_state: String,
    pub blocked_reason: String,
    pub parent_id: String,
    pub source: String,
    pub target_hosts: Vec<String>,
    pub installed_hosts: Vec<String>,
    pub owner: String,
    pub claim_host: String,
    pub claim_agent: String,
    pub assigned_by: String,
    pub claimed_at: Time,
    pub priority: i32,
    pub created_by: String,
    pub created_at: Time,
    pub updated_at: Time,
    pub closed_at: Time,
    pub version: i64,
    /// Schema v3 (S0): `task` or `report`; empty reads as `task`.
    pub kind: String,
    pub resolution: String,
    /// Schema v3: `commit|note|action|wontfix|duplicate`, empty while open.
    pub outcome: String,
    pub error_signature: String,
    pub origin_host: String,
    pub legacy_ref: String,
    pub check_rev: String,
    pub landed_rev: String,
    /// Links naming this item, either end (`task_links`, schema v3).
    pub links: Vec<TaskLinkRow>,
}

/// Stored row in `task_links` (schema v3): `task_id` resolves or duplicates
/// the report `report_id`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskLinkRow {
    pub task_id: String,
    pub report_id: String,
    pub kind: String,
    pub created_at: Time,
}

impl TaskItemRow {
    /// Whether this is a report (`kind = 'report'`, schema v3).
    pub fn is_report(&self) -> bool {
        self.kind == "report"
    }
}

/// Stored row in `task_deps`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskDepRow {
    pub item_id: String,
    pub depends_on: String,
    pub created_at: Time,
}

/// Stored row in `task_refs`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskRefRow {
    pub id: i64,
    pub item_id: String,
    pub source: String,
    pub line: String,
    pub revision: String,
    pub subject: String,
    pub verified_on: String,
    pub verified_at: Time,
    pub published: bool,
    pub source_url: String,
    pub is_head: bool,
}

/// Stored row in `task_installs`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskInstallRow {
    pub item_id: String,
    pub host: String,
    pub build_revision: String,
    pub installed_at: Time,
    pub source: String,
}

/// Stored row in `task_notes`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskNoteRow {
    pub id: i64,
    pub item_id: String,
    pub kind: String,
    pub author: String,
    pub body: String,
    pub meta: BTreeMap<String, serde_json::Value>,
    pub created_at: Time,
}

/// Stored row in `task_artifacts`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskArtifactRow {
    pub id: i64,
    pub item_id: String,
    pub kind: String,
    pub host: String,
    pub ref_value: String,
    pub created_by: String,
    pub created_at: Time,
    pub cleaned_at: Time,
}

/// Full item view returned by [`Store::get_task_detail`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskDetailRow {
    pub item: TaskItemRow,
    pub refs: Vec<TaskRefRow>,
    pub deps: Vec<TaskDepRow>,
    pub children: Vec<TaskItemRow>,
    pub notes: Vec<TaskNoteRow>,
    pub installs: Vec<TaskInstallRow>,
    pub artifacts: Vec<TaskArtifactRow>,
}

/// Full store dump for JSONL export/import.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskSnapshot {
    pub meta: TaskMeta,
    pub items: Vec<TaskItemRow>,
    pub deps: Vec<TaskDepRow>,
    pub refs: Vec<TaskRefRow>,
    pub installs: Vec<TaskInstallRow>,
    pub notes: Vec<TaskNoteRow>,
    pub artifacts: Vec<TaskArtifactRow>,
}

/// Counts and newly added prefixes returned by [`Store::import_task_snapshot`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskImportCounts {
    pub items: usize,
    pub deps: usize,
    pub refs: usize,
    pub installs: usize,
    pub notes: usize,
    pub artifacts: usize,
    pub prefixes_added: Vec<String>,
}

/// Input to [`Store::create_task_item`].
#[derive(Debug, Clone, Default)]
pub struct NewTaskItem {
    pub title: String,
    pub body: String,
    pub parent_id: String,
    pub depends_on: Vec<String>,
    pub source: String,
    pub target_hosts: Vec<String>,
    pub owner: String,
    pub claim_host: String,
    pub claim_agent: String,
    pub assigned_by: String,
    pub priority: i32,
    pub created_by: String,
    /// Schema v3 (S0): `task` (empty) or `report`.
    pub kind: String,
    pub error_signature: String,
    pub origin_host: String,
    /// Create it `active`, claimed by `owner` (`--claim`, schema v3): the
    /// dependency rule of a claim applies.
    pub claim: bool,
    /// Reports this task resolves (`--resolves`, schema v3).
    pub resolves: Vec<String>,
}

/// Input for attaching a verified revision ref inside an update transaction.
#[derive(Debug, Clone, Default)]
pub struct NewTaskRef {
    pub source: String,
    pub line: String,
    pub revision: String,
    pub subject: String,
    pub verified_on: String,
    pub published: bool,
    pub source_url: String,
}

/// Input for attaching an artifact inside an update transaction.
#[derive(Debug, Clone, Default)]
pub struct NewTaskArtifact {
    pub kind: String,
    pub host: String,
    pub ref_value: String,
    pub created_by: String,
}

/// Input for appending a timeline note inside a write transaction.
#[derive(Debug, Clone, Default)]
pub struct NewTaskNote {
    pub kind: String,
    pub author: String,
    pub body: String,
    pub meta: BTreeMap<String, serde_json::Value>,
}

/// Filter for [`Store::list_task_items`].
#[derive(Debug, Clone, Default)]
pub struct TaskItemFilter {
    pub state: Option<String>,
    pub owner: String,
    pub source: String,
    pub parent_id: String,
    pub all: bool,
    /// Schema v3 (S0): only `task` or only `report` items (empty: both).
    pub kind: String,
    /// Schema v3: only items filed from this host.
    pub origin_host: String,
}

/// Filter for [`Store::list_task_artifacts`].
#[derive(Debug, Clone, Default)]
pub struct TaskArtifactFilter {
    pub item_id: String,
    pub landed: bool,
    pub uncleaned: bool,
    pub host: String,
    pub source: String,
    pub kind: Option<String>,
}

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

const TASK_ITEM_COLUMNS: &str = "id, title, body, state, prev_state, blocked_reason, parent_id, source, target_hosts, owner, claim_host, claim_agent, assigned_by, claimed_at, priority, created_by, created_at, updated_at, closed_at, version, kind, resolution, outcome, error_signature, origin_host, legacy_ref, check_rev, landed_rev";

fn task_item_source_col(s: &Store, conn: &Connection) -> Result<&'static str> {
    if s.schema.is_none() {
        return Ok("source");
    }
    let cols = table_columns(conn, "task_items")?;
    if cols.contains("source") {
        Ok("source")
    } else {
        Ok("repo")
    }
}

fn task_item_columns(s: &Store, conn: &Connection) -> Result<String> {
    if s.schema.is_none() {
        return Ok(TASK_ITEM_COLUMNS.to_string());
    }
    let cols = table_columns(conn, "task_items")?;
    let source = if cols.contains("source") {
        "source"
    } else {
        "repo AS source"
    };
    // Schema v3 columns read as their defaults on a store that predates them.
    let v3: Vec<String> = [
        ("kind", "'task'"),
        ("resolution", "''"),
        ("outcome", "''"),
        ("error_signature", "''"),
        ("origin_host", "''"),
        ("legacy_ref", "''"),
        ("check_rev", "''"),
        ("landed_rev", "''"),
    ]
    .iter()
    .map(|(c, d)| {
        if cols.contains(*c) {
            (*c).to_string()
        } else {
            format!("{d} AS {c}")
        }
    })
    .collect();
    let v3 = v3.join(", ");
    Ok(format!(
        "id, title, body, state, prev_state, blocked_reason, parent_id, {source}, target_hosts, owner, claim_host, claim_agent, assigned_by, claimed_at, priority, created_by, created_at, updated_at, closed_at, version, {v3}"
    ))
}

const TASK_REF_COLUMNS: &str = "id, item_id, source, line, revision, subject, verified_on, verified_at, published, source_url, is_head";

fn task_ref_columns(s: &Store, conn: &Connection) -> Result<&'static str> {
    if s.schema.is_none() {
        return Ok(TASK_REF_COLUMNS);
    }
    let cols = table_columns(conn, "task_refs")?;
    if cols.contains("revision") {
        Ok(TASK_REF_COLUMNS)
    } else {
        Ok(
            "id, item_id, repo AS source, branch AS line, commit_sha AS revision, subject, verified_on, verified_at, pushed_origin AS published, origin_url AS source_url, is_head",
        )
    }
}

const TASK_INSTALL_COLUMNS: &str = "item_id, host, build_revision, installed_at, source";

fn task_install_columns(s: &Store, conn: &Connection) -> Result<&'static str> {
    if s.schema.is_none() {
        return Ok(TASK_INSTALL_COLUMNS);
    }
    let cols = table_columns(conn, "task_installs")?;
    if cols.contains("build_revision") {
        Ok(TASK_INSTALL_COLUMNS)
    } else {
        Ok("item_id, host, build_commit AS build_revision, installed_at, source")
    }
}

const TASK_NOTE_COLUMNS: &str = "id, item_id, kind, author, body, meta, created_at";

const TASK_ARTIFACT_COLUMNS: &str =
    "id, item_id, kind, host, ref_value, created_by, created_at, cleaned_at";

fn opt_time(s: &str) -> Time {
    if s.is_empty() {
        Time::zero()
    } else {
        parse_time(s)
    }
}

fn time_or_empty(t: &Time) -> String {
    if t.is_zero() {
        String::new()
    } else {
        time_nanos(t)
    }
}

fn opt_fk(s: &str) -> Option<&str> {
    if s.is_empty() { None } else { Some(s) }
}

fn scan_task_item(row: &Row<'_>) -> rusqlite::Result<TaskItemRow> {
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
        legacy_ref: text(row, 25)?,
        check_rev: text(row, 26)?,
        landed_rev: text(row, 27)?,
        links: Vec::new(),
    })
}

fn scan_task_dep(row: &Row<'_>) -> rusqlite::Result<TaskDepRow> {
    Ok(TaskDepRow {
        item_id: text(row, 0)?,
        depends_on: text(row, 1)?,
        created_at: parse_time(&text(row, 2)?),
    })
}

fn scan_task_ref(row: &Row<'_>) -> rusqlite::Result<TaskRefRow> {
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

fn scan_task_install(row: &Row<'_>) -> rusqlite::Result<TaskInstallRow> {
    Ok(TaskInstallRow {
        item_id: text(row, 0)?,
        host: text(row, 1)?,
        build_revision: text(row, 2)?,
        installed_at: parse_time(&text(row, 3)?),
        source: text(row, 4)?,
    })
}

fn scan_task_note(row: &Row<'_>) -> rusqlite::Result<TaskNoteRow> {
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

fn scan_task_artifact(row: &Row<'_>) -> rusqlite::Result<TaskArtifactRow> {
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

fn parse_major_version(raw: &str) -> Result<u32> {
    let major = raw.split('.').next().unwrap_or("");
    major
        .parse::<u32>()
        .with_context(|| format!("invalid task_meta.schema_version {raw:?}"))
}

fn check_schema_version_tx(tx: &Connection) -> Result<()> {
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
        let why = get_meta_key(tx, V3_MIGRATION_ERROR_KEY)?
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "it has not run".to_string());
        bail!(
            "task store is at schema v{store_major} and its v{TASK_STORE_SCHEMA_VERSION} migration did not finish: {why} (it runs again the next time agent opens the store)"
        );
    }
    Ok(())
}

fn get_meta_key(conn: &Connection, key: &str) -> Result<Option<String>> {
    conn.query_row("SELECT value FROM task_meta WHERE key = ?", [key], |r| {
        text(r, 0)
    })
    .optional()
    .with_context(|| format!("reading task_meta.{key}"))
}

fn set_meta_key(tx: &Connection, key: &str, value: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO task_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )
    .with_context(|| format!("writing task_meta.{key}"))?;
    Ok(())
}

fn read_meta_conn(conn: &Connection, default_store_host: &str) -> Result<TaskMeta> {
    let schema_raw = get_meta_key(conn, "schema_version")?;
    let schema_version = match schema_raw {
        Some(raw) => parse_major_version(&raw)?,
        None => TASK_STORE_SCHEMA_VERSION,
    };
    let store_host = get_meta_key(conn, "store_host")?
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_store_host.to_string());
    let mut prefixes: Vec<String> = get_meta_key(conn, "prefixes")?
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    if prefixes.is_empty() && !store_host.is_empty() {
        prefixes.push(store_host.clone());
    }
    let next_task_seq = get_meta_key(conn, "next_task_seq")?
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(1);
    Ok(TaskMeta {
        schema_version,
        store_host,
        prefixes,
        next_task_seq,
    })
}

fn ensure_meta_initialized_tx(tx: &Connection, store_host: &str) -> Result<String> {
    if !is_valid_host_prefix(store_host) {
        bail!("invalid store host {store_host:?} for task id allocation");
    }
    let existing_host = get_meta_key(tx, "store_host")?;
    let host = match existing_host {
        Some(h) if !h.is_empty() => h,
        _ => {
            set_meta_key(tx, "store_host", store_host)?;
            store_host.to_string()
        }
    };
    let mut prefixes: Vec<String> = get_meta_key(tx, "prefixes")?
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    if !prefixes.iter().any(|p| p == &host) {
        prefixes.push(host.clone());
        set_meta_key(tx, "prefixes", &serde_json::to_string(&prefixes)?)?;
    }
    if get_meta_key(tx, "next_task_seq")?.is_none() {
        set_meta_key(tx, "next_task_seq", "1")?;
    }
    Ok(host)
}

pub(crate) fn alloc_id_tx(
    tx: &Connection,
    store_host: &str,
    seq_key: &str,
    sep: &str,
) -> Result<String> {
    let host = ensure_meta_initialized_tx(tx, store_host)?;
    let next: i64 = match get_meta_key(tx, seq_key)? {
        Some(raw) => raw
            .parse::<i64>()
            .with_context(|| format!("invalid {seq_key} value {raw:?}"))?,
        None => 1,
    };
    if !(1..=MAX_TASK_SEQ).contains(&next) {
        bail!("{seq_key} value {next} exceeds allowed sequence range 1..={MAX_TASK_SEQ}");
    }
    let after = next
        .checked_add(1)
        .ok_or_else(|| anyhow!("{seq_key} overflow at {next}"))?;
    set_meta_key(tx, seq_key, &after.to_string())?;
    Ok(format!("{host}{sep}{next}"))
}

/// Whether `id` names an item by the pre-v3 record it was imported from
/// (`friction:<host>#<n>` or `finding:<host>#<n>`, design S0 §4) rather than
/// by its item id.
pub fn is_legacy_ref(id: &str) -> bool {
    id.starts_with("friction:") || id.starts_with("finding:")
}

/// Reads one item by id, or by its unique `legacy_ref` when `id` is one, with
/// its links.
fn get_item_tx(tx: &Connection, id: &str) -> Result<Option<TaskItemRow>> {
    let by = if is_legacy_ref(id) {
        "legacy_ref"
    } else {
        "id"
    };
    let row = query_one(
        tx,
        &format!("SELECT {TASK_ITEM_COLUMNS} FROM task_items WHERE {by} = ?"),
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

/// The item id `id` names (itself, or the item a legacy ref was imported as).
fn resolve_item_id_tx(tx: &Connection, id: &str) -> Result<String> {
    if !is_legacy_ref(id) {
        return Ok(id.to_string());
    }
    let found: Option<String> = tx
        .query_row(
            "SELECT id FROM task_items WHERE legacy_ref = ?",
            [id],
            |r| text(r, 0),
        )
        .optional()
        .with_context(|| format!("resolving {id}"))?;
    found.ok_or_else(|| anyhow!("task {id:?} not found"))
}

fn scan_task_link(row: &Row<'_>) -> rusqlite::Result<TaskLinkRow> {
    Ok(TaskLinkRow {
        task_id: text(row, 0)?,
        report_id: text(row, 1)?,
        kind: text(row, 2)?,
        created_at: parse_time(&text(row, 3)?),
    })
}

/// Every link naming `id`, either end.
fn list_links_tx(tx: &Connection, id: &str) -> Result<Vec<TaskLinkRow>> {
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
    let report_id = resolve_item_id_tx(tx, report_id)?;
    let n = tx
        .execute(
            "DELETE FROM task_links WHERE task_id = ? AND report_id = ? AND kind = ?",
            params![task_id, report_id, kind],
        )
        .with_context(|| format!("unlinking {task_id} {kind} {report_id}"))?;
    if n == 0 {
        bail!("{task_id} has no {kind} link to {report_id}");
    }
    Ok(report_id)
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
fn short_item_id(tx: &Connection, id: &str) -> String {
    let host = get_meta_key(tx, "store_host")
        .ok()
        .flatten()
        .unwrap_or_default();
    match parse_task_id(id) {
        Ok((h, seq)) if !host.is_empty() && h.eq_ignore_ascii_case(&host) => format!("t{seq}"),
        _ => id.to_string(),
    }
}

/// Most characters a resolution may hold (design S0 §6).
pub const MAX_RESOLUTION_CHARS: usize = 2000;

/// The report closing and noting a task's change sets off, inside the
/// transaction that made it (design S0 §6), returning the reports it changed:
/// - each open report in `candidates` whose `resolves` tasks are now all done
///   closes as done: outcome `commit` if any of them landed, else `note`, and a
///   resolution naming each task and its resolution;
/// - a report linked to a task that just entered cancelled gets a note and
///   stays open;
/// - a done report linked to a task that just reopened gets a note only.
fn settle_linked_reports_tx(
    tx: &Connection,
    task: &TaskItemRow,
    old_state: &str,
    candidates: &BTreeSet<String>,
    author: &str,
    now: Time,
) -> Result<Vec<String>> {
    let mut touched = Vec::new();
    let resolves_of = |task_id: &str| -> Result<Vec<String>> {
        query_all(
            tx,
            "SELECT report_id FROM task_links WHERE task_id = ? AND kind = 'resolves' ORDER BY report_id",
            [task_id],
            |r| text(r, 0),
        )
        .with_context(|| format!("reading reports {task_id} resolves"))
    };
    let short_task = short_item_id(tx, &task.id);
    let entered = |s: &str| task.state == s && old_state != s;
    let reopened = matches!(old_state, "done" | "cancelled") && task.state == "open";
    if entered("cancelled") || reopened {
        for rid in resolves_of(&task.id)? {
            let Some(report) = get_item_tx(tx, &rid)? else {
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
                tx,
                &rid,
                &NewTaskNote {
                    kind: "note".into(),
                    author: author.to_string(),
                    body,
                    meta: BTreeMap::from([("linked_task".to_string(), serde_json::json!(task.id))]),
                },
                now,
            )?;
            touched.push(rid);
        }
    }
    let mut candidates = candidates.clone();
    if entered("done") {
        candidates.extend(resolves_of(&task.id)?);
    }
    for rid in candidates {
        let Some(report) = get_item_tx(tx, &rid)? else {
            continue;
        };
        if matches!(report.state.as_str(), "done" | "cancelled") {
            continue;
        }
        let tasks: Vec<TaskItemRow> = query_all(
            tx,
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
                let s = short_item_id(tx, &t.id);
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
        let now_str = time_nanos(&now);
        let n = tx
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
            tx,
            &rid,
            &NewTaskNote {
                kind: "transition".into(),
                author: author.to_string(),
                body: resolution,
                meta,
            },
            now,
        )?;
        touched.push(rid);
    }
    Ok(touched)
}

/// A dependency is satisfied once it is done (schema v3: a landing is done, and
/// installs are a badge, so stacked work can be claimed while a lead batches
/// installs, friction #100).
fn list_unsatisfied_deps_tx(tx: &Connection, item_id: &str) -> Result<Vec<(String, String)>> {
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

fn list_refs_tx(tx: &Connection, item_id: &str) -> Result<Vec<TaskRefRow>> {
    query_all(
        tx,
        &format!("SELECT {TASK_REF_COLUMNS} FROM task_refs WHERE item_id = ? ORDER BY id ASC"),
        [item_id],
        scan_task_ref,
    )
    .with_context(|| format!("reading refs for {item_id}"))
}

fn list_installs_tx(tx: &Connection, item_id: &str) -> Result<Vec<TaskInstallRow>> {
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

/// Populates `installed_hosts` on each item that has `target_hosts` (or any
/// recorded install rows) without changing the schema.
fn attach_installed_hosts(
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
fn attach_links(store: &Store, conn: &Connection, items: &mut [TaskItemRow]) -> Result<()> {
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

/// The column that `id` names an item by: its unique `legacy_ref` for
/// `friction:`/`finding:` ids on a store that has the column, else `id`.
fn item_key_column(store: &Store, conn: &Connection, id: &str) -> Result<&'static str> {
    if !is_legacy_ref(id) {
        return Ok("id");
    }
    if store.schema.is_none() || table_columns(conn, "task_items")?.contains("legacy_ref") {
        Ok("legacy_ref")
    } else {
        Ok("id")
    }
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

/// Stored registered check entry persisted in `task_meta.checks`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredTaskCheck {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sha256: String,
}

/// Registered check entry looked up for `item.repo` during [`Store::record_task_check`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegisteredCheck<'a> {
    /// Expected promoted script name.
    pub name: &'a str,
    /// Optional 64-hex SHA-256 content pin (empty means name-only).
    pub sha256: &'a str,
}

/// Input to [`Store::record_task_check`].
#[derive(Clone, Debug)]
pub struct TaskCheckInput {
    pub item_id: String,
    pub job_id: i64,
    /// Bus-verified host (or local store host) where the job ran; never taken
    /// from an untrusted request field.
    pub job_host: String,
    pub script: String,
    /// Promoted script name from `jobs.promoted` (empty if run from a plain path).
    pub promoted_script: String,
    pub sha256: String,
    pub cwd: String,
    pub source_dir: String,
    pub source: String,
    pub revision: String,
    pub local_changes: i32,
    pub exit_code: Option<i32>,
    pub not_run: bool,
    pub author: String,
    /// `--if-version`: record only while the item is at this version.
    pub expected_version: Option<i64>,
}

/// Input to [`Store::record_batch_child_check`].
#[derive(Clone, Debug)]
pub struct BatchChildGreenInput {
    pub child_id: String,
    pub batch_parent: String,
    pub batch_revision: String,
    pub expected_source: String,
    pub expected_revision: String,
    pub job_ref: String,
    pub job_id: Option<i64>,
    pub job_host: String,
    pub script: String,
    pub promoted_script: String,
    pub sha256: String,
    pub author: String,
    pub extra_note: String,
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

    /// Refuses unless the task store is at this binary's schema: a store whose
    /// v3 migration failed refuses reads with the recorded reason too, rather
    /// than serving rows in v2 states (design S0 §2).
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

    /// Reads `task_meta` (returns sensible defaults on a pre-task read-only store).
    pub fn task_meta(&self, default_store_host: &str) -> Result<TaskMeta> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_meta")? {
            return Ok(TaskMeta {
                schema_version: TASK_STORE_SCHEMA_VERSION,
                store_host: default_store_host.to_string(),
                prefixes: Vec::new(),
                next_task_seq: 1,
            });
        }
        read_meta_conn(&conn, default_store_host)
    }

    /// Reads registered checks from `task_meta.checks` (`None` when the key is
    /// absent or on a pre-task read-only store, allowing fallback to app config).
    pub fn get_task_checks(&self) -> Result<Option<BTreeMap<String, StoredTaskCheck>>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_meta")? {
            return Ok(None);
        }
        let Some(raw) = get_meta_key(&conn, "checks")? else {
            return Ok(None);
        };
        let map: BTreeMap<String, StoredTaskCheck> =
            serde_json::from_str(&raw).context("parsing task_meta.checks JSON")?;
        Ok(Some(map))
    }

    /// Registers (or replaces) a promoted check script for `source` in
    /// `task_meta.checks`. When `pin` is true, atomically reads the promoted
    /// script's current `sha256` from this host's `scripts` table.
    pub fn set_task_check(
        &self,
        store_host: &str,
        source: &str,
        script_name: &str,
        pin: bool,
    ) -> Result<(StoredTaskCheck, BTreeMap<String, StoredTaskCheck>)> {
        let source = source.trim();
        let script_name = script_name.trim();
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            ensure_meta_initialized_tx(tx, store_host)?;
            let sha256 = if pin {
                let row: Option<String> = tx
                    .query_row(
                        "SELECT sha256 FROM scripts WHERE name = ?",
                        [script_name],
                        |r| text(r, 0),
                    )
                    .optional()
                    .with_context(|| format!("looking up promoted script {script_name:?}"))?;
                let Some(sha) = row else {
                    bail!(
                        "cannot pin promoted script {script_name:?}: not found in this host's promoted scripts table (promote it first with `agent run --promote <file> --as {script_name}`)"
                    );
                };
                let sha = sha.trim().to_ascii_lowercase();
                if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
                    bail!(
                        "cannot pin promoted script {script_name:?}: stored sha256 {sha:?} is not a 64-character hex digest"
                    );
                }
                sha
            } else {
                String::new()
            };
            let mut map: BTreeMap<String, StoredTaskCheck> = match get_meta_key(tx, "checks")? {
                Some(raw) => serde_json::from_str(&raw).context("parsing task_meta.checks JSON")?,
                None => BTreeMap::new(),
            };
            let dup_keys: Vec<String> = map
                .keys()
                .filter(|k| k.eq_ignore_ascii_case(source))
                .cloned()
                .collect();
            for k in dup_keys {
                map.remove(&k);
            }
            let entry = StoredTaskCheck {
                name: script_name.to_string(),
                sha256,
            };
            map.insert(source.to_string(), entry.clone());
            set_meta_key(
                tx,
                "checks",
                &serde_json::to_string(&map).context("encoding task_meta.checks JSON")?,
            )?;
            Ok((entry, map))
        })
    }

    /// Removes the registered check for `source` from `task_meta.checks`.
    pub fn remove_task_check(
        &self,
        store_host: &str,
        source: &str,
    ) -> Result<BTreeMap<String, StoredTaskCheck>> {
        let source = source.trim();
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            ensure_meta_initialized_tx(tx, store_host)?;
            let mut map: BTreeMap<String, StoredTaskCheck> = match get_meta_key(tx, "checks")? {
                Some(raw) => serde_json::from_str(&raw).context("parsing task_meta.checks JSON")?,
                None => BTreeMap::new(),
            };
            let matched: Vec<String> = map
                .keys()
                .filter(|k| k.eq_ignore_ascii_case(source))
                .cloned()
                .collect();
            if matched.is_empty() {
                bail!("no registered check for source {source:?} in store config");
            }
            for k in matched {
                map.remove(&k);
            }
            set_meta_key(
                tx,
                "checks",
                &serde_json::to_string(&map).context("encoding task_meta.checks JSON")?,
            )?;
            Ok(map)
        })
    }

    /// Reads registered store-host source checkouts from `task_meta.sources`
    /// (`None` when the key is absent or on a pre-task read-only store).
    pub fn get_task_sources(&self) -> Result<Option<BTreeMap<String, String>>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_meta")? {
            return Ok(None);
        }
        let Some(raw) = get_meta_key(&conn, "sources")? else {
            return Ok(None);
        };
        let map: BTreeMap<String, String> =
            serde_json::from_str(&raw).context("parsing task_meta.sources JSON")?;
        Ok(Some(map))
    }

    /// Registers (or replaces) the store host's local checkout directory for
    /// `source` in `task_meta.sources`.
    /// Records land-check's scanned tip and source URL for `source` when the
    /// run wrote nothing else (`task land-check` with nothing to land).
    pub fn record_land_scan(
        &self,
        source: &str,
        tip: &str,
        url: &str,
        previous: &str,
    ) -> Result<()> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            set_land_scan_tx(tx, source, tip, url, previous)
        })
    }

    pub fn set_task_source(
        &self,
        store_host: &str,
        source: &str,
        dir: &str,
    ) -> Result<BTreeMap<String, String>> {
        let source = source.trim();
        let dir = dir.trim();
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            ensure_meta_initialized_tx(tx, store_host)?;
            let mut map: BTreeMap<String, String> = match get_meta_key(tx, "sources")? {
                Some(raw) => {
                    serde_json::from_str(&raw).context("parsing task_meta.sources JSON")?
                }
                None => BTreeMap::new(),
            };
            let dup_keys: Vec<String> = map
                .keys()
                .filter(|k| k.eq_ignore_ascii_case(source))
                .cloned()
                .collect();
            for k in dup_keys {
                map.remove(&k);
            }
            map.insert(source.to_string(), dir.to_string());
            set_meta_key(
                tx,
                "sources",
                &serde_json::to_string(&map).context("encoding task_meta.sources JSON")?,
            )?;
            Ok(map)
        })
    }

    /// Removes `source` from `task_meta.sources`.
    pub fn remove_task_source(
        &self,
        store_host: &str,
        source: &str,
    ) -> Result<BTreeMap<String, String>> {
        let source = source.trim();
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            ensure_meta_initialized_tx(tx, store_host)?;
            let mut map: BTreeMap<String, String> = match get_meta_key(tx, "sources")? {
                Some(raw) => {
                    serde_json::from_str(&raw).context("parsing task_meta.sources JSON")?
                }
                None => BTreeMap::new(),
            };
            let matched: Vec<String> = map
                .keys()
                .filter(|k| k.eq_ignore_ascii_case(source))
                .cloned()
                .collect();
            if matched.is_empty() {
                bail!("no registered checkout for source {source:?} in store config");
            }
            for k in matched {
                map.remove(&k);
            }
            set_meta_key(
                tx,
                "sources",
                &serde_json::to_string(&map).context("encoding task_meta.sources JSON")?,
            )?;
            Ok(map)
        })
    }

    /// Land-check's last scanned published tip per source (empty on a store
    /// without any).
    pub fn get_land_scans(&self) -> Result<BTreeMap<String, String>> {
        self.meta_with_prefix(LAND_SCAN_KEY_PREFIX)
    }

    /// The source URL land-check last scanned each source from.
    pub fn get_land_urls(&self) -> Result<BTreeMap<String, String>> {
        self.meta_with_prefix(LAND_URL_KEY_PREFIX)
    }

    /// `task_meta` entries whose key starts with `prefix`, keyed by the rest.
    fn meta_with_prefix(&self, prefix: &str) -> Result<BTreeMap<String, String>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_meta")? {
            return Ok(BTreeMap::new());
        }
        let rows = query_all(
            &conn,
            "SELECT key, value FROM task_meta WHERE substr(key, 1, length(?1)) = ?1 ORDER BY key",
            [prefix],
            |r| Ok((text(r, 0)?, text(r, 1)?)),
        )
        .with_context(|| format!("reading task_meta {prefix}* entries"))?;
        Ok(rows
            .into_iter()
            .filter_map(|(k, v)| k.strip_prefix(prefix).map(|s| (s.to_string(), v)))
            .collect())
    }

    /// Reads the store host's install watcher status (`""`, `"running"`, or
    /// `"stopped: <reason>"`) from `task_meta.install_watcher_status`.
    pub fn get_install_watcher_status(&self) -> Result<String> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_meta")? {
            return Ok(String::new());
        }
        Ok(get_meta_key(&conn, "install_watcher_status")?.unwrap_or_default())
    }

    /// Persists the store host's install watcher status in `task_meta`.
    pub fn set_install_watcher_status(&self, store_host: &str, status: &str) -> Result<()> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            ensure_meta_initialized_tx(tx, store_host)?;
            set_meta_key(tx, "install_watcher_status", status.trim())
        })
    }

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
                    kind, error_signature, origin_host
                ) VALUES (?, ?, ?, ?, '', '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', 1, ?, ?, ?)",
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
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, id)?;
            let id = item.id.as_str();
            if let Some(v) = expected_version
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
            if !item.owner.is_empty() && item.owner != owner {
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
            let effective_assigned_by = if !assigned_by.is_empty() {
                assigned_by
            } else {
                item.assigned_by.as_str()
            };
            let now = Time::now();
            let now_str = time_nanos(&now);
            let n = tx
                .execute(
                    "UPDATE task_items
                     SET state = 'active', owner = ?, claim_host = ?, claim_agent = ?,
                         assigned_by = ?, claimed_at = ?, updated_at = ?, version = version + 1
                     WHERE id = ? AND state = 'open' AND (owner = '' OR owner = ?) AND version = ?",
                    params![
                        owner,
                        claim_host,
                        claim_agent,
                        effective_assigned_by,
                        now_str,
                        now_str,
                        id,
                        owner,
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
            meta.insert("owner".into(), serde_json::json!(owner));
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
                    author: author.to_string(),
                    body: format!("claimed by {owner}"),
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
            add_note_tx(tx, &item.id, note, Time::now())?;
            Ok(item)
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
                         origin_host = ?, legacy_ref = ?, check_rev = ?, landed_rev = ?,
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
                        item.legacy_ref,
                        item.check_rev,
                        item.landed_rev,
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

    /// Upserts a host install row in `task_installs`. Refuses any `host` not
    /// in `target_hosts`, inserts under the matching `target_hosts` spelling,
    /// records `checked_on` in the note's metadata, and transitions
    /// `landed -> installed` once every target host has an install row.
    #[allow(clippy::too_many_arguments)]
    pub fn record_task_install(
        &self,
        item_id: &str,
        host: &str,
        build_revision: &str,
        source: &str,
        author: &str,
        checked_on: &str,
    ) -> Result<TaskItemRow> {
        self.record_task_install_inner(
            item_id,
            host,
            build_revision,
            source,
            author,
            checked_on,
            None,
        )
    }

    /// Like [`Self::record_task_install`], but atomically verifies inside the
    /// write transaction that `item.effective_landed_revision()` still equals
    /// `expected_landed_revision` (closing any TOCTOU window after checkout
    /// containment verification).
    #[allow(clippy::too_many_arguments)]
    pub fn record_task_install_checked(
        &self,
        item_id: &str,
        host: &str,
        build_revision: &str,
        source: &str,
        author: &str,
        checked_on: &str,
        expected_landed_revision: &str,
    ) -> Result<TaskItemRow> {
        self.record_task_install_inner(
            item_id,
            host,
            build_revision,
            source,
            author,
            checked_on,
            Some(expected_landed_revision),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_task_install_inner(
        &self,
        item_id: &str,
        host: &str,
        build_revision: &str,
        source: &str,
        author: &str,
        checked_on: &str,
        expected_landed_revision: Option<&str>,
    ) -> Result<TaskItemRow> {
        if checked_on.trim().is_empty() {
            bail!("recording an install requires a non-empty checked_on host");
        }
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, item_id)?;
            let item_id = item.id.as_str();
            if item.state != "done" || item.landed_rev.trim().is_empty() {
                bail!(
                    "cannot record install on {item_id}: it is {} without a landing (installs are recorded on done tasks that land-check stamped with landed_rev)",
                    item.state
                );
            }
            if let Some(expected_rev) = expected_landed_revision
                && !item.landed_rev.trim().eq_ignore_ascii_case(expected_rev)
            {
                bail!(
                    "cannot record install on {item_id}: landed revision changed concurrently (expected {:?}, store has {:?})",
                    expected_rev,
                    item.landed_rev,
                );
            }
            let Some(canonical_target) = item
                .target_hosts
                .iter()
                .find(|h| h.eq_ignore_ascii_case(host))
                .cloned()
            else {
                bail!(
                    "cannot record install for host {host:?} on {item_id}: not in target_hosts {:?}",
                    item.target_hosts
                );
            };
            let now = Time::now();
            let now_str = time_nanos(&now);
            // Collapse any prior case-variant row so (item_id, host) never duplicates by case.
            tx.execute(
                "DELETE FROM task_installs WHERE item_id = ? AND lower(host) = lower(?) AND host <> ?",
                params![item_id, &canonical_target, &canonical_target],
            )
            .with_context(|| format!("deduplicating install rows for {item_id} on {canonical_target}"))?;
            tx.execute(
                "INSERT INTO task_installs (item_id, host, build_revision, installed_at, source)
                 VALUES (?, ?, ?, ?, ?)
                 ON CONFLICT(item_id, host) DO UPDATE SET
                     build_revision = excluded.build_revision,
                     installed_at = excluded.installed_at,
                     source = excluded.source",
                params![item_id, &canonical_target, build_revision, now_str, source],
            )
            .with_context(|| format!("recording install for {item_id} on {canonical_target}"))?;

            let installs = list_installs_tx(tx, item_id)?;
            // The install badge is part of the item: bump its version so views
            // re-read it (schema v3: no state moves).
            tx.execute(
                "UPDATE task_items SET updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
                params![now_str, item_id, item.version],
            )
            .with_context(|| format!("updating task {item_id} after install"))?;

            let mut meta = BTreeMap::new();
            meta.insert("host".into(), serde_json::json!(&canonical_target));
            meta.insert("build_revision".into(), serde_json::json!(build_revision));
            meta.insert("source".into(), serde_json::json!(source));
            meta.insert("checked_on".into(), serde_json::json!(checked_on));
            add_note_tx(
                tx,
                item_id,
                &NewTaskNote {
                    kind: "note".into(),
                    author: author.to_string(),
                    body: format!("installed {build_revision} on {canonical_target} ({source})"),
                    meta,
                },
                now,
            )?;
            let mut updated = require_item_tx(tx, item_id)?;
            updated.installed_hosts = installs.into_iter().map(|i| i.host).collect();
            Ok(updated)
        })
    }

    /// Records a deduplicated install-check skip note for a still-waiting
    /// target host on a landed (done, `landed_rev` set) task. Returns
    /// `Ok(true)` when a new note was recorded, or `Ok(false)` when the item is
    /// no longer landed, the host is already installed (or not a target), or
    /// the latest skip note for that host already carried the exact same
    /// `reason`.
    pub fn record_task_install_skip(
        &self,
        item_id: &str,
        host: &str,
        reason: &str,
        author: &str,
    ) -> Result<bool> {
        let host = host.trim();
        let reason = reason.trim();
        if host.is_empty() || reason.is_empty() {
            return Ok(false);
        }
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, item_id)?;
            let item_id = item.id.as_str();
            if item.state != "done" || item.landed_rev.trim().is_empty() {
                return Ok(false);
            }
            let Some(target_host) = item
                .target_hosts
                .iter()
                .find(|h| h.eq_ignore_ascii_case(host))
                .cloned()
            else {
                return Ok(false);
            };
            let installs = list_installs_tx(tx, item_id)?;
            if installs
                .iter()
                .any(|ins| ins.host.eq_ignore_ascii_case(&target_host))
            {
                return Ok(false);
            }
            let existing_notes = query_all(
                tx,
                &format!(
                    "SELECT {TASK_NOTE_COLUMNS} FROM task_notes WHERE item_id = ? ORDER BY id DESC"
                ),
                [item_id],
                scan_task_note,
            )
            .with_context(|| format!("reading notes for {item_id}"))?;
            for note in existing_notes {
                let Some(skip_host) = note.meta.get("install_skip_host").and_then(|v| v.as_str())
                else {
                    continue;
                };
                if skip_host.eq_ignore_ascii_case(&target_host) {
                    if note
                        .meta
                        .get("install_skip_reason")
                        .and_then(|v| v.as_str())
                        == Some(reason)
                    {
                        return Ok(false);
                    }
                    break;
                }
            }
            let now = Time::now();
            let mut meta = BTreeMap::new();
            meta.insert("install_skip_host".into(), serde_json::json!(target_host));
            meta.insert("install_skip_reason".into(), serde_json::json!(reason));
            add_note_tx(
                tx,
                item_id,
                &NewTaskNote {
                    kind: "note".into(),
                    author: author.to_string(),
                    body: format!("install check skipped for {target_host}: {reason}"),
                    meta,
                },
                now,
            )?;
            Ok(true)
        })
    }

    /// Records an `agent run --task` job check inside one transaction.
    ///
    /// Moves `review -> green` (recording `green_revision`) iff ALL of these hold:
    /// - `item.source` is non-empty
    /// - `!input.not_run`
    /// - `input.exit_code == Some(0)`
    /// - `input.local_changes == 0`
    /// - `!input.revision.is_empty()` and equals the head ref whose source matches `item.source`
    /// - the job ran a promoted script by name (`!input.promoted_script.is_empty()`)
    ///   equal to the registered check configured for `item.source` (and matching its
    ///   pinned `sha256` when configured)
    /// - `item.state == "review"`
    ///
    /// Otherwise appends a `check` note with the evidence (including script name
    /// and sha256) and leaves the item's state untouched. Returns
    /// `(item, moved_to_green, reason)`.
    pub fn record_task_check<'a>(
        &self,
        input: &TaskCheckInput,
        check_for_source: impl Fn(&str) -> Option<RegisteredCheck<'a>>,
    ) -> Result<(TaskItemRow, bool, String)> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, &input.item_id)?;
            if let Some(v) = input.expected_version
                && item.version != v
            {
                return Err(conflict_error(tx, &item, v).into());
            }
            let head_refs = query_all(
                tx,
                &format!(
                    "SELECT {TASK_REF_COLUMNS} FROM task_refs WHERE item_id = ? AND is_head = 1 ORDER BY id DESC"
                ),
                [&input.item_id],
                scan_task_ref,
            )
            .with_context(|| format!("reading head refs for task {}", input.item_id))?;

            let item_source = item.source.trim();
            let matching_ref = (!item_source.is_empty())
                .then(|| {
                    head_refs
                        .iter()
                        .find(|r| r.source.eq_ignore_ascii_case(item_source))
                })
                .flatten();

            let mut failures = Vec::new();
            if item_source.is_empty() {
                failures.push(
                    "task has no source set (set --source before running a registered check)"
                        .to_string(),
                );
            } else {
                match check_for_source(item_source) {
                    None => {
                        failures.push(format!(
                            "no registered check for source {item_source:?} (promote a script with `agent run --promote <file> --as <name>` and register it with `agent task config checks set {item_source} <name>` on the store host)"
                        ));
                    }
                    Some(expected) => {
                        if input.promoted_script.is_empty() {
                            failures.push(format!(
                                "job ran plain script {:?}, not registered promoted check {:?} for source {item_source:?}",
                                input.script, expected.name
                            ));
                        } else if input.promoted_script != expected.name {
                            failures.push(format!(
                                "promoted script {:?} does not match registered check {:?} for source {item_source:?}",
                                input.promoted_script, expected.name
                            ));
                        } else if !expected.sha256.is_empty()
                            && !input.sha256.eq_ignore_ascii_case(expected.sha256)
                        {
                            let got: String = input.sha256.chars().take(12).collect();
                            let want: String = expected.sha256.chars().take(12).collect();
                            failures.push(format!(
                                "promoted script {:?} sha256 {got:?} does not match pinned sha256 {want:?} for source {item_source:?}",
                                input.promoted_script
                            ));
                        }
                    }
                }
            }

            if input.not_run {
                failures.push("job did not run".to_string());
            } else {
                match input.exit_code {
                    Some(0) => {}
                    Some(code) => failures.push(format!("exit code {code}")),
                    None => failures.push("exit code unknown".to_string()),
                }
            }
            match input.local_changes {
                0 => {}
                1 => failures.push("local changes present or revision changed".to_string()),
                _ => failures.push("no source directory sampled".to_string()),
            }
            if !item_source.is_empty() {
                match matching_ref {
                    None => {
                        if head_refs.is_empty() {
                            if input.source.is_empty() {
                                failures.push(format!(
                                    "task has no head revision for source {item_source:?}"
                                ));
                            } else {
                                failures.push(format!(
                                    "task has no head revision for source {item_source:?} (check ran in source {:?})",
                                    input.source
                                ));
                            }
                        } else {
                            let seen_refs: Vec<&str> =
                                head_refs.iter().map(|r| r.source.as_str()).collect();
                            if input.source.is_empty() {
                                failures.push(format!(
                                    "task has no head revision for source {item_source:?} (head revisions present for: {})",
                                    seen_refs.join(", ")
                                ));
                            } else {
                                failures.push(format!(
                                    "task has no head revision for source {item_source:?} (head revisions present for: {}; check ran in source {:?})",
                                    seen_refs.join(", "),
                                    input.source
                                ));
                            }
                        }
                    }
                    Some(r) => {
                        if input.revision.is_empty() {
                            failures.push("no revision recorded".to_string());
                        } else if !input.revision.eq_ignore_ascii_case(&r.revision) {
                            let got: String = input.revision.chars().take(12).collect();
                            let want: String = r.revision.chars().take(12).collect();
                            if !input.source.is_empty()
                                && !input.source.eq_ignore_ascii_case(item_source)
                            {
                                failures.push(format!(
                                    "revision {got} (from source {:?}) does not match head revision {want} for source {item_source:?}",
                                    input.source
                                ));
                            } else {
                                failures.push(format!(
                                    "revision {got} does not match head revision {want} for source {item_source:?}"
                                ));
                            }
                        }
                    }
                }
            }
            if matches!(item.state.as_str(), "done" | "cancelled") {
                failures.push(format!("task is {} (reopen it to check it again)", item.state));
            }

            let moved_to_green = failures.is_empty();
            let reason = failures.join("; ");
            let job_ref = format!("{}:{}", input.job_host, input.job_id);
            let now = Time::now();
            let now_str = time_nanos(&now);

            let mut meta = BTreeMap::new();
            meta.insert("job_id".into(), serde_json::json!(input.job_id));
            meta.insert("job_host".into(), serde_json::json!(input.job_host));
            meta.insert("job_ref".into(), serde_json::json!(job_ref));
            meta.insert("script".into(), serde_json::json!(input.script));
            if !input.promoted_script.is_empty() {
                meta.insert(
                    "promoted_script".into(),
                    serde_json::json!(input.promoted_script),
                );
            }
            meta.insert("sha256".into(), serde_json::json!(input.sha256));
            meta.insert("cwd".into(), serde_json::json!(input.cwd));
            if !input.source_dir.is_empty() {
                meta.insert("source_dir".into(), serde_json::json!(input.source_dir));
            }
            if !input.source.is_empty() {
                meta.insert("source".into(), serde_json::json!(input.source));
            }
            if !input.revision.is_empty() {
                meta.insert("revision".into(), serde_json::json!(input.revision));
            }
            meta.insert(
                "local_changes".into(),
                serde_json::json!(input.local_changes),
            );
            if let Some(code) = input.exit_code {
                meta.insert("exit_code".into(), serde_json::json!(code));
            }
            meta.insert("not_run".into(), serde_json::json!(input.not_run));
            meta.insert("passed".into(), serde_json::json!(moved_to_green));

            let short_sha256: String = input.sha256.chars().take(12).collect();
            let script_desc = if !input.promoted_script.is_empty() {
                format!("promoted {} sha256={short_sha256}", input.promoted_script)
            } else {
                format!("{} sha256={short_sha256}", input.script)
            };

            let body = if moved_to_green {
                let checked_revision = matching_ref
                    .map(|r| r.revision.as_str())
                    .unwrap_or(input.revision.as_str());
                let n = tx
                    .execute(
                        "UPDATE task_items SET check_rev = ?, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
                        params![checked_revision, now_str, item.id, item.version],
                    )
                    .with_context(|| format!("stamping the check badge on {}", item.id))?;
                if n != 1 {
                    bail!("check conflict on {}: item was modified concurrently", item.id);
                }
                meta.insert("check_rev".into(), serde_json::json!(checked_revision));
                let short_rev: String = checked_revision.chars().take(12).collect();
                format!(
                    "check passed (job {job_ref}, {script_desc}, revision {short_rev}, no local changes)"
                )
            } else {
                meta.insert("reason".into(), serde_json::json!(reason));
                format!("check did not pass (job {job_ref}, {script_desc}): {reason}")
            };

            add_note_tx(
                tx,
                &item.id,
                &NewTaskNote {
                    kind: "check".into(),
                    author: input.author.clone(),
                    body,
                    meta,
                },
                now,
            )?;

            let updated = require_item_tx(tx, &item.id)?;
            Ok((updated, moved_to_green, reason))
        })
    }

    /// Stamps the check badge (`check_rev`) on a direct child of
    /// `input.batch_parent` citing the parent batch task's passing recorded
    /// check job (schema v3: no state moves).
    ///
    /// Re-verifies inside the write transaction that the child is still open,
    /// active or blocked, still has `parent_id == input.batch_parent`, matches
    /// `input.expected_source`, and still has head revision
    /// `input.expected_revision`. Returns `Ok(Err(reason))` without mutating
    /// when a precondition no longer holds (e.g. concurrent edit), or
    /// `Ok(Ok(updated))` when stamped.
    pub fn record_batch_child_check(
        &self,
        input: &BatchChildGreenInput,
    ) -> Result<std::result::Result<TaskItemRow, String>> {
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let item = require_item_tx(tx, &input.child_id)?;
            if item.parent_id != input.batch_parent {
                return Ok(Err(format!(
                    "parent_id is {:?}, not {:?}",
                    item.parent_id, input.batch_parent
                )));
            }
            if matches!(item.state.as_str(), "done" | "cancelled") {
                return Ok(Err(format!("state is {}", item.state)));
            }
            let item_source = item.source.trim();
            if item_source.is_empty()
                || !item_source.eq_ignore_ascii_case(input.expected_source.trim())
            {
                return Ok(Err(format!(
                    "source is {item_source:?}, not {:?}",
                    input.expected_source
                )));
            }
            let head_refs = query_all(
                tx,
                &format!(
                    "SELECT {TASK_REF_COLUMNS} FROM task_refs WHERE item_id = ? AND is_head = 1 ORDER BY id DESC"
                ),
                [&input.child_id],
                scan_task_ref,
            )
            .with_context(|| format!("reading head refs for batch child {}", input.child_id))?;
            let Some(head) = head_refs
                .iter()
                .find(|r| r.source.eq_ignore_ascii_case(item_source))
            else {
                return Ok(Err(format!(
                    "no head revision ref for source {item_source:?}"
                )));
            };
            if !head.revision.eq_ignore_ascii_case(&input.expected_revision) {
                let got: String = head.revision.chars().take(12).collect();
                let want: String = input.expected_revision.chars().take(12).collect();
                return Ok(Err(format!(
                    "head revision changed to {got} (expected {want})"
                )));
            }

            let now = Time::now();
            let now_str = time_nanos(&now);
            let changed = tx
                .execute(
                    "UPDATE task_items SET check_rev = ?, updated_at = ?, version = version + 1 WHERE id = ? AND version = ?",
                    params![head.revision, now_str, item.id, item.version],
                )
                .with_context(|| format!("stamping the check badge on batch child {}", item.id))?;
            if changed == 0 {
                return Ok(Err("concurrent state/version change".to_string()));
            }

            let mut meta = BTreeMap::new();
            meta.insert("batch_parent".into(), serde_json::json!(input.batch_parent));
            meta.insert(
                "batch_revision".into(),
                serde_json::json!(input.batch_revision),
            );
            meta.insert("check_rev".into(), serde_json::json!(head.revision));
            meta.insert("passed".into(), serde_json::json!(true));
            if !input.job_ref.is_empty() {
                meta.insert("job_ref".into(), serde_json::json!(input.job_ref));
            }
            if let Some(jid) = input.job_id {
                meta.insert("job_id".into(), serde_json::json!(jid));
            }
            if !input.job_host.is_empty() {
                meta.insert("job_host".into(), serde_json::json!(input.job_host));
            }
            if !input.script.is_empty() {
                meta.insert("script".into(), serde_json::json!(input.script));
            }
            if !input.promoted_script.is_empty() {
                meta.insert(
                    "promoted_script".into(),
                    serde_json::json!(input.promoted_script),
                );
            }
            if !input.sha256.is_empty() {
                meta.insert("sha256".into(), serde_json::json!(input.sha256));
            }

            let short_parent: String = input.batch_revision.chars().take(12).collect();
            let short_child: String = head.revision.chars().take(12).collect();
            let short_sha256: String = input.sha256.chars().take(12).collect();
            let script_desc = if !input.promoted_script.is_empty() {
                if short_sha256.is_empty() {
                    format!("promoted {}", input.promoted_script)
                } else {
                    format!("promoted {} sha256={short_sha256}", input.promoted_script)
                }
            } else if !input.script.is_empty() {
                if short_sha256.is_empty() {
                    input.script.clone()
                } else {
                    format!("{} sha256={short_sha256}", input.script)
                }
            } else {
                String::new()
            };
            let mut details = Vec::new();
            if !input.job_ref.is_empty() {
                details.push(format!("job {}", input.job_ref));
            }
            if !script_desc.is_empty() {
                details.push(script_desc);
            }
            if !short_parent.is_empty() {
                details.push(format!("parent revision {short_parent}"));
            }
            details.push(format!("child revision {short_child} is ancestor"));
            let mut body = format!(
                "batch check passed via {} ({})",
                input.batch_parent,
                details.join(", "),
            );
            if !input.extra_note.trim().is_empty() {
                body.push_str(": ");
                body.push_str(input.extra_note.trim());
            }

            add_note_tx(
                tx,
                &input.child_id,
                &NewTaskNote {
                    kind: "check".into(),
                    author: input.author.clone(),
                    body,
                    meta,
                },
                now,
            )?;

            let updated = require_item_tx(tx, &input.child_id)?;
            Ok(Ok(updated))
        })
    }

    /// Reads one task item by id (None on a pre-task read-only store).
    pub fn get_task_item(&self, id: &str) -> Result<Option<TaskItemRow>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_items")? {
            return Ok(None);
        }
        let cols = task_item_columns(self, &conn)?;
        let by = item_key_column(self, &conn, id)?;
        let Some(mut item) = query_one(
            &conn,
            &format!("SELECT {cols} FROM task_items WHERE {by} = ?"),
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
        let cols = task_item_columns(self, &conn)?;
        let mut q = format!("SELECT {cols} FROM task_items WHERE 1 = 1");
        let mut args: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(st) = &filter.state {
            q += " AND state = ?";
            args.push(st.clone().into());
        } else if !filter.all {
            q += " AND state NOT IN ('done', 'cancelled')";
        }
        let source_col = task_item_source_col(self, &conn)?;
        if !filter.owner.is_empty() {
            q += " AND owner = ?";
            args.push(filter.owner.clone().into());
        }
        if !filter.source.is_empty() {
            q += &format!(" AND {source_col} = ?");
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
        let cols = task_item_columns(self, &conn)?;
        let by = item_key_column(self, &conn, id)?;
        let Some(mut item) = query_one(
            &conn,
            &format!("SELECT {cols} FROM task_items WHERE {by} = ?"),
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
        let ref_cols = task_ref_columns(self, &conn)?;
        let install_cols = task_install_columns(self, &conn)?;
        let refs = query_all(
            &conn,
            &format!("SELECT {ref_cols} FROM task_refs WHERE item_id = ? ORDER BY id ASC"),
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
                "SELECT {cols} FROM task_items WHERE parent_id = ? ORDER BY priority ASC, created_at ASC, id ASC"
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
                "SELECT {install_cols} FROM task_installs WHERE item_id = ? ORDER BY host ASC"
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
        let source_col = task_item_source_col(self, &conn)?;
        if !filter.source.is_empty() {
            q += &format!(" AND LOWER(t.{source_col}) = LOWER(?)");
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
        let cols = task_item_columns(self, &conn)?;
        let ref_cols = task_ref_columns(self, &conn)?;
        let install_cols = task_install_columns(self, &conn)?;
        let mut items = query_all(
            &conn,
            &format!("SELECT {cols} FROM task_items ORDER BY created_at ASC, id ASC"),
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
            &format!("SELECT {ref_cols} FROM task_refs ORDER BY id ASC"),
            [],
            scan_task_ref,
        )
        .context("exporting task_refs")?;
        let installs = query_all(
            &conn,
            &format!("SELECT {install_cols} FROM task_installs ORDER BY item_id ASC, host ASC"),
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
                "cannot import a schema v{} task snapshot into a v{TASK_STORE_SCHEMA_VERSION} store: import it with the agent that exported it, then open the store with this one so its migration converts it",
                snapshot.meta.schema_version
            );
        }
        self.in_write_tx(|tx| {
            check_schema_version_tx(tx)?;
            let local_host = ensure_meta_initialized_tx(tx, store_host)?;

            let mut existing_prefixes: Vec<String> = get_meta_key(tx, "prefixes")?
                .and_then(|raw| serde_json::from_str(&raw).ok())
                .unwrap_or_default();
            let mut imported_prefixes: BTreeSet<String> = BTreeSet::new();
            if !snapshot.meta.store_host.is_empty() {
                if !is_valid_host_prefix(&snapshot.meta.store_host) {
                    bail!(
                        "invalid store_host {:?} in imported metadata",
                        snapshot.meta.store_host
                    );
                }
                imported_prefixes.insert(snapshot.meta.store_host.clone());
            }
            for p in &snapshot.meta.prefixes {
                if !p.is_empty() {
                    if !is_valid_host_prefix(p) {
                        bail!("invalid prefix {p:?} in imported metadata");
                    }
                    imported_prefixes.insert(p.clone());
                }
            }

            let mut max_local_task_seq = get_meta_key(tx, "next_task_seq")?
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(1)
                .saturating_sub(1);

            // Pass 1: insert task_items with parent_id = NULL so arbitrary row order
            // cannot trip the self-referencing parent_id foreign key.
            let mut counts = TaskImportCounts::default();
            for item in &snapshot.items {
                let (prefix, seq) = parse_task_id(&item.id)?;
                imported_prefixes.insert(prefix.to_string());
                if prefix == local_host && seq > max_local_task_seq {
                    max_local_task_seq = seq;
                }
                let targets_json =
                    serde_json::to_string(&item.target_hosts).context("encoding target_hosts")?;
                tx.execute(
                    "INSERT INTO task_items (
                        id, title, body, state, prev_state, blocked_reason,
                        parent_id, source, target_hosts, owner, claim_host, claim_agent, assigned_by,
                        claimed_at, priority, created_by, created_at, updated_at, closed_at, version,
                        kind, resolution, outcome, error_signature, origin_host, legacy_ref,
                        check_rev, landed_rev
                    ) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
                        item.legacy_ref,
                        item.check_rev,
                        item.landed_rev,
                    ],
                )
                .with_context(|| format!("importing task item {}", item.id))?;
                counts.items += 1;
            }
            // Links, once every item exists (each link is carried on its
            // `task_id` end).
            for item in &snapshot.items {
                for l in item.links.iter().filter(|l| l.task_id == item.id) {
                    tx.execute(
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
                    check_parent_acyclic_tx(tx, &item.id, &item.parent_id)?;
                    tx.execute(
                        "UPDATE task_items SET parent_id = ? WHERE id = ?",
                        params![item.parent_id, item.id],
                    )
                    .with_context(|| format!("linking parent {} for {}", item.parent_id, item.id))?;
                }
            }

            for dep in &snapshot.deps {
                check_dep_acyclic_tx(tx, &dep.item_id, &dep.depends_on)?;
                tx.execute(
                    "INSERT INTO task_deps (item_id, depends_on, created_at) VALUES (?, ?, ?)",
                    params![dep.item_id, dep.depends_on, time_nanos(&dep.created_at)],
                )
                .with_context(|| format!("importing dep {} -> {}", dep.item_id, dep.depends_on))?;
                counts.deps += 1;
            }

            for r in &snapshot.refs {
                tx.execute(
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
                counts.refs += 1;
            }
            // Enforce the at-most-one-head-per-(item_id, source) invariant across
            // both pre-existing and newly imported refs before committing.
            let dup_head: Option<(String, String, i64)> = tx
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

            for ins in &snapshot.installs {
                tx.execute(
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
                counts.installs += 1;
            }

            for note in &snapshot.notes {
                let meta_json =
                    serde_json::to_string(&note.meta).context("encoding imported note meta")?;
                tx.execute(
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
                counts.notes += 1;
            }

            for art in &snapshot.artifacts {
                tx.execute(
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
                counts.artifacts += 1;
            }

            let mut added = Vec::new();
            for p in imported_prefixes {
                if !existing_prefixes.iter().any(|e| e == &p) {
                    existing_prefixes.push(p.clone());
                    added.push(p);
                }
            }
            let next_task_seq = max_local_task_seq
                .checked_add(1)
                .filter(|&n| (1..=MAX_TASK_SEQ + 1).contains(&n))
                .ok_or_else(|| anyhow!("next_task_seq overflow after import"))?;
            set_meta_key(tx, "prefixes", &serde_json::to_string(&existing_prefixes)?)?;
            set_meta_key(tx, "next_task_seq", &next_task_seq.to_string())?;
            counts.prefixes_added = added;
            Ok(counts)
        })
    }
}
