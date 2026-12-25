//! `task_meta` accessors, ID allocation, checks/sources config, land scans, and reconcile alerts.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, anyhow, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::gotime::Time;
use crate::jobs::has_table;
use crate::sqlite::{Store, query_all, text};
use crate::tree::time_nanos;

use super::schema::{check_schema_version_tx, parse_major_version};
use super::types::{
    LandScanMovedError, MAX_TASK_SEQ, StoredTaskCheck, TASK_STORE_SCHEMA_VERSION, TaskMeta,
    is_valid_host_prefix,
};

/// `task_meta` key prefix for land-check's last scanned published tip per
/// source (`land_scan:<source>`, design S0 §9).
const LAND_SCAN_KEY_PREFIX: &str = "land_scan:";

/// `task_meta` key prefix for the source URL land-check scanned a source
/// from (`land_url:<source>`): later runs from another remote refuse.
const LAND_URL_KEY_PREFIX: &str = "land_url:";

/// `task_meta` key prefix for persisted hub reconciler alert dedupe entries.
const RECONCILE_ALERT_KEY_PREFIX: &str = "reconcile_alert:";

pub(super) fn get_meta_key(conn: &Connection, key: &str) -> Result<Option<String>> {
    conn.query_row("SELECT value FROM task_meta WHERE key = ?", [key], |r| {
        text(r, 0)
    })
    .optional()
    .with_context(|| format!("reading task_meta.{key}"))
}

pub(super) fn set_meta_key(tx: &Connection, key: &str, value: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO task_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )
    .with_context(|| format!("writing task_meta.{key}"))?;
    Ok(())
}

pub(super) fn read_meta_conn(conn: &Connection, default_store_host: &str) -> Result<TaskMeta> {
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

pub(super) fn ensure_meta_initialized_tx(tx: &Connection, store_host: &str) -> Result<String> {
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

/// Writes `land_scan:<source>` and `land_url:<source>` over `previous` (the
/// tip the run read, empty for none), the source name lowercased so every
/// spelling of it reads and writes one key.
pub(super) fn set_land_scan_tx(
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

impl Store {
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

    /// Lists active hub reconciler alert dedupe keys (`alert_key -> RFC3339 timestamp`)
    /// persisted in `task_meta` under `reconcile_alert:*`.
    pub fn list_reconcile_alerts(&self) -> Result<BTreeMap<String, String>> {
        let conn = self.conn();
        if !has_table(self, &conn, "task_meta")? {
            return Ok(BTreeMap::new());
        }
        let like = format!("{RECONCILE_ALERT_KEY_PREFIX}%");
        let rows = query_all(
            &conn,
            "SELECT key, value FROM task_meta WHERE key LIKE ? ORDER BY key ASC",
            [like],
            |r| Ok((text(r, 0)?, text(r, 1)?)),
        )
        .context("reading reconcile alerts from task_meta")?;
        let mut out = BTreeMap::new();
        for (k, v) in rows {
            if let Some(alert_key) = k.strip_prefix(RECONCILE_ALERT_KEY_PREFIX) {
                out.insert(alert_key.to_string(), v);
            }
        }
        Ok(out)
    }

    /// Reconciles persisted `reconcile_alert:*` entries in `task_meta`: removes
    /// any previously persisted key no longer in `active_keys`, and records
    /// each `newly_alerted` key at `now`.
    pub fn sync_reconcile_alerts(
        &self,
        active_keys: &BTreeSet<String>,
        newly_alerted: &[String],
        now: Time,
    ) -> Result<()> {
        let existing = self.list_reconcile_alerts()?;
        let stale_keys: Vec<String> = existing
            .keys()
            .filter(|k| !active_keys.contains(k.as_str()))
            .cloned()
            .collect();
        if stale_keys.is_empty() && newly_alerted.is_empty() {
            return Ok(());
        }
        let now_str = time_nanos(&now);
        self.in_write_tx(|tx| {
            for k in &stale_keys {
                let full = format!("{RECONCILE_ALERT_KEY_PREFIX}{k}");
                tx.execute("DELETE FROM task_meta WHERE key = ?", [&full])
                    .with_context(|| format!("clearing reconcile alert {k}"))?;
            }
            for k in newly_alerted {
                let full = format!("{RECONCILE_ALERT_KEY_PREFIX}{k}");
                set_meta_key(tx, &full, &now_str)?;
            }
            Ok(())
        })
    }
}
