//! Pure-Rust sweeper for orphaned Postgres `idx_test_*` test schemas
//! (`xtask sweep-test-schemas`).
//!
//! Replaces the shell `psql | tr | grep | kill -0` pipeline with strict identifier
//! validation, pure PID extraction and classification, dry-run default, typed
//! `Serialize + Deserialize` output, and zero `unsafe`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use clap::Args;
#[cfg(feature = "pg-sweep")]
use postgres::{Client, NoTls};
use serde::{Deserialize, Serialize};

/// Default Postgres database name for the local dev index cluster.
#[cfg(feature = "pg-sweep")]
const DEFAULT_DB_NAME: &str = "devindex";

/// Default relative socket directory under `$HOME`.
const DEFAULT_SOCKET_REL: &str = ".local/share/pg-index/socket";

/// Prefix shared by all throwaway index test schemas.
#[cfg(any(feature = "pg-sweep", test))]
pub const TEST_SCHEMA_PREFIX: &str = "idx_test_";

/// Command-line flags for `xtask sweep-test-schemas`.
#[derive(Args, Debug, Clone)]
pub struct SweepSchemasArgs {
    /// Directory containing the Postgres Unix socket (default: `AGENT_INDEX_PG` or
    /// `$HOME/.local/share/pg-index/socket`).
    #[arg(long, value_name = "DIR")]
    pub socket_dir: Option<PathBuf>,
    /// Actually drop orphaned schemas (default is dry-run).
    #[arg(long)]
    pub apply: bool,
    /// Emit structured JSON output.
    #[arg(long)]
    pub json: bool,
}

/// Liveness state of a candidate owner PID on this host.
#[cfg(any(feature = "pg-sweep", test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PidState {
    Alive,
    Dead,
    Unknown,
}

/// Decision recorded for one `idx_test_*` schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaAction {
    /// Dry-run: orphaned schema would be dropped when `--apply` is passed.
    WouldDrop,
    /// Applied: orphaned schema was dropped.
    Dropped,
    /// Kept: owning PID is alive or the schema name could not be safely classified.
    Keep,
    /// Failed: dropping this schema returned an error (remaining schemas still swept).
    Error,
}

/// Classification and outcome for one schema inspected during a sweep.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaEntry {
    pub schema: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    pub action: SchemaAction,
    pub reason: String,
}

/// Typed report emitted by `xtask sweep-test-schemas`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepSchemasReport {
    pub apply: bool,
    pub pg_available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub scanned: usize,
    pub dropped: usize,
    pub would_drop: usize,
    pub kept: usize,
    #[serde(default)]
    pub errors: usize,
    pub schemas: Vec<SchemaEntry>,
}

/// Real I/O boundary for listing and dropping Postgres test schemas.
#[cfg(any(feature = "pg-sweep", test))]
pub trait SchemaStore {
    fn list_test_schemas(&mut self) -> Result<Vec<String>, String>;
    fn drop_schema(&mut self, schema: &str) -> Result<(), String>;
}

#[cfg(feature = "pg-sweep")]
struct PgSchemaStore(Client);

/// Validates `schema` as a strict `idx_test_*` identifier and builds the exact
/// `DROP SCHEMA` SQL statement.
#[cfg(any(feature = "pg-sweep", test))]
pub fn build_drop_schema_sql(schema: &str) -> Result<String, String> {
    if !is_valid_test_schema_name(schema) {
        return Err(format!(
            "refusing to drop unsafe or non-test schema identifier {schema:?}"
        ));
    }
    Ok(format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
}

#[cfg(feature = "pg-sweep")]
impl SchemaStore for PgSchemaStore {
    fn list_test_schemas(&mut self) -> Result<Vec<String>, String> {
        let rows = self
            .0
            .query(
                "SELECT nspname FROM pg_namespace WHERE nspname LIKE 'idx\\_test\\_%' ESCAPE '\\' ORDER BY nspname",
                &[],
            )
            .map_err(|e| format!("querying pg_namespace: {e}"))?;
        Ok(rows.into_iter().map(|r| r.get::<_, String>(0)).collect())
    }

    fn drop_schema(&mut self, schema: &str) -> Result<(), String> {
        let sql = build_drop_schema_sql(schema)?;
        self.0
            .batch_execute(&sql)
            .map_err(|e| format!("dropping schema {schema}: {e}"))
    }
}

/// Returns true iff `name` is a strictly valid lowercase Postgres identifier starting
/// with `idx_test_` (length <= 63, ASCII `[a-z0-9_]` only).
#[cfg(any(feature = "pg-sweep", test))]
pub fn is_valid_test_schema_name(name: &str) -> bool {
    name.starts_with(TEST_SCHEMA_PREFIX)
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

#[cfg(any(feature = "pg-sweep", test))]
fn is_all_digits(seg: &str) -> bool {
    !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_digit())
}

#[cfg(any(feature = "pg-sweep", test))]
fn parse_positive_pid(seg: &str) -> Option<u32> {
    if seg.is_empty() || seg.starts_with('0') || !seg.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let pid = seg.parse::<u32>().ok()?;
    (pid > 0 && pid <= i32::MAX as u32).then_some(pid)
}

/// Extracts the owning PID from a throwaway test schema name.
///
/// Matches all repo conventions without being fooled by numeric tag segments
/// (e.g. `idx_test_foo_2_<pid>_<nanos>`):
/// - `idx_test_<tag>_<pid>_<nanos>` / `idx_test_<pid>_<nanos>` -> second-to-last segment
/// - `idx_test_<tag>_<pid>` / `idx_test_<pid>` -> last segment
/// - `idx_test_<pid>_<non_numeric>` -> last numeric segment before trailing label
///
/// Returns `None` (fail-closed) when `name` is not a valid `idx_test_*` identifier
/// or the candidate PID segment is invalid.
#[cfg(any(feature = "pg-sweep", test))]
pub fn extract_schema_pid(name: &str) -> Option<u32> {
    if !is_valid_test_schema_name(name) {
        return None;
    }
    let rest = name.strip_prefix(TEST_SCHEMA_PREFIX)?;
    let segs: Vec<&str> = rest.split('_').collect();
    let n = segs.len();
    if n >= 2 && is_all_digits(segs[n - 1]) && is_all_digits(segs[n - 2]) {
        return parse_positive_pid(segs[n - 2]);
    }
    if n >= 1 && is_all_digits(segs[n - 1]) {
        return parse_positive_pid(segs[n - 1]);
    }
    segs.iter()
        .rev()
        .find(|s| is_all_digits(s))
        .and_then(|s| parse_positive_pid(s))
}

/// Parses a Postgres connection string (`AGENT_INDEX_PG`) and refuses any non-local
/// TCP host or `hostaddr`.
///
/// Local `kill(pid, 0)` liveness probes are only meaningful when Postgres runs on
/// this host (Unix domain socket or loopback TCP). A remote cluster's live test
/// schemas would appear orphaned locally and must never be dropped.
#[cfg(feature = "pg-sweep")]
pub fn check_local_pg_url(url: &str) -> Result<postgres::Config, String> {
    let cfg: postgres::Config = url
        .parse()
        .map_err(|e| format!("invalid AGENT_INDEX_PG connection string: {e}"))?;
    let hosts = cfg.get_hosts();
    let hostaddrs = cfg.get_hostaddrs();
    if hosts.is_empty() && hostaddrs.is_empty() {
        return Err(
            "AGENT_INDEX_PG specifies no host; pass a local Unix socket or loopback URL"
                .to_string(),
        );
    }
    for addr in hostaddrs {
        if !addr.is_loopback() {
            return Err(format!(
                "refusing to sweep non-local Postgres hostaddr {addr} from AGENT_INDEX_PG (local PID liveness checks are valid only on this host)"
            ));
        }
    }
    for host in hosts {
        match host {
            #[cfg(unix)]
            postgres::config::Host::Unix(_) => {}
            postgres::config::Host::Tcp(name) => {
                if !is_loopback_host(name) {
                    return Err(format!(
                        "refusing to sweep non-local Postgres host {name:?} from AGENT_INDEX_PG (local PID liveness checks are valid only on this host)"
                    ));
                }
            }
        }
    }
    Ok(cfg)
}

#[cfg(feature = "pg-sweep")]
fn is_loopback_host(host: &str) -> bool {
    let h = host.trim();
    if h.is_empty() || h.eq_ignore_ascii_case("localhost") || h == "::1" || h == "[::1]" {
        return true;
    }
    h.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

/// Classifies candidate schema names purely using the injected PID liveness probe.
/// Fail-closed: invalid names, PID-less names, live PIDs, and unknown PID states are kept.
#[cfg(any(feature = "pg-sweep", test))]
pub fn classify_schemas<F>(schemas: &[String], apply: bool, is_alive: F) -> Vec<SchemaEntry>
where
    F: Fn(u32) -> PidState,
{
    let mut sorted = schemas.to_vec();
    sorted.sort();
    sorted.dedup();

    sorted
        .into_iter()
        .map(|schema| {
            if !is_valid_test_schema_name(&schema) {
                return SchemaEntry {
                    schema,
                    pid: None,
                    action: SchemaAction::Keep,
                    reason: "invalid test schema identifier".to_string(),
                };
            }
            let Some(pid) = extract_schema_pid(&schema) else {
                return SchemaEntry {
                    schema,
                    pid: None,
                    action: SchemaAction::Keep,
                    reason: "no valid PID segment in schema name".to_string(),
                };
            };
            match is_alive(pid) {
                PidState::Alive => SchemaEntry {
                    schema,
                    pid: Some(pid),
                    action: SchemaAction::Keep,
                    reason: format!("owner PID {pid} is alive"),
                },
                PidState::Unknown => SchemaEntry {
                    schema,
                    pid: Some(pid),
                    action: SchemaAction::Keep,
                    reason: format!("owner PID {pid} liveness could not be confirmed"),
                },
                PidState::Dead => SchemaEntry {
                    schema,
                    pid: Some(pid),
                    action: if apply {
                        SchemaAction::Dropped
                    } else {
                        SchemaAction::WouldDrop
                    },
                    reason: format!("owner PID {pid} is no longer running"),
                },
            }
        })
        .collect()
}

/// Maps the raw `kill(pid, 0)` errno outcome to [`PidState`].
/// `EPERM` means the process exists under another UID, so it is strictly `Alive`.
#[cfg(any(feature = "pg-sweep", test))]
pub fn classify_kill_result(res: Result<(), rustix::io::Errno>) -> PidState {
    match res {
        Ok(()) => PidState::Alive,
        Err(rustix::io::Errno::PERM) => PidState::Alive,
        Err(rustix::io::Errno::SRCH) => PidState::Dead,
        Err(_) => PidState::Unknown,
    }
}

/// Safe `kill(pid, 0)` liveness probe via `rustix` (zero `unsafe`).
#[cfg(any(feature = "pg-sweep", test))]
pub fn probe_pid_state(pid: u32) -> PidState {
    let Ok(raw) = i32::try_from(pid) else {
        return PidState::Unknown;
    };
    let Some(rpid) = rustix::process::Pid::from_raw(raw) else {
        return PidState::Unknown;
    };
    classify_kill_result(rustix::process::test_kill_process(rpid))
}

/// Executes a sweep against an arbitrary [`SchemaStore`] and PID probe.
#[cfg(any(feature = "pg-sweep", test))]
pub fn sweep_with_store<S, F>(
    store: &mut S,
    target: Option<String>,
    apply: bool,
    is_alive: F,
) -> Result<SweepSchemasReport, String>
where
    S: SchemaStore,
    F: Fn(u32) -> PidState,
{
    let raw_schemas = store.list_test_schemas()?;
    let mut entries = classify_schemas(&raw_schemas, apply, is_alive);

    let mut dropped = 0usize;
    let mut would_drop = 0usize;
    let mut kept = 0usize;
    let mut errors = 0usize;

    for entry in &mut entries {
        match entry.action {
            SchemaAction::Dropped => match store.drop_schema(&entry.schema) {
                Ok(()) => dropped += 1,
                Err(err) => {
                    entry.action = SchemaAction::Error;
                    entry.reason = format!("drop failed: {err}");
                    errors += 1;
                }
            },
            SchemaAction::WouldDrop => {
                would_drop += 1;
            }
            SchemaAction::Keep => {
                kept += 1;
            }
            SchemaAction::Error => {
                errors += 1;
            }
        }
    }

    Ok(SweepSchemasReport {
        apply,
        pg_available: true,
        target,
        note: None,
        scanned: entries.len(),
        dropped,
        would_drop,
        kept,
        errors,
        schemas: entries,
    })
}

/// Formats a [`SweepSchemasReport`] as concise human-readable text.
pub fn format_report(r: &SweepSchemasReport) -> String {
    let mut out = String::new();
    if !r.pg_available {
        let note = r
            .note
            .as_deref()
            .unwrap_or("no index Postgres socket available");
        let _ = writeln!(out, "sweep-test-schemas: skipped ({note})");
        return out;
    }
    let mode = if r.apply { "apply" } else { "dry-run" };
    let _ = writeln!(
        out,
        "sweep-test-schemas ({mode}): scanned {}, dropped {}, would_drop {}, kept {}, errors {}",
        r.scanned, r.dropped, r.would_drop, r.kept, r.errors
    );
    for entry in &r.schemas {
        let verb = match entry.action {
            SchemaAction::Dropped => "drop",
            SchemaAction::WouldDrop => "would-drop",
            SchemaAction::Keep => "keep",
            SchemaAction::Error => "error",
        };
        let _ = writeln!(out, "  {verb:<10} {} ({})", entry.schema, entry.reason);
    }
    out
}

enum PgTarget {
    #[cfg(feature = "pg-sweep")]
    Url(String),
    #[cfg(feature = "pg-sweep")]
    SocketDir(PathBuf),
    #[cfg(not(feature = "pg-sweep"))]
    Available,
    Unavailable(String),
}

fn resolve_pg_target(socket_dir: Option<&Path>) -> PgTarget {
    if let Some(dir) = socket_dir {
        if has_pg_socket(dir) {
            #[cfg(feature = "pg-sweep")]
            return PgTarget::SocketDir(dir.to_path_buf());
            #[cfg(not(feature = "pg-sweep"))]
            return PgTarget::Available;
        }
        return PgTarget::Unavailable(format!("no Postgres socket found in {}", dir.display()));
    }

    if let Ok(url) = std::env::var("AGENT_INDEX_PG")
        && !url.trim().is_empty()
    {
        #[cfg(feature = "pg-sweep")]
        return PgTarget::Url(url);
        #[cfg(not(feature = "pg-sweep"))]
        {
            let _ = url;
            return PgTarget::Available;
        }
    }

    if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) {
        let dir = PathBuf::from(home).join(DEFAULT_SOCKET_REL);
        if has_pg_socket(&dir) {
            #[cfg(feature = "pg-sweep")]
            return PgTarget::SocketDir(dir);
            #[cfg(not(feature = "pg-sweep"))]
            return PgTarget::Available;
        }
        return PgTarget::Unavailable(format!(
            "no Postgres socket at {} and AGENT_INDEX_PG is unset",
            dir.display()
        ));
    }

    PgTarget::Unavailable("AGENT_INDEX_PG is unset and HOME is unavailable".to_string())
}

fn has_pg_socket(dir: &Path) -> bool {
    if dir.join(".s.PGSQL.5432").exists() {
        return true;
    }
    std::fs::read_dir(dir)
        .ok()
        .map(|rd| {
            rd.flatten().any(|e| {
                e.file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with(".s.PGSQL.") && !n.ends_with(".lock"))
            })
        })
        .unwrap_or(false)
}

/// Redacts credentials from Postgres URIs (`scheme://user:pass@host`,
/// `?password=...` / `&password=...`) and libpq key-value connection strings
/// (`password=...` bare or single-quoted).
#[cfg(any(feature = "pg-sweep", test))]
pub fn redacted_url(url: &str) -> String {
    if let Some(scheme_pos) = url.find("://") {
        let after_scheme = scheme_pos + 3;
        let auth_end = url[after_scheme..]
            .find(['/', '?', '#'])
            .map_or(url.len(), |off| after_scheme + off);
        let mut out = if let Some(at_rel) = url[after_scheme..auth_end].rfind('@') {
            let at_pos = after_scheme + at_rel;
            format!("{}://...{}", &url[..scheme_pos], &url[at_pos..])
        } else {
            url.to_string()
        };
        if let Some(q_pos) = out.find('?') {
            let (before_q, q_and_frag) = out.split_at(q_pos + 1);
            let (query, frag) = match q_and_frag.find('#') {
                Some(f) => (&q_and_frag[..f], &q_and_frag[f..]),
                None => (q_and_frag, ""),
            };
            let masked_params: Vec<String> = query
                .split('&')
                .map(|param| {
                    if let Some((k, _)) = param.split_once('=')
                        && k.trim().eq_ignore_ascii_case("password")
                    {
                        format!("{k}=...")
                    } else {
                        param.to_string()
                    }
                })
                .collect();
            out = format!("{before_q}{}{frag}", masked_params.join("&"));
        }
        return out;
    }

    // Libpq key=value connection string: redact `password=...` (bare or single-quoted).
    let bytes = url.as_bytes();
    let n = bytes.len();
    let mut out = String::with_capacity(n);
    let mut i = 0;
    while i < n {
        if bytes[i].is_ascii_whitespace() {
            out.push(bytes[i] as char);
            i += 1;
            continue;
        }
        let key_start = i;
        while i < n && !bytes[i].is_ascii_whitespace() && bytes[i] != b'=' {
            i += 1;
        }
        let key = &url[key_start..i];
        if i >= n || bytes[i] != b'=' {
            out.push_str(key);
            continue;
        }
        i += 1; // skip '='
        let val_start = i;
        if i < n && bytes[i] == b'\'' {
            i += 1;
            while i < n {
                if bytes[i] == b'\\' && i + 1 < n {
                    i += 2;
                } else if bytes[i] == b'\'' {
                    i += 1;
                    break;
                } else {
                    i += 1;
                }
            }
        } else {
            while i < n && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
        }
        if key.eq_ignore_ascii_case("password") {
            out.push_str(key);
            out.push_str("=...");
        } else {
            out.push_str(key);
            out.push('=');
            out.push_str(&url[val_start..i]);
        }
    }
    out
}

/// Renders the sweep report and returns an error exit status when any schema drop failed.
pub fn render_and_check_report(
    report: &SweepSchemasReport,
    json: bool,
) -> Result<(String, Result<(), String>), String> {
    let rendered = if json {
        let s = serde_json::to_string_pretty(report)
            .map_err(|e| format!("serializing sweep report: {e}"))?;
        format!("{s}\n")
    } else {
        format_report(report)
    };
    let status = if report.errors > 0 {
        Err(format!(
            "sweep-test-schemas failed to drop {} schema(s)",
            report.errors
        ))
    } else {
        Ok(())
    };
    Ok((rendered, status))
}

/// Entry point for `xtask sweep-test-schemas`.
pub fn run(args: &SweepSchemasArgs) -> Result<(), String> {
    let report = match resolve_pg_target(args.socket_dir.as_deref()) {
        PgTarget::Unavailable(note) => SweepSchemasReport {
            apply: args.apply,
            pg_available: false,
            target: args.socket_dir.as_ref().map(|p| p.display().to_string()),
            note: Some(note),
            scanned: 0,
            dropped: 0,
            would_drop: 0,
            kept: 0,
            errors: 0,
            schemas: Vec::new(),
        },
        #[cfg(feature = "pg-sweep")]
        PgTarget::Url(url) => {
            let cfg = check_local_pg_url(&url)?;
            let client = cfg
                .connect(NoTls)
                .map_err(|e| format!("connecting to {}: {e}", redacted_url(&url)))?;
            let mut store = PgSchemaStore(client);
            sweep_with_store(
                &mut store,
                Some(redacted_url(&url)),
                args.apply,
                probe_pid_state,
            )?
        }
        #[cfg(feature = "pg-sweep")]
        PgTarget::SocketDir(dir) => {
            let mut cfg = postgres::Config::new();
            cfg.host_path(&dir).dbname(DEFAULT_DB_NAME);
            let client = cfg
                .connect(NoTls)
                .map_err(|e| format!("connecting via socket dir {}: {e}", dir.display()))?;
            let mut store = PgSchemaStore(client);
            sweep_with_store(
                &mut store,
                Some(dir.display().to_string()),
                args.apply,
                probe_pid_state,
            )?
        }
        #[cfg(not(feature = "pg-sweep"))]
        PgTarget::Available => {
            return Err(
                "xtask was built without the `pg-sweep` feature; rerun with `cargo run -p xtask --features pg-sweep -- sweep-test-schemas ...`"
                    .to_string(),
            );
        }
    };

    let (rendered, status) = render_and_check_report(&report, args.json)?;
    print!("{rendered}");
    status
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct FakeStore {
        schemas: Vec<String>,
        dropped: Vec<String>,
        fail_on: Option<String>,
    }

    impl SchemaStore for FakeStore {
        fn list_test_schemas(&mut self) -> Result<Vec<String>, String> {
            Ok(self.schemas.clone())
        }

        fn drop_schema(&mut self, schema: &str) -> Result<(), String> {
            if self.fail_on.as_deref() == Some(schema) {
                return Err("permission denied".to_string());
            }
            self.dropped.push(schema.to_string());
            Ok(())
        }
    }

    #[test]
    fn extracts_pid_from_all_test_schema_naming_shapes_including_numeric_tags() {
        assert_eq!(extract_schema_pid("idx_test_12345_999"), Some(12345));
        assert_eq!(extract_schema_pid("idx_test_12345"), Some(12345));
        assert_eq!(
            extract_schema_pid("idx_test_pg_54321_987654321"),
            Some(54321)
        );
        assert_eq!(
            extract_schema_pid("idx_test_foo_2_54321_987654321"),
            Some(54321)
        );
        assert_eq!(extract_schema_pid("idx_test_eval_7777"), Some(7777));
        assert_eq!(extract_schema_pid("idx_test_tag2_8888_111"), Some(8888));
        assert_eq!(extract_schema_pid("idx_test_my_long_tag_42_0"), Some(42));
        assert_eq!(extract_schema_pid("idx_test_foo_2_54321_live"), Some(54321));
    }

    #[test]
    fn rejects_invalid_or_pidless_schema_names() {
        assert_eq!(extract_schema_pid("idx_test_no_pid"), None);
        assert_eq!(extract_schema_pid("idx_test_0_abc"), None);
        assert_eq!(extract_schema_pid("idx_test_0_999"), None);
        assert_eq!(extract_schema_pid("idx_test_0012_abc"), None);
        assert_eq!(extract_schema_pid("public"), None);
        assert_eq!(extract_schema_pid("idx_other_1234"), None);
        assert_eq!(extract_schema_pid("idx_test_1234;drop"), None);
        assert_eq!(extract_schema_pid("idx_test_1234\"x"), None);
        assert!(!is_valid_test_schema_name("idx_test_UPPER_123"));
    }

    #[cfg(feature = "pg-sweep")]
    #[test]
    fn check_local_pg_url_accepts_unix_and_loopback_and_refuses_remote_tcp_and_hostaddr() {
        assert!(check_local_pg_url("postgresql:///devindex?host=/run/pg").is_ok());
        assert!(check_local_pg_url("host=/var/run/postgresql dbname=devindex").is_ok());
        assert!(check_local_pg_url("postgresql://localhost:5432/devindex").is_ok());
        assert!(check_local_pg_url("postgresql://127.0.0.1:5432/devindex").is_ok());
        assert!(check_local_pg_url("postgresql://[::1]:5432/devindex").is_ok());
        assert!(check_local_pg_url("host=localhost hostaddr=127.0.0.1 dbname=devindex").is_ok());
        assert!(check_local_pg_url("hostaddr=::1 dbname=devindex").is_ok());

        let err = check_local_pg_url("postgresql://db.example.invalid:5432/devindex").unwrap_err();
        assert!(err.contains("non-local"), "unexpected error: {err}");

        let err_ip = check_local_pg_url("postgresql://10.0.0.42:5432/devindex").unwrap_err();
        assert!(err_ip.contains("non-local"), "unexpected error: {err_ip}");

        let err_multi =
            check_local_pg_url("postgresql://localhost,db.example.invalid/devindex").unwrap_err();
        assert!(
            err_multi.contains("non-local"),
            "unexpected error: {err_multi}"
        );

        let err_kv_hostaddr =
            check_local_pg_url("host=localhost hostaddr=10.0.0.42 dbname=x").unwrap_err();
        assert!(
            err_kv_hostaddr.contains("hostaddr"),
            "unexpected error: {err_kv_hostaddr}"
        );

        let err_uri_hostaddr =
            check_local_pg_url("postgresql://localhost/db?hostaddr=10.0.0.42").unwrap_err();
        assert!(
            err_uri_hostaddr.contains("hostaddr"),
            "unexpected error: {err_uri_hostaddr}"
        );
    }

    #[test]
    fn redacted_url_masks_userinfo_uri_query_and_kv_passwords() {
        assert_eq!(
            redacted_url("postgresql://alice:s3cr3t@localhost:5432/devindex"),
            "postgresql://...@localhost:5432/devindex"
        );
        assert_eq!(
            redacted_url("postgresql://localhost:5432/devindex?password=s3cr3t&sslmode=disable"),
            "postgresql://localhost:5432/devindex?password=...&sslmode=disable"
        );
        assert_eq!(
            redacted_url("postgresql://localhost/db?user=a&password=topsecret"),
            "postgresql://localhost/db?user=a&password=..."
        );
        assert_eq!(
            redacted_url("host=localhost password=s3cr3t dbname=devindex"),
            "host=localhost password=... dbname=devindex"
        );
        assert_eq!(
            redacted_url("host=localhost password='my secret\\'s value' dbname=devindex"),
            "host=localhost password=... dbname=devindex"
        );
        assert_eq!(
            redacted_url("postgresql:///devindex?host=/run/pg"),
            "postgresql:///devindex?host=/run/pg"
        );
    }

    #[test]
    fn classify_kill_result_treats_eperm_as_alive_and_esrch_as_dead() {
        assert_eq!(classify_kill_result(Ok(())), PidState::Alive);
        assert_eq!(
            classify_kill_result(Err(rustix::io::Errno::PERM)),
            PidState::Alive
        );
        assert_eq!(
            classify_kill_result(Err(rustix::io::Errno::SRCH)),
            PidState::Dead
        );
        assert_eq!(
            classify_kill_result(Err(rustix::io::Errno::INVAL)),
            PidState::Unknown
        );
    }

    #[test]
    fn build_drop_schema_sql_revalidates_identifier_before_formatting() {
        assert_eq!(
            build_drop_schema_sql("idx_test_pg_1234_999").unwrap(),
            "DROP SCHEMA IF EXISTS \"idx_test_pg_1234_999\" CASCADE"
        );
        assert!(build_drop_schema_sql("public").is_err());
        assert!(build_drop_schema_sql("idx_test_1;DROP TABLE users").is_err());
        assert!(build_drop_schema_sql("idx_test_1\"x").is_err());
    }

    #[test]
    fn render_and_check_report_exits_nonzero_while_preserving_report_output_on_drop_errors() {
        let mut store = FakeStore {
            schemas: vec!["idx_test_pg_201_1".into(), "idx_test_pg_202_2".into()],
            fail_on: Some("idx_test_pg_202_2".into()),
            ..Default::default()
        };
        let report =
            sweep_with_store(&mut store, Some("/sock".into()), true, |_| PidState::Dead).unwrap();
        let (rendered, status) = render_and_check_report(&report, true).unwrap();
        assert!(rendered.contains("idx_test_pg_202_2"));
        assert!(status.is_err(), "drop errors must return non-zero Err");

        let clean_report = SweepSchemasReport {
            errors: 0,
            ..report
        };
        let (_, ok_status) = render_and_check_report(&clean_report, false).unwrap();
        assert!(ok_status.is_ok());
    }

    #[test]
    fn dry_run_classifies_dead_pids_without_dropping() {
        let mut store = FakeStore {
            schemas: vec![
                "idx_test_pg_100_111".into(),
                "idx_test_pg_200_222".into(),
                "idx_test_300_abc".into(),
                "idx_test_no_pid".into(),
            ],
            ..Default::default()
        };
        let report = sweep_with_store(&mut store, Some("/sock".into()), false, |pid| match pid {
            100 => PidState::Alive,
            200 => PidState::Dead,
            300 => PidState::Unknown,
            _ => PidState::Dead,
        })
        .unwrap();

        assert!(store.dropped.is_empty());
        assert_eq!(report.scanned, 4);
        assert_eq!(report.dropped, 0);
        assert_eq!(report.would_drop, 1);
        assert_eq!(report.kept, 3);
        assert_eq!(report.errors, 0);
        let dead = report
            .schemas
            .iter()
            .find(|e| e.schema == "idx_test_pg_200_222")
            .unwrap();
        assert_eq!(dead.action, SchemaAction::WouldDrop);
        assert_eq!(dead.pid, Some(200));

        let json = serde_json::to_string(&report).unwrap();
        let back: SweepSchemasReport = serde_json::from_str(&json).unwrap();
        assert_eq!(report, back);
    }

    #[test]
    fn apply_drops_only_dead_pid_schemas_and_preserves_live_and_unknown() {
        let mut store = FakeStore {
            schemas: vec![
                "idx_test_101_live".into(),
                "idx_test_202_dead".into(),
                "idx_test_eval_303".into(),
                "idx_test_404_unknown".into(),
                "idx_test_bad;sql".into(),
            ],
            ..Default::default()
        };
        let report = sweep_with_store(&mut store, Some("/sock".into()), true, |pid| match pid {
            101 => PidState::Alive,
            202 | 303 => PidState::Dead,
            404 => PidState::Unknown,
            _ => PidState::Dead,
        })
        .unwrap();

        assert_eq!(
            store.dropped,
            vec!["idx_test_202_dead", "idx_test_eval_303"]
        );
        assert_eq!(report.dropped, 2);
        assert_eq!(report.would_drop, 0);
        assert_eq!(report.kept, 3);
        assert_eq!(report.errors, 0);
    }

    #[test]
    fn apply_continues_and_records_per_schema_drop_errors_in_report() {
        let mut store = FakeStore {
            schemas: vec![
                "idx_test_pg_201_1".into(),
                "idx_test_pg_202_2".into(),
                "idx_test_pg_203_3".into(),
            ],
            fail_on: Some("idx_test_pg_202_2".into()),
            ..Default::default()
        };
        let report =
            sweep_with_store(&mut store, Some("/sock".into()), true, |_| PidState::Dead).unwrap();

        assert_eq!(
            store.dropped,
            vec!["idx_test_pg_201_1", "idx_test_pg_203_3"]
        );
        assert_eq!(report.dropped, 2);
        assert_eq!(report.errors, 1);
        let failed = report
            .schemas
            .iter()
            .find(|e| e.schema == "idx_test_pg_202_2")
            .unwrap();
        assert_eq!(failed.action, SchemaAction::Error);
        assert!(failed.reason.contains("permission denied"));
        let txt = format_report(&report);
        assert!(txt.contains("errors 1") && txt.contains("error      idx_test_pg_202_2"));
    }

    #[test]
    fn probe_pid_state_reports_current_process_alive() {
        assert_eq!(probe_pid_state(std::process::id()), PidState::Alive);
    }
}
