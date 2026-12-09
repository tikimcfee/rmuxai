use std::sync::LazyLock;
use std::time::Duration;

use anyhow::Context;
use regex::Regex;
use serde_json::Value;

use super::local_host_name;
use crate::gostd::{filepath, os};

/// Runtime configuration for the agent tool.
///
/// Paths are `String`s, as in the Go, and are built with Go's path rules
/// (`gostd::filepath`). The JSON names are the Go `json:` tags; a duration
/// in JSON is integer nanoseconds, as Go's `time.Duration`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Config {
    /// The name of the backend to use (e.g., "claude", "aider").
    pub backend: String,

    /// The path to the SQLite database file.
    pub database_path: String,

    /// The directory for agent log files.
    pub log_dir: String,

    /// Created by ensure_dirs, but agent state lives in the database;
    /// agent_dir takes the data directory from its parent.
    pub state_dir: String,

    /// The prefix for terminal session names.
    pub session_prefix: String,

    /// The default number of lines to capture.
    pub default_scrollback: i64,

    /// The time to wait after launching a CLI before sending init message.
    /// Default: 2s (can be set to 0 for testing).
    pub startup_delay: Duration,

    /// Bounds each wait while typing a message into a CLI that can take its
    /// Enter for a newline (Claude): for the input box to show the typed text
    /// before Enter, and for it to empty after each Enter. Default: 3s; 0
    /// types and presses Enter without looking.
    pub submit_wait: Duration,

    /// The absolute path of the agent binary that backend hooks call to
    /// report status. Empty disables hook-based status reporting. Default:
    /// the running executable.
    pub agent_binary: String,

    /// Names this machine on the agent bus ("name@host" addressing and bus
    /// subjects). Default: $AGENT_HOST, else the host the bus identity was
    /// created for, else the system's name for this machine (default_host).
    pub host: String,

    /// Where agent sessions looks for each harness's transcripts. Unset
    /// (None) means the app's default locations that exist; a path is the
    /// only place looked; an empty string turns that harness off. A leading
    /// ~ is the home dir.
    pub claude_projects_dir: Option<String>,
    pub agy_brain_dir: Option<String>,
    pub kimi_sessions_dir: Option<String>,

    /// The g3d-termd namespace (default "agents"; never "default" or "wall").
    pub termd_namespace: String,

    /// Optional preferred display g3d-termd namespace for `agent stage`
    /// (`display_namespace` in config JSON, or `$RMUXAI_DISPLAY_NS`). Empty
    /// means auto-discover from running wall/desktop namespaces.
    pub display_namespace: String,

    /// Optional explicit paths to g3d-termd and g3d.
    pub termd_binary: String,
    pub g3d_binary: String,

    /// Fleet task & decision store settings (`"tasks": { "floors": { ... }, "checks": { ... } }`).
    pub tasks: TasksConfig,

    /// `agent run` settings (`"run": { "slots": ..., "memory_high": ..., ... }`).
    pub run: RunConfig,

    /// `agent manage` defaults (`"manage": { "stale_days": ..., "history": ..., "hosts": ..., "usage_budget": ..., "backup_keep": ... }`).
    pub manage: ManageConfig,

    /// `agent spawn` defaults (`"spawn": { "effort": ..., "models": { "<backend>": "<model>" } }`).
    pub spawn: SpawnConfig,

    /// `agent focus` defaults (`"focus": { "for_bot": ... }`).
    pub focus: FocusConfig,

    /// Global `-q` / `--quiet` default: suppress stderr hints and notices.
    pub quiet: bool,
}

/// Built-in default for `manage.stale_days` (`14` days).
pub const DEFAULT_MANAGE_STALE_DAYS: i64 = 14;
/// Built-in default for `manage.history` (`200` commands).
pub const DEFAULT_MANAGE_HISTORY: i64 = 200;
/// Valid reasoning efforts accepted by `spawn.effort` (mirrors `agent_roster::EFFORTS`).
pub const VALID_SPAWN_EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];

/// Maximum concurrency count allowed for one configured `run.slots` entry.
pub const MAX_RUN_SLOT_COUNT: usize = 64;

/// `agent run` configuration (`Config.run`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunConfig {
    /// Host-wide shared run slots (`name -> max concurrent runs`, each in `1..=64`).
    pub slots: std::collections::BTreeMap<String, usize>,
    /// Default `MemoryHigh` for job scopes (systemd size syntax, excluding `"infinity"`; `""` = 75% of RAM).
    pub memory_high: String,
    /// Default `MemoryMax` for job scopes (systemd size syntax, excluding `"infinity"`; `""` = 85% of RAM).
    pub memory_max: String,
    /// Default `MemorySwapMax` for job scopes (systemd size syntax, excluding `"infinity"`; `""` = `"0"`).
    pub memory_swap_max: String,
}

impl RunConfig {
    /// Validates every configured run slot and memory limit entry.
    pub fn validate(&self) -> anyhow::Result<()> {
        for (name, &count) in &self.slots {
            validate_run_slot_entry(name, count)?;
        }
        validate_config_memory_size("run.memory_high", &self.memory_high)?;
        validate_config_memory_size("run.memory_max", &self.memory_max)?;
        validate_config_memory_size("run.memory_swap_max", &self.memory_swap_max)?;
        if !self.memory_high.is_empty() && !self.memory_max.is_empty() {
            let high_pct = self.memory_high.ends_with('%');
            let max_pct = self.memory_max.ends_with('%');
            if high_pct == max_pct {
                // Compare with a common reference RAM when both share the same unit family.
                let ref_ram = 100u64 << 30;
                let h = parse_memory_size(&self.memory_high, ref_ram)?;
                let m = parse_memory_size(&self.memory_max, ref_ram)?;
                if h > m {
                    anyhow::bail!(
                        "run.memory_high ({}) is above run.memory_max ({})",
                        self.memory_high,
                        self.memory_max
                    );
                }
            }
        }
        Ok(())
    }

    /// Returns the configured slot count for `name`, if defined.
    pub fn slot_count(&self, name: &str) -> Option<usize> {
        self.slots.get(name).copied()
    }
}

/// `agent manage` defaults (`Config.manage`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManageConfig {
    /// Default `--stale-days` for `agent manage view` (`0` disables staleness). Default `14`.
    pub stale_days: i64,
    /// Default `--history` command count for `agent manage view` (`0` = none). Default `200`.
    pub history: i64,
    /// Default host list for `agent manage view` (empty = local + all trusted peers).
    pub hosts: Vec<String>,
    /// Default `--usage-budget` duration string (`""` = unbounded locally).
    pub usage_budget: String,
    /// Default `--keep` retention count for `agent manage backup` (`0` = keep all).
    pub backup_keep: i64,
}

impl Default for ManageConfig {
    fn default() -> Self {
        Self {
            stale_days: DEFAULT_MANAGE_STALE_DAYS,
            history: DEFAULT_MANAGE_HISTORY,
            hosts: Vec::new(),
            usage_budget: String::new(),
            backup_keep: 0,
        }
    }
}

impl ManageConfig {
    /// Validates every `manage.*` setting.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.stale_days < 0 {
            anyhow::bail!("manage.stale_days: must be >= 0 (got {})", self.stale_days);
        }
        if self.history < 0 {
            anyhow::bail!("manage.history: must be >= 0 (got {})", self.history);
        }
        if self.backup_keep < 0 {
            anyhow::bail!(
                "manage.backup_keep: must be >= 0 (got {})",
                self.backup_keep
            );
        }
        for h in &self.hosts {
            validate_config_host("manage.hosts", h)?;
        }
        validate_config_duration("manage.usage_budget", &self.usage_budget)?;
        Ok(())
    }

    /// Parses `usage_budget` into milliseconds (`0` when empty/zero).
    pub fn usage_budget_ms(&self) -> anyhow::Result<i64> {
        let Some(d) = parse_config_duration("manage.usage_budget", &self.usage_budget)? else {
            return Ok(0);
        };
        if d.is_zero() {
            Ok(0)
        } else {
            Ok(d.as_millis().max(1) as i64)
        }
    }
}

/// `agent spawn` defaults (`Config.spawn`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpawnConfig {
    /// Default reasoning effort (`low`, `medium`, `high`, `xhigh`, `max`, or `""`).
    pub effort: String,
    /// Per-backend default model (`backend -> model`).
    pub models: std::collections::BTreeMap<String, String>,
}

impl SpawnConfig {
    /// Validates `spawn.effort` and every entry in `spawn.models`.
    pub fn validate(&self) -> anyhow::Result<()> {
        validate_config_effort(&self.effort)?;
        for (backend, model) in &self.models {
            validate_config_backend_key(backend)?;
            if !model.is_empty() {
                validate_config_model(&format!("spawn.models.{backend}"), model)?;
            }
        }
        Ok(())
    }

    /// Looks up the configured default model for `backend` (case-insensitive).
    pub fn model_for(&self, backend: &str) -> Option<&str> {
        let trimmed = backend.trim();
        if trimmed.is_empty() {
            return None;
        }
        self.models
            .get(trimmed)
            .or_else(|| {
                self.models
                    .iter()
                    .find(|(k, _)| equal_fold(k, trimmed))
                    .map(|(_, v)| v)
            })
            .map(String::as_str)
            .filter(|s| !s.is_empty())
    }
}

/// `agent focus` defaults (`Config.focus`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FocusConfig {
    /// Default `--for-bot` target when setting a `--client` focus record.
    pub for_bot: String,
}

impl FocusConfig {
    /// Validates `focus.for_bot`.
    pub fn validate(&self) -> anyhow::Result<()> {
        validate_config_bot(&self.for_bot)
    }
}

/// Metadata recorded while loading `<data dir>/config.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfigMeta {
    /// Resolved path of the config file (may not exist on disk).
    pub path: String,
    /// Whether `path` existed on disk when loaded.
    pub exists: bool,
    /// Dotted keys explicitly set to non-null values by the config file.
    pub set_keys: std::collections::BTreeSet<String>,
    /// Dotted keys overridden by environment variables during load.
    pub env_keys: std::collections::BTreeSet<String>,
    /// Unknown dotted key paths ignored during parsing (surfaced as warnings).
    pub unknown_keys: Vec<String>,
}

/// Loaded [`Config`] together with its provenance and unknown-key warnings.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoadedConfig {
    pub config: Config,
    pub meta: ConfigMeta,
}

/// Parses a size in systemd's `MemoryMax=` syntax: bytes, a decimal number with
/// `K`/`M`/`G`/`T`/`P`/`E` (powers of 1024) or `B`, a percentage of `ram`
/// (`0%..=100%`), or `"infinity"` (`u64::MAX`).
pub fn parse_memory_size(s: &str, ram: u64) -> anyhow::Result<u64> {
    let bad = || {
        anyhow::anyhow!(
            "invalid size {s:?}: use bytes, a K/M/G/T suffix (24G), a percentage of RAM (80%), or infinity"
        )
    };
    if s == "infinity" {
        return Ok(u64::MAX);
    }
    if let Some(pct) = s.strip_suffix('%') {
        let p = parse_decimal(pct).ok_or_else(bad)?;
        if p > 100.0 {
            return Err(bad());
        }
        return Ok((ram as f64 * p / 100.0) as u64);
    }
    let (num, mult) = match s.chars().last() {
        Some(c @ ('K' | 'M' | 'G' | 'T' | 'P' | 'E')) => {
            let shift = 10 * (1 + "KMGTPE".find(c).unwrap_or(0) as u32);
            (&s[..s.len() - 1], 1u64 << shift)
        }
        Some('B') => (&s[..s.len() - 1], 1),
        _ => (s, 1),
    };
    if mult == 1 {
        return num.parse::<u64>().map_err(|_| bad());
    }
    let v = parse_decimal(num).ok_or_else(bad)? * mult as f64;
    if v >= u64::MAX as f64 {
        return Err(bad());
    }
    Ok(v as u64)
}

fn parse_decimal(s: &str) -> Option<f64> {
    let ok = !s.is_empty()
        && s.chars().all(|c| c.is_ascii_digit() || c == '.')
        && s.chars().filter(|&c| c == '.').count() <= 1
        && !s.starts_with('.')
        && !s.ends_with('.');
    if ok { s.parse().ok() } else { None }
}

/// Validates a `run.memory_*` size string (empty is valid and means unset/default;
/// `"infinity"` is refused in `config.json` and allowed only via CLI flags).
pub fn validate_config_memory_size(key: &str, s: &str) -> anyhow::Result<()> {
    if s.is_empty() {
        return Ok(());
    }
    if s == "infinity" {
        anyhow::bail!("{key}: \"infinity\" is only allowed via the CLI flag, not {CONFIG_FILE}");
    }
    parse_memory_size(s, 100u64 << 30).map_err(|e| anyhow::anyhow!("{key}: {e}"))?;
    Ok(())
}

/// Validates a host token stored in `config.json` (mirrors `agent_bus::validate_host`).
pub fn validate_config_host(key: &str, host: &str) -> anyhow::Result<()> {
    let ok = !host.is_empty()
        && host.len() <= 64
        && host
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !ok {
        anyhow::bail!(
            "{key}: invalid host name {}: use 1 to 64 letters, digits, '-' and '_', starting with a letter or digit",
            crate::gostd::strconv::quote(host)
        );
    }
    Ok(())
}

/// Parses a non-negative Go duration string (empty = `None`), naming `key` on error.
/// Shared by `manage.usage_budget` in `config.json` and `agent manage view --usage-budget`.
pub fn parse_config_duration(key: &str, s: &str) -> anyhow::Result<Option<Duration>> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.starts_with('-') {
        anyhow::bail!(
            "{key}: negative duration {} is not allowed",
            crate::gostd::strconv::quote(s)
        );
    }
    let d =
        crate::gostd::time::parse_duration(trimmed).map_err(|e| anyhow::anyhow!("{key}: {e}"))?;
    Ok(Some(d))
}

/// Validates a non-negative Go duration string stored in `config.json` (empty = unset).
pub fn validate_config_duration(key: &str, s: &str) -> anyhow::Result<()> {
    let _ = parse_config_duration(key, s)?;
    Ok(())
}

/// Validates `spawn.effort` (empty = unset).
pub fn validate_config_effort(effort: &str) -> anyhow::Result<()> {
    if effort.is_empty() {
        return Ok(());
    }
    if !VALID_SPAWN_EFFORTS.contains(&effort) {
        anyhow::bail!(
            "spawn.effort: invalid effort {}: use {}",
            crate::gostd::strconv::quote(effort),
            VALID_SPAWN_EFFORTS.join(", ")
        );
    }
    Ok(())
}

static CONFIG_MODEL_PATTERN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._:/@\[\]+-]{0,127}$").unwrap());

/// Validates a backend key in `spawn.models`.
pub fn validate_config_backend_key(backend: &str) -> anyhow::Result<()> {
    let ok = !backend.is_empty()
        && backend.len() <= 64
        && backend
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !ok {
        anyhow::bail!(
            "spawn.models: invalid backend name {}: use 1 to 64 bytes of [A-Za-z0-9._-]",
            crate::gostd::strconv::quote(backend)
        );
    }
    Ok(())
}

/// Validates a model string in `spawn.models.<backend>` (mirrors `agent_service::validate_model`).
pub fn validate_config_model(key: &str, model: &str) -> anyhow::Result<()> {
    if !CONFIG_MODEL_PATTERN.is_match(model) {
        anyhow::bail!(
            "{key}: invalid model {}: a model name is letters, digits and . _ : / @ [ ] + -, starting with a letter or digit",
            crate::gostd::strconv::quote(model)
        );
    }
    Ok(())
}

/// Validates `focus.for_bot` (empty = unset; mirrors `agent_wire::validate_bot`:
/// 1..=64 ASCII bytes of `[A-Za-z0-9_-]`, starting with a letter or digit).
pub fn validate_config_bot(bot: &str) -> anyhow::Result<()> {
    if bot.is_empty() {
        return Ok(());
    }
    let ok = bot.len() <= 64
        && bot
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
        && bot
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !ok {
        anyhow::bail!(
            "focus.for_bot: invalid bot name {}: use 1 to 64 letters, digits, '-' and '_', starting with a letter or digit",
            crate::gostd::strconv::quote(bot)
        );
    }
    Ok(())
}

/// Validates a `run.slots` slot name: 1..=64 ASCII bytes of `[A-Za-z0-9._-]`,
/// not starting with `.` (safe path component for `<data dir>/run-slots/<name>-<i>.lock`).
pub fn validate_run_slot_name(name: &str) -> anyhow::Result<()> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !ok {
        anyhow::bail!(
            "invalid run slot name {}: use 1 to 64 bytes of [A-Za-z0-9._-], not starting with '.'",
            crate::gostd::strconv::quote(name)
        );
    }
    Ok(())
}

/// Validates one `run.slots` entry (`name -> count`).
pub fn validate_run_slot_entry(name: &str, count: usize) -> anyhow::Result<()> {
    validate_run_slot_name(name)?;
    if count == 0 || count > MAX_RUN_SLOT_COUNT {
        anyhow::bail!(
            "run.slots.{name}: slot count must be between 1 and {MAX_RUN_SLOT_COUNT} (got {count})"
        );
    }
    Ok(())
}

/// One registered promoted check entry in `Config.tasks.checks` (`source -> check`).
///
/// In JSON, accepts either a promoted script name (`"rmuxai-check"`) or an object
/// (`{"name": "rmuxai-check", "sha256": "<64-hex>"}`, with `sha256` optional).
/// When `sha256` is set, every host that runs the check must promote the same
/// script content so the reported sha256 matches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskCheckConfig {
    /// Promoted script name (from `<data dir>/scripts/<name>`).
    pub name: String,
    /// Optional lowercase 64-hex SHA-256 pinning the promoted script content.
    /// Empty means name-only matching.
    pub sha256: String,
}

impl TaskCheckConfig {
    /// Name-only registered check entry (no content hash pin).
    pub fn by_name(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            sha256: String::new(),
        }
    }

    /// Name + 64-hex SHA-256 pinned registered check entry.
    pub fn pinned(name: impl Into<String>, sha256: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            sha256: sha256.into(),
        }
    }
}

/// Fleet task & decision store configuration (`Config.tasks`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TasksConfig {
    /// Store-configured minimum `needs` floor per decision kind.
    /// Defaults to `"relay"` for every kind (`design`, `install`, `push`, `delete`).
    pub floors: TaskFloorsConfig,
    /// Registered promoted check script per source (`source -> name or {name, sha256}`).
    /// Defaults to empty; a source with no entry cannot move `review -> green` from a check.
    pub checks: std::collections::BTreeMap<String, TaskCheckConfig>,
}

impl TasksConfig {
    /// Validates both `floors` and `checks`.
    pub fn validate(&self) -> anyhow::Result<()> {
        self.floors.validate()?;
        for (source, check) in &self.checks {
            validate_task_check_entry(source, check)?;
        }
        Ok(())
    }

    /// Returns the registered promoted check config for `source`, if any.
    pub fn check_for_source(&self, source: &str) -> Option<&TaskCheckConfig> {
        let trimmed = source.trim();
        if trimmed.is_empty() {
            return None;
        }
        self.checks.get(trimmed).or_else(|| {
            self.checks
                .iter()
                .find(|(k, _)| equal_fold(k, trimmed))
                .map(|(_, v)| v)
        })
    }
}

/// Validates one `tasks.checks` entry (`source -> name or {name, sha256}`).
pub fn validate_task_check_entry(source: &str, check: &TaskCheckConfig) -> anyhow::Result<()> {
    let source_trimmed = source.trim();
    if source_trimmed.is_empty() || source.chars().any(|c| c.is_control()) {
        anyhow::bail!(
            "tasks.checks: invalid source name {}",
            crate::gostd::strconv::quote(source)
        );
    }
    let valid_script = !check.name.is_empty()
        && !check.name.starts_with('.')
        && check
            .name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if !valid_script {
        anyhow::bail!(
            "tasks.checks.{source_trimmed}: invalid promoted script name {}: use letters, digits, '.', '_' and '-', not starting with '.'",
            crate::gostd::strconv::quote(&check.name)
        );
    }
    if !check.sha256.is_empty() {
        let sha = check.sha256.trim();
        if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            anyhow::bail!(
                "tasks.checks.{source_trimmed}.sha256: invalid sha256 {}: expected 64 hex characters",
                crate::gostd::strconv::quote(&check.sha256)
            );
        }
    }
    Ok(())
}

/// Minimum `needs` floor for each decision kind (`design`, `install`, `push`, `delete`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskFloorsConfig {
    pub design: String,
    pub install: String,
    pub push: String,
    pub delete: String,
}

impl Default for TaskFloorsConfig {
    fn default() -> Self {
        Self {
            design: "relay".to_string(),
            install: "relay".to_string(),
            push: "relay".to_string(),
            delete: "relay".to_string(),
        }
    }
}

impl TaskFloorsConfig {
    /// Validates every configured floor. Accepts `"relay"` and `"person"`;
    /// refuses `"signed"` while no signing is configured.
    pub fn validate(&self) -> anyhow::Result<()> {
        for (kind, value) in [
            ("design", self.design.as_str()),
            ("install", self.install.as_str()),
            ("push", self.push.as_str()),
            ("delete", self.delete.as_str()),
        ] {
            validate_task_floor(kind, value)?;
        }
        Ok(())
    }
}

/// Checks one configured decision floor value (`"relay"` or `"person"`).
pub fn validate_task_floor(kind: &str, value: &str) -> anyhow::Result<()> {
    match value {
        "relay" | "person" => Ok(()),
        "signed" => anyhow::bail!(
            "tasks.floors.{kind}: \"signed\" cannot be used because no signing is configured"
        ),
        other => anyhow::bail!(
            "tasks.floors.{kind}: invalid floor {}: expected \"relay\" or \"person\"",
            crate::gostd::strconv::quote(other)
        ),
    }
}

/// Maximum length, in Unicode scalar values, of text staged by `agent stage`.
pub const MAX_STAGE_TEXT_CHARS: usize = 4096;

/// The termd namespace rmuxai uses when none is configured: isolated from
/// interactive ("default") and wall ("wall") terminals. Go's
/// `termd.DefaultNamespace`, defined here because agent-base depends on no
/// other crate; agent-termd reuses it.
pub const DEFAULT_TERMD_NAMESPACE: &str = "agents";

/// The default startup_delay.
pub const DEFAULT_STARTUP_DELAY: Duration = Duration::from_secs(2);

/// The default submit_wait.
pub const DEFAULT_SUBMIT_WAIT: Duration = Duration::from_secs(3);

/// The name of the data directory.
pub const STORAGE_DIR_NAME: &str = ".rmuxai";

/// Go's `termdwire.ValidateName`: `s` must be 1 to 64 bytes of
/// [A-Za-z0-9._-]. `what` names it in the error ("termd namespace").
pub fn validate_termd_name(what: &str, s: &str) -> anyhow::Result<()> {
    let ok = !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-');
    if !ok {
        anyhow::bail!(
            "{what} {} must be 1 to 64 bytes of [A-Za-z0-9._-]",
            crate::gostd::strconv::quote(s)
        );
    }
    Ok(())
}

/// Go's `termd.ValidateNamespace`: a valid name, and not "default" or
/// "wall", which interactive and wall sessions use.
pub fn validate_termd_namespace(ns: &str) -> anyhow::Result<()> {
    validate_termd_name("termd namespace", ns)?;
    if ns == "default" || ns == "wall" {
        anyhow::bail!(
            "termd namespace {} is reserved for interactive and wall sessions; use a dedicated namespace such as {}",
            crate::gostd::strconv::quote(ns),
            crate::gostd::strconv::quote(DEFAULT_TERMD_NAMESPACE)
        );
    }
    Ok(())
}

/// Characters that make text display differently from what it is: bidi embeddings,
/// overrides, isolates and marks (which reorder what the screen shows), zero-width spaces and
/// joiners, the word joiner and BOM (invisible), and the line and paragraph separators (which
/// some terminals draw as a break). A person approves a staged command by what they see, so
/// none may be in it.
fn is_display_deceptive(c: char) -> bool {
    matches!(
        c,
        '\u{061C}'
            | '\u{200B}'..='\u{200F}'
            | '\u{2028}'..='\u{202E}'
            | '\u{2060}'
            | '\u{2066}'..='\u{2069}'
            | '\u{FEFF}'
    )
}

/// Checks text passed to `agent stage` (both CLI and RPC): non-empty, at most
/// [`MAX_STAGE_TEXT_CHARS`] characters, free of control characters (`\n`,
/// `\r`, `\t`, ESC, Ctrl-C, NUL, etc.) so literal `INPUT` bytes can never
/// submit a line, trigger completion, or inject escapes/signals, and free of
/// characters that would show the person something other than what runs.
pub fn validate_stage_text(text: &str) -> anyhow::Result<()> {
    if text.is_empty() {
        anyhow::bail!("nothing to stage: the command text is empty");
    }
    let count = text.chars().count();
    if count > MAX_STAGE_TEXT_CHARS {
        anyhow::bail!(
            "staged text is {count} characters, exceeding the {MAX_STAGE_TEXT_CHARS}-character limit"
        );
    }
    if let Some(c) = text.chars().find(|c| c.is_control()) {
        if c == '\n' || c == '\r' {
            anyhow::bail!(
                "staged text must be a single line (got newline): staging leaves Enter to the person; join commands with && or ;"
            );
        }
        if c == '\t' {
            anyhow::bail!(
                "staged text cannot contain tab characters (tabs trigger shell completion); use spaces"
            );
        }
        anyhow::bail!(
            "staged text cannot contain control characters (got U+{:04X})",
            c as u32
        );
    }
    if let Some(c) = text.chars().find(|&c| is_display_deceptive(c)) {
        anyhow::bail!(
            "staged text cannot contain U+{:04X}: it would show the person something other than what runs (bidi, zero-width and line-separator characters are refused)",
            c as u32
        );
    }
    Ok(())
}

// get_storage_dir returns the base directory for all rmuxai data: next to
// the binary, so the tool keeps nothing in ~/, or in the working directory if
// the binary's path is unknown.
fn get_storage_dir() -> String {
    let exe = agent_binary_path();
    if !exe.is_empty() {
        return filepath::join(&[filepath::dir(&exe).as_str(), STORAGE_DIR_NAME]);
    }
    STORAGE_DIR_NAME.to_string()
}

fn getenv(key: &str) -> String {
    std::env::var(key).unwrap_or_default()
}

// read_trimmed reads a file and trims it, or "" if it can't be read.
fn read_trimmed(path: &str) -> Option<String> {
    let b = std::fs::read(path).ok()?;
    Some(String::from_utf8_lossy(&b).trim().to_string())
}

// default_host returns $AGENT_HOST if set, else the host name the bus
// identity in bus_dir was created for, else system_host's: this machine's
// name on the bus stays the one its peers trust, whatever the network later
// calls it (macOS renames itself "Mac" on some networks).
fn default_host(bus_dir: &str) -> String {
    let host = getenv("AGENT_HOST");
    if !host.is_empty() {
        return current_host(bus_dir, &host);
    }
    // The identity's own record (natsbus's hostNameFile): written by agent
    // bus init, and checked against the host on every load.
    if let Some(host) = read_trimmed(&filepath::join(&[bus_dir, "host"]))
        && !host.is_empty()
    {
        return host;
    }
    system_host()
}

// Go's strings.EqualFold for host names.
fn equal_fold(a: &str, b: &str) -> bool {
    a.chars()
        .flat_map(char::to_lowercase)
        .eq(b.chars().flat_map(char::to_lowercase))
}

// current_host returns host, or the bus identity's name if host is one the
// identity had before (natsbus's host.previous, written by agent bus
// rename): agents spawned before a rename keep the old name in AGENT_HOST,
// and a config file may still name it.
fn current_host(bus_dir: &str, host: &str) -> String {
    let Ok(data) = std::fs::read(filepath::join(&[bus_dir, "host.previous"])) else {
        return host.to_string();
    };
    let data = String::from_utf8_lossy(&data);
    for line in data.split('\n') {
        if equal_fold(line.trim(), host)
            && let Some(name) = read_trimmed(&filepath::join(&[bus_dir, "host"]))
            && !name.is_empty()
        {
            return name;
        }
    }
    host.to_string()
}

static HOST_UNSAFE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[^A-Za-z0-9_-]").unwrap());

// system_host returns this machine's name with characters that can't appear
// in a bus subject token replaced, e.g. "Studio-Mac.local" -> "Studio-Mac":
// on macOS the LocalHostName set in Sharing settings, which the network
// doesn't change, else the short hostname, else "localhost".
fn system_host() -> String {
    let mut name = local_host_name();
    if name.is_empty()
        && let Ok(h) = os::hostname()
    {
        name = h;
    }
    let name = name.split('.').next().unwrap_or("");
    if name.is_empty() {
        return "localhost".to_string();
    }
    HOST_UNSAFE.replace_all(name, "-").into_owned()
}

/// The resolved path of the running executable, or "".
pub fn agent_binary_path() -> String {
    let Ok(exe) = os::executable() else {
        return String::new();
    };
    filepath::eval_symlinks(&exe).unwrap_or(exe)
}

/// Built-in default [`Config`] without applying environment variable overrides
/// (`AGENT_HOST`, `RMUXAI_TERMD_NS`, `RMUXAI_DISPLAY_NS`, `G3D_TERMD_BIN`,
/// `G3D_BIN`). Used by `agent config` so the `DEFAULT` column reflects static
/// defaults rather than ambient environment variables.
pub fn static_default_config() -> Config {
    let base_dir = get_storage_dir();
    let bus_dir = filepath::join(&[base_dir.as_str(), "bus"]);
    let host = read_trimmed(&filepath::join(&[bus_dir.as_str(), "host"]))
        .filter(|h| !h.is_empty())
        .unwrap_or_else(system_host);
    Config {
        backend: String::new(),
        database_path: filepath::join(&[base_dir.as_str(), "rmuxai.db"]),
        log_dir: filepath::join(&[base_dir.as_str(), "logs"]),
        state_dir: filepath::join(&[base_dir.as_str(), "state"]),
        session_prefix: "agent-".to_string(),
        default_scrollback: 500,
        startup_delay: DEFAULT_STARTUP_DELAY,
        submit_wait: DEFAULT_SUBMIT_WAIT,
        agent_binary: agent_binary_path(),
        host,
        termd_namespace: DEFAULT_TERMD_NAMESPACE.to_string(),
        ..Default::default()
    }
}

/// A Config with sensible defaults. Backend is intentionally empty: it must
/// be explicitly provided. Storage is relative to the binary location for
/// portability.
pub fn default_config() -> Config {
    let base_dir = get_storage_dir();
    let mut cfg = Config {
        backend: String::new(), // Must be explicitly set
        database_path: filepath::join(&[base_dir.as_str(), "rmuxai.db"]),
        log_dir: filepath::join(&[base_dir.as_str(), "logs"]),
        state_dir: filepath::join(&[base_dir.as_str(), "state"]),
        session_prefix: "agent-".to_string(),
        default_scrollback: 500,
        startup_delay: DEFAULT_STARTUP_DELAY,
        submit_wait: DEFAULT_SUBMIT_WAIT,
        agent_binary: agent_binary_path(),
        host: default_host(&filepath::join(&[base_dir.as_str(), "bus"])),
        termd_namespace: DEFAULT_TERMD_NAMESPACE.to_string(),
        ..Default::default()
    };
    cfg.apply_termd_env();
    cfg
}

/// Name of the optional host config file inside `<data dir>`.
pub const CONFIG_FILE: &str = "config.json";

/// Path to `<data dir>/config.json`.
pub fn data_dir_config_path(data_dir: &str) -> String {
    filepath::join(&[data_dir, CONFIG_FILE])
}

/// Loads default configuration, overlaying `<data dir>/config.json` if present.
/// Missing `config.json` returns [`default_config`]; an unreadable or invalid
/// `config.json` returns an error.
pub fn load_default_config() -> anyhow::Result<Config> {
    Ok(load_default_config_with_meta()?.config)
}

/// Like [`load_default_config`], returning provenance and unknown-key warnings.
pub fn load_default_config_with_meta() -> anyhow::Result<LoadedConfig> {
    let base_dir = get_storage_dir();
    load_from_data_dir_with_meta(&base_dir)
}

/// Loads default configuration overlaid with `<data_dir>/config.json` if present,
/// returning provenance (`ConfigMeta`) and unknown-key warnings.
pub fn load_from_data_dir_with_meta(data_dir: &str) -> anyhow::Result<LoadedConfig> {
    let path = data_dir_config_path(data_dir);
    match std::fs::metadata(&path) {
        Ok(_) => load_from_file_with_meta(&path).with_context(|| format!("loading {path}")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let mut cfg = default_config();
            let mut meta = ConfigMeta {
                path,
                exists: false,
                ..Default::default()
            };
            cfg.apply_termd_env_meta(&mut meta.env_keys);
            if !getenv("AGENT_HOST").is_empty() {
                meta.env_keys.insert("host".to_string());
            }
            Ok(LoadedConfig { config: cfg, meta })
        }
        Err(e) => Err(e).with_context(|| format!("stating {path}")),
    }
}

/// Loads configuration from a JSON file, over the defaults.
pub fn load_from_file(path: &str) -> anyhow::Result<Config> {
    Ok(load_from_file_with_meta(path)?.config)
}

/// Like [`load_from_file`], returning [`ConfigMeta`] with explicitly set keys,
/// environment overrides, and any unknown keys encountered.
pub fn load_from_file_with_meta(path: &str) -> anyhow::Result<LoadedConfig> {
    let data = os::read_file(path).context("reading config file")?;

    let mut cfg = default_config();
    cfg.termd_namespace = DEFAULT_TERMD_NAMESPACE.to_string();
    cfg.display_namespace = String::new();
    cfg.termd_binary = String::new();
    cfg.g3d_binary = String::new();

    let mut meta = ConfigMeta {
        path: path.to_string(),
        exists: true,
        ..Default::default()
    };
    let host_set = cfg
        .unmarshal_json_with_meta(&data, Some(&mut meta))
        .context("parsing config file")?;
    // A database_path elsewhere has its own bus dir, unless the file names
    // host itself.
    if !host_set {
        cfg.host = default_host(&cfg.bus_dir());
        if !getenv("AGENT_HOST").is_empty() {
            meta.env_keys.insert("host".to_string());
        }
    } else if !cfg.host.is_empty() {
        cfg.host = current_host(&cfg.bus_dir(), &cfg.host);
    }
    cfg.apply_termd_env_meta(&mut meta.env_keys);

    Ok(LoadedConfig { config: cfg, meta })
}

// The fields as Go's encoding/json sees them, by json tag.
const FIELDS: &[&str] = &[
    "backend",
    "database_path",
    "log_dir",
    "state_dir",
    "session_prefix",
    "default_scrollback",
    "startup_delay",
    "submit_wait",
    "agent_binary",
    "host",
    "claude_projects_dir",
    "agy_brain_dir",
    "kimi_sessions_dir",
    "termd_namespace",
    "display_namespace",
    "termd_binary",
    "g3d_binary",
    "tasks",
    "run",
    "manage",
    "spawn",
    "focus",
    "quiet",
];

impl Config {
    /// Go's `json.Unmarshal(data, cfg)`: the fields `data` names are set,
    /// the rest keep their values. Keys match the json tags exactly, else
    /// ignoring case, as Go matches them; unknown keys are ignored; null
    /// leaves a field as it is (and unsets an Option). It returns whether
    /// `data` set "host" to a string.
    pub fn unmarshal_json(&mut self, data: &[u8]) -> anyhow::Result<bool> {
        self.unmarshal_json_with_meta(data, None)
    }

    /// Like [`Self::unmarshal_json`], optionally recording set keys and
    /// unknown dotted key paths in `meta`.
    pub fn unmarshal_json_with_meta(
        &mut self,
        data: &[u8],
        mut meta: Option<&mut ConfigMeta>,
    ) -> anyhow::Result<bool> {
        let v: Value = serde_json::from_slice(data).map_err(json_syntax_error)?;
        let obj = match v {
            Value::Null => return Ok(false),
            Value::Object(obj) => obj,
            other => anyhow::bail!(
                "json: cannot unmarshal {} into Go value of type config.Config",
                json_kind(&other)
            ),
        };
        let mut host_set = false;
        let mut first_err: Option<anyhow::Error> = None;
        for (key, value) in &obj {
            let field = FIELDS
                .iter()
                .find(|f| **f == key)
                .or_else(|| FIELDS.iter().find(|f| equal_fold(f, key)));
            let Some(&field) = field else {
                if let Some(m) = meta.as_deref_mut() {
                    m.unknown_keys.push(key.clone());
                }
                continue;
            };
            if let Err(e) = self.set_field(field, value, meta.as_deref_mut()) {
                first_err.get_or_insert(e);
                continue;
            }
            if field == "host" {
                host_set = !value.is_null();
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(host_set),
        }
    }

    fn set_field(
        &mut self,
        field: &str,
        value: &Value,
        mut meta: Option<&mut ConfigMeta>,
    ) -> anyhow::Result<()> {
        let type_err = |go_type: &str| {
            anyhow::anyhow!(
                "json: cannot unmarshal {} into Go struct field Config.{field} of type {go_type}",
                json_kind(value)
            )
        };
        let mut record = |k: &str| {
            if let Some(m) = meta.as_deref_mut() {
                m.set_keys.insert(k.to_string());
            }
        };
        match field {
            "backend" | "database_path" | "log_dir" | "state_dir" | "session_prefix"
            | "agent_binary" | "host" | "termd_namespace" | "display_namespace"
            | "termd_binary" | "g3d_binary" => {
                let s = match value {
                    Value::Null => return Ok(()),
                    Value::String(s) => s.clone(),
                    _ => return Err(type_err("string")),
                };
                match field {
                    "backend" => self.backend = s,
                    "database_path" => self.database_path = s,
                    "log_dir" => self.log_dir = s,
                    "state_dir" => self.state_dir = s,
                    "session_prefix" => self.session_prefix = s,
                    "agent_binary" => self.agent_binary = s,
                    "host" => self.host = s,
                    "termd_namespace" => self.termd_namespace = s,
                    "display_namespace" => self.display_namespace = s,
                    "termd_binary" => self.termd_binary = s,
                    "g3d_binary" => self.g3d_binary = s,
                    _ => {}
                }
                record(field);
                Ok(())
            }
            "claude_projects_dir" | "agy_brain_dir" | "kimi_sessions_dir" => {
                let opt = match value {
                    Value::Null => None,
                    Value::String(s) => Some(s.clone()),
                    _ => return Err(type_err("string")),
                };
                match field {
                    "claude_projects_dir" => self.claude_projects_dir = opt,
                    "agy_brain_dir" => self.agy_brain_dir = opt,
                    "kimi_sessions_dir" => self.kimi_sessions_dir = opt,
                    _ => {}
                }
                if !value.is_null() {
                    record(field);
                }
                Ok(())
            }
            "default_scrollback" | "startup_delay" | "submit_wait" => {
                let go_type = if field == "default_scrollback" {
                    "int"
                } else {
                    "time.Duration"
                };
                let n = match value {
                    Value::Null => return Ok(()),
                    Value::Number(n) => n.as_i64().ok_or_else(|| type_err(go_type))?,
                    _ => return Err(type_err(go_type)),
                };
                match field {
                    "default_scrollback" => self.default_scrollback = n,
                    "startup_delay" => self.startup_delay = Duration::from_nanos(n.max(0) as u64),
                    "submit_wait" => self.submit_wait = Duration::from_nanos(n.max(0) as u64),
                    _ => {}
                }
                record(field);
                Ok(())
            }
            "quiet" => match value {
                Value::Null => Ok(()),
                Value::Bool(b) => {
                    self.quiet = *b;
                    record("quiet");
                    Ok(())
                }
                _ => anyhow::bail!("quiet: expected boolean (got {})", json_kind(value)),
            },
            "tasks" => self.set_tasks_field(value, meta),
            "run" => self.set_run_field(value, meta),
            "manage" => self.set_manage_field(value, meta),
            "spawn" => self.set_spawn_field(value, meta),
            "focus" => self.set_focus_field(value, meta),
            _ => Ok(()),
        }
    }

    fn set_tasks_field(
        &mut self,
        value: &Value,
        mut meta: Option<&mut ConfigMeta>,
    ) -> anyhow::Result<()> {
        let obj = match value {
            Value::Null => return Ok(()),
            Value::Object(o) => o,
            _ => anyhow::bail!(
                "json: cannot unmarshal {} into Go struct field Config.tasks of type config.TasksConfig",
                json_kind(value)
            ),
        };
        for (k, v) in obj {
            if equal_fold(k, "checks") {
                let checks = match v {
                    Value::Null => continue,
                    Value::Object(m) => m,
                    _ => anyhow::bail!(
                        "json: cannot unmarshal {} into Go struct field TasksConfig.checks of type map[string]config.TaskCheckConfig",
                        json_kind(v)
                    ),
                };
                for (source, script_val) in checks {
                    match script_val {
                        Value::Null => {
                            self.tasks.checks.remove(source);
                        }
                        Value::String(name) => {
                            let entry = TaskCheckConfig::by_name(name);
                            validate_task_check_entry(source, &entry)?;
                            self.tasks.checks.insert(source.clone(), entry);
                            if let Some(m) = meta.as_deref_mut() {
                                m.set_keys.insert(format!("tasks.checks.{source}"));
                            }
                        }
                        Value::Object(map) => {
                            let mut name = String::new();
                            let mut sha256 = String::new();
                            for (fk, fv) in map {
                                if equal_fold(fk, "name") {
                                    match fv {
                                        Value::Null => name.clear(),
                                        Value::String(s) => name = s.clone(),
                                        _ => anyhow::bail!(
                                            "json: cannot unmarshal {} into Go struct field TaskCheckConfig.name of type string",
                                            json_kind(fv)
                                        ),
                                    }
                                } else if equal_fold(fk, "sha256") {
                                    match fv {
                                        Value::Null => sha256.clear(),
                                        Value::String(s) => sha256 = s.trim().to_ascii_lowercase(),
                                        _ => anyhow::bail!(
                                            "json: cannot unmarshal {} into Go struct field TaskCheckConfig.sha256 of type string",
                                            json_kind(fv)
                                        ),
                                    }
                                } else {
                                    anyhow::bail!(
                                        "tasks.checks.{source}: unknown field {} (expected \"name\" and optional \"sha256\")",
                                        crate::gostd::strconv::quote(fk)
                                    );
                                }
                            }
                            let entry = TaskCheckConfig::pinned(name, sha256);
                            validate_task_check_entry(source, &entry)?;
                            self.tasks.checks.insert(source.clone(), entry);
                            if let Some(m) = meta.as_deref_mut() {
                                m.set_keys.insert(format!("tasks.checks.{source}"));
                            }
                        }
                        _ => anyhow::bail!(
                            "json: cannot unmarshal {} into Go struct field TasksConfig.checks.{source} of type string or object",
                            json_kind(script_val)
                        ),
                    }
                }
                continue;
            }
            if !equal_fold(k, "floors") {
                if let Some(m) = meta.as_deref_mut() {
                    m.unknown_keys.push(format!("tasks.{k}"));
                }
                continue;
            }
            let floors = match v {
                Value::Null => continue,
                Value::Object(f) => f,
                _ => anyhow::bail!(
                    "json: cannot unmarshal {} into Go struct field TasksConfig.floors of type config.TaskFloorsConfig",
                    json_kind(v)
                ),
            };
            for (fk, fv) in floors {
                let Some(kind) = ["design", "install", "push", "delete"]
                    .into_iter()
                    .find(|c| equal_fold(c, fk))
                else {
                    if let Some(m) = meta.as_deref_mut() {
                        m.unknown_keys.push(format!("tasks.floors.{fk}"));
                    }
                    continue;
                };
                match fv {
                    Value::Null => continue,
                    Value::String(s) => {
                        validate_task_floor(kind, s)?;
                        match kind {
                            "design" => self.tasks.floors.design = s.clone(),
                            "install" => self.tasks.floors.install = s.clone(),
                            "push" => self.tasks.floors.push = s.clone(),
                            "delete" => self.tasks.floors.delete = s.clone(),
                            _ => {}
                        }
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert(format!("tasks.floors.{kind}"));
                        }
                    }
                    _ => anyhow::bail!(
                        "json: cannot unmarshal {} into Go struct field TaskFloorsConfig.{kind} of type string",
                        json_kind(fv)
                    ),
                }
            }
        }
        Ok(())
    }

    fn set_run_field(
        &mut self,
        value: &Value,
        mut meta: Option<&mut ConfigMeta>,
    ) -> anyhow::Result<()> {
        let obj = match value {
            Value::Null => return Ok(()),
            Value::Object(o) => o,
            _ => anyhow::bail!(
                "json: cannot unmarshal {} into Go struct field Config.run of type config.RunConfig",
                json_kind(value)
            ),
        };
        for (k, v) in obj {
            if equal_fold(k, "slots") {
                let slots = match v {
                    Value::Null => continue,
                    Value::Object(m) => m,
                    _ => anyhow::bail!(
                        "json: cannot unmarshal {} into Go struct field RunConfig.slots of type map[string]int",
                        json_kind(v)
                    ),
                };
                for (name, count_val) in slots {
                    match count_val {
                        Value::Null => {
                            self.run.slots.remove(name);
                        }
                        Value::Number(n) => {
                            let Some(raw) = n.as_i64() else {
                                anyhow::bail!(
                                    "run.slots.{name}: slot count must be an integer between 1 and {MAX_RUN_SLOT_COUNT}"
                                );
                            };
                            if raw <= 0 || raw > MAX_RUN_SLOT_COUNT as i64 {
                                anyhow::bail!(
                                    "run.slots.{name}: slot count must be between 1 and {MAX_RUN_SLOT_COUNT} (got {raw})"
                                );
                            }
                            let count = raw as usize;
                            validate_run_slot_entry(name, count)?;
                            self.run.slots.insert(name.clone(), count);
                            if let Some(m) = meta.as_deref_mut() {
                                m.set_keys.insert(format!("run.slots.{name}"));
                            }
                        }
                        _ => anyhow::bail!(
                            "json: cannot unmarshal {} into Go struct field RunConfig.slots.{name} of type int",
                            json_kind(count_val)
                        ),
                    }
                }
            } else if equal_fold(k, "memory_high") {
                match v {
                    Value::Null => {}
                    Value::String(s) => {
                        validate_config_memory_size("run.memory_high", s)?;
                        self.run.memory_high = s.clone();
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("run.memory_high".to_string());
                        }
                    }
                    _ => anyhow::bail!("run.memory_high: expected string (got {})", json_kind(v)),
                }
            } else if equal_fold(k, "memory_max") {
                match v {
                    Value::Null => {}
                    Value::String(s) => {
                        validate_config_memory_size("run.memory_max", s)?;
                        self.run.memory_max = s.clone();
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("run.memory_max".to_string());
                        }
                    }
                    _ => anyhow::bail!("run.memory_max: expected string (got {})", json_kind(v)),
                }
            } else if equal_fold(k, "memory_swap_max") {
                match v {
                    Value::Null => {}
                    Value::String(s) => {
                        validate_config_memory_size("run.memory_swap_max", s)?;
                        self.run.memory_swap_max = s.clone();
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("run.memory_swap_max".to_string());
                        }
                    }
                    _ => anyhow::bail!(
                        "run.memory_swap_max: expected string (got {})",
                        json_kind(v)
                    ),
                }
            } else if let Some(m) = meta.as_deref_mut() {
                m.unknown_keys.push(format!("run.{k}"));
            }
        }
        self.run.validate()?;
        Ok(())
    }

    fn set_manage_field(
        &mut self,
        value: &Value,
        mut meta: Option<&mut ConfigMeta>,
    ) -> anyhow::Result<()> {
        let obj = match value {
            Value::Null => return Ok(()),
            Value::Object(o) => o,
            _ => anyhow::bail!("manage: expected object (got {})", json_kind(value)),
        };
        for (k, v) in obj {
            if equal_fold(k, "stale_days") {
                match v {
                    Value::Null => {}
                    Value::Number(n) => {
                        let Some(raw) = n.as_i64() else {
                            anyhow::bail!("manage.stale_days: expected non-negative integer");
                        };
                        if raw < 0 {
                            anyhow::bail!("manage.stale_days: must be >= 0 (got {raw})");
                        }
                        self.manage.stale_days = raw;
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("manage.stale_days".to_string());
                        }
                    }
                    _ => {
                        anyhow::bail!("manage.stale_days: expected integer (got {})", json_kind(v))
                    }
                }
            } else if equal_fold(k, "history") {
                match v {
                    Value::Null => {}
                    Value::Number(n) => {
                        let Some(raw) = n.as_i64() else {
                            anyhow::bail!("manage.history: expected non-negative integer");
                        };
                        if raw < 0 {
                            anyhow::bail!("manage.history: must be >= 0 (got {raw})");
                        }
                        self.manage.history = raw;
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("manage.history".to_string());
                        }
                    }
                    _ => anyhow::bail!("manage.history: expected integer (got {})", json_kind(v)),
                }
            } else if equal_fold(k, "hosts") {
                match v {
                    Value::Null => {}
                    Value::Array(arr) => {
                        let mut hosts = Vec::with_capacity(arr.len());
                        for item in arr {
                            let Value::String(s) = item else {
                                anyhow::bail!(
                                    "manage.hosts: expected array of strings (got element {})",
                                    json_kind(item)
                                );
                            };
                            let trimmed = s.trim();
                            validate_config_host("manage.hosts", trimmed)?;
                            hosts.push(trimmed.to_string());
                        }
                        self.manage.hosts = hosts;
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("manage.hosts".to_string());
                        }
                    }
                    _ => anyhow::bail!(
                        "manage.hosts: expected array of strings (got {})",
                        json_kind(v)
                    ),
                }
            } else if equal_fold(k, "usage_budget") {
                match v {
                    Value::Null => {}
                    Value::String(s) => {
                        validate_config_duration("manage.usage_budget", s)?;
                        self.manage.usage_budget = s.trim().to_string();
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("manage.usage_budget".to_string());
                        }
                    }
                    _ => anyhow::bail!(
                        "manage.usage_budget: expected duration string (got {})",
                        json_kind(v)
                    ),
                }
            } else if equal_fold(k, "backup_keep") {
                match v {
                    Value::Null => {}
                    Value::Number(n) => {
                        let Some(raw) = n.as_i64() else {
                            anyhow::bail!("manage.backup_keep: expected non-negative integer");
                        };
                        if raw < 0 {
                            anyhow::bail!("manage.backup_keep: must be >= 0 (got {raw})");
                        }
                        self.manage.backup_keep = raw;
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("manage.backup_keep".to_string());
                        }
                    }
                    _ => anyhow::bail!(
                        "manage.backup_keep: expected integer (got {})",
                        json_kind(v)
                    ),
                }
            } else if let Some(m) = meta.as_deref_mut() {
                m.unknown_keys.push(format!("manage.{k}"));
            }
        }
        self.manage.validate()?;
        Ok(())
    }

    fn set_spawn_field(
        &mut self,
        value: &Value,
        mut meta: Option<&mut ConfigMeta>,
    ) -> anyhow::Result<()> {
        let obj = match value {
            Value::Null => return Ok(()),
            Value::Object(o) => o,
            _ => anyhow::bail!("spawn: expected object (got {})", json_kind(value)),
        };
        for (k, v) in obj {
            if equal_fold(k, "effort") {
                match v {
                    Value::Null => {}
                    Value::String(s) => {
                        let trimmed = s.trim();
                        validate_config_effort(trimmed)?;
                        self.spawn.effort = trimmed.to_string();
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("spawn.effort".to_string());
                        }
                    }
                    _ => anyhow::bail!("spawn.effort: expected string (got {})", json_kind(v)),
                }
            } else if equal_fold(k, "models") {
                let models = match v {
                    Value::Null => continue,
                    Value::Object(m) => m,
                    _ => anyhow::bail!("spawn.models: expected object (got {})", json_kind(v)),
                };
                for (backend, model_val) in models {
                    validate_config_backend_key(backend)?;
                    let norm_backend = backend.to_ascii_lowercase();
                    match model_val {
                        Value::Null => {
                            self.spawn
                                .models
                                .retain(|k, _| !equal_fold(k, &norm_backend));
                        }
                        Value::String(s) => {
                            let trimmed = s.trim();
                            if !trimmed.is_empty() {
                                validate_config_model(
                                    &format!("spawn.models.{norm_backend}"),
                                    trimmed,
                                )?;
                            }
                            self.spawn
                                .models
                                .retain(|k, _| !equal_fold(k, &norm_backend));
                            self.spawn
                                .models
                                .insert(norm_backend.clone(), trimmed.to_string());
                            if let Some(m) = meta.as_deref_mut() {
                                m.set_keys.insert(format!("spawn.models.{norm_backend}"));
                            }
                        }
                        _ => anyhow::bail!(
                            "spawn.models.{norm_backend}: expected string (got {})",
                            json_kind(model_val)
                        ),
                    }
                }
            } else if let Some(m) = meta.as_deref_mut() {
                m.unknown_keys.push(format!("spawn.{k}"));
            }
        }
        self.spawn.validate()?;
        Ok(())
    }

    fn set_focus_field(
        &mut self,
        value: &Value,
        mut meta: Option<&mut ConfigMeta>,
    ) -> anyhow::Result<()> {
        let obj = match value {
            Value::Null => return Ok(()),
            Value::Object(o) => o,
            _ => anyhow::bail!("focus: expected object (got {})", json_kind(value)),
        };
        for (k, v) in obj {
            if equal_fold(k, "for_bot") {
                match v {
                    Value::Null => {}
                    Value::String(s) => {
                        let trimmed = s.trim();
                        validate_config_bot(trimmed)?;
                        self.focus.for_bot = trimmed.to_string();
                        if let Some(m) = meta.as_deref_mut() {
                            m.set_keys.insert("focus.for_bot".to_string());
                        }
                    }
                    _ => anyhow::bail!("focus.for_bot: expected string (got {})", json_kind(v)),
                }
            } else if let Some(m) = meta.as_deref_mut() {
                m.unknown_keys.push(format!("focus.{k}"));
            }
        }
        self.focus.validate()?;
        Ok(())
    }

    fn apply_termd_env(&mut self) {
        let mut ignored = std::collections::BTreeSet::new();
        self.apply_termd_env_meta(&mut ignored);
    }

    fn apply_termd_env_meta(&mut self, env_keys: &mut std::collections::BTreeSet<String>) {
        let v = getenv("RMUXAI_TERMD_NS");
        if !v.is_empty() {
            self.termd_namespace = v;
            env_keys.insert("termd_namespace".to_string());
        }
        let v = getenv("RMUXAI_DISPLAY_NS");
        if !v.is_empty() {
            self.display_namespace = v;
            env_keys.insert("display_namespace".to_string());
        }
        let v = getenv("G3D_TERMD_BIN");
        if !v.is_empty() {
            self.termd_binary = v;
            env_keys.insert("termd_binary".to_string());
        }
        let v = getenv("G3D_BIN");
        if !v.is_empty() {
            self.g3d_binary = v;
            env_keys.insert("g3d_binary".to_string());
        }
    }

    /// Returns the names of restart-required keys that differ between `self`
    /// and `other`.
    pub fn restart_required_diff(&self, other: &Config) -> Vec<&'static str> {
        let mut diff = Vec::new();
        if other.host != self.host {
            diff.push("host");
        }
        if other.database_path != self.database_path {
            diff.push("database_path");
        }
        if other.log_dir != self.log_dir {
            diff.push("log_dir");
        }
        if other.state_dir != self.state_dir {
            diff.push("state_dir");
        }
        if other.termd_namespace != self.termd_namespace {
            diff.push("termd_namespace");
        }
        if other.termd_binary != self.termd_binary {
            diff.push("termd_binary");
        }
        if other.g3d_binary != self.g3d_binary {
            diff.push("g3d_binary");
        }
        if other.agent_binary != self.agent_binary {
            diff.push("agent_binary");
        }
        if other.backend != self.backend {
            diff.push("backend");
        }
        if other.session_prefix != self.session_prefix {
            diff.push("session_prefix");
        }
        if other.tasks != self.tasks {
            diff.push("tasks");
        }
        diff
    }

    /// Merges a freshly reloaded [`Config`] into a running bus's active config:
    /// applies every live-reloadable setting from `next`, preserves all
    /// restart-required identity/path/policy fields from `self`, and returns
    /// the merged config plus the names of any restart-required keys whose
    /// values differed from `self`.
    pub fn merge_live_reload(&self, mut next: Config) -> (Config, Vec<&'static str>) {
        let restart_required = self.restart_required_diff(&next);
        next.host = self.host.clone();
        next.database_path = self.database_path.clone();
        next.log_dir = self.log_dir.clone();
        next.state_dir = self.state_dir.clone();
        next.termd_namespace = self.termd_namespace.clone();
        next.termd_binary = self.termd_binary.clone();
        next.g3d_binary = self.g3d_binary.clone();
        next.agent_binary = self.agent_binary.clone();
        next.backend = self.backend.clone();
        next.session_prefix = self.session_prefix.clone();
        next.tasks = self.tasks.clone();
        (next, restart_required)
    }

    /// Reports whether any config field affecting `OP_MANAGE` replies changed.
    pub fn manage_cache_affected(&self, other: &Config) -> bool {
        self.manage != other.manage
            || self.claude_projects_dir != other.claude_projects_dir
            || self.agy_brain_dir != other.agy_brain_dir
            || self.kimi_sessions_dir != other.kimi_sessions_dir
    }

    /// Checks that required configuration is present.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.backend.is_empty() {
            anyhow::bail!("backend is required: use --backend <name> or --backend-config <file>");
        }
        Ok(())
    }

    /// Checks termd_namespace (defaulting empty to "agents") and any configured
    /// display_namespace.
    pub fn validate_termd(&mut self) -> anyhow::Result<()> {
        if self.termd_namespace.is_empty() {
            self.termd_namespace = DEFAULT_TERMD_NAMESPACE.to_string();
        }
        validate_termd_namespace(&self.termd_namespace)?;
        if !self.display_namespace.is_empty() {
            validate_termd_name("display namespace", &self.display_namespace)?;
        }
        Ok(())
    }

    /// Creates necessary directories if they don't exist.
    pub fn ensure_dirs(&self) -> anyhow::Result<()> {
        let dirs = [
            filepath::dir(&self.database_path),
            self.log_dir.clone(),
            self.state_dir.clone(),
        ];

        // Private: logs and the database hold terminal output and agent state.
        for dir in &dirs {
            os::mkdir_all(dir, 0o700).with_context(|| format!("creating directory {dir}"))?;
        }

        Ok(())
    }

    /// The full terminal session name for an agent.
    pub fn session_name(&self, agent_name: &str) -> String {
        format!("{}{agent_name}", self.session_prefix)
    }

    /// The terminal scrollback snapshot log path for an agent. External
    /// viewers tail this path, so changing it breaks them.
    pub fn log_path(&self, agent_name: &str) -> String {
        filepath::join(&[self.log_dir.as_str(), &format!("{agent_name}.log")])
    }

    /// The file, beside the agent's log, listing the CLI transcripts its
    /// sessions were recorded in.
    pub fn transcripts_path(&self, agent_name: &str) -> String {
        filepath::join(&[self.log_dir.as_str(), &format!("{agent_name}.transcripts")])
    }

    /// The agent bus directory (identity, trusted peers, runtime files),
    /// alongside the database.
    pub fn bus_dir(&self) -> String {
        filepath::join(&[filepath::dir(&self.database_path).as_str(), "bus"])
    }
}

/// The shared promoted scripts directory under `data_dir` (`<data dir>/scripts`).
pub fn scripts_dir(data_dir: &str) -> String {
    filepath::join(&[data_dir, "scripts"])
}

/// The host-wide `agent run --slot` lock directory under `data_dir` (`<data dir>/run-slots`).
pub fn run_slots_dir(data_dir: &str) -> String {
    filepath::join(&[data_dir, "run-slots"])
}

impl Config {
    /// The per-agent bundle directory under the rmuxai data dir (e.g.
    /// .rmuxai/agents/<name>).
    pub fn agent_dir(&self, agent_name: &str) -> String {
        let base_dir = if !self.state_dir.is_empty() {
            filepath::dir(&self.state_dir)
        } else if !self.database_path.is_empty() {
            filepath::dir(&self.database_path)
        } else {
            STORAGE_DIR_NAME.to_string()
        };
        filepath::join(&[base_dir.as_str(), "agents", agent_name])
    }
}

// json_kind names a JSON value as Go's UnmarshalTypeError does: "string",
// "number 1.5", "bool", "array", "object".
fn json_kind(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(_) => "bool".to_string(),
        Value::Number(n) => format!("number {n}"),
        Value::String(_) => "string".to_string(),
        Value::Array(_) => "array".to_string(),
        Value::Object(_) => "object".to_string(),
    }
}

// json_syntax_error words a parse failure as Go's encoding/json does where
// they agree on what went wrong (input that ends early); other failures keep
// serde_json's words.
fn json_syntax_error(e: serde_json::Error) -> anyhow::Error {
    if e.is_eof() {
        return anyhow::anyhow!("unexpected end of JSON input");
    }
    anyhow::Error::new(e)
}

#[cfg(test)]
mod stage_text_tests {
    use super::validate_stage_text;

    #[test]
    fn stage_text_refuses_what_would_show_something_else() {
        validate_stage_text("make install && echo done").unwrap();
        validate_stage_text("echo héllo wörld → ✓").unwrap();
        // Bidi controls reorder the screen (a Trojan Source line), zero-width characters
        // and the BOM hide, and the separators can draw as a break.
        for c in [
            '\u{202A}', '\u{202E}', '\u{2066}', '\u{2069}', '\u{061C}', '\u{200B}', '\u{200F}',
            '\u{2060}', '\u{FEFF}', '\u{2028}', '\u{2029}',
        ] {
            let text = format!("rm -rf ./build{c} # safe");
            let err = validate_stage_text(&text).expect_err(&format!("U+{:04X}", c as u32));
            assert!(
                err.to_string().contains(&format!("U+{:04X}", c as u32)),
                "{err}"
            );
        }
        // Still: every control character, and the cap.
        for bad in ["a\nb", "a\rb", "a\tb", "a\x1bb", "a\x7fb", "a\u{85}b"] {
            assert!(validate_stage_text(bad).is_err(), "{bad:?}");
        }
        assert!(validate_stage_text(&"x".repeat(4097)).is_err());
        validate_stage_text(&"x".repeat(4096)).unwrap();
    }

    #[test]
    fn tasks_config_defaults_and_floors() {
        let mut cfg = super::Config::default();
        assert_eq!(cfg.tasks.floors.design, "relay");
        assert_eq!(cfg.tasks.floors.install, "relay");
        assert_eq!(cfg.tasks.floors.push, "relay");
        assert_eq!(cfg.tasks.floors.delete, "relay");
        cfg.tasks.floors.validate().unwrap();

        cfg.unmarshal_json(br#"{"tasks":{"floors":{"install":"person","push":"person"}}}"#)
            .unwrap();
        assert_eq!(cfg.tasks.floors.design, "relay");
        assert_eq!(cfg.tasks.floors.install, "person");
        assert_eq!(cfg.tasks.floors.push, "person");
        assert_eq!(cfg.tasks.floors.delete, "relay");
        cfg.tasks.floors.validate().unwrap();

        let mut bad = super::Config::default();
        let err = bad
            .unmarshal_json(br#"{"tasks":{"floors":{"install":"signed"}}}"#)
            .unwrap_err();
        assert!(
            err.to_string().contains("no signing is configured"),
            "unexpected error: {err:#}"
        );

        let mut bogus = super::Config::default();
        assert!(
            bogus
                .unmarshal_json(br#"{"tasks":{"floors":{"delete":"magic"}}}"#)
                .is_err()
        );

        // `tasks.checks`: defaults to empty, parses string OR `{name, sha256}`,
        // and rejects path/invalid script names, bad sha256s, and unknown fields.
        assert!(cfg.tasks.checks.is_empty());
        assert_eq!(cfg.tasks.check_for_source("rmuxai"), None);
        cfg.unmarshal_json(br#"{"tasks":{"checks":{"rmuxai":"rmuxai-check"}}}"#)
            .unwrap();
        assert_eq!(
            cfg.tasks.check_for_source("rmuxai"),
            Some(&super::TaskCheckConfig::by_name("rmuxai-check"))
        );
        assert_eq!(
            cfg.tasks.check_for_source("RMUXAI"),
            Some(&super::TaskCheckConfig::by_name("rmuxai-check"))
        );
        cfg.tasks.validate().unwrap();

        let pin = "A".repeat(64);
        let pinned_json = format!(
            r#"{{"tasks":{{"checks":{{"rmuxai":{{"name":"rmuxai-check","sha256":"{pin}"}},"other":{{"name":"other-check"}}}}}}}}"#
        );
        cfg.unmarshal_json(pinned_json.as_bytes()).unwrap();
        assert_eq!(
            cfg.tasks.check_for_source("rmuxai"),
            Some(&super::TaskCheckConfig::pinned(
                "rmuxai-check",
                "a".repeat(64)
            ))
        );
        assert_eq!(
            cfg.tasks.check_for_source("other"),
            Some(&super::TaskCheckConfig::by_name("other-check"))
        );
        cfg.tasks.validate().unwrap();

        let mut bad_check = super::Config::default();
        assert!(
            bad_check
                .unmarshal_json(br#"{"tasks":{"checks":{"rmuxai":"./check.sh"}}}"#)
                .is_err()
        );
        let mut empty_check = super::Config::default();
        assert!(
            empty_check
                .unmarshal_json(br#"{"tasks":{"checks":{"rmuxai":""}}}"#)
                .is_err()
        );
        let mut bad_sha = super::Config::default();
        assert!(
            bad_sha
                .unmarshal_json(
                    br#"{"tasks":{"checks":{"rmuxai":{"name":"rmuxai-check","sha256":"deadbeef"}}}}"#
                )
                .is_err()
        );
        let mut unknown_field = super::Config::default();
        assert!(
            unknown_field
                .unmarshal_json(
                    br#"{"tasks":{"checks":{"rmuxai":{"name":"rmuxai-check","sha":"abcd"}}}}"#
                )
                .is_err()
        );

        // `run.slots`: defaults to empty, parses `name -> count` (1..=64),
        // allows null removal, rejects 0 / negative / >64 / non-int / bad names.
        assert!(cfg.run.slots.is_empty());
        cfg.unmarshal_json(br#"{"run":{"slots":{"heavy":2,"gpu":1}}}"#)
            .unwrap();
        assert_eq!(cfg.run.slot_count("heavy"), Some(2));
        assert_eq!(cfg.run.slot_count("gpu"), Some(1));
        assert_eq!(cfg.run.slot_count("missing"), None);
        cfg.run.validate().unwrap();
        cfg.unmarshal_json(br#"{"run":{"slots":{"gpu":null}}}"#)
            .unwrap();
        assert_eq!(cfg.run.slot_count("gpu"), None);
        assert_eq!(cfg.run.slot_count("heavy"), Some(2));

        for bad_json in [
            r#"{"run":{"slots":{"heavy":0}}}"#,
            r#"{"run":{"slots":{"heavy":-1}}}"#,
            r#"{"run":{"slots":{"heavy":65}}}"#,
            r#"{"run":{"slots":{"heavy":1.5}}}"#,
            r#"{"run":{"slots":{"heavy":"2"}}}"#,
            r#"{"run":{"slots":{"../escape":1}}}"#,
            r#"{"run":{"slots":{".hidden":1}}}"#,
            r#"{"run":{"slots":{"":1}}}"#,
            r#"{"run":"bad"}"#,
            r#"{"run":{"slots":[]}}"#,
        ] {
            let mut c = super::Config::default();
            assert!(
                c.unmarshal_json(bad_json.as_bytes()).is_err(),
                "expected error for {bad_json}"
            );
        }
    }

    #[test]
    fn settings_schema_validation_unknown_keys_and_live_reload() {
        let defaults = super::static_default_config();
        assert!(!defaults.quiet);
        assert_eq!(defaults.default_scrollback, 500);
        assert_eq!(defaults.run.memory_high, "");
        assert_eq!(defaults.run.memory_max, "");
        assert_eq!(defaults.run.memory_swap_max, "");
        assert_eq!(defaults.manage.stale_days, 14);
        assert_eq!(defaults.manage.history, 200);
        assert!(defaults.manage.hosts.is_empty());
        assert_eq!(defaults.manage.usage_budget, "");
        assert_eq!(defaults.manage.backup_keep, 0);
        assert_eq!(defaults.spawn.effort, "");
        assert!(defaults.spawn.models.is_empty());
        assert_eq!(defaults.focus.for_bot, "");

        let mut cfg = super::static_default_config();
        let mut meta = super::ConfigMeta::default();
        cfg.unmarshal_json_with_meta(
            br#"{
                "quiet": true,
                "backend": "claude",
                "unknown_top": 123,
                "run": {
                    "memory_high": "20G",
                    "memory_max": "24G",
                    "memory_swap_max": "0",
                    "protect_termd": false,
                    "no_limit_ok": true,
                    "slots": {"heavy": 2},
                    "unknown_run": true
                },
                "manage": {
                    "stale_days": 7,
                    "history": 50,
                    "hosts": ["hub", "laptop"],
                    "usage_budget": "1500ms",
                    "backup_keep": 5,
                    "unknown_manage": "x"
                },
                "spawn": {
                    "effort": "high",
                    "models": {"Claude": "opus", "agy": "gemini-3.8-flash-medium"},
                    "unknown_spawn": 1
                },
                "focus": {
                    "for_bot": "phone",
                    "unknown_focus": 2
                },
                "tasks": {
                    "floors": {"design": "person", "unknown_floor": "x"},
                    "unknown_tasks": 3
                }
            }"#,
            Some(&mut meta),
        )
        .unwrap();
        assert!(cfg.quiet);
        assert_eq!(cfg.backend, "claude");
        assert_eq!(cfg.run.memory_high, "20G");
        assert_eq!(cfg.run.memory_max, "24G");
        assert_eq!(cfg.run.memory_swap_max, "0");
        assert_eq!(cfg.run.slot_count("heavy"), Some(2));
        assert_eq!(cfg.manage.stale_days, 7);
        assert_eq!(cfg.manage.history, 50);
        assert_eq!(cfg.manage.hosts, vec!["hub", "laptop"]);
        assert_eq!(cfg.manage.usage_budget, "1500ms");
        assert_eq!(cfg.manage.usage_budget_ms().unwrap(), 1500);
        assert_eq!(cfg.manage.backup_keep, 5);
        assert_eq!(cfg.spawn.effort, "high");
        assert_eq!(cfg.spawn.model_for("CLAUDE"), Some("opus"));
        assert_eq!(cfg.spawn.model_for("agy"), Some("gemini-3.8-flash-medium"));
        assert_eq!(cfg.focus.for_bot, "phone");

        for expected_key in [
            "quiet",
            "backend",
            "run.memory_high",
            "run.memory_max",
            "run.memory_swap_max",
            "run.slots.heavy",
            "manage.stale_days",
            "manage.history",
            "manage.hosts",
            "manage.usage_budget",
            "manage.backup_keep",
            "spawn.effort",
            "spawn.models.claude",
            "focus.for_bot",
            "tasks.floors.design",
        ] {
            assert!(
                meta.set_keys.contains(expected_key),
                "missing set_key {expected_key}; got {:?}",
                meta.set_keys
            );
        }
        // `run.protect_termd` and `run.no_limit_ok` are flag-only (unknown keys in config).
        for unknown in [
            "unknown_top",
            "run.protect_termd",
            "run.no_limit_ok",
            "run.unknown_run",
            "manage.unknown_manage",
            "spawn.unknown_spawn",
            "focus.unknown_focus",
            "tasks.unknown_tasks",
            "tasks.floors.unknown_floor",
        ] {
            assert!(
                meta.unknown_keys.iter().any(|k| k == unknown),
                "missing unknown key {unknown}; got {:?}",
                meta.unknown_keys
            );
        }

        // Null unsets nested model entry case-insensitively ("Claude" removed by "claude": null).
        cfg.unmarshal_json(br#"{"spawn":{"models":{"claude":null}}}"#)
            .unwrap();
        assert_eq!(cfg.spawn.model_for("claude"), None);
        assert_eq!(cfg.spawn.model_for("agy"), Some("gemini-3.8-flash-medium"));

        // Bad values fail fast naming the dotted key (including "infinity" in config and dotted/leading-dash bot names).
        for (raw, needle) in [
            (r#"{"quiet":"yes"}"#, "quiet"),
            (r#"{"run":{"memory_high":"bogus"}}"#, "run.memory_high"),
            (r#"{"run":{"memory_high":"infinity"}}"#, "run.memory_high"),
            (r#"{"run":{"memory_max":"infinity"}}"#, "run.memory_max"),
            (
                r#"{"run":{"memory_swap_max":"infinity"}}"#,
                "run.memory_swap_max",
            ),
            (
                r#"{"run":{"memory_high":"24G","memory_max":"16G"}}"#,
                "run.memory_high",
            ),
            (r#"{"manage":{"stale_days":-1}}"#, "manage.stale_days"),
            (r#"{"manage":{"history":-2}}"#, "manage.history"),
            (r#"{"manage":{"backup_keep":-3}}"#, "manage.backup_keep"),
            (r#"{"manage":{"hosts":["bad host"]}}"#, "manage.hosts"),
            (
                r#"{"manage":{"usage_budget":"-5s"}}"#,
                "manage.usage_budget",
            ),
            (
                r#"{"manage":{"usage_budget":"notadur"}}"#,
                "manage.usage_budget",
            ),
            (r#"{"spawn":{"effort":"ultra"}}"#, "spawn.effort"),
            (
                r#"{"spawn":{"models":{"claude":"bad model!"}}}"#,
                "spawn.models.claude",
            ),
            (r#"{"focus":{"for_bot":"bad bot!"}}"#, "focus.for_bot"),
            (r#"{"focus":{"for_bot":"my.bot"}}"#, "focus.for_bot"),
            (r#"{"focus":{"for_bot":"-bot"}}"#, "focus.for_bot"),
        ] {
            let mut c = super::static_default_config();
            let err = c
                .unmarshal_json(raw.as_bytes())
                .expect_err(&format!("expected error for {raw}"));
            let msg = format!("{err:#}");
            assert!(
                msg.contains(needle),
                "error for {raw} should name {needle:?}: {msg}"
            );
        }

        // Live reload merge keeps startup-fixed keys (`host`, `termd_namespace`, `backend`, `session_prefix`, `tasks`) and applies live keys.
        let mut startup = super::static_default_config();
        startup.host = "hub-start".into();
        startup.termd_namespace = "agents".into();
        startup.backend = "claude".into();
        startup.session_prefix = "agent-".into();
        let mut next = startup.clone();
        next.host = "hub-new".into();
        next.termd_namespace = "other-ns".into();
        next.backend = "agy".into();
        next.session_prefix = "custom-".into();
        next.tasks.floors.design = "person".into();
        next.spawn.effort = "xhigh".into();
        next.manage.stale_days = 30;
        let (merged, restart_req) = startup.merge_live_reload(next.clone());
        assert_eq!(merged.host, "hub-start");
        assert_eq!(merged.termd_namespace, "agents");
        assert_eq!(merged.backend, "claude");
        assert_eq!(merged.session_prefix, "agent-");
        assert_eq!(merged.tasks.floors.design, "relay");
        assert_eq!(merged.spawn.effort, "xhigh");
        assert_eq!(merged.manage.stale_days, 30);
        for key in [
            "host",
            "termd_namespace",
            "backend",
            "session_prefix",
            "tasks",
        ] {
            assert!(
                restart_req.contains(&key),
                "expected {key} in restart_req, got {restart_req:?}"
            );
        }
        assert!(startup.manage_cache_affected(&merged));

        let mut spawn_only = merged.clone();
        spawn_only.spawn.effort = "low".into();
        assert!(!merged.manage_cache_affected(&spawn_only));
    }
}
