//! Canonical fleet and manager wire structs: `FleetHost`/`FleetAgent` (`OP_FLEET`),
//! `HostView`/`AgentRow` (`OP_MANAGE`), slices, token/LLM usage, and task/decision rows.
//!
//! Two projections live here — [`FleetHost`] (tree `agents`, `spawned_by`,
//! `friction: Option<FleetFriction>`, plus additive `friction_rows`) for `OP_FLEET`,
//! and [`HostView`] (flat `agents`, `parent`, `friction: Vec<FrictionRow>`) for
//! `OP_MANAGE` — both built by the single canonical builder in `agent-fleet` so
//! existing callers remain byte-compatible.
//! TODO(5d): collapse [`HostView`]/[`AgentRow`] into [`FleetHost`]/[`FleetAgent`]
//! once every consumer reads `agent-wire`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::events::{ClientFocus, FocusEvent, MessageLine};
use crate::practice_view::PracticeView;
use crate::roster_view::RosterView;
use crate::serde_helpers::{
    default_task_priority, default_task_version, default_true, is_false, is_true, is_zero_i64,
    is_zero_u64, null_default,
};
use crate::time::Time;

/// Maximum number of departed (cleaned up) agents included per host when
/// `ManageRequest::departed` is true (newest by `ended_at`). Additional departed
/// names are counted in `departed_omitted`.
pub const DEPARTED_LIMIT: usize = 200;

/// Default staleness threshold (in days) for unmanaged/dormant sessions.
pub const DEFAULT_STALE_DAYS: i64 = 14;

/// Default history entry count returned per host when omitted on [`ManageRequest`].
pub const DEFAULT_HISTORY: i64 = 200;

/// Default cap on sessions per host applied by the local-only `control.sock`
/// [`OP_VIEW`] op when `sessions == 0` (omitted), keeping replies safely under
/// `control.sock`'s 16 MiB frame ceiling. Callers may pass a positive `sessions`
/// value to override; CLI `agent manage view` keeps its own unbounded local default.
pub const DEFAULT_VIEW_SESSIONS: i64 = 200;

/// Default transcript token-counting budget (in milliseconds) applied by the
/// local-only `control.sock` [`OP_VIEW`] op when `usage_budget_ms == 0`
/// (omitted), so a single view cannot stall bus shutdown.
pub const DEFAULT_VIEW_USAGE_BUDGET_MS: i64 = 2000;

fn default_history() -> i64 {
    DEFAULT_HISTORY
}

fn default_stale_days() -> i64 {
    DEFAULT_STALE_DAYS
}

/// Where llm-exp caches its usage snapshot, under the home directory.
pub const SNAPSHOT_PATH: &str = ".cache/llm-exp/usage-snapshot.json";

/// One slice of a fleet/manage view that a caller can ask for via `--only` /
/// [`ManageRequest::only`].
///
/// Host slices (`agents`..`usage`) live on each host snapshot (`OP_MANAGE`).
/// Fleet slices (`tasks`, `decisions`) live at the top level of [`ManageView`]
/// and are served by the task store host through `OP_TASKS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Slice {
    Agents,
    Sessions,
    Friction,
    History,
    Data,
    Usage,
    Practice,
    Roster,
    Tasks,
    Decisions,
}

impl Slice {
    /// All default slices (`HOST_ALL` + `FLEET_ALL`), excluding opt-in
    /// [`Slice::Practice`] and [`Slice::Roster`].
    pub const ALL: [Slice; 8] = [
        Slice::Agents,
        Slice::Sessions,
        Slice::Friction,
        Slice::History,
        Slice::Data,
        Slice::Usage,
        Slice::Tasks,
        Slice::Decisions,
    ];

    /// Default host slices included when `only` is empty (`OP_MANAGE`).
    /// [`Slice::Practice`] and [`Slice::Roster`] are intentionally opt-in
    /// (requested explicitly via `only`).
    pub const HOST_ALL: [Slice; 6] = [
        Slice::Agents,
        Slice::Sessions,
        Slice::Friction,
        Slice::History,
        Slice::Data,
        Slice::Usage,
    ];

    /// Fleet-wide slices served by the task store (`OP_TASKS`) on [`ManageView`].
    pub const FLEET_ALL: [Slice; 2] = [Slice::Tasks, Slice::Decisions];

    pub fn is_host(self) -> bool {
        !matches!(self, Slice::Tasks | Slice::Decisions)
    }

    pub fn is_fleet(self) -> bool {
        matches!(self, Slice::Tasks | Slice::Decisions)
    }

    pub fn is_opt_in(self) -> bool {
        matches!(self, Slice::Practice | Slice::Roster)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Slice::Agents => "agents",
            Slice::Sessions => "sessions",
            Slice::Friction => "friction",
            Slice::History => "history",
            Slice::Data => "data",
            Slice::Usage => "usage",
            Slice::Practice => "practice",
            Slice::Roster => "roster",
            Slice::Tasks => "tasks",
            Slice::Decisions => "decisions",
        }
    }

    pub fn parse(s: &str) -> Option<Slice> {
        Some(match s.trim() {
            "agents" => Slice::Agents,
            "sessions" => Slice::Sessions,
            "friction" => Slice::Friction,
            "history" => Slice::History,
            "data" => Slice::Data,
            "usage" => Slice::Usage,
            "practice" => Slice::Practice,
            "roster" => Slice::Roster,
            "tasks" => Slice::Tasks,
            "decisions" => Slice::Decisions,
            _ => return None,
        })
    }
}

/// Deduplicates and sorts `slices` in canonical [`Slice::ALL`] order.
pub fn canonical_slices(slices: impl IntoIterator<Item = Slice>) -> Vec<Slice> {
    let mut out: Vec<Slice> = slices.into_iter().collect();
    out.sort();
    out.dedup();
    out
}

/// Whether `slices` covers every default slice (empty means all default slices).
/// Returns `false` when an opt-in slice ([`Slice::Practice`] or [`Slice::Roster`])
/// is present so callers do not collapse an explicit opt-in request to `only: []`.
pub fn is_all_slices(slices: &[Slice]) -> bool {
    slices.is_empty()
        || (Slice::HOST_ALL.iter().all(|s| slices.contains(s))
            && Slice::FLEET_ALL.iter().all(|s| slices.contains(s))
            && !slices.iter().any(|s| s.is_opt_in()))
}

/// Whether `slices` covers every default host-level slice (`Slice::HOST_ALL`, or empty).
/// Returns `false` when an opt-in slice ([`Slice::Practice`] or [`Slice::Roster`])
/// is present so explicit opt-in requests never collapse to `only: []`.
pub fn is_all_host_slices(slices: &[Slice]) -> bool {
    slices.is_empty()
        || (Slice::HOST_ALL.iter().all(|s| slices.contains(s))
            && !slices.iter().any(|s| s.is_opt_in()))
}

/// Filters `slices` down to host-level slices in canonical order.
pub fn host_slices(slices: &[Slice]) -> Vec<Slice> {
    canonical_slices(slices.iter().copied().filter(|s| s.is_host()))
}

/// Parses a comma-separated list of slice names (`agents,sessions,tasks,...`)
/// into canonical order, rejecting empty input or unknown names.
pub fn parse_slices(s: &str) -> Result<Vec<Slice>, String> {
    let mut out = Vec::new();
    for part in s.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let Some(slice) = Slice::parse(p) else {
            return Err(format!(
                "unknown slice {p:?} (want agents, sessions, friction, history, data, usage, practice, roster, tasks, decisions)"
            ));
        };
        out.push(slice);
    }
    if out.is_empty() {
        return Err(
            "expected at least one slice (agents, sessions, friction, history, data, usage, practice, roster, tasks, decisions)"
                .to_string(),
        );
    }
    Ok(canonical_slices(out))
}

/// Token counts summed over model calls.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tokens {
    /// Prompt tokens that were neither read from nor written to a cache.
    #[serde(default)]
    pub input: i64,
    #[serde(default)]
    pub output: i64,
    #[serde(default)]
    pub cache_read: i64,
    /// Prompt tokens written to a cache (Claude only).
    #[serde(default)]
    pub cache_creation: i64,
    /// Model calls counted.
    #[serde(default)]
    pub calls: i64,
}

impl Tokens {
    /// Every token of every call: prompt (cached or not) and output.
    pub fn total(&self) -> i64 {
        self.input + self.output + self.cache_read + self.cache_creation
    }

    /// The prompt of the calls: what the model was sent.
    pub fn prompt(&self) -> i64 {
        self.input + self.cache_read + self.cache_creation
    }

    pub fn add(&mut self, o: &Tokens) {
        self.input += o.input;
        self.output += o.output;
        self.cache_read += o.cache_read;
        self.cache_creation += o.cache_creation;
        self.calls += o.calls;
    }

    pub fn sub(&mut self, o: &Tokens) {
        self.input -= o.input;
        self.output -= o.output;
        self.cache_read -= o.cache_read;
        self.cache_creation -= o.cache_creation;
        self.calls -= o.calls;
    }
}

/// A transcript's token usage.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    #[serde(flatten)]
    pub tokens: Tokens,
    /// The prompt size of the session's latest model call: what its context
    /// holds now. 0 if it made none.
    #[serde(default)]
    pub context_tokens: i64,
    /// Times the harness compacted the conversation (Claude only).
    #[serde(default)]
    pub compactions: i64,
    /// The same counts per model, where the harness names the model of each
    /// call (Claude only).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_model: BTreeMap<String, Tokens>,
}

impl Usage {
    /// Adds another transcript's usage to this one's totals (a subagent's to
    /// its parent's, say). `context_tokens` stays this one's.
    pub fn add_totals(&mut self, o: &Usage) {
        self.tokens.add(&o.tokens);
        self.compactions += o.compactions;
        for (m, t) in &o.by_model {
            self.by_model.entry(m.clone()).or_default().add(t);
        }
    }
}

/// Cached LLM plan limits snapshot (as llm-exp's usage widget writes it).
/// Every field but `path` and `error` is llm-exp's, under its own name.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LlmUsage {
    /// The file it was read from.
    #[serde(default)]
    pub path: String,
    /// Why the file couldn't be read, when it couldn't; the rest is then empty.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    /// When llm-exp asked the providers (RFC 3339, with the offset it wrote).
    #[serde(default)]
    pub captured_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude: Option<ClaudeLimits>,
    /// Z.AI's GLM coding plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glm: Option<QuotaBars>,
    /// Kimi Code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kimi: Option<QuotaBars>,
    /// agy (Antigravity).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agy: Option<QuotaBars>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub openrouter: Option<MoneyUsage>,
    /// A provider llm-exp couldn't ask, with its error.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub errors: BTreeMap<String, String>,
}

/// One limit: the share used, and when it resets.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limit {
    #[serde(default)]
    pub pct: i64,
    /// RFC 3339; "" when the provider gave none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reset_at: String,
}

/// Claude's subscription limits.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ClaudeLimits {
    /// The plan ("max", "pro").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plan: String,
    /// The 5-hour session.
    #[serde(default)]
    pub session: Limit,
    /// The week, all models.
    #[serde(default)]
    pub week_all: Limit,
    /// The week, the model `model_name` names.
    #[serde(default)]
    pub week_model: Limit,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model_name: String,
    /// The extra-usage credit pool, on an account that has had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_usage: Option<ExtraUsage>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ExtraUsage {
    #[serde(default)]
    pub enabled: bool,
    /// Why it is off ("out_of_credits").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub disabled_reason: String,
    #[serde(default)]
    pub used_dollars: f64,
    #[serde(default)]
    pub limit_dollars: f64,
    #[serde(default)]
    pub pct: i64,
}

/// A plan's quota windows (GLM, Kimi Code, agy).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaBars {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plan: String,
    #[serde(default)]
    pub bars: Vec<QuotaBar>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaBar {
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub pct: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reset_at: String,
    /// The amount used and the window's limit, when the provider says (0: it didn't).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub used: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub limit: i64,
}

/// An API key's spend (OpenRouter).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MoneyUsage {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub label: String,
    #[serde(default)]
    pub used: f64,
    /// 0: the key has no limit.
    #[serde(default)]
    pub limit: f64,
    #[serde(default)]
    pub remaining: f64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub currency: String,
}

impl LlmUsage {
    /// The snapshot in `data`, read from `path`. A file that isn't a snapshot
    /// gives an [`LlmUsage`] with only `path` and `error`.
    pub fn parse(path: &str, data: &[u8]) -> LlmUsage {
        match serde_json::from_slice::<LlmUsage>(data) {
            Ok(mut u) => {
                u.path = path.to_string();
                u.error = String::new();
                u
            }
            Err(e) => LlmUsage::failed(path, &format!("not an llm-exp usage snapshot: {e}")),
        }
    }

    pub fn failed(path: &str, why: &str) -> LlmUsage {
        LlmUsage {
            path: path.to_string(),
            error: why.to_string(),
            ..LlmUsage::default()
        }
    }

    /// One line for a person: each provider's limits used, then which providers
    /// failed.
    pub fn summary(&self) -> String {
        if !self.error.is_empty() {
            return self.error.clone();
        }
        let mut parts = Vec::new();
        let named = |name: &str, plan: &str| {
            if plan.is_empty() {
                name.to_string()
            } else {
                format!("{name} {plan}")
            }
        };
        if let Some(c) = &self.claude {
            let model = if c.model_name.is_empty() {
                "model"
            } else {
                &c.model_name
            };
            parts.push(format!(
                "{}: session {}%, week {}%, week {} {}%",
                named("claude", &c.plan),
                c.session.pct,
                c.week_all.pct,
                model.to_lowercase(),
                c.week_model.pct
            ));
        }
        for (name, q) in [("glm", &self.glm), ("kimi", &self.kimi), ("agy", &self.agy)] {
            if let Some(q) = q {
                let bars: Vec<String> = q
                    .bars
                    .iter()
                    .map(|b| format!("{} {}%", b.label, b.pct))
                    .collect();
                parts.push(format!("{}: {}", named(name, &q.plan), bars.join(", ")));
            }
        }
        if let Some(o) = &self.openrouter {
            if o.limit > 0.0 {
                parts.push(format!("openrouter: ${:.2} of ${:.2}", o.used, o.limit));
            } else {
                parts.push(format!("openrouter: ${:.2}", o.used));
            }
        }
        if !self.errors.is_empty() {
            let names: Vec<&str> = self.errors.keys().map(String::as_str).collect();
            parts.push(format!("failed: {}", names.join(", ")));
        }
        if parts.is_empty() {
            return "no provider in it".to_string();
        }
        parts.join("; ")
    }
}

/// Request payload for `OP_FLEET` (`rmux/<host>/rpc/fleet/<caller>`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetRequest {
    #[serde(default, skip_serializing_if = "is_false")]
    pub report: bool,
}

/// Combined cross-host fleet document (`agent fleet --json`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FleetView {
    #[serde(default)]
    pub at: Time,
    #[serde(default, deserialize_with = "null_default")]
    pub hosts: Vec<FleetHost>,
}

/// One host's canonical fleet snapshot (`OP_FLEET` reply and element of
/// [`FleetView`]).
///
/// Carries the `OP_FLEET` projection (nested `agents` tree, `spawned_by`,
/// `friction: Option<FleetFriction>`) plus additive fields (`bus_instance`,
/// `host_ver`, `slices`, `departed_omitted`, `client_focus`, `messages`,
/// `sessions`, `friction_rows`, `history`, `data`, `llm_usage`).
///
/// Note: `Eq` is intentionally not derived because `llm_usage` holds `f64`
/// dollar amounts (`ExtraUsage`, `MoneyUsage`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FleetHost {
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    /// Per-process `agent bus run` instance UUID; empty from older peers or
    /// local reads outside a bus.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub bus_instance: String,
    /// Monotonic host state version (starts at 1 per `bus_instance`; 0 when
    /// unknown or from older peers).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub host_ver: u64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub build: String,
    /// Full canonical build revision (40-hex for git); empty from older peers
    /// or builds without VCS info.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub build_revision: String,
    /// True when the running binary was built with local changes (such a build
    /// never satisfies `installed`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub local_changes: bool,
    #[serde(default)]
    pub reachable: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub slices: Vec<Slice>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub agents: Vec<FleetAgent>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub departed_omitted: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus: Option<FocusEvent>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub client_focus: Vec<ClientFocus>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub jobs: Vec<FleetJob>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub handoffs: Vec<FleetHandoff>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub friction: Option<FleetFriction>,
    /// Detailed friction rows (separate key from `friction` summary object so
    /// existing `OP_FLEET` decoders stay byte-compatible).
    /// TODO(5d): unify `friction` summary and `friction_rows` once legacy
    /// `OP_FLEET` decoders are retired.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub friction_rows: Vec<FrictionRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<FleetReport>,
    /// The host's open findings (`agent findings`), oldest first; absent from a
    /// host on an older `agent`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub findings: Vec<FleetFinding>,
    /// Active published/cached practice revision on this host (0 when none).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_ver: u64,
    /// Revision last materialized into harness files via `agent practice apply`.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_applied_ver: u64,
    /// True when `practice_ver > 0` and `practice_applied_ver != practice_ver`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub practice_drift: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub messages: Vec<MessageLine>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub sessions: Vec<SessionRow>,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub sessions_omitted: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub usage_pending: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub history: Vec<HistoryRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<DataReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_usage: Option<LlmUsage>,
    /// Local task outbox waiting/refused counts when non-zero (schema v3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox: Option<FleetOutbox>,
}

/// Summary of this host's local task outbox (`agent fleet`, schema v3).
/// Omitted from [`FleetHost`] when both `waiting` and `refused` are 0.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetOutbox {
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub waiting: i64,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub refused: i64,
}

/// One open finding in a [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetFinding {
    #[serde(default)]
    pub id: i64,
    /// The directory it is about; "" for the machine.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub project: String,
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub summary: String,
    /// The agent it was routed to; "" while it waits for one.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub owner: String,
}

/// One agent in a [`FleetHost`].
///
/// Carries the full union of `OP_FLEET` and `OP_MANAGE` agent fields so both
/// projections share one canonical builder in `agent-fleet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetAgent {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session: String,
    /// `g3d-termd` namespace on this host (e.g. `"agents"`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub namespace: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub spawned_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub backend: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub model: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub effort: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub end_reason: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
    /// Hook or report event name (`PreToolUse`, `Stop`, `PermissionRequest`, ...).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub event: String,
    /// Tool of the last status report (or pending permission prompt).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub tool: String,
    /// Redacted JSON input of a pending permission prompt while `status == "waiting"`
    /// (capped to 4 KiB).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub tool_input: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub since: Time,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub status_at: Time,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub created_at: Time,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub ended_at: Time,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub held: i64,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub oldest_held: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_name: String,
    /// Path to the CLI's transcript file on this host, "" when unknown.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub transcript: String,
    /// Transcript harness/dialect (`claude`, `agy`, `kimi`), "" when unknown.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub harness: String,
    /// Byte size of `transcript` on disk, 0 when missing/unknown.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub transcript_size: i64,
    /// Modification time of `transcript`, zero when missing/unknown.
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub transcript_mtime: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cwd: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub flags: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub children: Vec<FleetAgent>,
    /// True when the agent has a live record (not cleaned up). Defaults to `true`
    /// and is omitted when `true` for wire compatibility with older peers.
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub live: bool,
    /// Whether its terminal session exists; `None` when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached: Option<bool>,
    /// Whether `agent resume` would continue it; `None` when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumable: Option<bool>,
    /// Practice revision the agent started on (0 if unset).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_ver: u64,
    /// True when the host's active practice revision is newer than the agent's.
    #[serde(default, skip_serializing_if = "is_false")]
    pub practice_stale: bool,
    /// Installed CLI version recorded when the agent started.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cli_version: String,
    /// True when the installed harness binary differs from `cli_version`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub cli_stale: bool,
    /// True when this agent was adopted from a person's existing terminal session.
    #[serde(default, skip_serializing_if = "is_false")]
    pub adopted: bool,
    /// Current or last turn-boundary restart phase (`waiting_turn_end`,
    /// `waiting_jobs`, `handoff`, `stopping`, `restarting`, `restarted`,
    /// `skipped`, `failed`, `interrupted`), empty when never restarted.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub restart_state: String,
    /// Monotonic turn-boundary restart generation (0 if never restarted).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub restart_gen: u64,
    /// One-line error or interruption detail for the last failed/interrupted
    /// restart, empty otherwise.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub restart_error: String,
}

impl Default for FleetAgent {
    fn default() -> Self {
        Self {
            name: String::new(),
            session: String::new(),
            namespace: String::new(),
            spawned_by: String::new(),
            backend: String::new(),
            model: String::new(),
            effort: String::new(),
            status: String::new(),
            end_reason: String::new(),
            detail: String::new(),
            event: String::new(),
            tool: String::new(),
            tool_input: String::new(),
            since: Time::default(),
            status_at: Time::default(),
            created_at: Time::default(),
            ended_at: Time::default(),
            held: 0,
            oldest_held: Time::default(),
            session_id: String::new(),
            session_name: String::new(),
            transcript: String::new(),
            harness: String::new(),
            transcript_size: 0,
            transcript_mtime: Time::default(),
            cwd: String::new(),
            flags: Vec::new(),
            children: Vec::new(),
            live: default_true(),
            attached: None,
            resumable: None,
            practice_ver: 0,
            practice_stale: false,
            cli_version: String::new(),
            cli_stale: false,
            adopted: false,
            restart_state: String::new(),
            restart_gen: 0,
            restart_error: String::new(),
        }
    }
}

/// A running `agent run` job in [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetJob {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub script: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub by: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub started_at: Time,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub unit: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub memory_max: String,
}

/// A handoff document older than its repo's latest revision — or whose
/// staleness could not be checked (`error` non-empty) — in [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetHandoff {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(default, deserialize_with = "null_default")]
    pub path: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub doc_at: Time,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub commit_at: Time,
    /// Non-empty when staleness could not be determined (e.g. git failed or
    /// timed out); rendered as `unknown (<error>)` in `agent fleet`.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub error: String,
}

/// Open friction summary in [`FleetHost`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetFriction {
    #[serde(default)]
    pub open: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub by_kind: BTreeMap<String, i64>,
}

/// Baseline metrics returned when `FleetRequest { report: true }` is set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetReport {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub agents_by_status: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub agents_by_backend: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub sessions_7d_by_harness: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub messages_per_day_7d: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub friction_open_by_kind: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub friction_resolved_by_kind: BTreeMap<String, i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub long_sessions: Vec<FleetLongSession>,
}

/// A session running longer than 3 days in [`FleetReport`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetLongSession {
    #[serde(default, deserialize_with = "null_default")]
    pub agent: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub session_id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub backend: String,
    #[serde(default, skip_serializing_if = "Time::is_zero")]
    pub started_at: Time,
    #[serde(default)]
    pub compactions: i64,
}

/// Request payload for `OP_MANAGE` (`rmux/<host>/rpc/manage/<caller>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageRequest {
    /// Only the newest N sessions (each with its subagents); 0 means all
    /// (on the local-only `control.sock` `view` op, 0 defaults to
    /// [`DEFAULT_VIEW_SESSIONS`]).
    #[serde(default)]
    pub sessions: i64,
    /// Only the newest N commands of the history; 0 means none (defaults to
    /// [`DEFAULT_HISTORY`] when omitted in JSON).
    #[serde(default = "default_history")]
    pub history: i64,
    /// Include the sessions a person stopped tracking.
    #[serde(default)]
    pub untracked: bool,
    /// A session untouched for this many days is flagged stale; 0 means never
    /// (defaults to [`DEFAULT_STALE_DAYS`] when omitted in JSON).
    #[serde(default = "default_stale_days")]
    pub stale_days: i64,
    /// How long the host may spend counting tokens in transcripts it hasn't
    /// counted yet, in milliseconds; 0 means as long as it takes (on the
    /// local-only `control.sock` `view` op, 0 defaults to
    /// [`DEFAULT_VIEW_USAGE_BUDGET_MS`]). Sessions it didn't get to have no
    /// usage, and `HostView::usage_pending` counts them.
    #[serde(default)]
    pub usage_budget_ms: i64,
    /// Which slices to populate (`agents`, `sessions`, `friction`, `history`,
    /// `data`, `usage`). Empty means every slice (also what an older peer
    /// always returns).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub only: Vec<Slice>,
    /// Bypass the serving host's reply cache (used for event-triggered reads so
    /// a cached reply from before the event isn't returned). An older peer
    /// ignores this field.
    #[serde(default, skip_serializing_if = "is_false")]
    pub fresh: bool,
    /// Also include departed (cleaned up) agents in the `agents` slice (`live: false`,
    /// `ended_at` set, `resumable: false`). An older peer ignores this field.
    #[serde(default, skip_serializing_if = "is_false")]
    pub departed: bool,
    /// Cap on departed agents returned per host when `departed` is true; 0 means
    /// [`DEPARTED_LIMIT`] (200), and values above [`DEPARTED_LIMIT`] are clamped to it.
    /// An older peer ignores this field.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub departed_limit: i64,
    /// Task-store schema the requester speaks ([`crate::tasks::TASK_CLIENT_SCHEMA`]);
    /// absent (0) from viewers that predate schema v3, which get
    /// `tasks_error` in place of task rows they would misread (design S0 §3.2).
    #[serde(default)]
    pub schema: u32,
}

impl ManageRequest {
    /// Whether this request asks for `slice`.
    pub fn wants(&self, slice: Slice) -> bool {
        if slice.is_opt_in() {
            self.only.contains(&slice)
        } else {
            self.only.is_empty() || self.only.contains(&slice)
        }
    }
}

impl Default for ManageRequest {
    fn default() -> Self {
        ManageRequest {
            sessions: 0,
            history: DEFAULT_HISTORY,
            untracked: false,
            stale_days: DEFAULT_STALE_DAYS,
            usage_budget_ms: 0,
            only: Vec::new(),
            fresh: false,
            departed: false,
            departed_limit: 0,
            schema: crate::tasks::TASK_CLIENT_SCHEMA,
        }
    }
}

/// Local-only `control.sock` RPC op name that assembles and returns a full
/// [`ManageView`] (local host + peers + merged fleet tasks/decisions +
/// `stage_display`). Never included in `ALL_OPS` or exposed to remote peers.
pub const OP_VIEW: &str = "view";

/// Request payload for the local-only `control.sock` [`OP_VIEW`] (`"view"`) op.
///
/// Flattens [`ManageRequest`] fields at the top level alongside `hosts` and
/// `local` so callers send one flat JSON object matching `agent manage view`
/// options (`--hosts`, `--local`, `--only`, `--fresh`, `--departed`, etc.).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManageViewRequest {
    #[serde(flatten)]
    pub manage: ManageRequest,
    /// Named hosts to query (equivalent to CLI `--hosts`; empty queries this
    /// host and every trusted peer unless `local` is true).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub hosts: Vec<String>,
    /// Query only this host without asking peers (equivalent to CLI `--local`).
    /// Cannot be combined with non-empty `hosts`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub local: bool,
}

/// The fleet as `agent manage view --json` sees it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ManageView {
    #[serde(default)]
    pub at: String,
    /// The host that made the view: the one whose data the `agent manage`
    /// commands act on.
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub hosts: Vec<HostView>,
    /// The task store host(s) that answered for [`Self::tasks`] / [`Self::decisions`]
    /// (comma-separated when multiple stores exist; empty if none or not requested).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tasks_host: String,
    /// Error reaching the task store for [`Self::tasks`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tasks_error: String,
    /// Error reaching the task store for [`Self::decisions`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub decisions_error: String,
    /// Whether this host has an active display namespace that `agent stage` can target
    /// (`Some(true)` = active display, `Some(false)` = `no_display`, `None` = not probed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_display: Option<bool>,
    /// Fleet work items from the task store (`Slice::Tasks`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<TaskRow>,
    /// Fleet operator decisions from the task store (`Slice::Decisions`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<DecisionRow>,
}

/// One host's `OP_MANAGE` projection (flat `agents`, `parent`, `friction` array).
///
/// Built from the same canonical builder in `agent-fleet` as [`FleetHost`].
/// TODO(5d): collapse [`HostView`] and [`AgentRow`] into [`FleetHost`] and
/// [`FleetAgent`] once every consumer reads `agent-wire`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HostView {
    #[serde(default)]
    pub host: String,
    /// Per-process `agent bus run` instance UUID; empty from older peers or
    /// local reads outside a bus.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub bus_instance: String,
    /// Monotonic host state version (starts at 1 per `bus_instance`; 0 when
    /// unknown or from older peers).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub host_ver: u64,
    #[serde(default)]
    pub build: String,
    /// Full canonical build revision (40-hex for git); empty from older peers.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub build_revision: String,
    /// True when the running binary was built with local changes.
    #[serde(default, skip_serializing_if = "is_false")]
    pub local_changes: bool,
    /// False for a host that didn't answer; `error` says why.
    #[serde(default)]
    pub reachable: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    /// The slices this host populated (`empty` means the whole view, as every
    /// host before slice support sends).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slices: Vec<Slice>,
    /// Every recorded agent, flat; `parent` makes the tree. With `--departed`,
    /// also carries up to [`DEPARTED_LIMIT`] departed (cleaned up) agents
    /// (`live: false`), one row per name (newest ended run), excluding live names.
    #[serde(default)]
    pub agents: Vec<AgentRow>,
    /// Departed agent names left out by the cap (`DEPARTED_LIMIT` / `ManageRequest::departed_limit`).
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub departed_omitted: i64,
    /// The host's newest message lines (up to [`crate::MESSAGE_LINES_KEPT`],
    /// oldest first), populated as part of the `agents` slice.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub messages: Vec<MessageLine>,
    /// Sessions, newest first by last write. A subagent's is wherever its own
    /// last write puts it: group them by `parent_session`.
    #[serde(default)]
    pub sessions: Vec<SessionRow>,
    /// Sessions left out by `ManageRequest::sessions`.
    #[serde(default)]
    pub sessions_omitted: i64,
    /// Sessions whose tokens weren't counted within the budget.
    #[serde(default)]
    pub usage_pending: i64,
    #[serde(default)]
    pub friction: Vec<FrictionRow>,
    #[serde(default)]
    pub history: Vec<HistoryRow>,
    #[serde(default)]
    pub data: DataReport,
    /// Its LLM plan limits as llm-exp's usage widget shows them, from the
    /// snapshot llm-exp caches; `None` where there is no such file (or the
    /// host's `agent` is older).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_usage: Option<LlmUsage>,
    /// Active published/cached practice revision on this host (0 when none).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_ver: u64,
    /// Revision last materialized into harness files via `agent practice apply`.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_applied_ver: u64,
    /// True when `practice_ver > 0` and `practice_applied_ver != practice_ver`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub practice_drift: bool,
    /// Practice store view (`Slice::Practice`), filled only by the store host
    /// and only when `only` explicitly asks for `practice`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub practice: Option<PracticeView>,
    /// Host roster and spawn defaults (`Slice::Roster`), filled only when
    /// `only` explicitly asks for `roster`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roster: Option<RosterView>,
}

impl HostView {
    /// Recorded (live) agents on this host (`live == true`).
    pub fn live_agents(&self) -> impl Iterator<Item = &AgentRow> {
        self.agents.iter().filter(|a| a.live)
    }

    /// Departed (cleaned up) agents on this host (`live == false`).
    pub fn departed_agents(&self) -> impl Iterator<Item = &AgentRow> {
        self.agents.iter().filter(|a| !a.live)
    }

    /// Whether this host view includes `slice` (empty [`Self::slices`] means a full default view).
    pub fn has_slice(&self, slice: Slice) -> bool {
        if slice.is_opt_in() {
            self.slices.contains(&slice)
        } else {
            self.slices.is_empty() || self.slices.contains(&slice)
        }
    }

    /// Drops every host slice not listed in `only` and records the kept host
    /// slices in [`Self::slices`]. Fleet-level slices (`tasks`, `decisions`)
    /// are ignored on `HostView`. Used to trim a reply from an older peer that
    /// ignored [`ManageRequest::only`].
    pub fn retain_slices(&mut self, only: &[Slice]) {
        if only.is_empty() {
            return;
        }
        let kept = host_slices(only);
        if !kept.contains(&Slice::Agents) {
            self.agents.clear();
            self.departed_omitted = 0;
            self.messages.clear();
        }
        if !kept.contains(&Slice::Sessions) {
            self.sessions.clear();
            self.sessions_omitted = 0;
            self.usage_pending = 0;
        }
        if !kept.contains(&Slice::Friction) {
            self.friction.clear();
        }
        if !kept.contains(&Slice::History) {
            self.history.clear();
        }
        if !kept.contains(&Slice::Data) {
            self.data = DataReport::default();
        }
        if !kept.contains(&Slice::Usage) {
            self.llm_usage = None;
        }
        if !kept.contains(&Slice::Practice) {
            self.practice = None;
        }
        if !kept.contains(&Slice::Roster) {
            self.roster = None;
        }
        self.slices = if is_all_host_slices(&kept) && !kept.is_empty() {
            Vec::new()
        } else {
            kept
        };
    }
}

/// One recorded (or, with `--departed`, departed) agent in [`HostView`].
///
/// TODO(5d): collapse [`AgentRow`] into [`FleetAgent`] once every consumer
/// reads `agent-wire`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRow {
    #[serde(default)]
    pub name: String,
    /// The agent that spawned it (`name` or `name@host`), "" for a person.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent: String,
    #[serde(default)]
    pub backend: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    /// Terminal session id on this host (`agent-<name>` or adopted session).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session: String,
    /// `g3d-termd` namespace on this host (e.g. `"agents"`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub namespace: String,
    #[serde(default)]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub end_reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    /// Hook or report event name (`PreToolUse`, `Stop`, `PermissionRequest`, ...).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub event: String,
    /// Tool of the last status report (or pending permission prompt).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tool: String,
    /// Full JSON input of a pending permission prompt while `status == "waiting"`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tool_input: String,
    /// When it reached this status.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub since: String,
    /// RFC 3339 timestamp of the last status report.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status_at: String,
    /// RFC 3339 timestamp when the agent record was created.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub created_at: String,
    /// RFC 3339 timestamp when cleanup removed it (empty while live).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ended_at: String,
    /// Messages held for it.
    #[serde(default)]
    pub held: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session_id: String,
    /// Path to the CLI's transcript file on this host, "" when unknown.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub transcript: String,
    /// Transcript harness/dialect (`claude`, `agy`, `kimi`), "" when unknown.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub harness: String,
    /// Byte size of `transcript` on disk, 0 when missing/unknown.
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub transcript_size: i64,
    /// RFC 3339 modification time of `transcript`, "" when missing/unknown.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub transcript_mtime: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    /// What needs a look, as `agent fleet` flags it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flags: Vec<String>,
    /// It has a live record (not cleaned up). Defaults to `true` when omitted
    /// on the wire because older hosts only emit recorded agents.
    #[serde(default = "default_true")]
    pub live: bool,
    /// Whether its terminal session exists; `None` when unknown (older host).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached: Option<bool>,
    /// Whether `agent resume` would continue it.
    #[serde(default)]
    pub resumable: bool,
    #[serde(default)]
    pub adopted: bool,
    /// Current or last turn-boundary restart phase, empty when never restarted.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub restart_state: String,
    /// Monotonic turn-boundary restart generation (0 if never restarted).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub restart_gen: u64,
    /// One-line error or interruption detail for the last failed/interrupted restart.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub restart_error: String,
    /// Practice revision the agent started on (0 if unset).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub practice_ver: u64,
    /// True when the host's active practice revision is newer than the agent's.
    #[serde(default, skip_serializing_if = "is_false")]
    pub practice_stale: bool,
}

impl Default for AgentRow {
    fn default() -> Self {
        AgentRow {
            name: String::new(),
            parent: String::new(),
            backend: String::new(),
            model: String::new(),
            session: String::new(),
            namespace: String::new(),
            status: String::new(),
            end_reason: String::new(),
            detail: String::new(),
            event: String::new(),
            tool: String::new(),
            tool_input: String::new(),
            since: String::new(),
            status_at: String::new(),
            created_at: String::new(),
            ended_at: String::new(),
            held: 0,
            session_id: String::new(),
            transcript: String::new(),
            harness: String::new(),
            transcript_size: 0,
            transcript_mtime: String::new(),
            cwd: String::new(),
            flags: Vec::new(),
            live: default_true(),
            attached: None,
            resumable: false,
            adopted: false,
            restart_state: String::new(),
            restart_gen: 0,
            restart_error: String::new(),
            practice_ver: 0,
            practice_stale: false,
        }
    }
}

impl AgentRow {
    /// Whether this agent is currently running (recorded/live and not `ended`),
    /// consistent with `cleanup_confirm`: active statuses (`idle`, `processing`,
    /// `waiting`, `error`), `unknown`, and empty status count as running while
    /// `live`, whereas `ended` and departed rows (`live == false`) never do.
    pub fn is_running(&self) -> bool {
        self.live && self.status != "ended"
    }
}

/// Where a session stands, for deciding what to do with it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    /// A CLI holds it open now.
    Running,
    /// Not on right now, and nobody ended it: its CLI went away (a reboot, a
    /// closed terminal). `agent resume` or the CLI's own resume continues it.
    Dormant,
    /// Ended on purpose: quit, finished, closed, replaced, or its parent
    /// ended.
    Ended,
    /// An agent's record names it, but its transcript can't be found.
    Missing,
    /// Its status can't be told.
    #[default]
    Unknown,
}

impl SessionState {
    pub fn as_str(&self) -> &'static str {
        match self {
            SessionState::Running => "running",
            SessionState::Dormant => "dormant",
            SessionState::Ended => "ended",
            SessionState::Missing => "missing",
            SessionState::Unknown => "unknown",
        }
    }

    pub fn parse(s: &str) -> Option<SessionState> {
        Some(match s {
            "running" => SessionState::Running,
            "dormant" => SessionState::Dormant,
            "ended" => SessionState::Ended,
            "missing" => SessionState::Missing,
            "unknown" => SessionState::Unknown,
            _ => return None,
        })
    }

    pub const ALL: [SessionState; 5] = [
        SessionState::Running,
        SessionState::Dormant,
        SessionState::Ended,
        SessionState::Missing,
        SessionState::Unknown,
    ];
}

/// One harness session: a transcript, or an agent's session whose transcript
/// is missing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRow {
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub harness: String,
    /// The transcript; "" when there is none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default)]
    pub size: i64,
    /// The transcript's last write.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub mtime: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub project: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub git_branch: String,
    /// The workgroup agent that owns it, "" for a session a person started.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent: String,
    /// The session that started this subagent's.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent_session: String,
    #[serde(default)]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub end_reason: String,
    #[serde(default)]
    pub state: SessionState,
    #[serde(default)]
    pub stale: bool,
    /// A person stopped tracking it (listed only when asked for).
    #[serde(default)]
    pub untracked: bool,
    /// Its own model calls; `None` if they weren't counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    /// Its own and its subagents' tokens together, on a session that started
    /// subagents whose tokens were counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_with_subagents: Option<Tokens>,
}

impl SessionRow {
    /// `harness` and `session_id` together name a session.
    pub fn key(&self) -> String {
        format!("{}:{}", self.harness, self.session_id)
    }
}

/// A friction entry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrictionRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
    #[serde(default)]
    pub filed_by: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub votes: i64,
    /// The entries on other hosts it is linked to, as `id@host`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resolution: String,
    /// Optional store-relative practice file cited by this friction entry.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub practice_path: String,
    /// Canonical hub report item id (`<hub>-t<n>`) backing this row (schema v3
    /// compat read). Empty from pre-v3 hosts.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
}

/// One run of the `agent` command.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryRow {
    #[serde(default)]
    pub at: String,
    /// The agent that ran it, "" for a person.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub exit_code: i64,
    #[serde(default)]
    pub duration_ms: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

/// What a host's agent data takes on disk.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataReport {
    /// The store's directory (`.rmuxai`).
    #[serde(default)]
    pub dir: String,
    /// The database with its write-ahead log.
    #[serde(default)]
    pub db_bytes: i64,
    /// Terminal logs and transcript lists (`logs/`).
    #[serde(default)]
    pub logs_bytes: i64,
    /// Of those, the logs of agents no longer recorded.
    #[serde(default)]
    pub departed_logs_bytes: i64,
    #[serde(default)]
    pub departed_logs: i64,
    /// Rows per table.
    #[serde(default)]
    pub tables: BTreeMap<String, i64>,
    /// Transcripts per harness.
    #[serde(default)]
    pub transcripts: BTreeMap<String, Footprint>,
    #[serde(default)]
    pub backups: Vec<Backup>,
    #[serde(default)]
    pub untracked: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Footprint {
    #[serde(default)]
    pub count: i64,
    #[serde(default)]
    pub bytes: i64,
}

/// A database backup `agent manage backup` made.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Backup {
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub bytes: i64,
    #[serde(default)]
    pub at: String,
}

/// One fleet work item, matching `agent task list --json` / `TaskItem`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRow {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub title: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub body: String,
    /// `open`, `in_progress`, `review`, `green`, `landed`, `installed`, `blocked`,
    /// `done`, or `cancelled`.
    #[serde(default, deserialize_with = "null_default")]
    pub state: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub prev_state: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub blocked_reason: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub blocked_by_decision: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub parent_id: String,
    #[serde(
        default,
        alias = "repo",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub target_hosts: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub installed_hosts: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub owner: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub claim_host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub claim_agent: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub assigned_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub claimed_at: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub self_claimed: bool,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub claim_run_id: i64,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub green_revision: String,
    #[serde(default = "default_task_priority")]
    pub priority: i32,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub created_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub created_at: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub updated_at: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub closed_at: String,
    #[serde(default = "default_task_version")]
    pub version: i64,
}

impl Default for TaskRow {
    fn default() -> Self {
        Self {
            id: String::new(),
            title: String::new(),
            body: String::new(),
            state: "open".to_string(),
            prev_state: String::new(),
            blocked_reason: String::new(),
            blocked_by_decision: false,
            parent_id: String::new(),
            source: String::new(),
            target_hosts: Vec::new(),
            installed_hosts: Vec::new(),
            owner: String::new(),
            claim_host: String::new(),
            claim_agent: String::new(),
            assigned_by: String::new(),
            claimed_at: String::new(),
            self_claimed: false,
            claim_run_id: 0,
            green_revision: String::new(),
            priority: default_task_priority(),
            created_by: String::new(),
            created_at: String::new(),
            updated_at: String::new(),
            closed_at: String::new(),
            version: default_task_version(),
        }
    }
}

/// One verified revision ref attached to a task (`TaskDetail::refs`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRefRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, alias = "repo", deserialize_with = "null_default")]
    pub source: String,
    #[serde(
        default,
        alias = "branch",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub line: String,
    #[serde(default, alias = "commit_sha", deserialize_with = "null_default")]
    pub revision: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub subject: String,
    #[serde(default, deserialize_with = "null_default")]
    pub verified_on: String,
    #[serde(default, deserialize_with = "null_default")]
    pub verified_at: String,
    #[serde(default, alias = "pushed_origin")]
    pub published: bool,
    #[serde(
        default,
        alias = "origin_url",
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub source_url: String,
    #[serde(default)]
    pub is_head: bool,
}

/// One dependency edge (`TaskDetail::deps`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDepRow {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub depends_on: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
}

/// One containment-verified host install record (`TaskDetail::installs`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskInstallRow {
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, alias = "build_commit", deserialize_with = "null_default")]
    pub build_revision: String,
    #[serde(default, deserialize_with = "null_default")]
    pub installed_at: String,
    #[serde(default, deserialize_with = "null_default")]
    pub source: String,
}

/// One timeline note on a task (`TaskDetail::notes`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskNoteRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub author: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub body: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
}

/// One cleanup-tracked artifact on a task (`TaskDetail::artifacts`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskArtifactRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub item_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub ref_value: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_by: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub cleaned_at: String,
}

/// Effective registered check script surfaced on `agent task show --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRegisteredCheckRow {
    #[serde(default, deserialize_with = "null_default")]
    pub name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub sha256: String,
}

/// Full detail for one task, matching `agent task show <id> --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDetail {
    #[serde(flatten)]
    pub item: TaskRow,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub refs: Vec<TaskRefRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub deps: Vec<TaskDepRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub children: Vec<TaskRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub decisions: Vec<DecisionRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub notes: Vec<TaskNoteRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub installs: Vec<TaskInstallRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub artifacts: Vec<TaskArtifactRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_check: Option<TaskRegisteredCheckRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub registered_source_dir: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub install_skips: BTreeMap<String, String>,
}

impl TaskDetail {
    pub fn from_row(item: TaskRow) -> Self {
        Self {
            item,
            ..Self::default()
        }
    }
}

/// One selectable option in a [`DecisionRow`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionOptionRow {
    #[serde(default, deserialize_with = "null_default")]
    pub key: String,
    #[serde(default, deserialize_with = "null_default")]
    pub label: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub detail: String,
}

/// One operator decision, matching `agent decide list --json` / `Decision`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionRow {
    #[serde(default, deserialize_with = "null_default")]
    pub id: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub item_id: String,
    /// `design`, `install`, `push`, or `delete`.
    #[serde(default, deserialize_with = "null_default")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub blocking: bool,
    #[serde(default, deserialize_with = "null_default")]
    pub question: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub question_sha256: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub options: Vec<DecisionOptionRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub recommendation: String,
    /// Required trust level: `relay`, `person`, or `signed`.
    #[serde(default, deserialize_with = "null_default")]
    pub needs: String,
    #[serde(default, deserialize_with = "null_default")]
    pub asked_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub asked_at: String,
    /// `open` or `answered`.
    #[serde(default, deserialize_with = "null_default")]
    pub status: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answer_verbatim: String,
    /// `verbatim` or `summary` (meaningful when `status == "answered"`).
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answer_kind: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub chosen_option: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answered_by: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answered_host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub answered_at: String,
    /// `cli_unverified_person`, `ui_direct`, `relayed`, `signed_presence`, or `""` when none.
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub proof_kind: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub relayed_from_host: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub relayed_msg_ref: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub recorded_after_fact: bool,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    pub relayed_msg_at: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub note_count: i64,
}

/// One non-closing note on a decision (`DecisionDetail::notes`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionNoteRow {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "null_default")]
    pub decision_id: String,
    #[serde(default, deserialize_with = "null_default")]
    pub author: String,
    #[serde(default, deserialize_with = "null_default")]
    pub host: String,
    #[serde(default, deserialize_with = "null_default")]
    pub body: String,
    #[serde(default, deserialize_with = "null_default")]
    pub created_at: String,
}

/// Full detail for one decision, matching `agent decide show <id> --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionDetail {
    #[serde(flatten)]
    pub decision: DecisionRow,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub notes: Vec<DecisionNoteRow>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub shared_msg_decisions: Vec<String>,
}

impl DecisionDetail {
    pub fn from_row(decision: DecisionRow) -> Self {
        Self {
            decision,
            ..Self::default()
        }
    }
}

impl From<crate::tasks::TaskItem> for TaskRow {
    fn from(t: crate::tasks::TaskItem) -> Self {
        Self {
            id: t.id,
            title: t.title,
            body: t.body,
            state: t.state.as_str().to_string(),
            prev_state: t
                .prev_state
                .map(|s| s.as_str().to_string())
                .unwrap_or_default(),
            blocked_reason: t.blocked_reason,
            blocked_by_decision: t.blocked_by_decision,
            parent_id: t.parent_id,
            source: t.source,
            target_hosts: t.target_hosts,
            installed_hosts: t.installed_hosts,
            owner: t.owner,
            claim_host: t.claim_host,
            claim_agent: t.claim_agent,
            assigned_by: t.assigned_by,
            claimed_at: t.claimed_at.format_or_empty(),
            self_claimed: t.self_claimed,
            claim_run_id: t.claim_run_id,
            green_revision: t.green_revision,
            priority: t.priority,
            created_by: t.created_by,
            created_at: t.created_at.format_or_empty(),
            updated_at: t.updated_at.format_or_empty(),
            closed_at: t.closed_at.format_or_empty(),
            version: t.version,
        }
    }
}

impl From<crate::tasks::TaskRef> for TaskRefRow {
    fn from(r: crate::tasks::TaskRef) -> Self {
        Self {
            id: r.id,
            item_id: r.item_id,
            source: r.source,
            line: r.line,
            revision: r.revision,
            subject: r.subject,
            verified_on: r.verified_on,
            verified_at: r.verified_at.format_or_empty(),
            published: r.published,
            source_url: r.source_url,
            is_head: r.is_head,
        }
    }
}

impl From<crate::tasks::TaskDep> for TaskDepRow {
    fn from(d: crate::tasks::TaskDep) -> Self {
        Self {
            item_id: d.item_id,
            depends_on: d.depends_on,
            created_at: d.created_at.format_or_empty(),
        }
    }
}

impl From<crate::tasks::TaskInstall> for TaskInstallRow {
    fn from(i: crate::tasks::TaskInstall) -> Self {
        Self {
            item_id: i.item_id,
            host: i.host,
            build_revision: i.build_revision,
            installed_at: i.installed_at.format_or_empty(),
            source: i.source.as_str().to_string(),
        }
    }
}

impl From<crate::tasks::TaskNote> for TaskNoteRow {
    fn from(n: crate::tasks::TaskNote) -> Self {
        Self {
            id: n.id,
            item_id: n.item_id,
            kind: n.kind.as_str().to_string(),
            author: n.author,
            body: n.body,
            created_at: n.created_at.format_or_empty(),
        }
    }
}

impl From<crate::tasks::TaskArtifact> for TaskArtifactRow {
    fn from(a: crate::tasks::TaskArtifact) -> Self {
        Self {
            id: a.id,
            item_id: a.item_id,
            kind: a.kind.as_str().to_string(),
            host: a.host,
            ref_value: a.ref_value,
            created_by: a.created_by,
            created_at: a.created_at.format_or_empty(),
            cleaned_at: a.cleaned_at.format_or_empty(),
        }
    }
}

impl From<crate::tasks::TaskRegisteredCheck> for TaskRegisteredCheckRow {
    fn from(c: crate::tasks::TaskRegisteredCheck) -> Self {
        Self {
            name: c.name,
            sha256: c.sha256,
        }
    }
}

impl From<crate::tasks::TaskDetail> for TaskDetail {
    fn from(d: crate::tasks::TaskDetail) -> Self {
        Self {
            item: d.item.into(),
            refs: d.refs.into_iter().map(Into::into).collect(),
            deps: d.deps.into_iter().map(Into::into).collect(),
            children: d.children.into_iter().map(Into::into).collect(),
            decisions: d.decisions.into_iter().map(Into::into).collect(),
            notes: d.notes.into_iter().map(Into::into).collect(),
            installs: d.installs.into_iter().map(Into::into).collect(),
            artifacts: d.artifacts.into_iter().map(Into::into).collect(),
            registered_check: d.registered_check.map(Into::into),
            registered_source_dir: d.registered_source_dir,
            install_skips: d.install_skips,
        }
    }
}

impl From<crate::tasks::DecisionOption> for DecisionOptionRow {
    fn from(o: crate::tasks::DecisionOption) -> Self {
        Self {
            key: o.key,
            label: o.label,
            detail: o.detail,
        }
    }
}

impl From<crate::tasks::Decision> for DecisionRow {
    fn from(d: crate::tasks::Decision) -> Self {
        Self {
            id: d.id,
            item_id: d.item_id,
            kind: d.kind.as_str().to_string(),
            blocking: d.blocking,
            question: d.question,
            question_sha256: d.question_sha256,
            options: d.options.into_iter().map(Into::into).collect(),
            recommendation: d.recommendation,
            needs: d.needs.as_str().to_string(),
            asked_by: d.asked_by,
            asked_at: d.asked_at.format_or_empty(),
            status: d.status.as_str().to_string(),
            answer_verbatim: d.answer_verbatim,
            answer_kind: d.answer_kind.as_str().to_string(),
            chosen_option: d.chosen_option,
            answered_by: d.answered_by,
            answered_host: d.answered_host,
            answered_at: d.answered_at.format_or_empty(),
            proof_kind: d
                .proof_kind
                .map(|p| p.as_str().to_string())
                .unwrap_or_default(),
            relayed_from_host: d.relayed_from_host,
            relayed_msg_ref: d.relayed_msg_ref,
            recorded_after_fact: d.recorded_after_fact,
            relayed_msg_at: d.relayed_msg_at.format_or_empty(),
            note_count: d.note_count,
        }
    }
}

impl From<crate::tasks::DecisionNote> for DecisionNoteRow {
    fn from(n: crate::tasks::DecisionNote) -> Self {
        Self {
            id: n.id,
            decision_id: n.decision_id,
            author: n.author,
            host: n.host,
            body: n.body,
            created_at: n.created_at.format_or_empty(),
        }
    }
}

impl From<crate::tasks::DecisionDetail> for DecisionDetail {
    fn from(d: crate::tasks::DecisionDetail) -> Self {
        Self {
            decision: d.decision.into(),
            notes: d.notes.into_iter().map(Into::into).collect(),
            shared_msg_decisions: d.shared_msg_decisions,
        }
    }
}
