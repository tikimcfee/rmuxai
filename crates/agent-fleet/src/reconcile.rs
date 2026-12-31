//! Model-free, level-triggered fleet & task reconciler and 1-line task meter.
//!
//! Pure functions over snapshots (`&[TaskItem]`, `&[TaskArtifact]`,
//! `&[FleetHost]`, persisted alert dedupe keys, injected `now: Time`): shared
//! identically by the hub's background reconciler (`agent bus run`),
//! `agent task reconcile [--dry-run]`, `agent fleet`, and CLI meter formatting
//! (`agent task`, `agent run --task`). Zero I/O, zero sleeps, zero LLM calls.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use agent_base::config::{TasksConfig, format_duration_short};
use agent_bus::{FleetAgent, FleetHost, TaskArtifact, TaskItem, TaskKind, TaskState, Time};
use serde::{Deserialize, Serialize};

/// Idle agent with held messages older than this triggers an `idle_held` stall
/// finding (catches delivery wedges like a TUI overlay covering the prompt).
pub const DEFAULT_IDLE_HELD_AFTER: Duration = Duration::from_secs(2 * 60);

/// Agent `waiting` on a prompt longer than this triggers a `waiting_dialog`
/// stall finding.
pub const DEFAULT_WAITING_DIALOG_AFTER: Duration = Duration::from_secs(5 * 60);

/// Minimum lag between a handoff document's mtime and its repository's `HEAD`
/// commit timestamp before [`ReconcileKind::StaleHandoff`] fires (0 = report
/// every handoff strictly older than `HEAD`).
pub const DEFAULT_STALE_HANDOFF_AFTER: Duration = Duration::ZERO;

/// Minimum age of a landed task's uncleaned artifact before
/// [`ReconcileKind::UncleanedArtifacts`] fires (default: 24h).
pub const DEFAULT_UNCLEANED_ARTIFACT_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

/// Thresholds for [`reconcile_plan`] / [`reconcile_plan_with_artifacts`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileConfig {
    /// Task budget/staleness config (from `Config.tasks`).
    pub tasks: TasksConfig,
    /// Idle-with-held stall threshold (default 2m).
    pub idle_held_after: Duration,
    /// Waiting-dialog stall threshold (default 5m).
    pub waiting_after: Duration,
    /// Minimum doc-to-commit lag for stale handoffs (default 0s).
    pub stale_handoff_after: Duration,
    /// Age threshold for landed+uncleaned task artifacts (default 24h).
    pub uncleaned_artifact_after: Duration,
    /// Hosts (lowercase) whose findings are shown and never sent: the one-way ones. An alert's
    /// text and recipient come from what the host reports, and it may message nobody, so
    /// neither may it through this host's voice.
    pub unsent_hosts: BTreeSet<String>,
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        Self {
            tasks: TasksConfig::default(),
            idle_held_after: DEFAULT_IDLE_HELD_AFTER,
            waiting_after: DEFAULT_WAITING_DIALOG_AFTER,
            stale_handoff_after: DEFAULT_STALE_HANDOFF_AFTER,
            uncleaned_artifact_after: DEFAULT_UNCLEANED_ARTIFACT_AFTER,
            unsent_hosts: BTreeSet::new(),
        }
    }
}

/// Category of a [`ReconcileFinding`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileKind {
    /// Active task has been claimed longer than its non-renewing `--budget`
    /// check-in threshold.
    OverBudget,
    /// Active task has had no new evidence for longer than its stale window.
    StaleTask,
    /// Active task is claimed by an agent that is ended or missing on a
    /// reachable host.
    DeadOwner,
    /// An idle agent has held message(s) waiting longer than `idle_held_after`.
    IdleHeld,
    /// An agent has been `waiting` on a prompt longer than `waiting_after`.
    WaitingDialog,
    /// A reachable host has an active practice snapshot newer than its applied
    /// revision (`practice_applied_ver < practice_ver`).
    UnappliedPractice,
    /// A reachable host is running a replaced/deleted `agent-busd` binary or a
    /// `g3d-termd` daemon whose executable drifted from the installed binary.
    StaleBinary,
    /// A reachable host has a handoff document older than its repository's
    /// `HEAD` commit.
    StaleHandoff,
    /// A landed task still has uncleaned artifact(s) older than
    /// `uncleaned_artifact_after`.
    UncleanedArtifacts,
}

impl ReconcileKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            ReconcileKind::OverBudget => "over_budget",
            ReconcileKind::StaleTask => "stale_task",
            ReconcileKind::DeadOwner => "dead_owner",
            ReconcileKind::IdleHeld => "idle_held",
            ReconcileKind::WaitingDialog => "waiting_dialog",
            ReconcileKind::UnappliedPractice => "unapplied_practice",
            ReconcileKind::StaleBinary => "stale_binary",
            ReconcileKind::StaleHandoff => "stale_handoff",
            ReconcileKind::UncleanedArtifacts => "uncleaned_artifacts",
        }
    }
}

/// One current finding produced by [`reconcile_plan`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileFinding {
    /// Stable dedupe key persisted in `task_meta` under `reconcile_alert:<key>`.
    /// Changes automatically when the underlying state advances (raised budget,
    /// new evidence, new held message, etc.) and disappears when resolved.
    pub key: String,
    pub kind: ReconcileKind,
    /// Human-readable one-line summary (also used as the alert body).
    pub summary: String,
    /// Optional `name@host` live agent recipient for a one-shot hub alert
    /// (`None` when no live agent lead/parent exists -> surfaced in `agent fleet`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

/// The longest summary: other hosts' text goes into it.
const MAX_SUMMARY_CHARS: usize = 500;

/// `s` on one line, and not a long one: it is typed into an agent's terminal, where a newline
/// from another host would end the line and start the next.
fn one_line(s: &str) -> String {
    s.chars()
        .take(MAX_SUMMARY_CHARS)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

/// Output of one pure [`reconcile_plan`] pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcilePlan {
    /// All currently active findings (including already-alerted ones).
    #[serde(default)]
    pub findings: Vec<ReconcileFinding>,
    /// Subset of `findings` whose `key` was not in `alerted_keys` (alerts to
    /// send once and persist).
    #[serde(default)]
    pub new_alerts: Vec<ReconcileFinding>,
    /// Keys of all currently active findings; persisted keys outside this set
    /// are cleared automatically so future recurrences alert cleanly.
    #[serde(default)]
    pub active_keys: BTreeSet<String>,
}

/// One alert delivered during a live reconciliation pass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveredAlert {
    pub key: String,
    pub recipient: String,
    pub summary: String,
}

/// Structured output of one reconciliation pass (shared by the hub background
/// loop, `agent task reconcile [--dry-run] [--json]`, and future UIs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileRunResult {
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub findings: Vec<ReconcileFinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delivered: Vec<DeliveredAlert>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

/// Elapsed seconds from `earlier` to `now`, clamped to 0 (and `None` when
/// `earlier` is zero).
fn elapsed_secs(earlier: &Time, now: &Time) -> Option<u64> {
    if earlier.is_zero() || now.is_zero() {
        return None;
    }
    let delta = now.timestamp().duration_since(earlier.timestamp());
    Some(delta.as_secs().max(0) as u64)
}

/// Formats the FreeHand-style 1-line live meter for an active task item.
///
/// Returns `None` for non-active items or items with no `claimed_at` timestamp.
/// Intentionally factual and non-anchoring: frames `--budget` as a check-in
/// reminder ("check-in at 2h" / "past 2h check-in"), not a quota to fill.
pub fn format_task_meter(item: &TaskItem, now: Time) -> Option<String> {
    if item.state != TaskState::Active || item.claimed_at.is_zero() {
        return None;
    }
    let elapsed = elapsed_secs(&item.claimed_at, &now)?;
    let elapsed_s = format_duration_short(elapsed);
    let budget_part = if item.budget_secs > 0 {
        let b = item.budget_secs as u64;
        let b_s = format_duration_short(b);
        if elapsed >= b {
            format!(" (past {b_s} check-in)")
        } else {
            format!(" (check-in at {b_s})")
        }
    } else {
        String::new()
    };
    let evidence_ts = if !item.last_evidence_at.is_zero() {
        &item.last_evidence_at
    } else {
        &item.claimed_at
    };
    let ev_age = elapsed_secs(evidence_ts, &now).unwrap_or(0);
    let ev_s = format_duration_short(ev_age);
    let short_id = item
        .id
        .rsplit_once("-t")
        .map(|(_, n)| format!("t{n}"))
        .unwrap_or_else(|| item.id.clone());
    let review_part = if item.awaiting_review {
        " · awaiting review"
    } else {
        ""
    };
    Some(format!(
        "meter: {short_id} · elapsed {elapsed_s}{budget_part} · checks {} · last evidence {ev_s} ago{review_part}",
        item.check_runs.max(0)
    ))
}

/// Returns compact meter badges (`"awaiting-review"`, `"over-budget"`, `"stale"`)
/// for `agent task list` on an active task.
pub fn task_meter_badges(item: &TaskItem, now: Time, cfg: &TasksConfig) -> Vec<&'static str> {
    if item.state != TaskState::Active || item.kind != TaskKind::Task || item.claimed_at.is_zero() {
        return Vec::new();
    }
    let mut out = Vec::new();
    if item.awaiting_review {
        out.push("awaiting-review");
    }
    if item.budget_secs > 0
        && let Some(elapsed) = elapsed_secs(&item.claimed_at, &now)
        && elapsed >= item.budget_secs as u64
    {
        out.push("over-budget");
    }
    if !item.awaiting_review {
        let stale_secs = cfg.stale_secs_for(item.budget_secs);
        if stale_secs > 0 {
            let ev = if !item.last_evidence_at.is_zero() {
                &item.last_evidence_at
            } else {
                &item.claimed_at
            };
            if let Some(age) = elapsed_secs(ev, &now)
                && age >= stale_secs as u64
            {
                out.push("stale");
            }
        }
    }
    out
}

/// Flattened live/ended agent index across all reachable hosts.
struct AgentIndex<'a> {
    reachable_hosts: BTreeSet<String>,
    /// `(host_lower, agent_name)` -> `&FleetAgent`.
    by_host_agent: HashMap<(String, String), &'a FleetAgent>,
    /// Live (`status != "ended"`) `name@host` set for recipient resolution.
    live_targets: HashMap<String, String>,
}

impl<'a> AgentIndex<'a> {
    fn build(hosts: &'a [FleetHost]) -> Self {
        let mut idx = Self {
            reachable_hosts: BTreeSet::new(),
            by_host_agent: HashMap::new(),
            live_targets: HashMap::new(),
        };
        for h in hosts {
            if !h.reachable || !h.error.is_empty() {
                continue;
            }
            let h_low = h.host.to_ascii_lowercase();
            idx.reachable_hosts.insert(h_low.clone());
            idx.insert_tree(&h.host, &h_low, &h.agents);
        }
        idx
    }

    fn insert_tree(&mut self, host: &str, host_low: &str, agents: &'a [FleetAgent]) {
        for a in agents {
            self.by_host_agent
                .insert((host_low.to_string(), a.name.clone()), a);
            if a.status != "ended" && a.live {
                let target = format!("{}@{host}", a.name);
                self.live_targets
                    .insert(target.to_ascii_lowercase(), target);
            }
            self.insert_tree(host, host_low, &a.children);
        }
    }

    fn is_host_reachable(&self, host: &str) -> bool {
        self.reachable_hosts.contains(&host.to_ascii_lowercase())
    }

    fn get(&self, host: &str, agent: &str) -> Option<&'a FleetAgent> {
        self.by_host_agent
            .get(&(host.to_ascii_lowercase(), agent.to_string()))
            .copied()
    }

    /// Resolves a candidate `name@host` (or bare `name` on `fallback_host`) to
    /// a live target `name@host`, rejecting `"person"`, `"user"`, or non-live agents.
    fn resolve_live_recipient(&self, raw: &str, fallback_host: &str) -> Option<String> {
        let raw = raw.trim();
        if raw.is_empty() {
            return None;
        }
        let candidate = if let Some((name, host)) = raw.rsplit_once('@') {
            if matches!(name, "person" | "user" | "") || host.is_empty() {
                return None;
            }
            format!("{name}@{host}")
        } else {
            if matches!(raw, "person" | "user") || fallback_host.is_empty() {
                return None;
            }
            format!("{raw}@{fallback_host}")
        };
        self.live_targets
            .get(&candidate.to_ascii_lowercase())
            .cloned()
    }
}

fn short_task_id(id: &str) -> String {
    id.rsplit_once("-t")
        .map(|(_, n)| format!("t{n}"))
        .unwrap_or_else(|| id.to_string())
}

fn task_alert_recipient(item: &TaskItem, idx: &AgentIndex<'_>) -> Option<String> {
    // Prefer the lead who assigned the task (when distinct from the owner),
    // then creator (when distinct from the owner), then the owner's live
    // spawner parent, and finally the live owner itself as a self check-in
    // on owner-only tasks.
    if !item.assigned_by.is_empty()
        && !item.assigned_by.eq_ignore_ascii_case(&item.owner)
        && let Some(r) = idx.resolve_live_recipient(&item.assigned_by, &item.claim_host)
    {
        return Some(r);
    }
    if !item.created_by.is_empty()
        && !item.created_by.eq_ignore_ascii_case(&item.owner)
        && let Some(r) = idx.resolve_live_recipient(&item.created_by, &item.claim_host)
    {
        return Some(r);
    }
    if !item.claim_host.is_empty()
        && !item.claim_agent.is_empty()
        && let Some(owner_agent) = idx.get(&item.claim_host, &item.claim_agent)
        && !owner_agent.spawned_by.is_empty()
        && let Some(r) = idx.resolve_live_recipient(&owner_agent.spawned_by, &item.claim_host)
        && !r.eq_ignore_ascii_case(&item.owner)
    {
        return Some(r);
    }
    idx.resolve_live_recipient(&item.owner, &item.claim_host)
}

fn collect_agent_stalls(
    host: &str,
    agents: &[FleetAgent],
    now: &Time,
    cfg: &ReconcileConfig,
    idx: &AgentIndex<'_>,
    out: &mut Vec<ReconcileFinding>,
) {
    for a in agents {
        if a.status == "idle"
            && a.live
            && a.held > 0
            && let Some(age) = elapsed_secs(&a.oldest_held, now)
            && age >= cfg.idle_held_after.as_secs()
        {
            let ts = a.oldest_held.timestamp().as_second();
            let age_s = format_duration_short(age);
            // Notify the waiting sender of the oldest held message first (covers
            // person-started agents on other hosts whose `spawned_by` is empty),
            // falling back to the agent's live spawner.
            let recipient = idx
                .resolve_live_recipient(&a.oldest_held_from, host)
                .or_else(|| idx.resolve_live_recipient(&a.spawned_by, host));
            let from_part = if a.oldest_held_from.trim().is_empty() {
                String::new()
            } else {
                format!(" from {}", a.oldest_held_from.trim())
            };
            out.push(ReconcileFinding {
                key: format!("idle_held:{}:{}:{ts}", host.to_ascii_lowercase(), a.name),
                kind: ReconcileKind::IdleHeld,
                summary: format!(
                    "stuck delivery: {}@{host} is idle with {} held message(s) (oldest {age_s}{from_part}; check `agent status {}@{host} -v`)",
                    a.name, a.held, a.name
                ),
                recipient,
                task_id: None,
                host: Some(host.to_string()),
                agent: Some(a.name.clone()),
            });
        }
        if a.status == "waiting"
            && a.live
            && let Some(age) = elapsed_secs(&a.since, now)
            && age >= cfg.waiting_after.as_secs()
        {
            let ts = a.since.timestamp().as_second();
            let age_s = format_duration_short(age);
            // Notify the live spawner first; if person-started with a waiting
            // sender's held message, notify that sender.
            let recipient = idx.resolve_live_recipient(&a.spawned_by, host).or_else(|| {
                (a.held > 0)
                    .then(|| idx.resolve_live_recipient(&a.oldest_held_from, host))
                    .flatten()
            });
            let detail_part = if a.detail.trim().is_empty() {
                String::new()
            } else {
                format!(" ({})", a.detail.trim())
            };
            out.push(ReconcileFinding {
                key: format!("waiting:{}:{}:{ts}", host.to_ascii_lowercase(), a.name),
                kind: ReconcileKind::WaitingDialog,
                summary: format!(
                    "waiting prompt: {}@{host} has been waiting for {age_s}{detail_part}",
                    a.name
                ),
                recipient,
                task_id: None,
                host: Some(host.to_string()),
                agent: Some(a.name.clone()),
            });
        }
        collect_agent_stalls(host, &a.children, now, cfg, idx, out);
    }
}

fn collect_host_drift(
    h: &FleetHost,
    cfg: &ReconcileConfig,
    idx: &AgentIndex<'_>,
    out: &mut Vec<ReconcileFinding>,
) {
    let host_low = h.host.to_ascii_lowercase();

    // 2b. Unapplied practice snapshot on a reachable host.
    if h.practice_ver > 0 && h.practice_applied_ver < h.practice_ver {
        out.push(ReconcileFinding {
            key: format!(
                "unapplied_practice:{host_low}:{}:{}",
                h.practice_ver, h.practice_applied_ver
            ),
            kind: ReconcileKind::UnappliedPractice,
            summary: format!(
                "unapplied practice: {} has active v{}, applied v{} (run `agent practice apply --host {}`)",
                h.host, h.practice_ver, h.practice_applied_ver, h.host
            ),
            recipient: None,
            task_id: None,
            host: Some(h.host.clone()),
            agent: None,
        });
    }

    // 2c. Stale running binaries (`agent-busd` unlinked or `g3d-termd` exe drift).
    if h.busd_stale_binary {
        out.push(ReconcileFinding {
            key: format!("stale_binary:{host_low}:busd"),
            kind: ReconcileKind::StaleBinary,
            summary: format!(
                "stale binary: {} agent-busd is running a replaced/deleted binary (run `agent bus restart`)",
                h.host
            ),
            recipient: None,
            task_id: None,
            host: Some(h.host.clone()),
            agent: None,
        });
    }
    if !h.termd_exe_drift.is_empty() {
        let mut sorted = h.termd_exe_drift.clone();
        sorted.sort();
        sorted.dedup();
        out.push(ReconcileFinding {
            key: format!("stale_binary:{host_low}:termd:{}", sorted.join("|")),
            kind: ReconcileKind::StaleBinary,
            summary: format!(
                "stale binary: {} termd exe drift ({})",
                h.host,
                sorted.join("; ")
            ),
            recipient: None,
            task_id: None,
            host: Some(h.host.clone()),
            agent: None,
        });
    }

    // 2d. Stale handoff documents older than repo HEAD.
    let min_lag = cfg.stale_handoff_after.as_secs();
    for ho in &h.handoffs {
        if !ho.error.is_empty() || ho.doc_at.is_zero() || ho.commit_at.is_zero() {
            continue;
        }
        if !ho.doc_at.before(&ho.commit_at) {
            continue;
        }
        let lag = elapsed_secs(&ho.doc_at, &ho.commit_at).unwrap_or(0);
        if lag < min_lag {
            continue;
        }
        let lag_s = format_duration_short(lag);
        // Notify the live agent's spawner (or the idle agent itself) when not
        // actively mid-turn; otherwise surface in fleet/reconcile only.
        let recipient = idx
            .get(&h.host, &ho.agent)
            .filter(|a| a.live && a.status != "processing")
            .and_then(|a| {
                idx.resolve_live_recipient(&a.spawned_by, &h.host)
                    .or_else(|| idx.resolve_live_recipient(&ho.agent, &h.host))
            });
        out.push(ReconcileFinding {
            key: format!("stale_handoff:{host_low}:{}", ho.agent),
            kind: ReconcileKind::StaleHandoff,
            summary: format!(
                "stale handoff: {}@{} doc {} lags HEAD by {lag_s}",
                ho.agent, h.host, ho.path
            ),
            recipient,
            task_id: None,
            host: Some(h.host.clone()),
            agent: Some(ho.agent.clone()),
        });
    }
}

fn collect_uncleaned_artifacts(
    tasks: &[TaskItem],
    artifacts: &[TaskArtifact],
    now: &Time,
    cfg: &ReconcileConfig,
    idx: &AgentIndex<'_>,
    out: &mut Vec<ReconcileFinding>,
) {
    if artifacts.is_empty() {
        return;
    }
    let threshold = cfg.uncleaned_artifact_after.as_secs();
    let closed_by_item: HashMap<&str, &Time> = tasks
        .iter()
        .filter(|t| !t.closed_at.is_zero())
        .map(|t| (t.id.as_str(), &t.closed_at))
        .collect();

    // Group overdue landed+uncleaned artifacts by `(item_id, host_lower)`.
    let mut grouped: BTreeMap<(String, String), Vec<(&TaskArtifact, u64)>> = BTreeMap::new();
    for art in artifacts {
        if !art.cleaned_at.is_zero() {
            continue;
        }
        let since = closed_by_item
            .get(art.item_id.as_str())
            .copied()
            .unwrap_or(&art.created_at);
        let Some(age) = elapsed_secs(since, now) else {
            continue;
        };
        if age < threshold {
            continue;
        }
        grouped
            .entry((art.item_id.clone(), art.host.to_ascii_lowercase()))
            .or_default()
            .push((art, age));
    }

    for ((item_id, host_low), mut items) in grouped {
        items.sort_by_key(|(a, _)| a.id);
        let host_display = items[0].0.host.clone();
        let oldest_age = items.iter().map(|(_, age)| *age).max().unwrap_or(0);
        let age_s = format_duration_short(oldest_age);
        let short = short_task_id(&item_id);
        let ids_part: String = items
            .iter()
            .map(|(a, _)| a.id.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let desc: Vec<String> = items
            .iter()
            .take(3)
            .map(|(a, _)| format!("{}:{}", a.kind.as_str(), a.ref_value))
            .collect();
        let more = if items.len() > 3 {
            format!(" (+{} more)", items.len() - 3)
        } else {
            String::new()
        };
        let recipient = items
            .iter()
            .find_map(|(a, _)| idx.resolve_live_recipient(&a.created_by, &a.host));
        out.push(ReconcileFinding {
            key: format!("uncleaned_artifacts:{item_id}:{host_low}:{ids_part}"),
            kind: ReconcileKind::UncleanedArtifacts,
            summary: format!(
                "uncleaned artifacts: {short} on {host_display} has {} landed uncleaned artifact(s) (oldest {age_s}): {}{more}",
                items.len(),
                desc.join(", ")
            ),
            recipient,
            task_id: Some(item_id),
            host: (!host_display.is_empty()).then_some(host_display),
            agent: None,
        });
    }
}

/// Evaluates all deterministic reconcile predicates over the current task &
/// fleet snapshot (without landed-artifact inputs) and returns active findings
/// plus newly-triggered alerts.
pub fn reconcile_plan(
    tasks: &[TaskItem],
    hosts: &[FleetHost],
    alerted_keys: &BTreeSet<String>,
    now: Time,
    cfg: &ReconcileConfig,
) -> ReconcilePlan {
    reconcile_plan_with_artifacts(tasks, &[], hosts, alerted_keys, now, cfg)
}

/// Evaluates all 9 deterministic reconcile predicates over the current task,
/// landed-uncleaned artifact, and fleet snapshot and returns active findings
/// plus newly-triggered alerts.
pub fn reconcile_plan_with_artifacts(
    tasks: &[TaskItem],
    landed_uncleaned_artifacts: &[TaskArtifact],
    hosts: &[FleetHost],
    alerted_keys: &BTreeSet<String>,
    now: Time,
    cfg: &ReconcileConfig,
) -> ReconcilePlan {
    let idx = AgentIndex::build(hosts);
    let mut findings = Vec::new();

    // 1. Task-level predicates (active non-report tasks).
    for item in tasks {
        if item.state != TaskState::Active || item.kind != TaskKind::Task {
            continue;
        }
        let short_id = short_task_id(&item.id);

        // 1a. Dead / vanished claimant on a reachable host.
        let mut owner_is_dead = false;
        if !item.claim_host.is_empty()
            && !item.claim_agent.is_empty()
            && !matches!(item.claim_agent.as_str(), "person" | "user")
            && idx.is_host_reachable(&item.claim_host)
        {
            let dead_state = match idx.get(&item.claim_host, &item.claim_agent) {
                None => Some("missing"),
                Some(a) if a.status == "ended" || !a.live => Some("ended"),
                Some(_) => None,
            };
            if let Some(why) = dead_state {
                owner_is_dead = true;
                let recipient = task_alert_recipient(item, &idx);
                findings.push(ReconcileFinding {
                    key: format!(
                        "dead_owner:{}:{}@{}",
                        item.id,
                        item.claim_agent,
                        item.claim_host.to_ascii_lowercase()
                    ),
                    kind: ReconcileKind::DeadOwner,
                    summary: format!(
                        "orphaned claim: {short_id} ({}) is claimed by {}@{} ({why})",
                        item.title, item.claim_agent, item.claim_host
                    ),
                    recipient,
                    task_id: Some(item.id.clone()),
                    host: Some(item.claim_host.clone()),
                    agent: Some(item.claim_agent.clone()),
                });
            }
        }

        // 1b. Non-renewing total check-in threshold (`--budget`):
        // tier 1 at 1x budget, and one final tier-2 check-in at 2x budget.
        if item.budget_secs > 0
            && let Some(elapsed) = elapsed_secs(&item.claimed_at, &now)
            && elapsed >= item.budget_secs as u64
        {
            let budget_u = item.budget_secs as u64;
            let tier = if elapsed >= budget_u.saturating_mul(2) {
                2
            } else {
                1
            };
            let elapsed_s = format_duration_short(elapsed);
            let budget_s = format_duration_short(budget_u);
            let label = if tier == 2 { "2x check-in" } else { "check-in" };
            let recipient = task_alert_recipient(item, &idx);
            findings.push(ReconcileFinding {
                key: format!(
                    "budget:{}:{}:{}:t{tier}",
                    item.id,
                    item.claimed_at.timestamp().as_second(),
                    item.budget_secs
                ),
                kind: ReconcileKind::OverBudget,
                summary: format!(
                    "{label}: {short_id} ({}) has been active {elapsed_s} (check-in at {budget_s}; {} check(s), owner {}). Adjust with `agent task update {short_id} --budget <dur>` or wrap up.",
                    item.title,
                    item.check_runs.max(0),
                    item.owner
                ),
                recipient,
                task_id: Some(item.id.clone()),
                host: (!item.claim_host.is_empty()).then(|| item.claim_host.clone()),
                agent: (!item.claim_agent.is_empty()).then(|| item.claim_agent.clone()),
            });
        }

        // 1c. Stale silence window (suppressed if owner is already flagged dead,
        // actively `processing`, or the task is explicitly marked `awaiting_review`).
        let owner_is_processing = !item.claim_host.is_empty()
            && !item.claim_agent.is_empty()
            && idx
                .get(&item.claim_host, &item.claim_agent)
                .is_some_and(|a| a.live && a.status == "processing");
        let stale_secs = cfg.tasks.stale_secs_for(item.budget_secs);
        if !owner_is_dead && !owner_is_processing && !item.awaiting_review && stale_secs > 0 {
            let ev = if !item.last_evidence_at.is_zero() {
                &item.last_evidence_at
            } else {
                &item.claimed_at
            };
            if let Some(age) = elapsed_secs(ev, &now)
                && age >= stale_secs as u64
            {
                let ts = ev.timestamp().as_second();
                let age_s = format_duration_short(age);
                let recipient = task_alert_recipient(item, &idx);
                findings.push(ReconcileFinding {
                    key: format!("stale:{}:{ts}", item.id),
                    kind: ReconcileKind::StaleTask,
                    summary: format!(
                        "stale task: {short_id} ({}) has no new evidence for {age_s} (owner {})",
                        item.title, item.owner
                    ),
                    recipient,
                    task_id: Some(item.id.clone()),
                    host: (!item.claim_host.is_empty()).then(|| item.claim_host.clone()),
                    agent: (!item.claim_agent.is_empty()).then(|| item.claim_agent.clone()),
                });
            }
        }
    }

    // 2. Fleet-level silent stall & drift predicates across all reachable, error-free hosts.
    for h in hosts {
        if !h.reachable || !h.error.is_empty() {
            continue;
        }
        collect_agent_stalls(&h.host, &h.agents, &now, cfg, &idx, &mut findings);
        collect_host_drift(h, cfg, &idx, &mut findings);
    }

    // 3. Aged landed+uncleaned task artifacts.
    collect_uncleaned_artifacts(
        tasks,
        landed_uncleaned_artifacts,
        &now,
        cfg,
        &idx,
        &mut findings,
    );

    for f in &mut findings {
        f.summary = one_line(&f.summary);
        let host = f.host.as_deref().unwrap_or_default().to_ascii_lowercase();
        if cfg.unsent_hosts.contains(&host) {
            f.recipient = None;
        }
    }

    let mut active_keys = BTreeSet::new();
    let mut new_alerts = Vec::new();
    for f in &findings {
        active_keys.insert(f.key.clone());
        if !alerted_keys.contains(&f.key) {
            new_alerts.push(f.clone());
        }
    }

    ReconcilePlan {
        findings,
        new_alerts,
        active_keys,
    }
}

#[cfg(test)]
mod tests {
    use agent_bus::{FleetHandoff, TaskArtifactKind};

    use super::*;

    fn t(unix_secs: i64) -> Time {
        Time::from_utc(jiff::Timestamp::from_second(unix_secs).unwrap())
    }

    fn live_agent(name: &str, status: &str) -> FleetAgent {
        FleetAgent {
            name: name.to_string(),
            status: status.to_string(),
            live: status != "ended",
            ..Default::default()
        }
    }

    fn host(name: &str, reachable: bool, agents: Vec<FleetAgent>) -> FleetHost {
        FleetHost {
            host: name.to_string(),
            reachable,
            agents,
            ..Default::default()
        }
    }

    fn active_task(
        id: &str,
        owner_agent: &str,
        owner_host: &str,
        claimed_at: i64,
        budget: i64,
    ) -> TaskItem {
        TaskItem {
            id: id.to_string(),
            title: format!("Work on {id}"),
            state: TaskState::Active,
            kind: TaskKind::Task,
            owner: format!("{owner_agent}@{owner_host}"),
            claim_agent: owner_agent.to_string(),
            claim_host: owner_host.to_string(),
            assigned_by: format!("lead@{owner_host}"),
            claimed_at: t(claimed_at),
            last_evidence_at: t(claimed_at),
            budget_secs: budget,
            check_runs: 2,
            ..Default::default()
        }
    }

    #[test]
    fn meter_formats_under_over_and_unlimited_check_in() {
        let now = t(10_000);
        let mut item = active_task("hub-t504", "worker", "hub", 10_000 - 18 * 60, 7200);
        item.last_evidence_at = t(10_000 - 4 * 60);
        assert_eq!(
            format_task_meter(&item, now).as_deref(),
            Some("meter: t504 · elapsed 18m (check-in at 2h) · checks 2 · last evidence 4m ago")
        );

        item.claimed_at = t(10_000 - (2 * 3600 + 14 * 60));
        assert_eq!(
            format_task_meter(&item, now).as_deref(),
            Some(
                "meter: t504 · elapsed 2h14m (past 2h check-in) · checks 2 · last evidence 4m ago"
            )
        );

        item.budget_secs = 0;
        assert_eq!(
            format_task_meter(&item, now).as_deref(),
            Some("meter: t504 · elapsed 2h14m · checks 2 · last evidence 4m ago")
        );

        item.awaiting_review = true;
        assert_eq!(
            format_task_meter(&item, now).as_deref(),
            Some("meter: t504 · elapsed 2h14m · checks 2 · last evidence 4m ago · awaiting review")
        );

        item.state = TaskState::Done;
        assert_eq!(format_task_meter(&item, now), None);
    }

    #[test]
    fn over_budget_is_not_renewed_by_new_evidence_and_rearms_when_raised() {
        let now = t(20_000);
        let mut item = active_task("hub-t1", "worker", "hub", 20_000 - 7300, 7200);
        // Fresh evidence 60s ago must NOT reset the non-renewing 2h check-in!
        item.last_evidence_at = t(20_000 - 60);
        let hosts = vec![host(
            "hub",
            true,
            vec![
                live_agent("lead", "idle"),
                live_agent("worker", "processing"),
            ],
        )];
        let cfg = ReconcileConfig::default();

        let p1 = reconcile_plan(&[item.clone()], &hosts, &BTreeSet::new(), now, &cfg);
        assert_eq!(p1.findings.len(), 1);
        assert_eq!(p1.findings[0].kind, ReconcileKind::OverBudget);
        assert_eq!(p1.findings[0].recipient.as_deref(), Some("lead@hub"));
        assert_eq!(p1.new_alerts.len(), 1);

        // Second pass with persisted key emits zero duplicate alerts.
        let p2 = reconcile_plan(&[item.clone()], &hosts, &p1.active_keys, now, &cfg);
        assert_eq!(p2.findings.len(), 1);
        assert!(p2.new_alerts.is_empty());

        // Crossing 2x budget triggers one final tier-2 check-in alert.
        let at_2x = t(20_000 + 7_300);
        let p2x = reconcile_plan(&[item.clone()], &hosts, &p1.active_keys, at_2x, &cfg);
        assert_eq!(p2x.new_alerts.len(), 1);
        assert_eq!(p2x.new_alerts[0].key, "budget:hub-t1:12700:7200:t2");
        assert!(p2x.new_alerts[0].summary.starts_with("2x check-in:"));

        // Raising budget to 4h clears the finding; crossing 4h later re-arms with a new key.
        item.budget_secs = 14_400;
        let p3 = reconcile_plan(&[item.clone()], &hosts, &p1.active_keys, now, &cfg);
        assert!(p3.findings.is_empty());
        assert!(p3.active_keys.is_empty());

        let later = t(20_000 + 8_000);
        item.last_evidence_at = t(20_000 + 7_950);
        let p4 = reconcile_plan(&[item], &hosts, &p1.active_keys, later, &cfg);
        assert_eq!(p4.new_alerts.len(), 1);
        assert_eq!(p4.new_alerts[0].key, "budget:hub-t1:12700:14400:t1");
    }

    #[test]
    fn stale_is_suppressed_while_processing_or_awaiting_review_and_dead_owner_skips_error_host() {
        let now = t(20_000);
        let mut item = active_task("hub-t2", "worker", "hub", 20_000 - 2400, 7200);
        let cfg = ReconcileConfig::default();

        // Actively processing builder must NOT fire StaleTask even 40m since last task note.
        let hosts_busy = vec![host(
            "hub",
            true,
            vec![
                live_agent("lead", "idle"),
                live_agent("worker", "processing"),
            ],
        )];
        let p_busy = reconcile_plan(&[item.clone()], &hosts_busy, &BTreeSet::new(), now, &cfg);
        assert!(
            p_busy.findings.is_empty(),
            "processing builder must not be flagged stale: {:?}",
            p_busy.findings
        );

        // Once idle past the 30m stale cap without evidence, StaleTask fires.
        let hosts_idle = vec![host(
            "hub",
            true,
            vec![live_agent("lead", "idle"), live_agent("worker", "idle")],
        )];
        let p1 = reconcile_plan(&[item.clone()], &hosts_idle, &BTreeSet::new(), now, &cfg);
        assert_eq!(p1.findings.len(), 1);
        assert_eq!(p1.findings[0].kind, ReconcileKind::StaleTask);

        // Marking awaiting_review suppresses StaleTask and swaps the badge.
        item.awaiting_review = true;
        let p_rev = reconcile_plan(&[item.clone()], &hosts_idle, &BTreeSet::new(), now, &cfg);
        assert!(
            p_rev.findings.is_empty(),
            "awaiting-review task must not fire false StaleTask alert: {:?}",
            p_rev.findings
        );
        assert_eq!(
            task_meter_badges(&item, now, &cfg.tasks),
            vec!["awaiting-review"]
        );
        item.awaiting_review = false;

        // Fresh evidence clears stale.
        item.last_evidence_at = t(20_000 - 300);
        let p2 = reconcile_plan(&[item.clone()], &hosts_idle, &p1.active_keys, now, &cfg);
        assert!(p2.findings.is_empty());

        // Ended worker on reachable host fires DeadOwner (and suppresses redundant StaleTask).
        item.last_evidence_at = t(20_000 - 2400);
        let hosts_dead = vec![host(
            "hub",
            true,
            vec![live_agent("lead", "idle"), live_agent("worker", "ended")],
        )];
        let p3 = reconcile_plan(&[item.clone()], &hosts_dead, &BTreeSet::new(), now, &cfg);
        assert_eq!(p3.findings.len(), 1);
        assert_eq!(p3.findings[0].kind, ReconcileKind::DeadOwner);

        // Unreachable host OR reachable host carrying a partial-read error must NOT falsely flag DeadOwner.
        let hosts_down = vec![host("hub", false, vec![])];
        let p4 = reconcile_plan(&[item.clone()], &hosts_down, &BTreeSet::new(), now, &cfg);
        assert!(
            p4.findings
                .iter()
                .all(|f| f.kind != ReconcileKind::DeadOwner)
        );

        let mut partial = host("hub", true, vec![]);
        partial.error = "partial snapshot read".to_string();
        let p5 = reconcile_plan(&[item], &[partial], &BTreeSet::new(), now, &cfg);
        assert!(
            p5.findings
                .iter()
                .all(|f| f.kind != ReconcileKind::DeadOwner)
        );
    }

    #[test]
    fn detects_idle_held_wedge_notifies_waiting_sender_even_for_person_started_agent() {
        let now = t(30_000);
        // Person-started agent on m2 (spawned_by = "") with a held message from caller@hub:
        // alert must reach caller@hub, NOT be dropped!
        let mut wedged = live_agent("general-m2", "idle");
        wedged.held = 1;
        wedged.oldest_held = t(30_000 - 180); // 3m >= 2m
        wedged.oldest_held_from = "caller@hub".to_string();
        wedged.spawned_by = String::new();

        let mut waiting = live_agent("helper", "waiting");
        waiting.since = t(30_000 - 360); // 6m >= 5m
        waiting.detail = "permission: Bash: rm -rf build".to_string();
        waiting.spawned_by = "lead".to_string();

        let hosts = vec![
            host(
                "hub",
                true,
                vec![
                    live_agent("lead", "idle"),
                    live_agent("caller", "idle"),
                    waiting,
                ],
            ),
            host("m2", true, vec![wedged]),
        ];
        let cfg = ReconcileConfig::default();
        let plan = reconcile_plan(&[], &hosts, &BTreeSet::new(), now, &cfg);
        assert_eq!(plan.findings.len(), 2);
        let idle_held = plan
            .findings
            .iter()
            .find(|f| f.kind == ReconcileKind::IdleHeld)
            .unwrap();
        assert_eq!(idle_held.recipient.as_deref(), Some("caller@hub"));
        assert!(idle_held.summary.contains("from caller@hub"));

        let waiting_f = plan
            .findings
            .iter()
            .find(|f| f.kind == ReconcileKind::WaitingDialog)
            .unwrap();
        assert_eq!(waiting_f.recipient.as_deref(), Some("lead@hub"));
    }

    /// A one-way host may message nobody. What it reports is still shown, but it can't pick who
    /// this host writes to, nor what it writes.
    #[test]
    fn a_one_way_hosts_reports_reach_no_agent() {
        let now = t(30_000);
        let mut waiting = live_agent("helper", "waiting");
        waiting.since = t(30_000 - 600);
        waiting.spawned_by = "lead@hub".to_string();
        waiting.detail = "prompt\nrm -rf build".to_string();
        let mut wedged = live_agent("other", "idle");
        wedged.held = 1;
        wedged.oldest_held = t(30_000 - 600);
        wedged.oldest_held_from = "worker@phone".to_string();
        let hosts = vec![
            host("hub", true, vec![live_agent("lead", "idle")]),
            host("phone", true, vec![live_agent("worker", "idle")]),
            host("Web", true, vec![waiting, wedged]),
        ];
        let plan = |unsent: &[&str]| {
            let cfg = ReconcileConfig {
                unsent_hosts: unsent.iter().map(|h| h.to_string()).collect(),
                ..Default::default()
            };
            reconcile_plan(&[], &hosts, &BTreeSet::new(), now, &cfg)
        };
        let recipients = |p: &ReconcilePlan| -> Vec<Option<String>> {
            p.new_alerts.iter().map(|f| f.recipient.clone()).collect()
        };
        let ordinary = plan(&[]);
        assert_eq!(
            recipients(&ordinary),
            [
                Some("lead@hub".to_string()),
                Some("worker@phone".to_string())
            ]
        );
        // Whoever it comes from, it is one line.
        for f in &ordinary.findings {
            assert!(!f.summary.contains('\n'), "{:?}", f.summary);
        }
        let one_way = plan(&["web"]);
        assert_eq!(recipients(&one_way), [None, None]);
        assert_eq!(one_way.findings.len(), 2, "still shown");
    }

    #[test]
    fn detects_unapplied_practice_stale_binary_stale_handoff_and_uncleaned_artifacts() {
        let now = t(200_000);
        let mut h = host(
            "node-a",
            true,
            vec![live_agent("lead", "idle"), {
                let mut w = live_agent("worker", "idle");
                w.spawned_by = "lead".into();
                w
            }],
        );
        h.practice_ver = 12;
        h.practice_applied_ver = 10;
        h.busd_stale_binary = true;
        h.termd_exe_drift = vec!["brain ns=agents running stale binary".into()];
        h.handoffs = vec![FleetHandoff {
            agent: "worker".into(),
            path: "/srv/repo/docs/lanes/worker.md".into(),
            doc_at: t(200_000 - 7200),
            commit_at: t(200_000 - 3600),
            error: String::new(),
        }];

        let old_artifact = TaskArtifact {
            id: 7,
            item_id: "node-a-t42".into(),
            kind: TaskArtifactKind::Checkout,
            host: "node-a".into(),
            ref_value: "/var/tmp/repo-wt1".into(),
            created_by: "worker@node-a".into(),
            created_at: t(200_000 - 30 * 3600), // 30h >= 24h default
            cleaned_at: Time::zero(),
        };
        let fresh_artifact = TaskArtifact {
            id: 8,
            item_id: "node-a-t43".into(),
            kind: TaskArtifactKind::Line,
            host: "node-a".into(),
            ref_value: "wt/fresh".into(),
            created_by: "worker@node-a".into(),
            created_at: t(200_000 - 3600), // 1h < 24h -> must NOT fire
            cleaned_at: Time::zero(),
        };

        let cfg = ReconcileConfig::default();
        let plan = reconcile_plan_with_artifacts(
            &[],
            &[old_artifact, fresh_artifact],
            &[h],
            &BTreeSet::new(),
            now,
            &cfg,
        );

        let kinds: Vec<ReconcileKind> = plan.findings.iter().map(|f| f.kind).collect();
        assert!(
            kinds.contains(&ReconcileKind::UnappliedPractice),
            "{kinds:?}"
        );
        assert_eq!(
            kinds
                .iter()
                .filter(|&&k| k == ReconcileKind::StaleBinary)
                .count(),
            2,
            "both busd and termd drift must fire StaleBinary: {kinds:?}"
        );
        assert!(kinds.contains(&ReconcileKind::StaleHandoff), "{kinds:?}");
        assert!(
            kinds.contains(&ReconcileKind::UncleanedArtifacts),
            "{kinds:?}"
        );

        let art_f = plan
            .findings
            .iter()
            .find(|f| f.kind == ReconcileKind::UncleanedArtifacts)
            .unwrap();
        assert_eq!(art_f.task_id.as_deref(), Some("node-a-t42"));
        assert_eq!(art_f.recipient.as_deref(), Some("worker@node-a"));

        // ReconcilePlan & ReconcileRunResult round-trip Serialize + Deserialize.
        let plan_json = serde_json::to_string(&plan).unwrap();
        assert_eq!(
            serde_json::from_str::<ReconcilePlan>(&plan_json).unwrap(),
            plan
        );
        let run_res = ReconcileRunResult {
            dry_run: true,
            findings: plan.findings.clone(),
            delivered: vec![DeliveredAlert {
                key: "k".into(),
                recipient: "lead@node-a".into(),
                summary: "msg".into(),
            }],
            errors: Vec::new(),
        };
        let run_json = serde_json::to_string(&run_res).unwrap();
        assert_eq!(
            serde_json::from_str::<ReconcileRunResult>(&run_json).unwrap(),
            run_res
        );
    }

    #[test]
    fn uncleaned_artifacts_ages_from_closed_at_not_created_at() {
        let now = t(500_000);
        let h = host("node-a", true, vec![live_agent("worker", "idle")]);
        let cfg = ReconcileConfig::default();

        // Task closed 2h ago, but its worktree artifact was created 72h ago:
        // must age from `closed_at` (2h < 24h), NOT `created_at` (72h >= 24h).
        let recently_closed = TaskItem {
            id: "node-a-t10".into(),
            kind: TaskKind::Task,
            state: TaskState::Done,
            closed_at: t(500_000 - 2 * 3600),
            ..Default::default()
        };
        let recent_landing_art = TaskArtifact {
            id: 1,
            item_id: "node-a-t10".into(),
            kind: TaskArtifactKind::Checkout,
            host: "node-a".into(),
            ref_value: "/var/tmp/repo-recent".into(),
            created_by: "worker@node-a".into(),
            created_at: t(500_000 - 72 * 3600),
            cleaned_at: Time::zero(),
        };

        // Task closed 26h ago with an artifact created 120h ago: must fire with
        // landing age `26h` (not creation age `5d`).
        let old_closed = TaskItem {
            id: "node-a-t11".into(),
            kind: TaskKind::Task,
            state: TaskState::Done,
            closed_at: t(500_000 - 26 * 3600),
            ..Default::default()
        };
        let overdue_art = TaskArtifact {
            id: 2,
            item_id: "node-a-t11".into(),
            kind: TaskArtifactKind::Checkout,
            host: "node-a".into(),
            ref_value: "/var/tmp/repo-overdue".into(),
            created_by: "worker@node-a".into(),
            created_at: t(500_000 - 120 * 3600),
            cleaned_at: Time::zero(),
        };

        let plan = reconcile_plan_with_artifacts(
            &[recently_closed, old_closed],
            &[recent_landing_art, overdue_art],
            &[h],
            &BTreeSet::new(),
            now,
            &cfg,
        );
        let uncleaned: Vec<&ReconcileFinding> = plan
            .findings
            .iter()
            .filter(|f| f.kind == ReconcileKind::UncleanedArtifacts)
            .collect();
        assert_eq!(uncleaned.len(), 1, "{uncleaned:?}");
        assert_eq!(uncleaned[0].task_id.as_deref(), Some("node-a-t11"));
        assert!(
            uncleaned[0].summary.contains("oldest 1d2h"),
            "expected landing age 1d2h, got: {}",
            uncleaned[0].summary
        );
    }

    #[test]
    fn unapplied_practice_clears_after_zero_harness_apply() {
        let now = t(200_000);
        let cfg = ReconcileConfig::default();

        let mut h = host("headless", true, Vec::new());
        h.practice_ver = 15;
        h.practice_applied_ver = 0;
        let before = reconcile_plan(&[], std::slice::from_ref(&h), &BTreeSet::new(), now, &cfg);
        assert!(
            before
                .findings
                .iter()
                .any(|f| f.kind == ReconcileKind::UnappliedPractice),
            "{:?}",
            before.findings
        );

        // Once `agent practice apply` stamps applied.json even with 0 harnesses,
        // `practice_applied_ver` matches `practice_ver` and the finding clears.
        h.practice_applied_ver = 15;
        let after = reconcile_plan(&[], &[h], &BTreeSet::new(), now, &cfg);
        assert!(
            !after
                .findings
                .iter()
                .any(|f| f.kind == ReconcileKind::UnappliedPractice),
            "{:?}",
            after.findings
        );
    }

    #[test]
    fn stale_handoff_does_not_realert_on_subsequent_commits() {
        let now = t(300_000);
        let cfg = ReconcileConfig::default();
        let make_host = |commit_ts: i64| {
            let mut h = host(
                "node-a",
                true,
                vec![live_agent("lead", "idle"), {
                    let mut w = live_agent("worker", "idle");
                    w.spawned_by = "lead".into();
                    w
                }],
            );
            h.handoffs = vec![FleetHandoff {
                agent: "worker".into(),
                path: "/srv/repo/docs/lanes/worker.md".into(),
                doc_at: t(300_000 - 7200),
                commit_at: t(commit_ts),
                error: String::new(),
            }];
            h
        };

        // First commit after handoff triggers one alert.
        let p1 = reconcile_plan(
            &[],
            &[make_host(300_000 - 3600)],
            &BTreeSet::new(),
            now,
            &cfg,
        );
        assert_eq!(p1.new_alerts.len(), 1);
        let alerted: BTreeSet<String> = p1.new_alerts.iter().map(|f| f.key.clone()).collect();

        // A later commit on the same stale handoff must NOT re-alert.
        let p2 = reconcile_plan(&[], &[make_host(300_000 - 600)], &alerted, now, &cfg);
        assert!(
            p2.findings
                .iter()
                .any(|f| f.kind == ReconcileKind::StaleHandoff),
            "stale handoff finding stays visible"
        );
        assert!(
            p2.new_alerts.is_empty(),
            "subsequent commit must not re-alert: {:?}",
            p2.new_alerts
        );
    }
}
