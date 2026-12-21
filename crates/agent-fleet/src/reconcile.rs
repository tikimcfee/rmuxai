//! Model-free, level-triggered fleet & task reconciler and 1-line task meter.
//!
//! Pure functions over snapshots (`&[TaskItem]`, `&[FleetHost]`, persisted
//! alert dedupe keys, injected `now: Time`): shared identically by the hub's
//! background reconciler (`agent bus run`), `agent task reconcile [--dry-run]`,
//! `agent fleet`, and CLI meter formatting (`agent task`, `agent run --task`).
//! Zero I/O, zero sleeps, zero LLM calls.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use agent_base::config::{TasksConfig, format_duration_short};
use agent_bus::{FleetAgent, FleetHost, TaskItem, TaskKind, TaskState, Time};
use serde::Serialize;

/// Idle agent with held messages older than this triggers an `idle_held` stall
/// finding (catches delivery wedges like a TUI overlay covering the prompt).
pub const DEFAULT_IDLE_HELD_AFTER: Duration = Duration::from_secs(2 * 60);

/// Agent `waiting` on a prompt longer than this triggers a `waiting_dialog`
/// stall finding.
pub const DEFAULT_WAITING_DIALOG_AFTER: Duration = Duration::from_secs(5 * 60);

/// Thresholds for [`reconcile_plan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileConfig {
    /// Task budget/staleness config (from `Config.tasks`).
    pub tasks: TasksConfig,
    /// Idle-with-held stall threshold (default 2m).
    pub idle_held_after: Duration,
    /// Waiting-dialog stall threshold (default 5m).
    pub waiting_after: Duration,
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        Self {
            tasks: TasksConfig::default(),
            idle_held_after: DEFAULT_IDLE_HELD_AFTER,
            waiting_after: DEFAULT_WAITING_DIALOG_AFTER,
        }
    }
}

/// Category of a [`ReconcileFinding`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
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
}

impl ReconcileKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            ReconcileKind::OverBudget => "over_budget",
            ReconcileKind::StaleTask => "stale_task",
            ReconcileKind::DeadOwner => "dead_owner",
            ReconcileKind::IdleHeld => "idle_held",
            ReconcileKind::WaitingDialog => "waiting_dialog",
        }
    }
}

/// One current finding produced by [`reconcile_plan`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

/// Output of one pure [`reconcile_plan`] pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ReconcilePlan {
    /// All currently active findings (including already-alerted ones).
    pub findings: Vec<ReconcileFinding>,
    /// Subset of `findings` whose `key` was not in `alerted_keys` (alerts to
    /// send once and persist).
    pub new_alerts: Vec<ReconcileFinding>,
    /// Keys of all currently active findings; persisted keys outside this set
    /// are cleared automatically so future recurrences alert cleanly.
    pub active_keys: BTreeSet<String>,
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
    Some(format!(
        "meter: {short_id} · elapsed {elapsed_s}{budget_part} · checks {} · last evidence {ev_s} ago",
        item.check_runs.max(0)
    ))
}

/// Returns compact meter badges (`"over-budget"`, `"stale"`) for `agent task list`
/// on an active task.
pub fn task_meter_badges(item: &TaskItem, now: Time, cfg: &TasksConfig) -> Vec<&'static str> {
    if item.state != TaskState::Active || item.kind != TaskKind::Task || item.claimed_at.is_zero() {
        return Vec::new();
    }
    let mut out = Vec::new();
    if item.budget_secs > 0
        && let Some(elapsed) = elapsed_secs(&item.claimed_at, &now)
        && elapsed >= item.budget_secs as u64
    {
        out.push("over-budget");
    }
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

/// Evaluates all 5 deterministic reconcile predicates over the current task &
/// fleet snapshot and returns active findings plus newly-triggered alerts.
pub fn reconcile_plan(
    tasks: &[TaskItem],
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
        let short_id = item
            .id
            .rsplit_once("-t")
            .map(|(_, n)| format!("t{n}"))
            .unwrap_or_else(|| item.id.clone());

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

        // 1c. Stale silence window (suppressed if owner is already flagged dead
        // or is actively `processing` — ordinary editing/commits without task updates).
        let owner_is_processing = !item.claim_host.is_empty()
            && !item.claim_agent.is_empty()
            && idx
                .get(&item.claim_host, &item.claim_agent)
                .is_some_and(|a| a.live && a.status == "processing");
        let stale_secs = cfg.tasks.stale_secs_for(item.budget_secs);
        if !owner_is_dead && !owner_is_processing && stale_secs > 0 {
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

    // 2. Fleet-level silent stall predicates across all reachable, error-free hosts.
    for h in hosts {
        if !h.reachable || !h.error.is_empty() {
            continue;
        }
        collect_agent_stalls(&h.host, &h.agents, &now, cfg, &idx, &mut findings);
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
    fn stale_is_suppressed_while_processing_and_dead_owner_skips_error_host() {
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
}
