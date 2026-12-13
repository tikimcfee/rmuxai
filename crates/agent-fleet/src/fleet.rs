//! Cross-host fleet snapshot, peer gathering, and plain-text rendering
//! (`docs/FLEET.md`, section ``"`agent fleet`"``).
//!
//! Every field and flag is decided strictly from state (SQLite store, session
//! discovery metadata, git commit vs. handoff mtime, systemd/process job state,
//! and peer RPC replies) — never by scraping terminal or log lines.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use agent_base::config::Config;
use agent_base::gostd::strconv;
use agent_bus::{
    Context, FLEET_TIMEOUT, FleetAgent, FleetFriction, FleetHost, FleetLongSession, FleetReport,
    FleetRequest, FleetView, RpcClient, Time,
};
use agent_discovery::{Overrides as DiscoveryOverrides, dirs as discovery_dirs, new_index};
use agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_UNKNOWN, AGENT_STATUS_WAITING, AgentService, FleetFn,
    one_line,
};
use agent_store::task_items::TaskItemFilter;
use agent_store::{Agent, AgentEvent, Store, Time as StoreTime};
use agent_transcript::{KIND_SYSTEM, read_file as read_transcript_file};
use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};
use rusqlite::{Connection, OpenFlags};

use crate::snapshot::{HostReadOptions, build_host_snapshot, collect_canonical_agents};

/// Status `waiting` strictly longer than this raises `stuck: waiting <dur>`.
pub const WAITING_STUCK_AFTER: Duration = Duration::from_secs(10 * 60);

/// Held message count at or above this raises `stuck: <N> held, oldest <dur>`.
pub const HELD_STUCK_COUNT: i64 = 3;

/// Oldest held message strictly older than this raises `stuck: <N> held, oldest <dur>`.
pub const HELD_STUCK_AFTER: Duration = Duration::from_secs(10 * 60);

/// Rolling window (days) for `--report` session and message counts.
pub const REPORT_WINDOW_DAYS: i64 = 7;

/// Live agents older than this appear in `FleetReport::long_sessions`.
pub const LONG_SESSION_AFTER: Duration = Duration::from_secs(3 * 24 * 60 * 60);

/// Per-peer timeout used when querying `fleet` (and `list` fallback).
pub const GATHER_TIMEOUT: Duration = FLEET_TIMEOUT;

/// Optional hook returning a running CLI session's own name/title for an agent.
pub type SessionNameFn = dyn Fn(&Agent, &str) -> Option<String> + Send + Sync;

/// Running binary build metadata stamped onto a local [`FleetHost`] snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostBuild {
    /// Short display id, e.g. `"c7253f9-dirty"` or `"0.2.0"`.
    pub build: String,
    /// Full canonical VCS revision (40-hex for git), or `""` outside a checkout.
    pub build_revision: String,
    /// Whether the binary was built from a tree with local changes.
    pub local_changes: bool,
}

/// Options controlling [`local`] and [`gather`].
#[derive(Clone, Default)]
pub struct Options {
    /// Populate [`FleetHost::report`] with 7-day and long-session baselines.
    pub report: bool,
    /// Optional clock override for deterministic threshold tests (`None` uses
    /// [`Time::now`]).
    pub now: Option<Time>,
    /// Optional session-name reader override (until `agent_backend`'s
    /// session-name reader is wired in).
    pub session_name: Option<Arc<SessionNameFn>>,
}

impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("report", &self.report)
            .field("now", &self.now)
            .field("has_session_name_fn", &self.session_name.is_some())
            .finish()
    }
}

/// Builds a [`FleetFn`] closure suitable for [`agent_service::RpcExtras::fleet`].
pub fn rpc_handler(
    service: Arc<AgentService>,
    store: Arc<Store>,
    cfg: Config,
    build: HostBuild,
) -> FleetFn {
    rpc_handler_with_version(service, store, cfg, build, None)
}

/// Builds a [`FleetFn`] closure wired to this bus's monotonic
/// [`agent_bus::HostVersionState`]. Captures `(bus_instance, host_ver)`
/// **before** reading SQLite so the stamped version is never newer than the
/// snapshot contents.
pub fn rpc_handler_with_version(
    service: Arc<AgentService>,
    store: Arc<Store>,
    _cfg: Config,
    build: HostBuild,
    host_ver: Option<Arc<agent_bus::HostVersionState>>,
) -> FleetFn {
    Box::new(move |_ctx, req| {
        let version_stamp = host_ver.as_ref().map(|v| v.snapshot());
        let live_cfg = service.live_config();
        local_with_version(
            &service,
            &store,
            &live_cfg,
            &build,
            &Options {
                report: req.report,
                ..Default::default()
            },
            version_stamp,
        )
    })
}

/// Collects every recorded local agent's resolved status, flags, and metadata
/// via the canonical host-read pipeline without touching handoff git repos,
/// jobs, focus, friction, or findings.
pub fn local_agents(
    service: &AgentService,
    store: &Store,
    cfg: &Config,
    opts: &Options,
) -> Result<Vec<FleetAgent>> {
    let now = opts.now.unwrap_or_else(agent_bus::time_now);
    collect_canonical_agents(service, store, cfg, now, opts.session_name.as_deref())
}

/// Builds this host's [`FleetHost`] snapshot strictly from state via the
/// canonical host-read builder.
pub fn local(
    service: &AgentService,
    store: &Store,
    cfg: &Config,
    build: &HostBuild,
    opts: &Options,
) -> Result<FleetHost> {
    local_with_version(service, store, cfg, build, opts, None)
}

/// Same as [`local`], stamping an optional `(bus_instance, host_ver)` captured
/// before reading SQLite.
pub fn local_with_version(
    service: &AgentService,
    store: &Store,
    cfg: &Config,
    build: &HostBuild,
    opts: &Options,
    version_stamp: Option<(String, u64)>,
) -> Result<FleetHost> {
    let snap = build_host_snapshot(
        service,
        store,
        cfg,
        build,
        &HostReadOptions {
            now: opts.now,
            session_name: opts.session_name.clone(),
            include_agents: true,
            include_fleet_meta: true,
            include_report: opts.report,
            include_practice: true,
            version_stamp,
            ..Default::default()
        },
    )?;
    Ok(snap.into_fleet_host())
}

/// The most open findings `agent fleet` lists per host (it counts them all).
const FINDINGS_SHOWN: usize = 10;

/// Computes the diagnostic flags for a single [`FleetAgent`] at instant `now`.
pub fn agent_flags(agent: &FleetAgent, now: Time) -> Vec<String> {
    let mut flags = Vec::new();

    if agent.status == AGENT_STATUS_WAITING.as_str() && !agent.since.is_zero() {
        let waited = elapsed_between(now, agent.since);
        if waited > WAITING_STUCK_AFTER {
            flags.push(format!("stuck: waiting {}", format_duration(waited)));
        }
    }

    if agent.held > 0 {
        let oldest_age = if agent.oldest_held.is_zero() {
            Duration::ZERO
        } else {
            elapsed_between(now, agent.oldest_held)
        };
        if agent.held >= HELD_STUCK_COUNT || oldest_age > HELD_STUCK_AFTER {
            flags.push(format!(
                "stuck: {} held, oldest {}",
                agent.held,
                format_duration(oldest_age)
            ));
        }
    }

    if agent.status == AGENT_STATUS_ENDED.as_str() {
        if agent.end_reason.is_empty() {
            flags.push("ended, still recorded".to_string());
        } else {
            flags.push(format!("ended ({}), still recorded", agent.end_reason));
        }
    }

    if !agent.session_name.is_empty() && agent.session_name != agent.name {
        flags.push(format!(
            "name mismatch: session is {}",
            strconv::quote(&agent.session_name)
        ));
    }

    if agent.practice_stale {
        if agent.practice_ver == 0 {
            flags.push("stale practice: pre-practice".to_string());
        } else {
            flags.push(format!("stale practice: v{}", agent.practice_ver));
        }
    }

    if agent.cli_stale {
        flags.push(format!("stale cli: {}", agent.cli_version));
    }

    if let Some(rf) = restart_flag(
        &agent.restart_state,
        agent.restart_gen,
        &agent.restart_error,
    ) {
        flags.push(rf);
    }

    flags
}

/// Formats a diagnostic flag for a failed or interrupted turn-boundary restart,
/// capping any error text to one compact line for `agent fleet` / `agent manage`.
fn restart_flag(state: &str, generation: u64, error: &str) -> Option<String> {
    let label = match state {
        "failed" => "restart failed",
        "interrupted" => "restart interrupted",
        _ => return None,
    };
    let mut out = if generation > 0 {
        format!("{label} (gen {generation})")
    } else {
        label.to_string()
    };
    let detail = one_line(error);
    if !detail.is_empty() {
        const MAX_ERR_CHARS: usize = 120;
        let summary = if detail.chars().count() > MAX_ERR_CHARS {
            let cut: String = detail.chars().take(MAX_ERR_CHARS - 1).collect();
            format!("{cut}…")
        } else {
            detail
        };
        let _ = write!(out, ": {summary}");
    }
    Some(out)
}

/// Queries a single remote `host` over `rpc` (3s timeout), returning
/// `reachable: false` with `error` when it doesn't answer `fleet`.
pub fn query_host(rpc: &RpcClient, host: &str, opts: &Options) -> FleetHost {
    try_query_host(rpc, host, opts).unwrap_or_else(|err| FleetHost {
        host: host.to_string(),
        reachable: false,
        error: format!("{err:#}"),
        ..Default::default()
    })
}

/// [`query_host`] for one host asked on its own (`agent fleet --host`): the
/// error itself when `fleet` wasn't answered, for the caller to
/// report (an unknown or offline host is a failed command there, not a row
/// in a view).
pub fn try_query_host(rpc: &RpcClient, host: &str, opts: &Options) -> Result<FleetHost> {
    let ctx = Context::background();
    let mut fh = rpc.fleet(
        &ctx,
        host,
        FleetRequest {
            report: opts.report,
        },
    )?;
    if fh.host.is_empty() {
        fh.host = host.to_string();
    }
    fh.reachable = true;
    Ok(fh)
}

/// Queries `local` plus every peer in `hosts` concurrently (3s budget each).
///
/// When `rpc` is `None` (no bus running) or `hosts` names no remote peers,
/// returns a [`FleetView`] containing only `local`.
pub fn gather(
    local: FleetHost,
    rpc: Option<&RpcClient>,
    hosts: &[String],
    opts: &Options,
) -> FleetView {
    let at = opts.now.unwrap_or_else(agent_bus::time_now);
    let Some(rpc) = rpc else {
        return FleetView {
            at,
            hosts: vec![local],
        };
    };

    let mut seen: HashSet<String> = HashSet::new();
    if !local.host.is_empty() {
        seen.insert(local.host.to_ascii_lowercase());
    }
    let peers: Vec<&str> = hosts
        .iter()
        .map(String::as_str)
        .filter(|h| !h.is_empty() && seen.insert(h.to_ascii_lowercase()))
        .collect();

    if peers.is_empty() {
        return FleetView {
            at,
            hosts: vec![local],
        };
    }

    let remote_hosts: Vec<FleetHost> = std::thread::scope(|s| {
        let handles: Vec<_> = peers
            .into_iter()
            .map(|peer| s.spawn(move || query_host(rpc, peer, opts)))
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("fleet query worker panicked"))
            .collect()
    });

    let mut all = Vec::with_capacity(1 + remote_hosts.len());
    all.push(local);
    all.extend(remote_hosts);
    FleetView { at, hosts: all }
}

/// Nests agents under their local `spawned_by` parent (preserving input order
/// among roots and siblings, keeping cross-host `spawned_by` agents at the top
/// level, and breaking parent cycles deterministically).
pub fn build_agent_tree(agents: Vec<FleetAgent>) -> Vec<FleetAgent> {
    if agents.is_empty() {
        return Vec::new();
    }

    // If callers already constructed nested `children`, keep that structure.
    if agents.iter().any(|a| !a.children.is_empty()) {
        return agents;
    }

    let mut nodes: HashMap<String, FleetAgent> = HashMap::with_capacity(agents.len());
    let mut order: Vec<String> = Vec::with_capacity(agents.len());
    for a in agents {
        if !nodes.contains_key(&a.name) {
            order.push(a.name.clone());
            nodes.insert(a.name.clone(), a);
        }
    }

    let listed: HashSet<String> = order.iter().cloned().collect();
    let mut children_names: HashMap<String, Vec<String>> = HashMap::new();
    for name in &order {
        let parent = &nodes[name].spawned_by;
        if !parent.is_empty() && parent != name && listed.contains(parent) {
            children_names
                .entry(parent.clone())
                .or_default()
                .push(name.clone());
        }
    }

    let mut placed: HashSet<String> = HashSet::with_capacity(order.len());
    fn take_subtree(
        name: &str,
        nodes: &mut HashMap<String, FleetAgent>,
        children_names: &HashMap<String, Vec<String>>,
        placed: &mut HashSet<String>,
    ) -> Option<FleetAgent> {
        if !placed.insert(name.to_string()) {
            return None;
        }
        let mut agent = nodes.remove(name)?;
        if let Some(kids) = children_names.get(name) {
            for kid in kids {
                if let Some(child) = take_subtree(kid, nodes, children_names, placed) {
                    agent.children.push(child);
                }
            }
        }
        Some(agent)
    }

    let mut roots = Vec::new();
    for name in &order {
        let has_local_parent = nodes.get(name).is_some_and(|a| {
            !a.spawned_by.is_empty() && a.spawned_by != *name && listed.contains(&a.spawned_by)
        });
        if !has_local_parent
            && let Some(root) = take_subtree(name, &mut nodes, &children_names, &mut placed)
        {
            roots.push(root);
        }
    }

    // Break any parent cycle (from reused agent names) deterministically.
    for name in &order {
        if let Some(root) = take_subtree(name, &mut nodes, &children_names, &mut placed) {
            roots.push(root);
        }
    }

    roots
}

/// Renders a [`FleetView`] in plain `agent list` style, omitting empty sections.
pub fn render(view: &FleetView) -> String {
    let mut out = String::new();
    for (idx, host) in view.hosts.iter().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        write_host_header(&mut out, host);
        if !host.reachable {
            continue;
        }

        if let Some(ref f) = host.focus
            && !f.agent.is_empty()
        {
            let _ = write!(out, "  focus: {}", f.agent);
            if !f.session.is_empty() {
                let _ = write!(out, " ({})", f.session);
            }
            if !f.by.is_empty() {
                let _ = write!(out, " by {}", f.by);
            }
            out.push('\n');
        }

        for (agent, depth) in walk_agents(&host.agents) {
            render_agent(&mut out, agent, depth);
        }

        if !host.jobs.is_empty() {
            out.push_str("  jobs:\n");
            for j in &host.jobs {
                let _ = write!(out, "    #{} {}", j.id, j.script);
                let mut meta = Vec::new();
                if !j.by.is_empty() {
                    meta.push(format!("by {}", j.by));
                }
                if !j.memory_max.is_empty() {
                    meta.push(format!("max {}", j.memory_max));
                }
                if !j.unit.is_empty() {
                    meta.push(j.unit.clone());
                }
                if !meta.is_empty() {
                    let _ = write!(out, " ({})", meta.join(", "));
                }
                out.push('\n');
            }
        }

        if !host.handoffs.is_empty() {
            out.push_str("  stale handoffs:\n");
            for h in &host.handoffs {
                if h.error.is_empty() {
                    let _ = writeln!(out, "    {}: {}", h.agent, h.path);
                } else {
                    let _ = writeln!(
                        out,
                        "    {}: {} — unknown ({})",
                        h.agent,
                        h.path,
                        one_line(&h.error)
                    );
                }
            }
        }

        if let Some(ref fr) = host.friction
            && (fr.open > 0 || !fr.by_kind.is_empty())
        {
            if fr.by_kind.is_empty() {
                let _ = writeln!(out, "  friction: {} open", fr.open);
            } else {
                let _ = writeln!(
                    out,
                    "  friction: {} open ({})",
                    fr.open,
                    format_counts(&fr.by_kind)
                );
            }
        }

        if let Some(ob) = host.outbox
            && (ob.refused > 0 || ob.waiting > 0)
        {
            let _ = writeln!(out, "  {}", format_outbox_line(ob.refused, ob.waiting));
        }

        if !host.findings.is_empty() {
            let _ = writeln!(
                out,
                "  findings: {} open (agent findings list)",
                host.findings.len()
            );
            for f in host.findings.iter().take(FINDINGS_SHOWN) {
                let project = if f.project.is_empty() {
                    "machine"
                } else {
                    f.project.rsplit('/').next().unwrap_or(&f.project)
                };
                let owner = if f.owner.is_empty() {
                    "no owner yet".to_string()
                } else {
                    format!("owner {}", f.owner)
                };
                let _ = writeln!(
                    out,
                    "    #{} {project} [{}] {} ({owner})",
                    f.id,
                    one_line(&f.kind),
                    one_line(&f.summary)
                );
            }
            if host.findings.len() > FINDINGS_SHOWN {
                let _ = writeln!(out, "    ({} more)", host.findings.len() - FINDINGS_SHOWN);
            }
        }
    }
    out
}

/// Formats the non-zero counts of a host's local task outbox for `agent fleet`
/// (`outbox: N refused, M waiting`, showing only non-zero parts).
pub fn format_outbox_line(refused: i64, waiting: i64) -> String {
    match (refused > 0, waiting > 0) {
        (true, true) => format!("outbox: {refused} refused, {waiting} waiting"),
        (true, false) => format!("outbox: {refused} refused"),
        (false, true) => format!("outbox: {waiting} waiting"),
        (false, false) => String::new(),
    }
}

/// Renders the `--report` baseline metrics for each host in `view`.
pub fn render_report(view: &FleetView) -> String {
    let mut out = String::new();
    for (idx, host) in view.hosts.iter().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        write_host_header(&mut out, host);
        if !host.reachable {
            continue;
        }
        let Some(ref rep) = host.report else {
            continue;
        };

        if !rep.agents_by_status.is_empty() {
            let _ = writeln!(
                out,
                "  agents by status: {}",
                format_counts(&rep.agents_by_status)
            );
        }
        if !rep.agents_by_backend.is_empty() {
            let _ = writeln!(
                out,
                "  agents by backend: {}",
                format_counts(&rep.agents_by_backend)
            );
        }
        if !rep.sessions_7d_by_harness.is_empty() {
            let _ = writeln!(
                out,
                "  sessions (7d): {}",
                format_counts(&rep.sessions_7d_by_harness)
            );
        }
        if !rep.messages_per_day_7d.is_empty() {
            let _ = writeln!(
                out,
                "  messages/day (7d): {}",
                format_counts(&rep.messages_per_day_7d)
            );
        }
        if !rep.friction_open_by_kind.is_empty() {
            let _ = writeln!(
                out,
                "  friction open: {}",
                format_counts(&rep.friction_open_by_kind)
            );
        }
        if !rep.friction_resolved_by_kind.is_empty() {
            let _ = writeln!(
                out,
                "  friction resolved: {}",
                format_counts(&rep.friction_resolved_by_kind)
            );
        }
        if !rep.long_sessions.is_empty() {
            out.push_str("  long sessions (>3d):\n");
            for ls in &rep.long_sessions {
                let started = if ls.started_at.is_zero() {
                    "-".to_string()
                } else {
                    ls.started_at
                        .0
                        .with_timezone(&Utc)
                        .format("%Y-%m-%d")
                        .to_string()
                };
                let backend = if ls.backend.is_empty() {
                    "-"
                } else {
                    ls.backend.as_str()
                };
                let _ = writeln!(
                    out,
                    "    {} ({backend}, started {started}, {} compactions)",
                    ls.agent, ls.compactions
                );
            }
        }
    }
    out
}

fn write_host_header(out: &mut String, host: &FleetHost) {
    let name = if host.host.is_empty() {
        "local"
    } else {
        host.host.as_str()
    };
    if !host.reachable {
        if host.error.is_empty() {
            let _ = writeln!(out, "{name}: unreachable");
        } else {
            let _ = writeln!(out, "{name}: unreachable ({})", one_line(&host.error));
        }
        return;
    }

    let mut notes = Vec::new();
    if !host.build.is_empty() {
        notes.push(format!("build {}", host.build));
    }
    if host.practice_ver > 0 {
        if host.practice_drift {
            notes.push(format!(
                "practice v{} (applied v{})",
                host.practice_ver, host.practice_applied_ver
            ));
        } else {
            notes.push(format!("practice v{}", host.practice_ver));
        }
    }
    if notes.is_empty() {
        let _ = writeln!(out, "{name}");
    } else {
        let _ = writeln!(out, "{name} ({})", notes.join(", "));
    }
}

fn render_agent(out: &mut String, agent: &FleetAgent, depth: usize) {
    let mut status = if agent.status.is_empty() {
        "-".to_string()
    } else {
        agent.status.clone()
    };
    if !agent.end_reason.is_empty() {
        let _ = write!(status, " ({})", agent.end_reason);
    }

    let backend = if agent.backend.is_empty() {
        "-"
    } else {
        agent.backend.as_str()
    };
    let mut backend_label = if agent.model.is_empty() {
        backend.to_string()
    } else {
        format!("{backend} {}", agent.model)
    };
    if !agent.effort.is_empty() {
        let sep = if agent.model.is_empty() { " " } else { "" };
        let _ = write!(backend_label, "{sep}@{}", agent.effort);
    }

    let (head_indent, meta_indent) = if depth == 0 {
        ("  ".to_string(), "    ".to_string())
    } else {
        (
            format!("  {}└ ", "  ".repeat(depth)),
            format!("  {}", "  ".repeat(depth + 2)),
        )
    };

    let _ = writeln!(
        out,
        "{head_indent}{}: {status} ({backend_label})",
        agent.name
    );
    if depth == 0 && !agent.spawned_by.is_empty() {
        let _ = writeln!(out, "{meta_indent}parent: {}", agent.spawned_by);
    }
    if !agent.detail.is_empty() {
        let _ = writeln!(out, "{meta_indent}detail: {}", one_line(&agent.detail));
    }
    if !agent.flags.is_empty() {
        let _ = writeln!(out, "{meta_indent}flags:  {}", agent.flags.join("; "));
    }
}

fn walk_agents(roots: &[FleetAgent]) -> Vec<(&FleetAgent, usize)> {
    fn visit<'a>(node: &'a FleetAgent, depth: usize, out: &mut Vec<(&'a FleetAgent, usize)>) {
        out.push((node, depth));
        for child in &node.children {
            visit(child, depth + 1, out);
        }
    }
    let mut out = Vec::new();
    for root in roots {
        visit(root, 0, &mut out);
    }
    out
}

fn format_counts(map: &BTreeMap<String, i64>) -> String {
    map.iter()
        .map(|(k, v)| format!("{k}: {v}"))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn resolve_since(
    status_events: &[&AgentEvent],
    run_id: i64,
    resolved_status: &str,
    reported_status: &str,
    updated_at: &StoreTime,
    created_at: &StoreTime,
) -> Time {
    let run_events: Vec<&AgentEvent> = status_events
        .iter()
        .copied()
        .filter(|ev| run_id == 0 || ev.run == run_id)
        .collect();

    if let Some(last) = run_events.last() {
        if last.status == resolved_status {
            let mut since = last.at;
            for ev in run_events.iter().rev() {
                if ev.status == resolved_status {
                    since = ev.at;
                } else {
                    break;
                }
            }
            return bus_time(&since);
        }
        if !updated_at.is_zero() && reported_status == resolved_status {
            return bus_time(updated_at);
        }
        return bus_time(&last.at);
    }

    if !updated_at.is_zero() {
        return bus_time(updated_at);
    }
    bus_time(created_at)
}

pub(crate) struct FrictionCounts {
    pub(crate) summary: Option<FleetFriction>,
    pub(crate) open_by_kind: BTreeMap<String, i64>,
    pub(crate) resolved_by_kind: BTreeMap<String, i64>,
}

/// Extracts optional leading `Kind:` / `Practice:` header lines from a report
/// body, returning `(kind, practice_path, remaining_detail)`.
pub(crate) fn parse_report_body_headers(body: &str) -> (Option<&str>, Option<&str>, &str) {
    let mut kind: Option<&str> = None;
    let mut practice: Option<&str> = None;
    let mut rest = body;
    loop {
        let (line, after) = match rest.split_once('\n') {
            Some((l, a)) => (l.trim_end_matches('\r'), a),
            None => (rest.trim_end_matches('\r'), ""),
        };
        if let Some(v) = line.strip_prefix("Kind: ")
            && kind.is_none()
            && !v.trim().is_empty()
        {
            kind = Some(v.trim());
            rest = after;
            continue;
        }
        if let Some(v) = line.strip_prefix("Practice: ")
            && practice.is_none()
            && !v.trim().is_empty()
        {
            practice = Some(v.trim());
            rest = after;
            continue;
        }
        break;
    }
    if kind.is_some() || practice.is_some() {
        rest = rest.strip_prefix('\r').unwrap_or(rest);
        rest = rest.strip_prefix('\n').unwrap_or(rest);
    }
    (kind, practice, rest.trim())
}

/// Maps a schema-v3 report item's `(state, outcome)` back to the compat
/// friction status string (`open`, `resolved`, `wontfix`, `duplicate`).
pub(crate) fn report_compat_status(state: &str, outcome: &str) -> &'static str {
    match state {
        "done" => match outcome {
            "wontfix" => "wontfix",
            "duplicate" => "duplicate",
            _ => "resolved",
        },
        "cancelled" => "wontfix",
        _ => "open",
    }
}

pub(crate) fn report_kind_and_practice(
    body: &str,
    meta: Option<&BTreeMap<String, serde_json::Value>>,
) -> (String, String, String) {
    let (body_kind, body_practice, detail) = parse_report_body_headers(body);
    let meta_str = |k: &str| {
        meta.and_then(|m| m.get(k))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    let kind = meta_str("kind")
        .or_else(|| meta_str("friction_kind"))
        .or(body_kind)
        .unwrap_or("other")
        .to_string();
    let practice = meta_str("practice_path")
        .or(body_practice)
        .unwrap_or("")
        .to_string();
    (kind, practice, detail.to_string())
}

pub(crate) fn collect_friction(store: &Store) -> Result<FrictionCounts> {
    let all = store.list_task_items(&TaskItemFilter {
        kind: "report".to_string(),
        all: true,
        ..Default::default()
    })?;
    let import_meta = store.list_report_import_meta().unwrap_or_default();
    let mut open_count: i64 = 0;
    let mut open_by_kind: BTreeMap<String, i64> = BTreeMap::new();
    let mut resolved_by_kind: BTreeMap<String, i64> = BTreeMap::new();

    for r in all {
        let (kind, _, _) = report_kind_and_practice(&r.body, import_meta.get(&r.id));
        match report_compat_status(&r.state, &r.outcome) {
            "open" => {
                open_count += 1;
                *open_by_kind.entry(kind).or_insert(0) += 1;
            }
            "resolved" => {
                *resolved_by_kind.entry(kind).or_insert(0) += 1;
            }
            _ => {}
        }
    }

    let summary = if open_count == 0 && open_by_kind.is_empty() {
        None
    } else {
        Some(FleetFriction {
            open: open_count,
            by_kind: open_by_kind.clone(),
        })
    };
    Ok(FrictionCounts {
        summary,
        open_by_kind,
        resolved_by_kind,
    })
}

pub(crate) fn build_report(
    raw_agents: &[Agent],
    flat_agents: &[FleetAgent],
    transcripts_by_agent: &HashMap<String, String>,
    cfg: &Config,
    now: Time,
    friction_open_by_kind: BTreeMap<String, i64>,
    friction_resolved_by_kind: BTreeMap<String, i64>,
) -> FleetReport {
    let mut agents_by_status: BTreeMap<String, i64> = BTreeMap::new();
    let mut agents_by_backend: BTreeMap<String, i64> = BTreeMap::new();
    for fa in flat_agents {
        let unknown = AGENT_STATUS_UNKNOWN;
        let st = if fa.status.is_empty() {
            unknown.as_str()
        } else {
            fa.status.as_str()
        };
        *agents_by_status.entry(st.to_string()).or_insert(0) += 1;
        if !fa.backend.is_empty() {
            *agents_by_backend.entry(fa.backend.clone()).or_insert(0) += 1;
        }
    }

    let dirs = discovery_dirs(&DiscoveryOverrides {
        claude: cfg.claude_projects_dir.clone(),
        agy: cfg.agy_brain_dir.clone(),
        kimi: cfg.kimi_sessions_dir.clone(),
    });
    let disc_agents: Vec<agent_discovery::Agent> = raw_agents
        .iter()
        .zip(flat_agents.iter())
        .map(|(raw, fa)| agent_discovery::Agent {
            name: raw.name.clone(),
            parent: raw.spawned_by.clone(),
            store: cfg.database_path.clone(),
            host: cfg.host.clone(),
            backend: raw.backend.clone(),
            live: true,
            created_at: Some(raw.created_at.0.with_timezone(&Utc)),
            status: fa.status.clone(),
            end_reason: fa.end_reason.clone(),
            session_id: fa.session_id.clone(),
            transcript: transcripts_by_agent
                .get(&raw.name)
                .cloned()
                .unwrap_or_default(),
            ..Default::default()
        })
        .collect();

    let index = new_index(&dirs, &disc_agents);
    let sessions = index.sessions();

    let now_utc: DateTime<Utc> = if now.is_zero() {
        Utc::now()
    } else {
        now.0.with_timezone(&Utc)
    };
    let cutoff_7d = now_utc - TimeDelta::days(REPORT_WINDOW_DAYS);

    let mut sessions_7d_by_harness: BTreeMap<String, i64> = BTreeMap::new();
    for s in &sessions {
        if s.path.is_empty() || s.parent_session.is_some() {
            continue;
        }
        if let Some(mtime) = s.mtime
            && mtime >= cutoff_7d
            && !s.harness.is_empty()
        {
            *sessions_7d_by_harness.entry(s.harness.clone()).or_insert(0) += 1;
        }
    }

    let messages_per_day_7d = query_messages_per_day_7d(&cfg.database_path, cutoff_7d);

    let mut long_sessions = Vec::new();
    for (raw, fa) in raw_agents.iter().zip(flat_agents.iter()) {
        if fa.status == AGENT_STATUS_ENDED.as_str() {
            continue;
        }
        let started = bus_time(&raw.created_at);
        if started.is_zero() || elapsed_between(now, started) <= LONG_SESSION_AFTER {
            continue;
        }
        let tr_path =
            find_agent_transcript(raw, &fa.session_id, transcripts_by_agent, &sessions, cfg);
        let compactions = tr_path.as_deref().map(count_compactions).unwrap_or(0);
        long_sessions.push(FleetLongSession {
            agent: raw.name.clone(),
            session_id: fa.session_id.clone(),
            backend: raw.backend.clone(),
            started_at: started,
            compactions,
        });
    }

    FleetReport {
        agents_by_status,
        agents_by_backend,
        sessions_7d_by_harness,
        messages_per_day_7d,
        friction_open_by_kind,
        friction_resolved_by_kind,
        long_sessions,
    }
}

fn query_messages_per_day_7d(db_path: &str, cutoff: DateTime<Utc>) -> BTreeMap<String, i64> {
    let mut per_day: BTreeMap<String, i64> = BTreeMap::new();
    if db_path.is_empty() || !Path::new(db_path).exists() {
        return per_day;
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let Ok(conn) = Connection::open_with_flags(db_path, flags) else {
        return per_day;
    };
    let _ = conn.busy_timeout(Duration::from_secs(2));
    let Ok(mut stmt) = conn.prepare("SELECT created_at FROM messages") else {
        return per_day;
    };
    let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0)) else {
        return per_day;
    };
    for raw in rows.flatten() {
        let ts = StoreTime::parse_or_zero(&raw);
        if !ts.is_zero() {
            let utc = ts.0.with_timezone(&Utc);
            if utc >= cutoff {
                let day = utc.format("%Y-%m-%d").to_string();
                *per_day.entry(day).or_insert(0) += 1;
            }
        }
    }
    per_day
}

pub(crate) fn bus_time(t: &StoreTime) -> Time {
    if t.is_zero() {
        Time::default()
    } else {
        Time::from(t.0)
    }
}

fn find_agent_transcript(
    agent: &Agent,
    session_id: &str,
    transcripts_by_agent: &HashMap<String, String>,
    sessions: &[agent_discovery::Session],
    cfg: &Config,
) -> Option<String> {
    if let Some(p) = transcripts_by_agent.get(&agent.name)
        && Path::new(p).is_file()
    {
        return Some(p.clone());
    }
    if !session_id.is_empty()
        && let Some(s) = sessions.iter().find(|s| {
            s.session_id == session_id && !s.path.is_empty() && Path::new(&s.path).is_file()
        })
    {
        return Some(s.path.clone());
    }
    let list_file = cfg.transcripts_path(&agent.name);
    if !list_file.is_empty()
        && let Ok(text) = fs::read_to_string(&list_file)
        && let Some(last) = text.lines().rev().map(str::trim).find(|l| !l.is_empty())
        && Path::new(last).is_file()
    {
        return Some(last.to_string());
    }
    None
}

fn count_compactions(path: &str) -> i64 {
    let Ok(file) = read_transcript_file(path, None, 1_000_000) else {
        return 0;
    };
    let mut boundaries: i64 = 0;
    let mut summaries: i64 = 0;
    for ev in &file.events {
        if ev.kind == KIND_SYSTEM
            && let Some(ref sys) = ev.system
        {
            match sys.subtype.as_str() {
                "compact_boundary" => boundaries += 1,
                "compact_summary" => summaries += 1,
                _ => {}
            }
        }
    }
    if boundaries > 0 {
        boundaries
    } else {
        summaries
    }
}

fn elapsed_between(now: Time, then: Time) -> Duration {
    let nanos =
        now.0.timestamp_nanos_opt().unwrap_or(0) - then.0.timestamp_nanos_opt().unwrap_or(0);
    if nanos <= 0 {
        Duration::ZERO
    } else {
        Duration::from_nanos(nanos as u64)
    }
}

fn format_duration(d: Duration) -> String {
    let secs = d.as_secs();
    if secs < 60 {
        return format!("{secs}s");
    }
    let mins = secs / 60;
    if mins < 60 {
        return format!("{mins}m");
    }
    let hours = mins / 60;
    let rem_mins = mins % 60;
    if hours < 24 {
        return if rem_mins == 0 {
            format!("{hours}h")
        } else {
            format!("{hours}h{rem_mins}m")
        };
    }
    let days = hours / 24;
    let rem_hours = hours % 24;
    if rem_hours == 0 {
        format!("{days}d")
    } else {
        format!("{days}d{rem_hours}h")
    }
}
