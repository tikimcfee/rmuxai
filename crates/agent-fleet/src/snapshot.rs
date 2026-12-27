//! One canonical host-read builder shared by `OP_FLEET` and `OP_MANAGE`.
//!
//! Every host read resolves agent status once via [`AgentService::status_info`],
//! checks terminal attachment once via `list_sessions()`, redacts and caps
//! `tool_input` (≤4 KiB), resolves departed runs via [`agent_service::departed_agents`],
//! and stamps `(bus_instance, host_ver)` captured before reading SQLite.
//!
//! Two thin projections preserve byte compatibility for existing callers:
//! - [`CanonicalHost::into_fleet_host`] → [`FleetHost`] (tree `agents`,
//!   `spawned_by`, `friction: Option<FleetFriction>`, plus additive fields)
//!   for `OP_FLEET`.
//! - [`CanonicalHost::into_host_view`] → [`HostView`] (flat `agents`,
//!   `parent`, `friction: Vec<FrictionRow>`, plus additive fields) for
//!   `OP_MANAGE`.
//!
//! TODO(5d): collapse these two projections into one shape once every consumer
//! reads `agent-wire` directly.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use agent_base::config::Config;
use agent_bus::Time;
use agent_discovery::{Overrides as DiscoveryOverrides, dirs as discovery_dirs};
use agent_service::{
    AGENT_STATUS_ENDED, AGENT_STATUS_UNKNOWN, AGENT_STATUS_WAITING, AgentService, DepartedAgent,
    STATE_KEY_EFFORT, STATE_KEY_MODEL, departed_agents, one_line, stat_transcript,
    transcript_harness,
};
use agent_store::task_items::TaskItemFilter;
use agent_store::{
    AGENT_STATUS, Agent, AgentEvent, CommandFilter, Store, Time as StoreTime, parse_task_id,
};
use agent_wire::{
    AgentRow, ClientFocus, DEPARTED_LIMIT, DataReport, FleetAgent, FleetFriction, FleetHandoff,
    FleetHost, FleetJob, FleetOutbox, FleetReport, FocusEvent, FrictionRow, HistoryRow, HostView,
    LlmUsage, MESSAGE_LINES_KEPT, MessageLine, SessionRow, Slice,
};
use anyhow::Result;

use crate::fleet::{
    HostBuild, SessionNameFn, agent_flags, build_agent_tree, build_report, bus_time,
    collect_friction, report_kind_and_practice, resolve_since,
};
use crate::{client_focus, focus, handoff, run};

/// Bounds `tool_input` on canonical snapshots (after secret redaction).
pub const MAX_TOOL_INPUT_BYTES: usize = 4096;
const TOOL_INPUT_TRUNCATED: &str = "… [truncated]";

/// How many closed friction entries `OP_MANAGE` carries, newest first, after
/// every open one.
const CLOSED_FRICTION_ROWS: usize = 50;

/// Redacts secrets from `raw` (`agent_dream::scrub::redact`) and caps the
/// result to [`MAX_TOOL_INPUT_BYTES`] bytes on a UTF-8 char boundary.
pub fn redact_and_cap_tool_input(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let redacted = agent_dream::scrub::redact(raw);
    if redacted.len() <= MAX_TOOL_INPUT_BYTES {
        return redacted;
    }
    let mut cut = MAX_TOOL_INPUT_BYTES.saturating_sub(TOOL_INPUT_TRUNCATED.len());
    while cut > 0 && !redacted.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}{TOOL_INPUT_TRUNCATED}", &redacted[..cut])
}

/// Controls which sections [`build_host_snapshot`] reads so cheap refreshes
/// never scan transcripts, git handoff repos, or unused slices.
#[derive(Clone, Default)]
pub struct HostReadOptions {
    /// Optional clock override for deterministic flag/report tests.
    pub now: Option<Time>,
    /// Optional session-name reader override.
    pub session_name: Option<Arc<SessionNameFn>>,
    /// Populate live recorded agents (`FleetAgent` with resolved status, flags,
    /// `namespace`, `attached`, `resumable`, redacted `tool_input`, transcript metadata).
    pub include_agents: bool,
    /// When `include_agents` is true, also append canonical departed agents.
    pub include_departed: bool,
    /// Maximum departed agents when `include_departed` is true (0 => [`DEPARTED_LIMIT`]).
    pub departed_limit: usize,
    /// Populate newest [`MESSAGE_LINES_KEPT`] message lines.
    pub include_messages: bool,
    /// Populate host ops metadata (`focus`, `client_focus`, `jobs`, `handoffs`,
    /// `friction` summary).
    pub include_fleet_meta: bool,
    /// Populate 7-day baseline [`FleetReport`] (requires `include_agents` &
    /// `include_fleet_meta`).
    pub include_report: bool,
    /// Populate host practice revision metadata (`practice_ver`,
    /// `practice_applied_ver`, `practice_drift`).
    pub include_practice: bool,
    /// Populate detailed [`FrictionRow`] entries (with links, up to 50 closed).
    pub include_friction_rows: bool,
    /// Populate newest N [`HistoryRow`] command log entries (`<= 0` => none).
    pub include_history: i64,
    /// Session directories for departed agent model derivation (`None` uses
    /// config overrides / default discovery dirs).
    pub session_dirs: Option<Vec<agent_discovery::Dir>>,
    /// Optional `(bus_instance, host_ver)` captured **before** reading SQLite.
    pub version_stamp: Option<(String, u64)>,
}

/// Canonical intermediate host snapshot produced by [`build_host_snapshot`].
#[derive(Debug, Clone, Default)]
pub struct CanonicalHost {
    pub host: String,
    pub bus_instance: String,
    pub host_ver: u64,
    pub build: String,
    pub build_revision: String,
    pub local_changes: bool,
    pub reachable: bool,
    pub error: String,
    /// Flat agents: live recorded agents first (`live == true`), followed by
    /// canonical departed agents (`live == false`) when requested.
    pub agents: Vec<FleetAgent>,
    pub departed_omitted: i64,
    pub messages: Vec<MessageLine>,
    pub focus: Option<FocusEvent>,
    pub client_focus: Vec<ClientFocus>,
    pub jobs: Vec<FleetJob>,
    pub handoffs: Vec<FleetHandoff>,
    pub friction_summary: Option<FleetFriction>,
    pub friction_rows: Vec<FrictionRow>,
    pub history: Vec<HistoryRow>,
    pub report: Option<FleetReport>,
    pub practice_ver: u64,
    pub practice_applied_ver: u64,
    pub practice_drift: bool,
    pub outbox: Option<FleetOutbox>,
    pub busd_stale_binary: bool,
    pub termd_exe_drift: Vec<String>,
}

impl CanonicalHost {
    /// Projects into `OP_FLEET`'s [`FleetHost`] wire shape (nested tree of live
    /// agents, `spawned_by`, `friction: Option<FleetFriction>`, plus additive
    /// `bus_instance`, `host_ver`, `client_focus`, and enriched `FleetAgent` fields).
    ///
    /// TODO(5d): collapse [`HostView`] into [`FleetHost`] once every consumer
    /// reads `agent-wire`.
    pub fn into_fleet_host(self) -> FleetHost {
        let live_agents: Vec<FleetAgent> = self.agents.into_iter().filter(|a| a.live).collect();
        let agents = build_agent_tree(live_agents);
        FleetHost {
            host: self.host,
            bus_instance: self.bus_instance,
            host_ver: self.host_ver,
            build: self.build,
            build_revision: self.build_revision,
            local_changes: self.local_changes,
            reachable: self.reachable,
            error: self.error,
            slices: Vec::new(),
            agents,
            departed_omitted: self.departed_omitted,
            focus: self.focus,
            client_focus: self.client_focus,
            jobs: self.jobs,
            handoffs: self.handoffs,
            friction: self.friction_summary,
            report: self.report,
            practice_ver: self.practice_ver,
            practice_applied_ver: self.practice_applied_ver,
            practice_drift: self.practice_drift,
            messages: self.messages,
            sessions: Vec::new(),
            sessions_omitted: 0,
            usage_pending: 0,
            history: self.history,
            data: None,
            llm_usage: None,
            outbox: self.outbox,
            busd_stale_binary: self.busd_stale_binary,
            termd_exe_drift: self.termd_exe_drift,
        }
    }

    /// Projects into `OP_MANAGE`'s [`HostView`] wire shape (flat live+departed
    /// `AgentRow` with `parent`, `friction: Vec<FrictionRow>`, plus additive
    /// `bus_instance`, `host_ver`, `build_revision`, `local_changes`, `practice_*`).
    ///
    /// TODO(5d): collapse [`HostView`] and [`AgentRow`] into [`FleetHost`] and
    /// [`FleetAgent`] once every consumer reads `agent-wire`.
    pub fn into_host_view(
        self,
        slices: Vec<Slice>,
        sessions: Vec<SessionRow>,
        sessions_omitted: i64,
        usage_pending: i64,
        data: DataReport,
        llm_usage: Option<LlmUsage>,
    ) -> HostView {
        let agents = self.agents.into_iter().map(fleet_agent_to_row).collect();
        HostView {
            host: self.host,
            bus_instance: self.bus_instance,
            host_ver: self.host_ver,
            build: self.build,
            build_revision: self.build_revision,
            local_changes: self.local_changes,
            reachable: self.reachable,
            error: self.error,
            slices,
            agents,
            departed_omitted: self.departed_omitted,
            messages: self.messages,
            termd_namespaces: Vec::new(),
            sessions,
            sessions_omitted,
            usage_pending,
            friction: self.friction_rows,
            history: self.history,
            data,
            llm_usage,
            practice_ver: self.practice_ver,
            practice_applied_ver: self.practice_applied_ver,
            practice_drift: self.practice_drift,
            roster: None,
        }
    }
}

/// Builds the canonical snapshot of this host strictly from state.
pub fn build_host_snapshot(
    service: &AgentService,
    store: &Store,
    cfg: &Config,
    build: &HostBuild,
    opts: &HostReadOptions,
) -> Result<CanonicalHost> {
    let now = opts.now.unwrap_or_else(agent_bus::time_now);
    let (bus_instance, host_ver) = opts
        .version_stamp
        .clone()
        .unwrap_or_else(|| (String::new(), 0));

    let (raw_agents, mut agents) = if opts.include_agents {
        let tree_state = store.read_tree(false)?;
        let live = collect_canonical_agents_from_tree(
            service,
            store,
            cfg,
            now,
            opts.session_name.as_deref(),
            &tree_state,
        )?;
        (tree_state.agents, live)
    } else {
        (Vec::new(), Vec::new())
    };

    let departed_omitted = if opts.include_agents && opts.include_departed {
        let live_names: HashSet<&str> = agents.iter().map(|a| a.name.as_str()).collect();
        let dirs = match opts.session_dirs.as_ref() {
            Some(d) => d.clone(),
            None => discovery_dirs(&DiscoveryOverrides {
                claude: cfg.claude_projects_dir.clone(),
                agy: cfg.agy_brain_dir.clone(),
                kimi: cfg.kimi_sessions_dir.clone(),
            }),
        };
        let cap = if opts.departed_limit > 0 {
            opts.departed_limit.min(DEPARTED_LIMIT)
        } else {
            DEPARTED_LIMIT
        };
        let departed = departed_agents(
            store,
            &service.data_dir(),
            service.agent_namespace(),
            &dirs,
            &live_names,
            cap,
        )?;
        agents.extend(departed.agents.into_iter().map(departed_to_fleet_agent));
        departed.omitted as i64
    } else {
        0
    };

    let messages = if opts.include_messages {
        service
            .message_lines(MESSAGE_LINES_KEPT)
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    let mut handoffs = Vec::new();
    let mut focus_ev = None;
    let mut client_focus_rows = Vec::new();
    let mut jobs = Vec::new();
    let mut friction_summary = None;
    let mut report = None;
    let mut outbox = None;

    if opts.include_fleet_meta {
        let mut transcripts_by_agent: HashMap<String, String> = HashMap::new();
        for (raw, fa) in raw_agents.iter().zip(agents.iter()) {
            if !fa.transcript.is_empty() {
                transcripts_by_agent.insert(raw.name.clone(), fa.transcript.clone());
            }
            let state_handoff = store
                .get_state(&raw.name, handoff::STATE_KEY_HANDOFF)?
                .map(|e| e.value);
            if let Some(ho_path) = handoff::find(&raw.cwd, &raw.name, state_handoff.as_deref()) {
                match handoff::stale(&ho_path, Some(std::path::Path::new(&raw.cwd))) {
                    Ok(Some(st)) => handoffs.push(st.into_fleet_handoff(&raw.name, &ho_path)),
                    Ok(None) => {}
                    Err(err) => handoffs.push(handoff::unknown_fleet_handoff(
                        &raw.name,
                        &ho_path,
                        one_line(&format!("{err:#}")),
                    )),
                }
            }
        }

        focus_ev = focus::get(store)?;
        client_focus_rows = client_focus::list(store)?;
        let on_gone = |id: i64| {
            service.publish_changed_id(agent_bus::CHANGED_JOBS, &id.to_string());
        };
        jobs = run::list_with_hook(store, false, Some(&on_gone))?
            .into_iter()
            .map(|j| FleetJob {
                id: j.id,
                script: j.script,
                by: j.by,
                started_at: bus_time(&j.started_at),
                unit: j.unit,
                memory_max: j.memory_max,
            })
            .collect();

        let fr = collect_friction(store)?;
        friction_summary = fr.summary;

        if opts.include_report {
            let live_slice = &agents[..raw_agents.len().min(agents.len())];
            report = Some(build_report(
                &raw_agents,
                live_slice,
                &transcripts_by_agent,
                cfg,
                now,
                fr.open_by_kind,
                fr.resolved_by_kind,
            ));
        }

        let ob = store.count_task_outbox()?;
        if ob.waiting > 0 || ob.refused > 0 {
            outbox = Some(FleetOutbox {
                waiting: ob.waiting,
                refused: ob.refused,
            });
        }
    }

    let friction_rows = if opts.include_friction_rows {
        collect_friction_rows(store)?
    } else {
        Vec::new()
    };

    let history = if opts.include_history > 0 {
        collect_history_rows(store, opts.include_history)?
    } else {
        Vec::new()
    };

    let (practice_ver, practice_applied_ver, practice_drift) =
        if opts.include_practice || opts.include_fleet_meta {
            load_practice_versions(&service.data_dir())
        } else {
            (0, 0, false)
        };
    let (busd_stale_binary, termd_exe_drift) = if opts.include_fleet_meta {
        detect_binary_drift(cfg)
    } else {
        (false, Vec::new())
    };

    Ok(CanonicalHost {
        host: cfg.host.clone(),
        bus_instance,
        host_ver,
        build: build.build.clone(),
        build_revision: build.build_revision.clone(),
        local_changes: build.local_changes,
        reachable: true,
        error: String::new(),
        agents,
        departed_omitted,
        messages,
        focus: focus_ev,
        client_focus: client_focus_rows,
        jobs,
        handoffs,
        friction_summary,
        friction_rows,
        history,
        report,
        practice_ver,
        practice_applied_ver,
        practice_drift,
        outbox,
        busd_stale_binary,
        termd_exe_drift,
    })
}

/// Collects every recorded local agent as canonical [`FleetAgent`] rows
/// (resolved status via [`AgentService::status_info`], flags, `namespace`,
/// `attached`, `resumable`, redacted/capped `tool_input`, and transcript metadata).
pub fn collect_canonical_agents(
    service: &AgentService,
    store: &Store,
    cfg: &Config,
    now: Time,
    session_name: Option<&SessionNameFn>,
) -> Result<Vec<FleetAgent>> {
    let tree_state = store.read_tree(false)?;
    collect_canonical_agents_from_tree(service, store, cfg, now, session_name, &tree_state)
}

fn collect_canonical_agents_from_tree(
    service: &AgentService,
    store: &Store,
    cfg: &Config,
    now: Time,
    session_name_fn: Option<&SessionNameFn>,
    tree_state: &agent_store::Tree,
) -> Result<Vec<FleetAgent>> {
    let (events, _) = store.agent_events_after(0, i64::MAX)?;

    let mut run_by_agent: HashMap<String, i64> = HashMap::new();
    for (agent_name, r) in &tree_state.runs {
        if r.ended_at.is_zero() {
            run_by_agent.insert(agent_name.clone(), r.id);
        }
    }

    let mut events_by_agent: HashMap<String, Vec<&AgentEvent>> = HashMap::new();
    for ev in &events {
        if ev.kind == AGENT_STATUS {
            events_by_agent
                .entry(ev.agent.clone())
                .or_default()
                .push(ev);
        }
    }

    let mut live_by_ns: HashMap<String, Option<HashSet<String>>> = HashMap::new();
    for a in &tree_state.agents {
        let ns = service.agent_namespace_for(a);
        if !live_by_ns.contains_key(ns) {
            let live_sessions = service
                .ops_for_ns(ns)
                .ok()
                .and_then(|ops| ops.list_sessions().ok())
                .map(|ss| ss.into_iter().map(|s| s.name).collect());
            live_by_ns.insert(ns.to_string(), live_sessions);
        }
    }

    let mut out = Vec::with_capacity(tree_state.agents.len());
    for a in &tree_state.agents {
        let ns = service.agent_namespace_for(a);
        let live_sessions = live_by_ns.get(ns).and_then(|v| v.as_ref());
        let fa = build_live_fleet_agent(
            service,
            store,
            cfg,
            a,
            now,
            session_name_fn,
            ns,
            live_sessions,
            run_by_agent.get(&a.name).copied().unwrap_or(0),
            events_by_agent
                .get(&a.name)
                .map(Vec::as_slice)
                .unwrap_or(&[]),
        )?;
        out.push(fa);
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn build_live_fleet_agent(
    service: &AgentService,
    store: &Store,
    cfg: &Config,
    a: &Agent,
    now: Time,
    session_name_fn: Option<&SessionNameFn>,
    namespace: &str,
    live_sessions: Option<&HashSet<String>>,
    run_id: i64,
    status_events: &[&AgentEvent],
) -> Result<FleetAgent> {
    let (
        status,
        end_reason,
        detail,
        event,
        tool,
        tool_input,
        model,
        effort,
        updated_at,
        reported_status,
    ) = match service.status_info(&a.name) {
        Ok(info) => {
            let st = info.status.to_string();
            let ti = if st == AGENT_STATUS_WAITING.as_str() {
                redact_and_cap_tool_input(&info.tool_input)
            } else {
                String::new()
            };
            (
                st,
                info.end_reason.as_str().to_string(),
                info.detail,
                info.event,
                info.tool,
                ti,
                info.model,
                info.effort,
                info.updated_at,
                info.reported_status.to_string(),
            )
        }
        Err(_) => {
            let state = |key: &str| -> Result<String> {
                Ok(store
                    .get_state(&a.name, key)?
                    .map(|e| e.value)
                    .unwrap_or_default())
            };
            (
                AGENT_STATUS_UNKNOWN.to_string(),
                String::new(),
                String::new(),
                String::new(),
                String::new(),
                String::new(),
                state(STATE_KEY_MODEL)?,
                state(STATE_KEY_EFFORT)?,
                StoreTime::default(),
                String::new(),
            )
        }
    };

    let since = resolve_since(
        status_events,
        run_id,
        &status,
        &reported_status,
        &updated_at,
        &a.created_at,
    );

    let pending = store.get_pending_messages(&a.name, 10_000)?;
    let held = pending.len() as i64;
    let oldest_held = pending
        .first()
        .map(|m| bus_time(&m.created_at))
        .unwrap_or_default();
    let oldest_held_from = pending
        .first()
        .map(|m| m.sender_id.clone())
        .unwrap_or_default();

    let session_id = service.last_session_id(&a.name);
    let transcript = store
        .get_state(&a.name, "_transcript")?
        .map(|e| e.value)
        .unwrap_or_default();
    let model = service.agent_model_with_cfg(a, &model, &session_id, cfg);

    let session_name = match session_name_fn {
        Some(f) => f(a, &session_id).unwrap_or_default(),
        None => service.cli_session_name(&a.name),
    };

    let staleness = service.agent_staleness(a, status == AGENT_STATUS_ENDED.as_str());
    let restart_state = service.restart_state(&a.name);
    let restart_gen = service.restart_gen(&a.name);
    let restart_error = service.restart_error(&a.name);
    let (transcript_size, transcript_mtime) = stat_transcript(&transcript);
    let harness = transcript_harness(&a.backend, &transcript).to_string();
    let attached = live_sessions.map(|s| s.contains(&a.session_name));
    let resumable = Some(agent_base::types::resumable(
        &a.backend,
        &session_id,
        status == AGENT_STATUS_ENDED.as_str(),
    ));

    let mut fa = FleetAgent {
        name: a.name.clone(),
        session: a.session_name.clone(),
        namespace: namespace.to_string(),
        spawned_by: a.spawned_by.clone(),
        backend: a.backend.clone(),
        model,
        effort,
        status,
        end_reason,
        detail,
        event,
        tool,
        tool_input,
        since,
        status_at: bus_time(&updated_at).utc(),
        created_at: bus_time(&a.created_at).utc(),
        ended_at: Time::zero(),
        held,
        oldest_held,
        oldest_held_from,
        session_id,
        session_name,
        transcript,
        harness,
        transcript_size,
        transcript_mtime,
        cwd: a.cwd.clone(),
        flags: Vec::new(),
        children: Vec::new(),
        live: true,
        attached,
        resumable,
        practice_ver: staleness.practice_ver,
        practice_stale: staleness.practice_stale,
        cli_version: staleness.cli_version,
        cli_stale: staleness.cli_stale,
        restart_state,
        restart_gen,
        restart_error,
    };
    fa.flags = agent_flags(&fa, now);
    Ok(fa)
}

fn departed_to_fleet_agent(d: DepartedAgent) -> FleetAgent {
    FleetAgent {
        name: d.name,
        session: d.session,
        namespace: d.namespace,
        spawned_by: d.parent,
        backend: d.backend,
        model: d.model,
        status: d.status,
        end_reason: d.end_reason,
        detail: d.detail,
        event: d.event,
        tool: d.tool,
        status_at: d.status_at,
        created_at: d.created_at,
        ended_at: d.ended_at,
        session_id: d.session_id,
        transcript: d.transcript,
        harness: d.harness,
        transcript_size: d.transcript_size,
        transcript_mtime: d.transcript_mtime,
        cwd: d.cwd,
        live: false,
        attached: d.attached,
        resumable: Some(d.resumable),
        ..Default::default()
    }
}

fn fleet_agent_to_row(a: FleetAgent) -> AgentRow {
    AgentRow {
        name: a.name,
        parent: a.spawned_by,
        backend: a.backend,
        model: a.model,
        session: a.session,
        namespace: a.namespace,
        status: a.status,
        end_reason: a.end_reason,
        detail: a.detail,
        event: a.event,
        tool: a.tool,
        tool_input: a.tool_input,
        since: a.since.format_or_empty(),
        status_at: a.status_at.utc().format_or_empty(),
        created_at: a.created_at.utc().format_or_empty(),
        ended_at: a.ended_at.utc().format_or_empty(),
        held: a.held,
        session_id: a.session_id,
        transcript: a.transcript,
        harness: a.harness,
        transcript_size: a.transcript_size,
        transcript_mtime: a.transcript_mtime.utc().format_or_empty(),
        cwd: a.cwd,
        flags: a.flags,
        live: a.live,
        attached: a.attached,
        resumable: a.resumable.unwrap_or(false),
        restart_state: a.restart_state,
        restart_gen: a.restart_gen,
        restart_error: a.restart_error,
        practice_ver: a.practice_ver,
        practice_stale: a.practice_stale,
    }
}

fn collect_friction_rows(store: &Store) -> Result<Vec<FrictionRow>> {
    let mut entries = store.list_task_items(&TaskItemFilter {
        kind: "report".to_string(),
        all: true,
        ..Default::default()
    })?;
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let votes = store.list_report_vote_counts().unwrap_or_default();
    let import_meta = store.list_report_import_meta().unwrap_or_default();

    let is_open =
        |state: &str, outcome: &str| agent_wire::report_compat_status(state, outcome) == "open";
    entries.sort_by(|a, b| {
        is_open(&b.state, &b.outcome)
            .cmp(&is_open(&a.state, &a.outcome))
            .then(b.created_at.cmp(&a.created_at))
    });
    let mut closed = 0;
    Ok(entries
        .into_iter()
        .filter(|r| {
            if is_open(&r.state, &r.outcome) {
                return true;
            }
            closed += 1;
            closed <= CLOSED_FRICTION_ROWS
        })
        .map(|r| {
            let seq = parse_task_id(&r.id).map(|(_, n)| n).unwrap_or(0);
            let status = agent_wire::report_compat_status(&r.state, &r.outcome).to_string();
            let (kind, practice_path, detail) =
                report_kind_and_practice(&r.body, import_meta.get(&r.id));
            let vote_count = votes.get(&r.id).copied().unwrap_or(0);
            FrictionRow {
                id: seq,
                item_id: r.id,
                kind,
                status,
                summary: r.title,
                detail,
                filed_by: r.created_by,
                created_at: r.created_at.format_rfc3339(),
                votes: vote_count,
                links: Vec::new(),
                resolution: r.resolution,
                practice_path,
            }
        })
        .collect())
}

fn collect_history_rows(store: &Store, limit: i64) -> Result<Vec<HistoryRow>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let records = store.list_commands(&CommandFilter {
        limit,
        ..CommandFilter::default()
    })?;
    Ok(records
        .into_iter()
        .map(|r| HistoryRow {
            at: r.started_at.format_rfc3339(),
            agent: r.agent,
            args: r.args,
            exit_code: r.exit_code,
            duration_ms: r.duration_ms,
            error: r.error,
        })
        .collect())
}

fn load_practice_versions(data_dir: &str) -> (u64, u64, bool) {
    if data_dir.is_empty() {
        return (0, 0, false);
    }
    let active = agent_practice::snapshot::load_active_meta(data_dir);
    let applied = agent_practice::materialize::load_applied_manifest(data_dir);
    let active_ver = active.as_ref().map_or(0, |m| m.practice_ver);
    let applied_ver = applied.as_ref().map_or(0, |m| m.practice_ver);
    let drift = active.as_ref().is_some_and(|meta| {
        applied
            .as_ref()
            .is_none_or(|m| !agent_practice::materialize::applied_matches_meta(m, meta))
    });
    (active_ver, applied_ver, drift)
}

/// Zero-subprocess check for stale/replaced `agent-busd` and drifted
/// `g3d-termd` daemons on this host (skipped cleanly in test binaries without
/// an active test server).
fn detect_binary_drift(cfg: &Config) -> (bool, Vec<String>) {
    let bus_dir_str = cfg.bus_dir();
    let bus_dir = std::path::Path::new(&bus_dir_str);
    let busd_stale = detect_stale_busd(bus_dir);
    let termd_drift = detect_termd_exe_drift(&cfg.termd_binary);
    (busd_stale, termd_drift)
}

fn detect_stale_busd(bus_dir: &std::path::Path) -> bool {
    let Some(pid) = agent_bus::ready_pid(bus_dir) else {
        return false;
    };
    if pid <= 0 {
        return false;
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let exe = agent_base::util::proc_exe(pid);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let exe: Option<std::path::PathBuf> = None;
    let Some(exe) = exe else {
        return false;
    };
    let lossy = exe.to_string_lossy();
    let Some(trimmed) = lossy.strip_suffix(" (deleted)") else {
        return false;
    };
    std::path::Path::new(trimmed).file_name()
        == Some(std::ffi::OsStr::new(agent_bus::BUSD_BINARY_NAME))
}

fn detect_termd_exe_drift(configured_bin: &str) -> Vec<String> {
    let Ok(expected_bin) = agent_termd::daemon_binary(configured_bin) else {
        return Vec::new();
    };
    let Ok(daemons) = agent_termd::running_termd_daemon_pids() else {
        return Vec::new();
    };
    let mut drifts = Vec::new();
    for d in daemons {
        for (role, pid_opt) in [("holder", d.holder_pid), ("brain", d.brain_pid)] {
            let Some(pid) = pid_opt else {
                continue;
            };
            let Ok(pid_i32) = i32::try_from(pid) else {
                continue;
            };
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            let exe = agent_base::util::proc_exe(pid_i32);
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            let exe: Option<std::path::PathBuf> = None;
            if let Some(exe) = exe
                && let Some(msg) =
                    agent_termd::classify_termd_exe_drift(&d.ns, role, &expected_bin, &exe)
            {
                drifts.push(msg);
            }
        }
    }
    drifts.sort();
    drifts.dedup();
    drifts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_input_redaction_and_4k_cap() {
        assert_eq!(redact_and_cap_tool_input(""), "");
        let secret = "ghp_0123456789abcdefghijABCDEFGHIJ012345";
        let out = redact_and_cap_tool_input(&format!(r#"{{"cmd":"echo {secret}"}}"#));
        assert!(!out.contains(secret), "{out}");
        assert!(out.contains("[redacted"), "{out}");

        let huge = "é".repeat(5000);
        let capped = redact_and_cap_tool_input(&huge);
        assert!(capped.len() <= MAX_TOOL_INPUT_BYTES, "len={}", capped.len());
        assert!(capped.ends_with(TOOL_INPUT_TRUNCATED), "{capped}");
    }

    #[test]
    fn canonical_host_projects_byte_compat_fleet_host_and_host_view() {
        let at = Time::date_utc(2026, 12, 8, 18, 0, 0, 0);
        let canon = CanonicalHost {
            host: "workstation".into(),
            bus_instance: "inst-1".into(),
            host_ver: 9,
            build: "0.2.0".into(),
            build_revision: "0123456789abcdef0123456789abcdef01234567".into(),
            local_changes: false,
            reachable: true,
            agents: vec![
                FleetAgent {
                    name: "lead".into(),
                    namespace: "agents".into(),
                    backend: "claude".into(),
                    status: "idle".into(),
                    created_at: at,
                    attached: Some(true),
                    resumable: Some(false),
                    live: true,
                    ..Default::default()
                },
                FleetAgent {
                    name: "worker".into(),
                    spawned_by: "lead".into(),
                    namespace: "agents".into(),
                    backend: "claude".into(),
                    status: "processing".into(),
                    created_at: at,
                    attached: Some(true),
                    resumable: Some(false),
                    live: true,
                    ..Default::default()
                },
                FleetAgent {
                    name: "old".into(),
                    spawned_by: "lead".into(),
                    namespace: "agents".into(),
                    backend: "claude".into(),
                    status: "ended".into(),
                    end_reason: "closed".into(),
                    created_at: at,
                    ended_at: at,
                    attached: Some(false),
                    resumable: Some(false),
                    live: false,
                    ..Default::default()
                },
            ],
            departed_omitted: 2,
            friction_summary: Some(FleetFriction {
                open: 1,
                by_kind: [("bug".into(), 1)].into_iter().collect(),
            }),
            friction_rows: vec![FrictionRow {
                id: 1,
                kind: "bug".into(),
                status: "open".into(),
                summary: "sample".into(),
                ..Default::default()
            }],
            practice_ver: 4,
            practice_applied_ver: 4,
            practice_drift: false,
            ..Default::default()
        };

        // OP_FLEET projection: live agents treed under lead, friction summary object,
        // departed excluded from tree, bus_instance/host_ver stamped.
        let fh = canon.clone().into_fleet_host();
        assert_eq!(fh.bus_instance, "inst-1");
        assert_eq!(fh.host_ver, 9);
        assert_eq!(fh.agents.len(), 1);
        assert_eq!(fh.agents[0].name, "lead");
        assert_eq!(fh.agents[0].children.len(), 1);
        assert_eq!(fh.agents[0].children[0].name, "worker");
        assert_eq!(fh.friction.as_ref().unwrap().open, 1);
        let fh_val: serde_json::Value = serde_json::to_value(&fh).unwrap();
        assert!(fh_val["friction"].is_object());
        assert_eq!(fh_val["agents"][0]["children"][0]["spawned_by"], "lead");

        // OP_MANAGE projection: flat live+departed AgentRow, parent key, friction array,
        // additive build_revision/practice_ver/bus_instance/host_ver stamped.
        let hv = canon.into_host_view(Vec::new(), Vec::new(), 0, 0, DataReport::default(), None);
        assert_eq!(hv.bus_instance, "inst-1");
        assert_eq!(hv.host_ver, 9);
        assert_eq!(hv.practice_ver, 4);
        assert_eq!(hv.agents.len(), 3);
        assert_eq!(hv.agents[1].parent, "lead");
        assert!(!hv.agents[2].live);
        assert_eq!(hv.departed_omitted, 2);
        let hv_val: serde_json::Value = serde_json::to_value(&hv).unwrap();
        assert!(hv_val["friction"].is_array());
        assert_eq!(hv_val["agents"][1]["parent"], "lead");
    }
}
