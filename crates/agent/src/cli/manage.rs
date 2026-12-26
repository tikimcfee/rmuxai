//! Internal manage/view engine backing `OP_MANAGE` (`bus_control.rs`, `remote_ops.rs`)
//! and `dream` session inspection (`all_rows`).
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use agent_base::gostd::filepath;
use agent_bus::{Conn, Context, LocalSlotGuard, OP_MANAGE, RpcClient, RpcServer, TaskListRequest};
use agent_discovery::{self as discovery, Query, Session, sessions::Liveness};
use agent_fleet::snapshot::{HostReadOptions, build_host_snapshot};
use agent_manage::{
    Backup, DEPARTED_LIMIT, DataReport, Facts, Footprint, HostView, ManageViewRequest, Request,
    SessionRow, SessionState, Slice, TaskRow, Tokens, View, canonical_slices, classify,
    host_slices, human_bytes, is_all_host_slices, is_stale, llm_usage,
};
use agent_store::{Time, Untracked, UsageRow};
use agent_transcript::UsageScan;
use agent_wire::{
    ManageBackupRequest, ManageBackupResponse, ManagePruneRequest, ManagePruneResponse,
    ManageTrackRequest, ManageTrackResponse, ManageUntrackRequest, ManageUntrackResponse,
};
use anyhow::Context as _;
use jiff::{Timestamp, ZonedDateTime, tz::TimeZone};

use super::output::plural;
use super::remote::{
    call_remote, canonical_host, live_alive_hosts, merge_peer_hosts, trusted_hosts,
};
use super::root::Ctx;
use super::sessions::{parse_since, workgroup_agents};
use super::task_route;
use super::transcript::{live_now, session_dirs};

/// How many sessions a peer is asked for unless --sessions says: a bus
/// message holds about 1 MB.
const PEER_SESSIONS: i64 = 300;
/// How long a peer may spend counting tokens for one answer.
const PEER_USAGE_BUDGET_MS: i64 = 2000;
/// A peer's history is cut to this many commands, for the same reason.
const PEER_HISTORY: i64 = 100;

/// How long `manage view` waits when asking the task store for fleet tasks/decisions.
const MANAGE_TASKS_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum number of hosts a caller may name in `ManageViewRequest::hosts`.
pub(crate) const MAX_VIEW_HOSTS: usize = 64;

/// Maximum concurrent peer `OP_MANAGE` worker threads per `assemble_view` call
/// (matches `bus_control::MAX_ALL_FANOUT_PARALLELISM`).
const MAX_VIEW_PEER_WORKERS: usize = 8;

/// Live in-process bus handles supplied when [`assemble_view`] runs inside
/// `agent bus run`'s `control.sock` server. Borrowed `nc` is NEVER closed.
#[derive(Clone, Copy)]
pub(crate) struct LiveViewBus<'a> {
    pub nc: &'a Conn,
    pub bus_ctx: &'a Context,
    pub own_host: &'a str,
    pub serves_tasks: bool,
    /// Snapshot of currently alive hosts from `RemoteEventsHub` (`rmux/*/alive`),
    /// unioned with static `peers/*.json` so spokes discover transitive peers.
    pub alive_hosts: &'a [String],
    /// Pre-read `(bus_instance, host_ver)` captured before reading SQLite when
    /// building the local `HostView` directly (fallback when `rpc` is `None`).
    pub version_stamp: Option<(&'a str, u64)>,
    /// Running `RpcServer` + already-acquired [`LocalSlotGuard`]: when present,
    /// the local `HostView` is fetched through `rpc.dispatch_local_with_slot`
    /// (`OP_MANAGE`) so it reuses the event-invalidated reply cache without
    /// consuming a second local budget slot.
    pub rpc: Option<(&'a RpcServer, &'a LocalSlotGuard<'a>)>,
}

/// Assembles a complete [`View`] (`ManageView`) for the local-only
/// `control.sock` `view` op.
pub(crate) fn assemble_view(
    ctx: &Ctx,
    view_req: &ManageViewRequest,
    single_host: Option<&str>,
    live_bus: Option<LiveViewBus<'_>>,
) -> anyhow::Result<View> {
    // Keep CLI `--host` raw (do not trim) so whitespace-only values still fail
    // `validate_host` identically to pre-refactor `run_view`.
    let single = single_host.filter(|s| !s.is_empty());
    if view_req.local && single.is_some() {
        anyhow::bail!(
            "--local and --host don't go together: --local is this host, --host names one"
        );
    }
    if view_req.local && !view_req.hosts.is_empty() {
        anyhow::bail!(
            "local and hosts don't go together: local queries only this host, hosts names hosts"
        );
    }
    if single.is_some() && !view_req.hosts.is_empty() {
        anyhow::bail!("use --host or --hosts, not both");
    }
    if view_req.hosts.len() > MAX_VIEW_HOSTS {
        anyhow::bail!(
            "hosts: too many hosts ({}, max {MAX_VIEW_HOSTS})",
            view_req.hosts.len()
        );
    }

    let own_host = live_bus.map(|lb| lb.own_host).unwrap_or(&ctx.cfg().host);
    let bus_dir = ctx.cfg().bus_dir();
    let alive_hosts: &[String] = live_bus.map(|lb| lb.alive_hosts).unwrap_or(&[]);
    let canon = |h: &str| {
        agent_bus::canonical_host_with_extra(
            &bus_dir,
            own_host,
            h,
            alive_hosts.iter().map(String::as_str),
        )
    };
    let is_remote = |h: &str| !h.is_empty() && !canon(h).eq_ignore_ascii_case(own_host);

    let host_list = if !view_req.hosts.is_empty() {
        let mut out = Vec::with_capacity(view_req.hosts.len());
        for raw in &view_req.hosts {
            let h = raw.trim();
            agent_bus::validate_host(h).map_err(|e| anyhow::anyhow!("hosts: {e:#}"))?;
            let h = canon(h);
            if !out
                .iter()
                .any(|existing: &String| existing.eq_ignore_ascii_case(&h))
            {
                out.push(h);
            }
        }
        Some(out)
    } else {
        None
    };

    let only = canonical_slices(view_req.manage.only.iter().copied());
    if single.is_some() && !only.is_empty() && only.iter().any(|s| s.is_fleet()) {
        anyhow::bail!("fleet slices (tasks) don't take --host");
    }
    let host_only = if only.is_empty() {
        Vec::new()
    } else {
        host_slices(&only)
    };
    let wants_hosts = only.is_empty() || !host_only.is_empty();
    let wants_tasks = only.is_empty() || only.contains(&Slice::Tasks);

    // Send only host-level slices to OP_MANAGE (empty means all 6 host slices).
    let manage_only = if is_all_host_slices(&host_only) {
        Vec::new()
    } else {
        host_only.clone()
    };
    let req = Request {
        sessions: view_req.manage.sessions.max(0),
        history: view_req.manage.history.max(0),
        untracked: view_req.manage.untracked,
        stale_days: view_req.manage.stale_days.max(0),
        usage_budget_ms: view_req.manage.usage_budget_ms.max(0),
        only: manage_only.clone(),
        fresh: view_req.manage.fresh,
        departed: view_req.manage.departed,
        departed_limit: if view_req.manage.departed {
            if view_req.manage.departed_limit > 0 {
                view_req.manage.departed_limit.min(DEPARTED_LIMIT as i64)
            } else {
                DEPARTED_LIMIT as i64
            }
        } else {
            0
        },
    };
    let peer_req = peer_request(&req);

    let mut hosts = Vec::new();
    if wants_hosts {
        if let Some(named) = &host_list {
            let mut remote = Vec::new();
            let mut wants_local = false;
            for h in named {
                if is_remote(h) {
                    remote.push(h.clone());
                } else {
                    wants_local = true;
                }
            }
            let local_hv = if wants_local {
                Some(fetch_local_host(ctx, &req, live_bus)?)
            } else {
                None
            };
            let mut remote_hvs = query_peers(ctx, &remote, &peer_req, live_bus);
            if !manage_only.is_empty() {
                for hv in &mut remote_hvs {
                    if hv.reachable {
                        hv.retain_slices(&manage_only);
                    }
                }
            }
            let mut local_slot = local_hv;
            for h in named {
                if is_remote(h) {
                    if let Some(pos) = remote_hvs
                        .iter()
                        .position(|hv| hv.host.eq_ignore_ascii_case(h))
                    {
                        hosts.push(remote_hvs.remove(pos));
                    }
                } else if let Some(hv) = local_slot.take() {
                    hosts.push(hv);
                }
            }
        } else if let Some(single_raw) = single {
            agent_bus::validate_host(single_raw)?;
            let host = canon(single_raw);
            if is_remote(&host) {
                let mut hv = if let Some(lb) = live_bus {
                    let rpc = RpcClient::new(lb.nc.clone(), Duration::ZERO);
                    rpc.manage(lb.bus_ctx, &host, &peer_req)?
                } else {
                    call_remote(ctx, &host, |c| {
                        c.manage(&Context::background(), &host, &peer_req)
                    })?
                };
                if !manage_only.is_empty() && hv.reachable {
                    hv.retain_slices(&manage_only);
                }
                hosts.push(hv);
            } else {
                hosts.push(fetch_local_host(ctx, &req, live_bus)?);
            }
        } else {
            hosts.push(fetch_local_host(ctx, &req, live_bus)?);
            if !view_req.local {
                let peers = peer_hosts(ctx, &peer_req, live_bus);
                hosts.extend(peers);
                if !manage_only.is_empty() {
                    for hv in hosts.iter_mut() {
                        if hv.reachable {
                            hv.retain_slices(&manage_only);
                        }
                    }
                }
            }
        }
    }

    // Fleet slice (`tasks`) is skipped on `--host <peer>` and on `--local`
    // unless explicitly requested in `--only`, so `--local` host views never dial the bus.
    let fetch_fleet = single.is_none() && wants_tasks && (!view_req.local || !only.is_empty());
    let (tasks_host, tasks_error, tasks) = if fetch_fleet {
        fetch_fleet_tasks(ctx, view_req.local, live_bus)
    } else {
        (String::new(), String::new(), Vec::new())
    };

    Ok(View {
        at: Timestamp::now().strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
        host: own_host.to_string(),
        hosts,
        tasks_host,
        tasks_error,
        tasks,
    })
}

/// Fetches fleet tasks through the `task_route` client (local store or
/// `serves/tasks` discovery + `OP_TASKS`), returning
/// `(tasks_host, tasks_error, tasks)`.
fn fetch_fleet_tasks(
    ctx: &Ctx,
    local_only: bool,
    live_bus: Option<LiveViewBus<'_>>,
) -> (String, String, Vec<TaskRow>) {
    let task_bus = live_bus.map(|lb| task_route::TaskBusContext {
        nc: lb.nc,
        bus_ctx: lb.bus_ctx,
        own_host: lb.own_host,
        serves_tasks: lb.serves_tasks,
    });
    if local_only {
        let mut store_host = String::new();
        let mut tasks_error = String::new();
        let mut tasks = Vec::new();
        let host_name = live_bus
            .map(|lb| lb.own_host)
            .unwrap_or(ctx.cfg().host.as_str());
        let no_local =
            || format!("host {host_name} does not hold the task store (--local asks no peer)");
        match task_route::call_local_if_store_live(
            ctx,
            agent_bus::TaskAction::List(TaskListRequest {
                all: true,
                ..Default::default()
            }),
            task_bus,
        ) {
            Ok(Some((h, agent_bus::TaskReply::Items(items)))) => {
                store_host = h;
                tasks = items.into_iter().map(TaskRow::from).collect();
            }
            Ok(Some((_, other))) => {
                tasks_error = format!("unexpected task list reply: {other:?}");
            }
            Ok(None) => tasks_error = no_local(),
            Err(e) => tasks_error = format!("{e:#}"),
        }
        return (store_host, tasks_error, tasks);
    }
    let mut stores: Vec<String> = Vec::new();
    let mut tasks_error = String::new();
    let mut tasks = Vec::new();

    match task_route::call_task_list_with_stores_live(
        ctx,
        "",
        TaskListRequest {
            all: true,
            ..Default::default()
        },
        MANAGE_TASKS_TIMEOUT,
        task_bus,
    ) {
        Ok((hs, items)) => {
            stores.extend(hs);
            tasks = items.into_iter().map(TaskRow::from).collect();
        }
        Err(e) => {
            tasks_error = format!("{e:#}");
        }
    }

    stores.sort();
    stores.dedup();
    let tasks_host = stores.join(", ");
    (tasks_host, tasks_error, tasks)
}

/// What a peer is asked for, given what this host was: less, so the answer
/// fits a bus message and comes within the bus's timeout.
fn peer_request(req: &Request) -> Request {
    // Keep `sessions` and `usage_budget_ms` bounded (0 means "all sessions /
    // no budget"), and zero out `history` when Slice::History isn't requested.
    Request {
        sessions: if req.sessions > 0 {
            req.sessions.min(PEER_SESSIONS)
        } else {
            PEER_SESSIONS
        },
        history: if req.wants(Slice::History) {
            req.history.min(PEER_HISTORY)
        } else {
            0
        },
        usage_budget_ms: PEER_USAGE_BUDGET_MS,
        departed_limit: if req.departed {
            if req.departed_limit > 0 {
                req.departed_limit.min(DEPARTED_LIMIT as i64)
            } else {
                DEPARTED_LIMIT as i64
            }
        } else {
            0
        },
        ..req.clone()
    }
}

/// Parses a comma-separated `--hosts` list, validating and canonicalizing each
/// host name and deduplicating while preserving order.
pub(crate) fn parse_host_list(ctx: &Ctx, raw: &str) -> anyhow::Result<Vec<String>> {
    if raw.trim().is_empty() {
        anyhow::bail!("--hosts: expected at least one host name");
    }
    let mut out = Vec::new();
    for part in raw.split(',') {
        let h = part.trim();
        agent_bus::validate_host(h).map_err(|e| anyhow::anyhow!("--hosts: {e:#}"))?;
        let h = canonical_host(ctx, h);
        if !out.contains(&h) {
            out.push(h);
        }
    }
    Ok(out)
}

/// Every trusted or currently alive peer's view, asked at once. One that
/// doesn't answer is unreachable, with why; with no bus running here, every
/// trusted peer is reported unreachable.
fn peer_hosts(ctx: &Ctx, req: &Request, live_bus: Option<LiveViewBus<'_>>) -> Vec<HostView> {
    let trusted = trusted_hosts(ctx);
    let bus_dir = ctx.cfg().bus_dir();
    if let Some(lb) = live_bus {
        let peers = merge_peer_hosts(
            &bus_dir,
            lb.own_host,
            trusted,
            lb.alive_hosts.iter().cloned(),
        );
        return query_peers_with_conn(&peers, req, lb.nc, lb.bus_ctx);
    }
    if trusted.is_empty() {
        return Vec::new();
    }
    match ctx.bus_connect() {
        Ok(nc) => {
            let bg_ctx = Context::background();
            let alive = live_alive_hosts(&nc, &bg_ctx);
            let peers = merge_peer_hosts(&bus_dir, &ctx.cfg().host, trusted, alive);
            let hvs = query_peers_with_conn(&peers, req, &nc, &bg_ctx);
            nc.close();
            hvs
        }
        Err(e) => {
            let why = if agent_bus::is_no_bus(&e) {
                "no agent bus runs here (agent bus start)".to_string()
            } else {
                format!("connecting to the agent bus: {e:#}")
            };
            trusted
                .into_iter()
                .map(|p| HostView {
                    host: p,
                    reachable: false,
                    error: why.clone(),
                    ..HostView::default()
                })
                .collect()
        }
    }
}

/// Builds this host's [`HostView`], routing through `RpcServer`'s
/// event-invalidated `OP_MANAGE` reply cache when invoked from `control.sock`
/// (reusing the already-acquired [`LocalSlotGuard`] so no second local budget
/// slot is taken).
fn fetch_local_host(
    ctx: &Ctx,
    req: &Request,
    live_bus: Option<LiveViewBus<'_>>,
) -> anyhow::Result<HostView> {
    if let Some(lb) = live_bus
        && let Some((rpc, slot)) = lb.rpc
    {
        let payload = serde_json::to_vec(req)?;
        let raw = rpc
            .dispatch_local_with_slot(slot, lb.bus_ctx, OP_MANAGE, &payload)
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .ok_or_else(|| anyhow::anyhow!("local {OP_MANAGE} returned empty payload"))?;
        let hv: HostView = serde_json::from_str(raw.get())
            .with_context(|| format!("decoding local {OP_MANAGE} reply"))?;
        return Ok(hv);
    }
    let stamp = live_bus.and_then(|lb| lb.version_stamp.map(|(i, v)| (i.to_string(), v)));
    local_host_with_version(ctx, req, stamp)
}

/// Queries each named remote host via `OP_MANAGE` using a bounded worker pool
/// (at most [`MAX_VIEW_PEER_WORKERS`] concurrent threads), preserving `peers`
/// order. Unanswered hosts (or every host when no bus runs here) become
/// unreachable rows.
///
/// When `live_bus` is `Some`, borrows its live [`Conn`] (never closing it) and
/// honors its cancellation [`Context`].
fn query_peers(
    ctx: &Ctx,
    peers: &[String],
    req: &Request,
    live_bus: Option<LiveViewBus<'_>>,
) -> Vec<HostView> {
    if peers.is_empty() {
        return Vec::new();
    }
    if let Some(lb) = live_bus {
        return query_peers_with_conn(peers, req, lb.nc, lb.bus_ctx);
    }
    match ctx.bus_connect() {
        Ok(nc) => {
            let bg_ctx = Context::background();
            let hvs = query_peers_with_conn(peers, req, &nc, &bg_ctx);
            nc.close();
            hvs
        }
        Err(e) => {
            let why = if agent_bus::is_no_bus(&e) {
                "no agent bus runs here (agent bus start)".to_string()
            } else {
                format!("connecting to the agent bus: {e:#}")
            };
            peers
                .iter()
                .map(|p| HostView {
                    host: p.clone(),
                    reachable: false,
                    error: why.clone(),
                    ..HostView::default()
                })
                .collect()
        }
    }
}

fn query_peers_with_conn(
    peers: &[String],
    req: &Request,
    nc: &Conn,
    bctx: &Context,
) -> Vec<HostView> {
    if peers.is_empty() {
        return Vec::new();
    }
    let unreachable = |host: &str, why: String| HostView {
        host: host.to_string(),
        reachable: false,
        error: why,
        ..HostView::default()
    };
    let rpc = RpcClient::new(nc.clone(), Duration::ZERO);
    let next_idx = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<HostView>>> = (0..peers.len()).map(|_| Mutex::new(None)).collect();
    let worker_count = peers.len().min(MAX_VIEW_PEER_WORKERS);
    std::thread::scope(|s| {
        for _ in 0..worker_count {
            let rpc = &rpc;
            let next_idx = &next_idx;
            let slots = &slots;
            s.spawn(move || {
                loop {
                    let i = next_idx.fetch_add(1, Ordering::Relaxed);
                    let Some(p) = peers.get(i) else {
                        break;
                    };
                    let hv = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        rpc.manage(bctx, p, req)
                    })) {
                        Ok(Ok(v)) => v,
                        Ok(Err(e)) => unreachable(p, format!("{e:#}")),
                        Err(_) => unreachable(p, "asking it failed".to_string()),
                    };
                    *slots[i].lock().unwrap_or_else(|e| e.into_inner()) = Some(hv);
                }
            });
        }
    });
    slots
        .into_iter()
        .zip(peers)
        .map(|(slot, p)| {
            slot.into_inner()
                .unwrap_or_else(|e| e.into_inner())
                .unwrap_or_else(|| unreachable(p, "asking it failed".to_string()))
        })
        .collect()
}

/// This host's part of the view. The bus's manage op answers with the same.
#[cfg(test)]
pub(crate) fn local_host(ctx: &Ctx, req: &Request) -> anyhow::Result<HostView> {
    local_host_with_version(ctx, req, None)
}

/// Same as [`local_host`], stamping `(bus_instance, host_ver)` captured before
/// reading SQLite when served from `agent bus run`.
pub(crate) fn local_host_with_version(
    ctx: &Ctx,
    req: &Request,
    version_stamp: Option<(String, u64)>,
) -> anyhow::Result<HostView> {
    local_host_with_version_and_ns(ctx, req, version_stamp, None)
}

/// What a host's bus serves over `stream.sock`, which bounds
/// `HostView.termd_namespaces`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamServing {
    /// `stream` is in `--remote-ops`.
    pub stream: bool,
    /// `--non-agent-namespaces`.
    pub non_agent_namespaces: bool,
}

impl StreamServing {
    /// What a bus started with `saved` serves; with nothing saved, the defaults.
    pub fn from_settings(saved: Option<&super::bus_identity::BusSettings>) -> Self {
        match saved {
            Some(s) => Self {
                stream: agent_bus::remote_ops_allows(&s.remote_ops, agent_bus::OP_STREAM),
                non_agent_namespaces: s.effective_non_agent_namespaces(),
            },
            None => Self {
                stream: agent_bus::DEFAULT_REMOTE_OPS.contains(&agent_bus::OP_STREAM),
                non_agent_namespaces: true,
            },
        }
    }
}

/// Same as [`local_host_with_version`], given what the running bus serves
/// (`None` reads it from `bus/settings.json`).
pub(crate) fn local_host_with_version_and_ns(
    ctx: &Ctx,
    req: &Request,
    version_stamp: Option<(String, u64)>,
    serving: Option<StreamServing>,
) -> anyhow::Result<HostView> {
    let svc = ctx.service()?;
    let store = ctx.store()?;
    let now = Timestamp::now();

    let wants_agents = req.wants(Slice::Agents);
    let wants_sessions = req.wants(Slice::Sessions);
    let wants_friction = req.wants(Slice::Friction);
    let wants_history = req.wants(Slice::History);
    let wants_data = req.wants(Slice::Data);
    let wants_usage = req.wants(Slice::Usage);
    let wants_roster = req.wants(Slice::Roster);

    let cap = if req.departed_limit > 0 {
        (req.departed_limit as usize).min(DEPARTED_LIMIT)
    } else {
        DEPARTED_LIMIT
    };
    let build = super::fleet::host_build();
    let saved_bus_settings = super::bus_identity::load_bus_settings(ctx).ok().flatten();
    let is_explicit_leaf = saved_bus_settings
        .as_ref()
        .is_some_and(|saved| !saved.effective_task_store());
    let serving =
        serving.unwrap_or_else(|| StreamServing::from_settings(saved_bus_settings.as_ref()));
    let snap = build_host_snapshot(
        svc,
        store,
        ctx.cfg(),
        &build,
        &HostReadOptions {
            include_agents: wants_agents,
            include_departed: wants_agents && req.departed,
            departed_limit: cap,
            include_messages: wants_agents,
            include_practice: true,
            include_friction_rows: wants_friction && !is_explicit_leaf,
            include_history: if wants_history { req.history } else { 0 },
            session_dirs: if wants_agents && req.departed {
                Some(session_dirs(ctx))
            } else {
                None
            },
            version_stamp,
            ..Default::default()
        },
    )?;

    let (sessions, omitted, usage_pending, footprint, untracked_count) = if wants_sessions {
        let (mut sessions, omitted, footprint) = local_sessions(ctx, req, now)?;
        let untracked = store.untracked_sessions()?;
        let hidden: HashSet<String> = untracked
            .iter()
            .map(|u| format!("{}:{}", u.harness, u.session_id))
            .collect();
        for s in &mut sessions {
            s.untracked = hidden.contains(&s.key());
        }
        if !req.untracked {
            sessions.retain(|s| !s.untracked);
        }
        let usage_pending = count_usage(ctx, &mut sessions, req.usage_budget_ms)?;
        sum_subagents(&mut sessions);
        (
            sessions,
            omitted as i64,
            usage_pending,
            Some(footprint),
            Some(untracked.len() as i64),
        )
    } else {
        (Vec::new(), 0, 0, None, None)
    };

    let data = if wants_data {
        let recorded = store.list_agents()?;
        let fp = match footprint {
            Some(fp) => fp,
            None => local_transcript_footprint(ctx)?,
        };
        let untracked = match untracked_count {
            Some(n) => n,
            None => store.untracked_sessions()?.len() as i64,
        };
        data_report(ctx, &recorded, fp, untracked)?
    } else {
        DataReport::default()
    };

    let host_only = host_slices(&req.only);
    let slices = if req.only.is_empty() || is_all_host_slices(&host_only) {
        Vec::new()
    } else {
        host_only
    };

    let llm = if wants_usage {
        llm_usage::read_snapshot()
    } else {
        None
    };
    let mut hv = snap.into_host_view(slices, sessions, omitted, usage_pending, data, llm);
    if wants_agents {
        hv.termd_namespaces = collect_served_termd_namespaces(svc, serving);
    }
    if wants_roster {
        hv.roster = match build_local_roster_view(ctx) {
            Ok(r) => Some(r),
            Err(e) => {
                eprintln!("agent: roster view unavailable: {e:#}");
                None
            }
        };
    }
    Ok(hv)
}

/// Filters live `g3d-termd` namespaces to those this host serves over
/// `stream.sock`, matching [`super::bus_stream::BusServiceResolver`]'s exact gate.
///
/// Empty when the bus doesn't serve `stream`. Otherwise, with
/// `non_agent_namespaces` every validated namespace is kept; without it, only
/// namespaces accepted by
/// [`agent_service::AgentService::is_allowed_agent_namespace`] are kept.
/// Returns a sorted, deduplicated list.
pub(crate) fn filter_served_termd_namespaces(
    svc: &agent_service::AgentService,
    serving: StreamServing,
    live_namespaces: impl IntoIterator<Item = String>,
) -> Vec<String> {
    let mut out = BTreeSet::new();
    if !serving.stream {
        return Vec::new();
    }
    for ns in live_namespaces {
        if ns.is_empty() || ns == "." || ns == ".." {
            continue;
        }
        if agent_base::config::validate_termd_name("termd namespace", &ns).is_err() {
            continue;
        }
        if !serving.non_agent_namespaces && !svc.is_allowed_agent_namespace(&ns) {
            continue;
        }
        out.insert(ns);
    }
    out.into_iter().collect()
}

fn collect_served_termd_namespaces(
    svc: &agent_service::AgentService,
    serving: StreamServing,
) -> Vec<String> {
    if !serving.stream || agent_termd::check_test_server().is_err() {
        return Vec::new();
    }
    let live = match agent_termd::running_termd_namespaces() {
        Ok(ns) => ns,
        Err(err) => {
            eprintln!("agent: termd namespace discovery unavailable: {err:#}");
            return Vec::new();
        }
    };
    filter_served_termd_namespaces(svc, serving, live)
}

/// Builds `HostView.roster` for this host (`Slice::Roster`), combining
/// runnable built-in harnesses on `$PATH`, local roster entries, live
/// `config.json` `spawn.*` defaults, and `agent_roster::pick` for `"edit"`.
pub(crate) fn build_local_roster_view(ctx: &Ctx) -> anyhow::Result<agent_wire::RosterView> {
    build_local_roster_view_with(ctx, agent_roster::on_path)
}

/// Like [`build_local_roster_view`], accepting a custom harness-availability
/// probe so tests can assert `defaults` unconditionally without depending on
/// ambient `$PATH`.
pub(crate) fn build_local_roster_view_with(
    ctx: &Ctx,
    probe_on_path: impl Fn(&str) -> bool,
) -> anyhow::Result<agent_wire::RosterView> {
    let svc = ctx.service()?;
    let live_cfg = svc.live_config();
    let host_roster = super::roster::local_roster(ctx)?;

    let mut harnesses = Vec::new();
    for h in ["claude", "agy", "shell"] {
        if h == "shell" || probe_on_path(h) {
            harnesses.push(h.to_string());
        }
    }

    let opt_str = |s: &str| (!s.is_empty()).then(|| s.to_string());
    let entries: Vec<agent_wire::RosterViewEntry> = host_roster
        .entries
        .iter()
        .map(|ev| agent_wire::RosterViewEntry {
            key: ev.key.clone(),
            harness: ev.entry.harness.clone(),
            model: ev.entry.model.clone(),
            effort: opt_str(&ev.entry.effort),
            available: ev.available,
            unavailable: opt_str(&ev.unavailable),
            speed: opt_str(&ev.entry.speed),
            cost: opt_str(&ev.entry.cost),
            tasks: ev.entry.tasks.clone(),
        })
        .collect();

    let mut defaults = BTreeMap::new();
    for h in &harnesses {
        let resolved = agent_service::resolve_spawn_model_and_effort(
            svc.backends(),
            &live_cfg,
            h,
            "",
            "",
            true,
            true,
        );
        if !resolved.model.is_empty() || !resolved.effort.is_empty() {
            defaults.insert(
                h.clone(),
                agent_wire::SpawnDefault {
                    model: opt_str(&resolved.model),
                    effort: opt_str(&resolved.effort),
                },
            );
        }
    }

    let pick_opts = agent_roster::PickOptions {
        task: "edit".to_string(),
        prefer: String::new(),
    };
    let recommended = match agent_roster::pick(
        std::slice::from_ref(&host_roster),
        &live_cfg.host,
        &pick_opts,
    ) {
        Ok(picks) if !picks.is_empty() => {
            let p = &picks[0];
            Some(agent_wire::RosterPickDefault {
                key: p.key.clone(),
                harness: p.harness.clone(),
                model: opt_str(&p.model),
                effort: opt_str(&p.effort),
                why: opt_str(&p.why),
            })
        }
        _ => entries
            .iter()
            .find(|e| e.available)
            .map(|e| agent_wire::RosterPickDefault {
                key: e.key.clone(),
                harness: e.harness.clone(),
                model: opt_str(&e.model),
                effort: e.effort.clone(),
                why: None,
            }),
    };

    Ok(agent_wire::RosterView {
        harnesses,
        entries,
        defaults,
        recommended,
    })
}

/// Pre-call cacheability & file-watch probe for `OP_MANAGE`'s event-invalidated
/// `ReplyCache` (no TTL).
///
/// Slices whose inputs include non-event-driven sources return `None` and are
/// computed fresh per request:
/// - `Agents` (live or departed): wall-clock `stuck` flags, screen-scraped
///   trust/dialog prompts, hookless backends (`shell`), and live
///   transcript stats.
/// - `Sessions`: disk transcript scan, token counting, and wall-clock staleness.
/// - `Data`: `backups/`/`logs/`/`briefs/`, transcript footprints, and
///   untriggered `table_counts()` (`command_log`, `roster_*`, `scripts`).
/// - `History`: untriggered `command_log`.
/// - `Roster`: live `$PATH` harness probes, `usage-snapshot.json` limit
///   status, and live `config.json` `spawn.*` defaults.
///
/// Only subsets of `{Friction, Usage}` are cached: `Friction` is fully covered
/// by `store_slice_seq` + `changed(friction)` events, `Usage` attaches a
/// `FileWatch` on `usage-snapshot.json`, and every cached reply also watches
/// the host's practice metadata files (`practice/current/meta.json` and
/// `practice/applied.json`) since `HostView` always carries `practice_ver`,
/// `practice_applied_ver`, and `practice_drift`.
pub(crate) fn manage_cache_pre(data_dir: &str, req: &Request) -> Option<Vec<agent_bus::FileWatch>> {
    if req.wants(Slice::Agents)
        || req.wants(Slice::Sessions)
        || req.wants(Slice::Data)
        || req.wants(Slice::History)
        || req.wants(Slice::Roster)
    {
        return None;
    }
    let mut watches = Vec::new();
    if !data_dir.is_empty() {
        watches.push(agent_bus::FileWatch::now(
            agent_practice::current_link(data_dir).join("meta.json"),
        ));
        watches.push(agent_bus::FileWatch::now(
            agent_practice::applied_manifest_path(data_dir),
        ));
    }
    if req.wants(Slice::Usage)
        && let Some(path) = llm_usage::snapshot_path()
    {
        watches.push(agent_bus::FileWatch::now(path));
    }
    Some(watches)
}

fn footprint_of(index: &discovery::Index) -> BTreeMap<String, Footprint> {
    let mut footprint: BTreeMap<String, Footprint> = BTreeMap::new();
    for s in index.sessions() {
        if s.path.is_empty() {
            continue;
        }
        let f = footprint.entry(s.harness).or_default();
        f.count += 1;
        f.bytes += s.size;
    }
    footprint
}

fn local_transcript_footprint(ctx: &Ctx) -> anyhow::Result<BTreeMap<String, Footprint>> {
    let dirs = session_dirs(ctx);
    let agents = workgroup_agents(ctx)?;
    let index = discovery::new_index(&dirs, &agents);
    Ok(footprint_of(&index))
}

fn rfc3339(t: Option<Timestamp>) -> String {
    t.map(|t| t.strftime("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_default()
}

/// This host's sessions as rows (state set, usage not yet), how many groups
/// `req.sessions` left out, and every transcript's footprint by harness.
fn local_sessions(
    ctx: &Ctx,
    req: &Request,
    now: Timestamp,
) -> anyhow::Result<(Vec<SessionRow>, usize, BTreeMap<String, Footprint>)> {
    let dirs = session_dirs(ctx);
    let agents = workgroup_agents(ctx)?;
    let (live, _) = live_now(ctx);
    let mut index = discovery::new_index(&dirs, &agents);
    let footprint = footprint_of(&index);
    let q = Query {
        limit: req.sessions.max(0) as usize,
        ..Query::default()
    };
    let (picked, left) = index.select(&q);
    let resolved = index.resolve(&picked, &live);
    let rows = resolved
        .iter()
        .map(|s| session_row(s, now, req.stale_days))
        .collect();
    Ok((rows, left, footprint))
}

fn session_row(s: &Session, now: Timestamp, stale_days: i64) -> SessionRow {
    // A listed transcript is on disk; one only an agent's record names may
    // not be.
    let transcript = !s.path.is_empty() && (s.workgroup.is_none() || Path::new(&s.path).exists());
    let state = classify(&Facts {
        status: &s.status,
        end_reason: &s.end_reason,
        transcript,
        held_open: s.live == Liveness::Yes,
    });
    SessionRow {
        session_id: s.session_id.clone(),
        harness: s.harness.clone(),
        path: if transcript {
            s.path.clone()
        } else {
            String::new()
        },
        size: s.size,
        mtime: rfc3339(s.mtime),
        cwd: s.cwd.clone(),
        project: s.project.clone(),
        title: s.title.clone(),
        model: s.model.clone(),
        git_branch: s.git_branch.clone(),
        agent: s
            .workgroup
            .as_ref()
            .map(|w| w.name.clone())
            .unwrap_or_default(),
        parent_session: s
            .parent_session
            .as_ref()
            .map(|p| p.session_id.clone())
            .unwrap_or_default(),
        status: s.status.clone(),
        end_reason: s.end_reason.clone(),
        state,
        stale: is_stale(state, s.mtime, now, stale_days),
        untracked: false,
        usage: None,
        usage_with_subagents: None,
    }
}

/// Sets each row's usage from the store's cache, counting what a transcript
/// gained since (or all of one not counted yet) while the budget lasts, and
/// stores what it counted. Returns how many rows it left without usage.
fn count_usage(ctx: &Ctx, rows: &mut [SessionRow], budget_ms: i64) -> anyhow::Result<i64> {
    let store = ctx.store()?;
    let cache = store.session_usage()?;
    let deadline =
        (budget_ms > 0).then(|| Instant::now() + Duration::from_millis(budget_ms as u64));
    let mut updates = Vec::new();
    let mut pending = 0;
    for row in rows.iter_mut() {
        if row.path.is_empty() {
            continue;
        }
        let cached = cache
            .get(&row.path)
            .and_then(|c| {
                serde_json::from_str::<UsageScan>(&c.scan)
                    .ok()
                    .map(|s| (c.size, s))
            })
            .filter(|(_, s)| s.harness == row.harness);
        if let Some((size, scan)) = &cached
            && *size == row.size
        {
            row.usage = Some(scan.usage.clone());
            continue;
        }
        if deadline.is_some_and(|d| Instant::now() >= d) {
            // What was counted before still says most of it.
            row.usage = cached.map(|(_, s)| s.usage);
            pending += 1;
            continue;
        }
        let mut scan = cached
            .map(|(_, s)| s)
            .unwrap_or_else(|| UsageScan::new(&row.harness));
        if scan.read_file(&row.path).is_err() {
            continue;
        }
        updates.push(UsageRow {
            path: row.path.clone(),
            size: row.size,
            scan: serde_json::to_string(&scan)?,
        });
        row.usage = Some(scan.usage);
    }
    store.set_session_usage(&updates)?;
    Ok(pending)
}

/// Gives each session that started subagents the sum of its own tokens and
/// theirs (a subagent of a subagent counts toward both above it).
fn sum_subagents(rows: &mut [SessionRow]) {
    let index: HashMap<String, usize> =
        rows.iter().enumerate().map(|(i, r)| (r.key(), i)).collect();
    let mut sums: HashMap<usize, Tokens> = HashMap::new();
    for r in rows.iter() {
        let Some(u) = &r.usage else { continue };
        let mut parent = r.parent_session.clone();
        let mut seen = HashSet::new();
        while !parent.is_empty() && seen.insert(parent.clone()) {
            let Some(&pi) = index.get(&format!("{}:{}", r.harness, parent)) else {
                break;
            };
            sums.entry(pi).or_default().add(&u.tokens);
            parent = rows[pi].parent_session.clone();
        }
    }
    for (i, mut t) in sums {
        if let Some(own) = &rows[i].usage {
            t.add(&own.tokens);
        }
        rows[i].usage_with_subagents = Some(t);
    }
}

fn file_size(path: &Path) -> i64 {
    std::fs::metadata(path).map(|m| m.len() as i64).unwrap_or(0)
}

/// The logs in `logs_dir` of agents that are no longer recorded: each
/// file's path and size. A log is `<name>.log` or `<name>.transcripts`.
fn departed_logs(logs_dir: &str, recorded: &HashSet<String>) -> Vec<(std::path::PathBuf, i64)> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(logs_dir) else {
        return out;
    };
    for e in entries.flatten() {
        let path = e.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(agent) = name
            .strip_suffix(".log")
            .or_else(|| name.strip_suffix(".transcripts"))
        else {
            continue;
        };
        // hook-errors.log is the hook's own log, not an agent's.
        if agent != "hook-errors" && !recorded.contains(agent) && path.is_file() {
            let size = file_size(&path);
            out.push((path, size));
        }
    }
    out.sort();
    out
}

fn dir_size(dir: &str) -> i64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| {
            let p = e.path();
            if p.is_dir() {
                dir_size(&p.to_string_lossy())
            } else {
                file_size(&p)
            }
        })
        .sum()
}

fn backups_dir(ctx: &Ctx) -> String {
    filepath::join(&[ctx.data_dir().as_str(), "backups"])
}

/// The database backups in backups/ (`rmuxai-*.db`), newest first.
fn list_backups(ctx: &Ctx) -> Vec<Backup> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(backups_dir(ctx)) else {
        return out;
    };
    for e in entries.flatten() {
        let path = e.path();
        let name = e.file_name().to_string_lossy().into_owned();
        if !name.starts_with("rmuxai-") || !name.ends_with(".db") {
            continue;
        }
        let Ok(meta) = e.metadata() else { continue };
        out.push(Backup {
            path: path.to_string_lossy().into_owned(),
            bytes: meta.len() as i64,
            at: rfc3339(
                meta.modified()
                    .ok()
                    .and_then(|t| Timestamp::try_from(t).ok()),
            ),
        });
    }
    out.sort_by(|a, b| b.at.cmp(&a.at).then(b.path.cmp(&a.path)));
    out
}

fn data_report(
    ctx: &Ctx,
    recorded: &[agent_store::Agent],
    transcripts: BTreeMap<String, Footprint>,
    untracked: i64,
) -> anyhow::Result<DataReport> {
    let cfg = ctx.cfg();
    let db = &cfg.database_path;
    let db_bytes = [String::new(), "-wal".to_string(), "-shm".to_string()]
        .iter()
        .map(|suffix| file_size(Path::new(&format!("{db}{suffix}"))))
        .sum();
    let names: HashSet<String> = recorded.iter().map(|a| a.name.clone()).collect();
    let departed = departed_logs(&cfg.log_dir, &names);
    Ok(DataReport {
        dir: ctx.data_dir(),
        db_bytes,
        logs_bytes: dir_size(&cfg.log_dir),
        departed_logs_bytes: departed.iter().map(|(_, n)| n).sum(),
        departed_logs: departed.len() as i64,
        tables: ctx.store()?.table_counts()?,
        transcripts,
        backups: list_backups(ctx),
        untracked,
    })
}

/// Every session of this host as a row, untracked ones marked.
pub(crate) fn all_rows(ctx: &Ctx) -> anyhow::Result<Vec<SessionRow>> {
    let req = Request::default();
    let (mut rows, _, _) = local_sessions(ctx, &req, Timestamp::now())?;
    let hidden: HashSet<String> = ctx
        .store()?
        .untracked_sessions()?
        .iter()
        .map(|u| format!("{}:{}", u.harness, u.session_id))
        .collect();
    for r in &mut rows {
        r.untracked = hidden.contains(&r.key());
    }
    Ok(rows)
}

/// The row a word names: `HARNESS:ID` exactly, or the one session whose id
/// starts with it.
fn find_row<'a>(rows: &'a [SessionRow], word: &str) -> anyhow::Result<&'a SessionRow> {
    if let Some(r) = rows.iter().find(|r| r.key() == word) {
        return Ok(r);
    }
    let id = word.split_once(':').map_or(word, |(_, id)| id);
    let harness = word.split_once(':').map(|(h, _)| h);
    let found: Vec<&SessionRow> = rows
        .iter()
        .filter(|r| {
            harness.is_none_or(|h| r.harness == h) && r.session_id.starts_with(id) && !id.is_empty()
        })
        .collect();
    match found.as_slice() {
        [one] => Ok(one),
        [] => anyhow::bail!("no session {word} (agent sessions --all lists them)"),
        many => anyhow::bail!(
            "{word} is the start of {} sessions: {}; name one as HARNESS:ID",
            many.len(),
            many.iter()
                .take(5)
                .map(|r| r.key())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// `--state`'s states.
fn parse_states(v: &str) -> anyhow::Result<Vec<SessionState>> {
    v.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            SessionState::parse(s).ok_or_else(|| {
                anyhow::anyhow!("--state {s}: use running, dormant, ended, missing or unknown")
            })
        })
        .collect()
}

fn emit_changed(
    ctx: &Ctx,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
    what: &str,
    id: &str,
) {
    if let Some(nc) = live_nc {
        let host = host_override.unwrap_or(&ctx.cfg().host);
        super::root::publish_changed_on(nc, host, what, id);
    } else {
        ctx.publish_changed(what, id);
    }
}

/// Shared buffered entry point for the local-only `control.sock`
/// `manage_untrack` op.
pub(crate) fn exec_untrack(
    ctx: &Ctx,
    req: &ManageUntrackRequest,
    by_override: Option<&str>,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
) -> anyhow::Result<ManageUntrackResponse> {
    let mut output = String::new();
    let mut resp = exec_untrack_with_sink(ctx, req, by_override, live_nc, host_override, |s| {
        output.push_str(s);
        Ok(())
    })?;
    resp.output = output;
    Ok(resp)
}

fn exec_untrack_with_sink(
    ctx: &Ctx,
    req: &ManageUntrackRequest,
    by_override: Option<&str>,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
    mut emit: impl FnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<ManageUntrackResponse> {
    let states = parse_states(&req.state)?;
    let before = if req.older_than.is_empty() {
        None
    } else {
        Some(
            parse_since(&req.older_than, ZonedDateTime::now())
                .with_context(|| format!("--older-than {}", req.older_than))?,
        )
    };
    let filtered = !states.is_empty() || before.is_some() || req.stale || !req.harness.is_empty();
    if req.keys.is_empty() && !filtered {
        anyhow::bail!(
            "name the sessions to untrack, or pick them with --state, --older-than, --stale or --harness"
        );
    }
    if !req.keys.is_empty() && filtered {
        anyhow::bail!("name sessions or pick them with flags, not both");
    }
    let rows = all_rows(ctx)?;
    let mut picked: Vec<&SessionRow> = Vec::new();
    let mut skipped_running = 0;
    if filtered {
        let matches = |r: &SessionRow| {
            (states.is_empty() || states.contains(&r.state))
                && (req.harness.is_empty() || r.harness == req.harness)
                && (!req.stale || r.stale)
                && before.is_none_or(|b| r.mtime.parse::<Timestamp>().is_ok_and(|m| m < b))
        };
        // A subagent goes with the session that started it, never alone.
        let tops: HashSet<String> = rows
            .iter()
            .filter(|r| r.parent_session.is_empty() && !r.untracked && matches(r))
            .map(|r| r.key())
            .collect();
        for r in &rows {
            if r.untracked {
                continue;
            }
            let top = top_of(&rows, r);
            if !tops.contains(&top) {
                continue;
            }
            if r.state == SessionState::Running {
                skipped_running += 1;
                continue;
            }
            picked.push(r);
        }
    } else {
        for word in &req.keys {
            let r = find_row(&rows, word)?;
            if r.state == SessionState::Running && !req.force {
                anyhow::bail!(
                    "{} is running ({}): --force untracks it anyway",
                    r.key(),
                    r.status
                );
            }
            picked.push(r);
            // Its subagents go with it.
            for sub in &rows {
                if !sub.parent_session.is_empty() && top_of(&rows, sub) == r.key() && !sub.untracked
                {
                    picked.push(sub);
                }
            }
        }
        let mut seen = HashSet::new();
        picked.retain(|r| seen.insert(r.key()));
    }

    let verb = if req.dry_run {
        "Would untrack"
    } else {
        "Untracked"
    };
    let bytes: i64 = picked.iter().map(|r| r.size).sum();
    if picked.is_empty() {
        emit("No sessions to untrack.\n")?;
    } else {
        if !req.dry_run {
            let store = ctx.store()?;
            let by = match by_override {
                Some(b) => b.to_string(),
                None => match ctx.caller_agent() {
                    a if a.is_empty() => "a person".to_string(),
                    a => a,
                },
            };
            for r in &picked {
                store.untrack_session(&Untracked {
                    harness: r.harness.clone(),
                    session_id: r.session_id.clone(),
                    path: r.path.clone(),
                    title: r.title.clone(),
                    by: by.clone(),
                    at: Time::now(),
                })?;
            }
            emit_changed(ctx, live_nc, host_override, agent_bus::CHANGED_SESSIONS, "");
        }
        const SHOWN: usize = 40;
        for r in picked.iter().take(SHOWN) {
            emit(&format!(
                "  {}  {:<8} {:<16} {}\n",
                r.key(),
                r.state.as_str(),
                r.project,
                r.title
            ))?;
        }
        if picked.len() > SHOWN {
            emit(&format!("  ... and {} more\n", picked.len() - SHOWN))?;
        }
        emit(&format!(
            "{verb} {} ({} of transcripts, left in place).\n",
            plural(picked.len(), "session"),
            human_bytes(bytes)
        ))?;
    }
    if skipped_running > 0 {
        emit(&format!(
            "Left {} tracked.\n",
            plural(skipped_running, "running session")
        ))?;
    }
    Ok(ManageUntrackResponse {
        dry_run: req.dry_run,
        untracked: picked.len(),
        bytes,
        skipped_running,
        output: String::new(),
    })
}

/// The key of the session at the top of `r`'s group: itself, or the session
/// that (through however many subagents) started it.
fn top_of(rows: &[SessionRow], r: &SessionRow) -> String {
    let mut cur = r;
    let mut seen = HashSet::new();
    while !cur.parent_session.is_empty() && seen.insert(cur.key()) {
        let parent = format!("{}:{}", cur.harness, cur.parent_session);
        match rows.iter().find(|p| p.key() == parent) {
            Some(p) => cur = p,
            None => break,
        }
    }
    cur.key()
}

/// Shared buffered entry point for the local-only `control.sock`
/// `manage_track` op.
pub(crate) fn exec_track(
    ctx: &Ctx,
    req: &ManageTrackRequest,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
) -> anyhow::Result<ManageTrackResponse> {
    let mut output = String::new();
    let mut resp = exec_track_with_sink(ctx, req, live_nc, host_override, |s| {
        output.push_str(s);
        Ok(())
    })?;
    resp.output = output;
    Ok(resp)
}

fn exec_track_with_sink(
    ctx: &Ctx,
    req: &ManageTrackRequest,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
    mut emit: impl FnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<ManageTrackResponse> {
    let store = ctx.store()?;
    let untracked = store.untracked_sessions()?;
    if req.all == !req.keys.is_empty() {
        anyhow::bail!("name the sessions to track again, or --all for every one");
    }
    let mut picked = Vec::new();
    if req.all {
        picked.extend(untracked.iter());
    } else {
        for word in &req.keys {
            let id = word.split_once(':').map_or(word.as_str(), |(_, id)| id);
            let harness = word.split_once(':').map(|(h, _)| h);
            let found: Vec<_> = untracked
                .iter()
                .filter(|u| {
                    harness.is_none_or(|h| u.harness == h)
                        && !id.is_empty()
                        && u.session_id.starts_with(id)
                })
                .collect();
            match found.as_slice() {
                [one] => picked.push(*one),
                [] => anyhow::bail!("no untracked session {word}"),
                many => anyhow::bail!(
                    "{word} is the start of {} untracked sessions; name one as HARNESS:ID",
                    many.len()
                ),
            }
        }
    }
    for u in &picked {
        store.track_session(&u.harness, &u.session_id)?;
    }
    if !picked.is_empty() {
        emit_changed(ctx, live_nc, host_override, agent_bus::CHANGED_SESSIONS, "");
    }
    emit(&format!(
        "Tracking {} again.\n",
        plural(picked.len(), "session")
    ))?;
    Ok(ManageTrackResponse {
        tracked: picked.len(),
        output: String::new(),
    })
}

/// The names database backups are given; only these does `keep` delete.
const BACKUP_PREFIX: &str = "rmuxai-";

/// Removes a reserved or staged file on drop unless disarmed after commit.
struct RemoveOnDrop(Option<String>);

impl RemoveOnDrop {
    fn new(path: String) -> Self {
        Self(Some(path))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        if let Some(p) = self.0.take() {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// Reserves a unique backup destination with `create_new` (atomic on POSIX;
/// avoids TOCTOU collisions between concurrent backups), writes the SQLite
/// `VACUUM INTO` snapshot to a private staging file in the same directory, and
/// atomically renames it into place.
fn backup_now_on(ctx: &Ctx, store: &agent_store::Store) -> anyhow::Result<Backup> {
    use std::fs::OpenOptions;
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt as _;

    let dir = backups_dir(ctx);
    std::fs::create_dir_all(&dir).with_context(|| format!("creating {dir}"))?;
    let stamp = ZonedDateTime::now().strftime("%Y%m%d-%H%M%S");
    let mut n = 1usize;
    let path = loop {
        let candidate = if n == 1 {
            filepath::join(&[dir.as_str(), &format!("{BACKUP_PREFIX}{stamp}.db")])
        } else {
            filepath::join(&[dir.as_str(), &format!("{BACKUP_PREFIX}{stamp}-{n}.db")])
        };
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        match opts.open(&candidate) {
            Ok(_file) => break candidate,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                n += 1;
            }
            Err(e) => {
                return Err(e).with_context(|| format!("reserving backup path {candidate}"));
            }
        }
    };
    let mut dest_guard = RemoveOnDrop::new(path.clone());
    let stage = filepath::join(&[
        dir.as_str(),
        &format!(".rmuxai-backup-{}.tmp", uuid::Uuid::new_v4()),
    ]);
    let mut stage_guard = RemoveOnDrop::new(stage.clone());

    store.backup_to(&stage)?;
    std::fs::rename(&stage, &path)
        .with_context(|| format!("committing backup from {stage} to {path}"))?;
    stage_guard.disarm();
    dest_guard.disarm();

    Ok(Backup {
        bytes: file_size(Path::new(&path)),
        at: rfc3339(Some(Timestamp::now())),
        path,
    })
}

/// Whether a backup's file name is one backup_now writes
/// (`rmuxai-YYYYMMDD-HHMMSS[-N].db`): a backup made by hand or by another
/// tool under another name is never deleted.
fn made_by_backup(path: &str) -> bool {
    let name = filepath::base(path);
    let Some(stamp) = name
        .strip_prefix(BACKUP_PREFIX)
        .and_then(|s| s.strip_suffix(".db"))
    else {
        return false;
    };
    let mut parts = stamp.split('-');
    let ok = |p: Option<&str>, len: usize| {
        p.is_some_and(|p| p.len() == len && p.bytes().all(|b| b.is_ascii_digit()))
    };
    ok(parts.next(), 8)
        && ok(parts.next(), 6)
        && parts.all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

/// Shared buffered entry point for the local-only `control.sock`
/// `manage_backup` op. Runs `VACUUM INTO` on `store` (a dedicated connection in
/// the op path so the bus's main SQLite connection stays responsive).
pub(crate) fn exec_backup(
    ctx: &Ctx,
    store: &agent_store::Store,
    req: &ManageBackupRequest,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
) -> anyhow::Result<ManageBackupResponse> {
    let mut output = String::new();
    let mut resp = exec_backup_with_sink(ctx, store, req, live_nc, host_override, |s| {
        output.push_str(s);
        Ok(())
    })?;
    resp.output = output;
    Ok(resp)
}

fn exec_backup_with_sink(
    ctx: &Ctx,
    store: &agent_store::Store,
    req: &ManageBackupRequest,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
    mut emit: impl FnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<ManageBackupResponse> {
    let b = backup_now_on(ctx, store)?;
    emit(&format!(
        "Backed up to {} ({}).\n",
        b.path,
        human_bytes(b.bytes)
    ))?;
    let mut freed = 0;
    let mut removed = 0;
    if req.keep > 0 {
        let ours: Vec<Backup> = list_backups(ctx)
            .into_iter()
            .filter(|b| made_by_backup(&b.path))
            .collect();
        for old in ours.iter().skip(req.keep as usize) {
            if std::fs::remove_file(&old.path).is_ok() {
                freed += old.bytes;
                removed += 1;
            }
        }
        if removed > 0 {
            emit(&format!(
                "Deleted {} ({}).\n",
                plural(removed, "older backup"),
                human_bytes(freed)
            ))?;
        }
    }
    emit_changed(ctx, live_nc, host_override, agent_bus::CHANGED_DATA, "");
    Ok(ManageBackupResponse {
        backup: b,
        removed_backups: removed,
        freed_bytes: freed,
        output: String::new(),
    })
}

/// Shared buffered entry point for the local-only `control.sock`
/// `manage_prune` op. Runs `backup_now`, `prune`, and `compact` on `store` (a
/// dedicated connection in the op path so the bus's main SQLite connection
/// stays responsive).
pub(crate) fn exec_prune(
    ctx: &Ctx,
    store: &agent_store::Store,
    req: &ManagePruneRequest,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
) -> anyhow::Result<ManagePruneResponse> {
    let mut output = String::new();
    let mut resp = exec_prune_with_sink(ctx, store, req, live_nc, host_override, |s| {
        output.push_str(s);
        Ok(())
    })?;
    resp.output = output;
    Ok(resp)
}

fn exec_prune_with_sink(
    ctx: &Ctx,
    store: &agent_store::Store,
    req: &ManagePruneRequest,
    live_nc: Option<&Conn>,
    host_override: Option<&str>,
    mut emit: impl FnMut(&str) -> anyhow::Result<()>,
) -> anyhow::Result<ManagePruneResponse> {
    if req.older_than.is_empty() {
        anyhow::bail!("say what counts as old: --older-than 30d (or 2w, or a date)");
    }
    let before = parse_since(&req.older_than, ZonedDateTime::now())
        .with_context(|| format!("--older-than {}", req.older_than))?;
    let cutoff = Time::from_utc(before);

    let mut old_logs = Vec::new();
    if req.logs {
        let names: HashSet<String> = store.list_agents()?.into_iter().map(|a| a.name).collect();
        for (path, size) in departed_logs(&ctx.cfg().log_dir, &names) {
            let written = std::fs::metadata(&path)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| Timestamp::try_from(t).ok());
            if written.is_some_and(|w| w < before) {
                old_logs.push((path, size));
            }
        }
    }
    let log_bytes: i64 = old_logs.iter().map(|(_, n)| n).sum();

    let would = store.prune(&cutoff, true)?;
    if would.total() == 0 && old_logs.is_empty() {
        emit(&format!(
            "Nothing older than {} to prune.\n",
            before
                .to_zoned_datetime(TimeZone::system())
                .strftime("%Y-%m-%d %H:%M")
        ))?;
        return Ok(ManagePruneResponse {
            dry_run: req.dry_run,
            rows: BTreeMap::new(),
            total_rows: 0,
            log_files: 0,
            log_bytes: 0,
            backup: None,
            output: String::new(),
        });
    }
    let mut backup = None;
    if !req.dry_run && !req.no_backup && would.total() > 0 {
        let b = backup_now_on(ctx, store)?;
        emit(&format!(
            "Backed up to {} ({}).\n",
            b.path,
            human_bytes(b.bytes)
        ))?;
        backup = Some(b);
    }
    let pruned = if req.dry_run {
        would
    } else {
        store.prune(&cutoff, false)?
    };
    let verb = if req.dry_run {
        "Would delete"
    } else {
        "Deleted"
    };
    for (table, n) in &pruned.rows {
        emit(&format!("  {table:<16} {n}\n"))?;
    }
    let total_rows = pruned.total();
    if total_rows > 0 {
        emit(&format!(
            "{verb} {}.\n",
            plural(total_rows as usize, "record")
        ))?;
    }
    let mut removed_logs = 0;
    if !old_logs.is_empty() {
        if !req.dry_run {
            for (path, _) in &old_logs {
                if std::fs::remove_file(path).is_ok() {
                    removed_logs += 1;
                }
            }
        } else {
            removed_logs = old_logs.len();
        }
        emit(&format!(
            "{verb} {} of departed agents ({}).\n",
            plural(removed_logs, "log file"),
            human_bytes(log_bytes)
        ))?;
    }
    if !req.dry_run && total_rows > 0 {
        let was = file_size(Path::new(&ctx.cfg().database_path));
        store.compact()?;
        let now = file_size(Path::new(&ctx.cfg().database_path));
        emit(&format!(
            "The database is {} (was {}).\n",
            human_bytes(now),
            human_bytes(was)
        ))?;
    }
    if !req.dry_run {
        emit_changed(ctx, live_nc, host_override, agent_bus::CHANGED_DATA, "");
    }
    Ok(ManagePruneResponse {
        dry_run: req.dry_run,
        rows: pruned.rows,
        total_rows,
        log_files: removed_logs,
        log_bytes,
        backup,
        output: String::new(),
    })
}

#[cfg(test)]
#[path = "manage_test.rs"]
pub(crate) mod manage_test;
