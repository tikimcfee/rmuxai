//! `agent manage` (no Go file: new in the Rust build). The view the wall
//! (`glyph3d-rs`) draws through `agent-manager-core` (`agent-manage` has its
//! types and rules) and scripts can read as JSON, plus the data management
//! behind it: untracking sessions, backups, pruning. It is also what this
//! host's bus answers op `manage` with (remote_ops.rs).
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use agent_base::gostd::filepath;
use agent_bus::{
    Conn, Context, LocalSlotGuard, OP_MANAGE, RpcClient, RpcServer, TASK_CLIENT_SCHEMA,
    TaskListRequest,
};
use agent_discovery::{self as discovery, Query, Session, sessions::Liveness};
use agent_fleet::snapshot::{HostReadOptions, build_host_snapshot};
use agent_manage::{
    Backup, DEPARTED_LIMIT, DataReport, Facts, Footprint, HostView, ManageViewRequest, Request,
    SessionRow, SessionState, Slice, TaskRow, Tokens, View, canonical_slices, classify,
    host_slices, human_bytes, human_tokens, is_all_host_slices, is_stale, llm_usage, parse_slices,
};
use agent_store::{Time, Untracked, UsageRow};
use agent_transcript::UsageScan;
use agent_wire::{
    ManageBackupRequest, ManageBackupResponse, ManagePruneRequest, ManagePruneResponse,
    ManageTrackRequest, ManageTrackResponse, ManageUntrackRequest, ManageUntrackResponse,
};
use anyhow::Context as _;
use chrono::{DateTime, Local, Utc};

use super::command::{ArgRule, Def, Doc};
use super::output::plural;
use super::remote::{call_remote, canonical_host, trusted_hosts};
use super::root::Ctx;
use super::sessions::{parse_since, workgroup_agents};
use super::task_route;
use super::transcript::{live_now, session_dirs};

// `agent manage`

pub const DOC: Doc = Doc {
    use_line: "manage",
    short: "See every agent and session with its tokens and state, and manage the data: untrack, back up, prune",
    long: r#"Manage is the manager's side of agent: one view of who is running, where,
on what model, with how much context and how many tokens, and the commands
that keep the data in hand. The wall (glyph3d-rs) draws "agent manage view
--json" (through agent-manager-core) and runs these commands; scripts can
read the same JSON.

Nothing here is a second record. The view is read from this store and the
harnesses' transcripts each time it is asked for. The store keeps two
things for it: which sessions a person stopped tracking, and a cache of
each transcript's token count (rebuilt from the transcript when missing).

  view       the view, for a person or as JSON
  untrack    stop tracking sessions (the transcripts stay)
  track      track them again
  backup     copy the database to backups/
  prune      delete old records of finished things"#,
    example: r#"  agent manage view
  agent manage view --json --usage-budget 2s
  agent manage untrack --state ended,dormant --older-than 30d --dry-run
  agent manage backup
  agent manage prune --older-than 30d --dry-run"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            view_def(),
            untrack_def(),
            track_def(),
            backup_def(),
            prune_def(),
        ],
    )
}

// `agent manage view`

pub const VIEW: Doc = Doc {
    use_line: "view",
    short: "Show agents, sessions, tokens, friction, history and data for this host and its peers",
    long: r#"View shows, for this host and every peer its bus trusts (asked at once):
its agents; every harness session (Claude Code, agy, Kimi Code; spawned by
agent or started by a person) with its state and token usage; its friction
box; its recent command history; and what its data takes on disk. Without
--json it prints a summary per host; --json prints the whole view as one
document (agent-manage's View).

A session's STATE is decided from its status, as agent sessions resolves
it, and whether its transcript is on disk:
  running   a CLI holds it now (idle, processing, waiting, error; or agy
            holds the conversation open)
  dormant   not on right now, and nobody ended it: ended (gone), what a
            reboot or a closed terminal leaves. It can be resumed.
  ended     ended on purpose: quit, finished, closed, replaced, parent
  missing   an agent's record names it, but its transcript isn't there
  unknown   its status can't be told
A session that isn't running and hasn't been written for --stale-days
days (default 14) is also flagged stale.

Tokens are counted from each transcript's own records of its model calls:
input, output, cache read and cache write, and "context", the size of the
latest call's prompt (no harness records the model's window, so it is a
count, not a share). A subagent's session has its own count; the session
that started it also carries the sum with its subagents. Counting reads
whole transcripts, so the counts are cached in the store by path and a
later view reads only what a transcript gained. --usage-budget limits how
long one view spends counting (sessions it didn't reach come without
usage, and "usage_pending" says how many); a peer is always asked with a
budget of 2s, so its first answers fill in over a few views.

A host's LLM plan limits ("llm_usage": the share of each Claude, GLM,
Kimi Code and agy limit used and when it resets, Claude's extra-usage
credits, OpenRouter spend) are llm-exp's, as its usage widget shows them:
view reads the snapshot llm-exp caches in
~/.cache/llm-exp/usage-snapshot.json, as it is, and asks no provider
itself. A host without that file has none.

Sessions a person stopped tracking (agent manage untrack) are left out
unless --untracked. --departed also includes departed (cleaned up) agents in
the agents slice (live: false, ended_at set, resumable: false): one row per
departed name (its newest ended run, omitting names that are live again),
capped at the newest 200 by ended_at (departed_omitted counts any left out).
Departed rows are keyed by name (newest ended run per name); legacy rows from
stores without a runs table have an empty ended_at and still live: false. An
older peer ignores --departed. --only selects specific slices (agents,
sessions, friction, history, data, usage, tasks) so callers can
refresh one part without scanning the rest; an older peer ignores it and this
host trims its reply. Fleet tasks are fetched from the task store
host through the tasks op (refused with --host). --fresh bypasses peers' manage
reply cache (for event-triggered reads).
--host shows one host; --hosts asks only the listed comma-separated hosts
(this host only if named, unknown hosts as unreachable rows); --local this
host only. A peer that doesn't answer (its bus is down, not linked, on an
older agent, or doesn't list manage in its --remote-ops) is shown as
unreachable, with why."#,
    example: r#"  agent manage view
  agent manage view --local --json
  agent manage view --only agents --departed --json
  agent manage view --hosts hub,laptop --only agents --json
  agent manage view --host hub --sessions 100"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent manage view`.
#[derive(clap::Args, Debug, Clone)]
pub struct ViewArgs {
    #[arg(
        long = "departed",
        help = "Also include departed (cleaned up) agents in the agents slice"
    )]
    pub departed: bool,
    #[arg(
        long = "fresh",
        help = "Bypass peers' manage reply cache (for event-triggered refreshes)"
    )]
    pub fresh: bool,
    #[arg(long = "history", value_name = "int", default_value = "200", value_parser = super::flags::parse_int,
        help = "The newest N commands of each host's history (0: none; config: manage.history)")]
    pub history: i64,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Show only this host (default: this host and every trusted peer)"
    )]
    pub host: String,
    #[arg(
        long = "hosts",
        value_name = "string",
        default_value = "",
        help = "Ask only these comma-separated hosts (this host only if named; config: manage.hosts; --hosts \"\" clears config)"
    )]
    pub hosts: String,
    #[arg(long = "json", help = "Print the view as one JSON document")]
    pub json: bool,
    #[arg(long = "local", help = "This host only, asking no peer")]
    pub local: bool,
    #[arg(
        long = "only",
        value_name = "string",
        default_value = "",
        help = "Only include these comma-separated slices (agents, sessions, friction, history, data, usage, practice, roster, tasks)"
    )]
    pub only: String,
    #[arg(long = "sessions", value_name = "int", default_value = "0", value_parser = super::flags::parse_int,
        help = "Only the newest N sessions of each host, each with its subagents (0: all here, the newest 300 of a peer)")]
    pub sessions: i64,
    #[arg(long = "stale-days", value_name = "int", default_value = "14", value_parser = super::flags::parse_int,
        help = "Flag a session that isn't running and wasn't written for this many days as stale (0: never; config: manage.stale_days)")]
    pub stale_days: i64,
    #[arg(
        long = "untracked",
        help = "Include the sessions a person stopped tracking"
    )]
    pub untracked: bool,
    #[arg(
        long = "usage-budget",
        value_name = "duration",
        default_value = "",
        help = "Spend at most this long counting tokens in transcripts not counted yet (2s, 500ms; default: as long as it takes; config: manage.usage_budget)"
    )]
    pub usage_budget: String,
    /// The positional arguments, checked against VIEW.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn view_def() -> Def {
    leaf!(VIEW, ViewArgs, run_view)
}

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
    /// Pre-read `(bus_instance, host_ver)` captured before reading SQLite when
    /// building the local `HostView` directly (fallback when `rpc` is `None`).
    pub version_stamp: Option<(&'a str, u64)>,
    /// Running `RpcServer` + already-acquired [`LocalSlotGuard`]: when present,
    /// the local `HostView` is fetched through `rpc.dispatch_local_with_slot`
    /// (`OP_MANAGE`) so it reuses the event-invalidated reply cache without
    /// consuming a second local budget slot.
    pub rpc: Option<(&'a RpcServer, &'a LocalSlotGuard<'a>)>,
}

pub fn run_view(ctx: &Ctx, args: &ViewArgs) -> anyhow::Result<()> {
    let manage_cfg = &ctx.cfg().manage;
    let explicit_hosts = ctx.changed("hosts") || !args.hosts.is_empty();
    if args.local && !args.host.is_empty() {
        anyhow::bail!(
            "--local and --host don't go together: --local is this host, --host names one"
        );
    }
    if args.local && explicit_hosts {
        anyhow::bail!(
            "--local and --hosts don't go together: --local is this host, --hosts names hosts"
        );
    }
    if !args.host.is_empty() && explicit_hosts {
        anyhow::bail!("use --host or --hosts, not both");
    }
    let hosts = if explicit_hosts {
        if args.hosts.trim().is_empty() && !manage_cfg.hosts.is_empty() {
            // `--hosts ""` clears `manage.hosts` back to all trusted peers.
            Vec::new()
        } else {
            parse_host_list(ctx, &args.hosts)?
        }
    } else if !args.local && args.host.is_empty() && !manage_cfg.hosts.is_empty() {
        parse_host_list(ctx, &manage_cfg.hosts.join(","))?
    } else {
        Vec::new()
    };
    let raw_budget = if ctx.changed("usage-budget") || !args.usage_budget.is_empty() {
        args.usage_budget.as_str()
    } else {
        manage_cfg.usage_budget.as_str()
    };
    let budget = match agent_base::config::parse_config_duration("--usage-budget", raw_budget)? {
        None => 0,
        Some(d) if d.is_zero() => 0,
        Some(d) => d.as_millis().max(1) as i64,
    };
    let stale_days = if ctx.changed("stale-days") {
        args.stale_days
    } else {
        manage_cfg.stale_days
    };
    let history = if ctx.changed("history") {
        args.history
    } else {
        manage_cfg.history
    };
    let only = if args.only.is_empty() {
        Vec::new()
    } else {
        parse_slices(&args.only).map_err(|e| anyhow::anyhow!("--only {}: {e}", args.only))?
    };
    let view_req = ManageViewRequest {
        manage: Request {
            sessions: args.sessions.max(0),
            history: history.max(0),
            untracked: args.untracked,
            stale_days: stale_days.max(0),
            usage_budget_ms: budget,
            only,
            fresh: args.fresh,
            departed: args.departed,
            departed_limit: if args.departed {
                DEPARTED_LIMIT as i64
            } else {
                0
            },
            ..Default::default()
        },
        hosts,
        local: args.local,
    };
    let single_host = (!args.host.is_empty()).then_some(args.host.as_str());
    let view = assemble_view(ctx, &view_req, single_host, None)?;
    if args.json {
        return ctx.print_json(&view);
    }
    ctx.write_out(&render(&view))
}

/// Assembles a complete [`View`] (`ManageView`) for both `agent manage view`
/// and the local-only `control.sock` `view` op.
///
/// `single_host` is only set by CLI `--host <h>` (which rejects fleet slices
/// and propagates remote reachability errors directly instead of returning an
/// unreachable `HostView` row).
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
    let canon = |h: &str| agent_bus::canonical_host(&bus_dir, own_host, h);
    let is_remote = |h: &str| !h.is_empty() && !canon(h).eq_ignore_ascii_case(own_host);

    let host_list = if !view_req.hosts.is_empty() {
        let mut out = Vec::with_capacity(view_req.hosts.len());
        for raw in &view_req.hosts {
            let h = raw.trim();
            agent_bus::validate_host(h).map_err(|e| anyhow::anyhow!("hosts: {e:#}"))?;
            let h = canon(h);
            if !out.contains(&h) {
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
    let wants_decisions = only.is_empty() || only.contains(&Slice::Decisions);

    // Send only host-level slices to OP_MANAGE (empty means all 6 host slices) so
    // older peers that predate `tasks`/`decisions` never fail to decode `only`.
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
        ..Default::default()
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
                let maybe_hv = if let Some(lb) = live_bus {
                    let rpc = RpcClient::new(lb.nc.clone(), Duration::ZERO);
                    query_one_peer(lb.nc, &rpc, lb.bus_ctx, &host, &peer_req, None, None)?
                } else {
                    call_remote(ctx, &host, |c| {
                        let nc = c.conn();
                        query_one_peer(nc, c, &Context::background(), &host, &peer_req, None, None)
                    })?
                };
                if let Some(mut hv) = maybe_hv {
                    if !manage_only.is_empty() && hv.reachable {
                        hv.retain_slices(&manage_only);
                    }
                    hosts.push(hv);
                }
            } else {
                hosts.push(fetch_local_host(ctx, &req, live_bus)?);
            }
        } else {
            let wants_practice = req.wants(Slice::Practice);
            let mut local_fetch_req = req.clone();
            let mut peer_fetch_req = peer_req.clone();
            if wants_practice
                && !view_req.local
                && !req.only.is_empty()
                && !req.only.contains(&Slice::Friction)
            {
                // Fetch BOTH local and peer friction alongside `practice` so
                // `PracticeView.rubbing` includes open friction citing practice
                // files on the requesting leaf host AND all peers (`retain_slices`
                // strips `friction` back out below when the caller didn't ask for it).
                local_fetch_req.only.push(Slice::Friction);
                peer_fetch_req.only.push(Slice::Friction);
            }
            hosts.push(fetch_local_host(ctx, &local_fetch_req, live_bus)?);
            if !view_req.local {
                let peers = peer_hosts(ctx, &peer_fetch_req, live_bus);
                hosts.extend(peers);
                if wants_practice {
                    super::practice::fold_peer_rubbing(&mut hosts);
                }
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
    let fetch_fleet = single.is_none()
        && (wants_tasks || wants_decisions)
        && (!view_req.local || !only.is_empty());
    let pre_v3_client = view_req.manage.schema < TASK_CLIENT_SCHEMA;
    let (tasks_host, tasks_error, decisions_error, tasks) = if !fetch_fleet {
        (String::new(), String::new(), String::new(), Vec::new())
    } else if pre_v3_client {
        // View gate (§3.2): pre-v3 callers cannot decode v3 task states cleanly
        // (e.g. "active" would be silently hidden), so return empty tasks with
        // the schema refusal error naming the store host, and report decisions removed.
        let store_host = resolve_gate_store_host(ctx, own_host, view_req.local, live_bus);
        let tasks_error = if wants_tasks {
            pre_v3_view_refusal(&store_host)
        } else {
            String::new()
        };
        let decisions_error = if wants_decisions {
            VIEW_DECISIONS_REMOVED_ERROR.to_string()
        } else {
            String::new()
        };
        (String::new(), tasks_error, decisions_error, Vec::new())
    } else {
        let (tasks_host, tasks_error, tasks) = if wants_tasks {
            fetch_fleet_tasks(ctx, view_req.local, live_bus)
        } else {
            (String::new(), String::new(), Vec::new())
        };
        let decisions_error = if only.contains(&Slice::Decisions) {
            VIEW_DECISIONS_REMOVED_ERROR.to_string()
        } else {
            String::new()
        };
        (tasks_host, tasks_error, decisions_error, tasks)
    };

    Ok(View {
        at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        host: own_host.to_string(),
        hosts,
        tasks_host,
        tasks_error,
        decisions_error,
        tasks,
    })
}

pub(crate) const VIEW_DECISIONS_REMOVED_ERROR: &str = "decisions were removed in schema v3";

/// The view gate's refusal: the task store's one pre-v3 client refusal.
pub(crate) fn pre_v3_view_refusal(hub: &str) -> String {
    agent_bus::pre_v3_client_refusal(hub)
}

/// Resolves the task store host name to cite in the pre-v3 view gate refusal
/// (local host when it serves tasks, else discovered `serves/tasks` host(s),
/// falling back to `own_host` when no store host can be discovered).
fn resolve_gate_store_host(
    ctx: &Ctx,
    own_host: &str,
    local_only: bool,
    live_bus: Option<LiveViewBus<'_>>,
) -> String {
    let format_stores = |mut stores: Vec<String>| -> Option<String> {
        stores.sort();
        stores.dedup();
        if stores.is_empty() {
            None
        } else {
            Some(stores.join(", "))
        }
    };
    if let Some(lb) = live_bus {
        if lb.serves_tasks || local_only {
            return lb.own_host.to_string();
        }
        if let Ok(stores) = agent_bus::task_store_hosts_ctx(lb.nc, lb.bus_ctx)
            && let Some(named) = format_stores(stores)
        {
            return named;
        }
        return lb.own_host.to_string();
    }
    if local_only || task_route::local_holds_task_store(ctx) {
        return own_host.to_string();
    }
    if let Ok(nc) = ctx.bus_connect() {
        let stores = agent_bus::task_store_hosts_ctx(&nc, &agent_bus::Context::background()).ok();
        nc.close();
        if let Some(named) = stores.and_then(format_stores) {
            return named;
        }
    }
    own_host.to_string()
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
    // Keep `sessions` and `usage_budget_ms` bounded even when `sessions` isn't
    // in `only`: an older peer ignores `only` and treats 0 as "all sessions /
    // no budget". `history: 0` already means "none" on older peers.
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

/// Every trusted peer's view, asked at once. One that doesn't answer is
/// unreachable, with why; with no bus running here, so is every peer.
fn peer_hosts(ctx: &Ctx, req: &Request, live_bus: Option<LiveViewBus<'_>>) -> Vec<HostView> {
    let peers = trusted_hosts(ctx);
    query_peers(ctx, &peers, req, live_bus)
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
    let unreachable = |host: &str, why: String| HostView {
        host: host.to_string(),
        reachable: false,
        error: why,
        ..HostView::default()
    };
    let owned_nc: Option<Conn>;
    let bg_ctx: Option<Context>;
    let nc_ref: &Conn;
    if let Some(lb) = live_bus {
        owned_nc = None;
        bg_ctx = None;
        nc_ref = lb.nc;
    } else {
        match ctx.bus_connect() {
            Ok(nc) => {
                owned_nc = Some(nc);
                bg_ctx = Some(Context::background());
                nc_ref = owned_nc.as_ref().unwrap();
            }
            Err(e) => {
                let why = if agent_bus::is_no_bus(&e) {
                    "no agent bus runs here (agent bus start)".to_string()
                } else {
                    format!("connecting to the agent bus: {e:#}")
                };
                return peers.iter().map(|p| unreachable(p, why.clone())).collect();
            }
        }
    }
    let bctx = live_bus
        .map(|lb| lb.bus_ctx)
        .unwrap_or_else(|| bg_ctx.as_ref().unwrap());
    let rpc = RpcClient::new(nc_ref.clone(), Duration::ZERO);
    // Query opt-in slice capabilities (`serves/practice-view`, `serves/roster-view`)
    // once before fanning out so an older peer with a strict `Slice` enum never
    // receives an unknown slice variant and rejects the whole request.
    let practice_capable: Option<Vec<String>> = if req.only.contains(&Slice::Practice) {
        Some(agent_bus::practice_view_hosts(nc_ref).unwrap_or_default())
    } else {
        None
    };
    let roster_capable: Option<Vec<String>> = if req.only.contains(&Slice::Roster) {
        Some(agent_bus::roster_view_hosts(nc_ref).unwrap_or_default())
    } else {
        None
    };
    let next_idx = AtomicUsize::new(0);
    // Outer Option: worker completed; inner Option: Some(HostView) or None (skipped).
    let slots: Vec<Mutex<Option<Option<HostView>>>> =
        (0..peers.len()).map(|_| Mutex::new(None)).collect();
    let worker_count = peers.len().min(MAX_VIEW_PEER_WORKERS);
    std::thread::scope(|s| {
        for _ in 0..worker_count {
            let rpc = &rpc;
            let next_idx = &next_idx;
            let slots = &slots;
            let practice_capable = practice_capable.as_deref();
            let roster_capable = roster_capable.as_deref();
            s.spawn(move || {
                loop {
                    let i = next_idx.fetch_add(1, Ordering::Relaxed);
                    let Some(p) = peers.get(i) else {
                        break;
                    };
                    let hv = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        query_one_peer(nc_ref, rpc, bctx, p, req, practice_capable, roster_capable)
                    })) {
                        Ok(Ok(v)) => v,
                        Ok(Err(e)) => Some(unreachable(p, format!("{e:#}"))),
                        Err(_) => Some(unreachable(p, "asking it failed".to_string())),
                    };
                    *slots[i].lock().unwrap_or_else(|e| e.into_inner()) = Some(hv);
                }
            });
        }
    });
    if let Some(nc) = owned_nc {
        nc.close();
    }
    slots
        .into_iter()
        .zip(peers)
        .filter_map(|(slot, p)| {
            slot.into_inner()
                .unwrap_or_else(|e| e.into_inner())
                .unwrap_or_else(|| Some(unreachable(p, "asking it failed".to_string())))
        })
        .collect()
}

/// Dispatches one remote `OP_MANAGE` call to `host`, stripping opt-in slices
/// (`Slice::Practice`, `Slice::Roster`) unless `host` advertises their
/// corresponding `serves/*-view` capability (so older peers never fail
/// deserialization on an unknown slice variant). Returns `Ok(None)` to skip the
/// host when stripping leaves no slices to query (never fabricating a zeroed
/// reachable `HostView`).
fn query_one_peer(
    nc: &Conn,
    rpc: &RpcClient,
    bctx: &Context,
    host: &str,
    req: &Request,
    practice_capable: Option<&[String]>,
    roster_capable: Option<&[String]>,
) -> anyhow::Result<Option<HostView>> {
    let mut stripped_slices: Vec<Slice> = Vec::new();
    if req.only.contains(&Slice::Practice) {
        let owned_capable;
        let capable = match practice_capable {
            Some(list) => list,
            None => {
                owned_capable = agent_bus::practice_view_hosts(nc).unwrap_or_default();
                owned_capable.as_slice()
            }
        };
        if !capable.iter().any(|h| h.eq_ignore_ascii_case(host)) {
            stripped_slices.push(Slice::Practice);
        }
    }
    if req.only.contains(&Slice::Roster) {
        let owned_capable;
        let capable = match roster_capable {
            Some(list) => list,
            None => {
                owned_capable = agent_bus::roster_view_hosts(nc).unwrap_or_default();
                owned_capable.as_slice()
            }
        };
        if !capable.iter().any(|h| h.eq_ignore_ascii_case(host)) {
            stripped_slices.push(Slice::Roster);
        }
    }
    if !stripped_slices.is_empty() {
        let mut stripped = req.clone();
        stripped.only.retain(|s| !stripped_slices.contains(s));
        if stripped.only.is_empty() {
            return Ok(None);
        }
        let mut hv = rpc.manage(bctx, host, &stripped)?;
        if hv.reachable && !hv.slices.is_empty() {
            for s in stripped_slices {
                if !hv.slices.contains(&s) {
                    hv.slices.push(s);
                }
            }
        }
        return Ok(Some(hv));
    }
    rpc.manage(bctx, host, req).map(Some)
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
    local_host_with_version_and_caller(ctx, req, version_stamp, true)
}

/// Same as [`local_host_with_version`], distinguishing local vs remote callers
/// so `Slice::Practice` sets `editable = is_local_caller` and scrubs content on
/// remote bus reads.
pub(crate) fn local_host_with_version_and_caller(
    ctx: &Ctx,
    req: &Request,
    version_stamp: Option<(String, u64)>,
    is_local_caller: bool,
) -> anyhow::Result<HostView> {
    let svc = ctx.service()?;
    let store = ctx.store()?;
    let now = Utc::now();

    let wants_agents = req.wants(Slice::Agents);
    let wants_sessions = req.wants(Slice::Sessions);
    let wants_friction = req.wants(Slice::Friction);
    let wants_history = req.wants(Slice::History);
    let wants_data = req.wants(Slice::Data);
    let wants_usage = req.wants(Slice::Usage);
    let wants_practice = req.wants(Slice::Practice);
    let wants_roster = req.wants(Slice::Roster);

    let cap = if req.departed_limit > 0 {
        (req.departed_limit as usize).min(DEPARTED_LIMIT)
    } else {
        DEPARTED_LIMIT
    };
    let build = super::fleet::host_build();
    let is_explicit_leaf = matches!(
        super::bus_identity::load_bus_settings_readonly(ctx),
        Ok(Some(saved)) if !saved.effective_task_store()
    );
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
    if wants_practice {
        hv.practice = match super::practice::build_local_practice_view(ctx, store, is_local_caller)
        {
            Ok(p) => p,
            Err(e) => {
                // Fable L5: a broken practice store must not fail the whole host read.
                eprintln!("agent: practice view unavailable: {e:#}");
                None
            }
        };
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
    for h in ["claude", "agy", "aider", "shell"] {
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
///   trust/dialog prompts, hookless backends (`aider`, `shell`), and live
///   transcript stats.
/// - `Sessions`: disk transcript scan, token counting, and wall-clock staleness.
/// - `Data`: `backups/`/`logs/`/`briefs/`, transcript footprints, and
///   untriggered `table_counts()` (`command_log`, `roster_*`, `scripts`).
/// - `History`: untriggered `command_log`.
/// - `Practice`: live git checkout (`HEAD`, blobs, `CHANGELOG.md`) and
///   caller-dependent `editable`/scrubbing state.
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
        || req.wants(Slice::Practice)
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

fn rfc3339(t: Option<DateTime<Utc>>) -> String {
    t.map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default()
}

/// This host's sessions as rows (state set, usage not yet), how many groups
/// `req.sessions` left out, and every transcript's footprint by harness.
fn local_sessions(
    ctx: &Ctx,
    req: &Request,
    now: DateTime<Utc>,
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

fn session_row(s: &Session, now: DateTime<Utc>, stale_days: i64) -> SessionRow {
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
            at: rfc3339(meta.modified().ok().map(DateTime::<Utc>::from)),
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

/// The view for a person: a summary per host.
pub(crate) fn render(view: &View) -> String {
    let mut out = String::new();
    for (i, h) in view.hosts.iter().enumerate() {
        if i > 0 {
            out.push('\n');
        }
        if !h.reachable {
            let _ = writeln!(out, "{}: unreachable: {}", h.host, h.error);
            continue;
        }
        let _ = writeln!(out, "{} (build {})", h.host, h.build);
        if h.has_slice(Slice::Agents) {
            let live = counted(
                h.agents
                    .iter()
                    .filter(|a| a.live)
                    .map(|a| a.status.as_str()),
            );
            let departed = h.agents.iter().filter(|a| !a.live).count();
            if h.departed_omitted > 0 {
                let _ = writeln!(
                    out,
                    "  agents:   {live}; {departed} departed ({} omitted)",
                    h.departed_omitted
                );
            } else if departed > 0 {
                let _ = writeln!(out, "  agents:   {live}; {departed} departed");
            } else {
                let _ = writeln!(out, "  agents:   {live}");
            }
        }
        if h.has_slice(Slice::Sessions) {
            let mut states = counted(h.sessions.iter().map(|s| s.state.as_str()));
            let stale = h.sessions.iter().filter(|s| s.stale).count();
            if stale > 0 {
                let _ = write!(states, "; {stale} stale");
            }
            if h.sessions_omitted > 0 {
                let _ = write!(states, "; {} older left out", h.sessions_omitted);
            }
            if h.data.untracked > 0 {
                let _ = write!(states, "; {} untracked", h.data.untracked);
            }
            let _ = writeln!(out, "  sessions: {states}");
            let mut t = Tokens::default();
            for s in &h.sessions {
                if let Some(u) = &s.usage {
                    t.add(&u.tokens);
                }
            }
            let mut tokens = format!(
                "{} in {} (input {}, output {}, cache read {}, cache write {})",
                human_tokens(t.total()),
                plural(t.calls as usize, "model call"),
                human_tokens(t.input),
                human_tokens(t.output),
                human_tokens(t.cache_read),
                human_tokens(t.cache_creation)
            );
            if h.usage_pending > 0 {
                let _ = write!(
                    tokens,
                    "; {} not counted yet",
                    plural(h.usage_pending as usize, "session")
                );
            }
            let _ = writeln!(out, "  tokens:   {tokens}");
        }
        if h.has_slice(Slice::Friction) {
            let open = h
                .friction
                .iter()
                .filter(|f| matches!(f.status.as_str(), "open" | "accepted"))
                .count();
            let _ = writeln!(out, "  friction: {open} open");
        }
        if !h.slices.is_empty() && h.has_slice(Slice::History) {
            let _ = writeln!(out, "  history:  {}", plural(h.history.len(), "command"));
        }
        if h.has_slice(Slice::Data) {
            let d = &h.data;
            let mut data = format!(
                "store {}, logs {}",
                human_bytes(d.db_bytes),
                human_bytes(d.logs_bytes)
            );
            if d.departed_logs > 0 {
                let _ = write!(
                    data,
                    " ({} of {})",
                    human_bytes(d.departed_logs_bytes),
                    plural(d.departed_logs as usize, "departed agent's log")
                );
            }
            for (harness, f) in &d.transcripts {
                let _ = write!(
                    data,
                    ", {harness} transcripts {} in {}",
                    human_bytes(f.bytes),
                    f.count
                );
            }
            let _ = writeln!(out, "  data:     {data}");
            match d.backups.first() {
                Some(b) => {
                    let _ = writeln!(
                        out,
                        "  backups:  {}, newest {} ({})",
                        d.backups.len(),
                        b.path,
                        b.at
                    );
                }
                None => {
                    let _ = writeln!(out, "  backups:  none (agent manage backup)");
                }
            }
        }
        if h.has_slice(Slice::Usage)
            && let Some(u) = &h.llm_usage
        {
            let mut limits = u.summary();
            match agent_manage::human_age(&u.captured_at, Utc::now()).as_str() {
                "" => {}
                "now" => limits.push_str(" (fetched just now)"),
                age => {
                    let _ = write!(limits, " (fetched {age} ago)");
                }
            }
            let _ = writeln!(out, "  limits:   {limits}");
        }
    }
    if !view.tasks_host.is_empty()
        || !view.tasks_error.is_empty()
        || !view.decisions_error.is_empty()
        || !view.tasks.is_empty()
    {
        if !out.is_empty() {
            out.push('\n');
        }
        if view.tasks_host.is_empty()
            && view.tasks.is_empty()
            && (!view.tasks_error.is_empty() || !view.decisions_error.is_empty())
        {
            if !view.tasks_error.is_empty() {
                let _ = writeln!(out, "tasks: unavailable: {}", view.tasks_error);
            }
            if !view.decisions_error.is_empty() && view.decisions_error != view.tasks_error {
                let _ = writeln!(out, "decisions: unavailable: {}", view.decisions_error);
            }
        } else {
            let store = if view.tasks_host.is_empty() {
                String::new()
            } else {
                format!(" (store {})", view.tasks_host)
            };
            let _ = writeln!(out, "fleet tasks{store}");
            if !view.tasks.is_empty() || view.tasks_error.is_empty() {
                let _ = writeln!(
                    out,
                    "  tasks:     {}",
                    counted(view.tasks.iter().map(|t| t.state.as_str()))
                );
            }
            if !view.tasks_error.is_empty() {
                let _ = writeln!(out, "  tasks err: {}", view.tasks_error);
            }
            if !view.decisions_error.is_empty() {
                let _ = writeln!(out, "  dec err:   {}", view.decisions_error);
            }
        }
    }
    out
}

/// "5 (3 idle, 2 ended)": how many, and how many of each, most first.
fn counted<'a>(items: impl Iterator<Item = &'a str>) -> String {
    let mut by: BTreeMap<&str, usize> = BTreeMap::new();
    let mut n = 0;
    for i in items {
        *by.entry(i).or_default() += 1;
        n += 1;
    }
    if n == 0 {
        return "none".to_string();
    }
    let mut parts: Vec<_> = by.into_iter().collect();
    parts.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
    let list: Vec<String> = parts.iter().map(|(k, v)| format!("{v} {k}")).collect();
    format!("{n} ({})", list.join(", "))
}

// `agent manage untrack`

pub const UNTRACK: Doc = Doc {
    use_line: "untrack [session...]",
    short: "Stop tracking sessions: agent manage leaves them out (their transcripts stay)",
    long: r#"Untrack makes agent manage leave sessions out of its view. Nothing is
deleted: the transcript stays where its harness keeps it, the harness can
still resume it, and agent sessions still lists it. "agent manage track"
brings a session back, and "agent manage view --untracked" shows them.

Name sessions as HARNESS:ID (claude:3f3a9c..., as the view's JSON keys
them) or by an id or the start of one, if only one session has it. Or pick
them by what they are, with any of:
  --state S[,S]      running, dormant, ended, missing, unknown
  --older-than WHEN  not written since: a duration back from now (30d, 2w,
                     12h) or a local date (2026-11-01)
  --harness H        claude, agy, kimi
  --stale            flagged stale (see agent manage view)
A subagent's session goes with the session that started it.

A running session is never untracked unless it is named and --force is
given. --dry-run lists what would be untracked and changes nothing.

An agent's own record is a different thing: "agent cleanup <name>" removes
an ended agent. Untracking its sessions doesn't."#,
    example: r#"  agent manage untrack claude:3f3a9c12-88aa-4c0e-9a51-0f6f0c1d2e3f
  agent manage untrack 3f3a9c
  agent manage untrack --state ended,dormant --older-than 30d --dry-run"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent manage untrack`.
#[derive(clap::Args, Debug, Clone)]
pub struct UntrackArgs {
    #[arg(
        long = "dry-run",
        help = "List what would be untracked; change nothing"
    )]
    pub dry_run: bool,
    #[arg(
        long = "force",
        help = "Untrack a named session even though it is running"
    )]
    pub force: bool,
    #[arg(
        long = "harness",
        value_name = "string",
        default_value = "",
        help = "Only this harness's sessions: claude, agy, kimi"
    )]
    pub harness: String,
    #[arg(
        long = "older-than",
        value_name = "string",
        default_value = "",
        help = "Only sessions not written since then: a duration back from now (30d, 2w) or a local date"
    )]
    pub older_than: String,
    #[arg(
        long = "stale",
        help = "Only sessions flagged stale (not running, not written for 14 days)"
    )]
    pub stale: bool,
    #[arg(
        long = "state",
        value_name = "string",
        default_value = "",
        help = "Only sessions in one of these states: running, dormant, ended, missing, unknown"
    )]
    pub state: String,
    /// The sessions, as HARNESS:ID or an id's start.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn untrack_def() -> Def {
    leaf!(UNTRACK, UntrackArgs, run_untrack)
}

/// Every session of this host as a row, untracked ones marked.
pub(crate) fn all_rows(ctx: &Ctx) -> anyhow::Result<Vec<SessionRow>> {
    let req = Request::default();
    let (mut rows, _, _) = local_sessions(ctx, &req, Utc::now())?;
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

pub fn run_untrack(ctx: &Ctx, args: &UntrackArgs) -> anyhow::Result<()> {
    let req = ManageUntrackRequest {
        keys: args.args.clone(),
        force: args.force,
        dry_run: args.dry_run,
        state: args.state.clone(),
        older_than: args.older_than.clone(),
        harness: args.harness.clone(),
        stale: args.stale,
    };
    exec_untrack_with_sink(ctx, &req, None, None, None, |s| ctx.write_out(s))?;
    Ok(())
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
            parse_since(&req.older_than, Local::now())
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
                && before.is_none_or(|b| {
                    DateTime::parse_from_rfc3339(&r.mtime).is_ok_and(|m| m.with_timezone(&Utc) < b)
                })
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

// `agent manage track`

pub const TRACK: Doc = Doc {
    use_line: "track [session...]",
    short: "Track untracked sessions again",
    long: r#"Track undoes "agent manage untrack": the sessions are in the view again.
Name them as HARNESS:ID or by the start of an id; --all tracks every one.
"agent manage view --untracked --json" lists the untracked ones."#,
    example: r#"  agent manage track claude:3f3a9c12-88aa-4c0e-9a51-0f6f0c1d2e3f
  agent manage track --all"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent manage track`.
#[derive(clap::Args, Debug, Clone)]
pub struct TrackArgs {
    #[arg(long = "all", help = "Track every untracked session again")]
    pub all: bool,
    /// The sessions, as HARNESS:ID or an id's start.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn track_def() -> Def {
    leaf!(TRACK, TrackArgs, run_track)
}

pub fn run_track(ctx: &Ctx, args: &TrackArgs) -> anyhow::Result<()> {
    let req = ManageTrackRequest {
        keys: args.args.clone(),
        all: args.all,
    };
    exec_track_with_sink(ctx, &req, None, None, |s| ctx.write_out(s))?;
    Ok(())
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

// `agent manage backup`

pub const BACKUP: Doc = Doc {
    use_line: "backup",
    short: "Copy this host's database to backups/",
    long: r#"Backup writes a consistent copy of this host's database (agents, state,
messages, friction, history, jobs, everything agent stores) to
backups/rmuxai-<date>-<time>.db in the data directory, while agents keep
running. It prints the file. To restore one, stop the agents and the bus
and copy it over rmuxai.db.

Transcripts are the harnesses' files, and terminal logs are in logs/:
neither is in the database, so neither is in a backup.

--keep N then deletes all but the newest N backups this command made."#,
    example: r#"  agent manage backup
  agent manage backup --keep 5"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent manage backup`.
#[derive(clap::Args, Debug, Clone)]
pub struct BackupArgs {
    #[arg(long = "keep", value_name = "int", default_value = "0", value_parser = super::flags::parse_int,
        help = "Afterwards, delete all but the newest N backups this command made (0: keep all; config: manage.backup_keep)")]
    pub keep: i64,
    /// The positional arguments, checked against BACKUP.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn backup_def() -> Def {
    leaf!(BACKUP, BackupArgs, run_backup)
}

/// The names `agent manage backup` gives its files; only these does --keep
/// delete.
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
    let stamp = Local::now().format("%Y%m%d-%H%M%S");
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
        at: rfc3339(Some(Utc::now())),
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

pub fn run_backup(ctx: &Ctx, args: &BackupArgs) -> anyhow::Result<()> {
    let keep = if ctx.changed("keep") {
        args.keep
    } else {
        ctx.cfg().manage.backup_keep
    };
    let req = ManageBackupRequest { keep };
    let store = ctx.store()?;
    exec_backup_with_sink(ctx, store, &req, None, None, |s| ctx.write_out(s))?;
    Ok(())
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

// `agent manage prune`

pub const PRUNE: Doc = Doc {
    use_line: "prune",
    short: "Delete old records of finished things: history, events, departed agents' runs and logs",
    long: r#"Prune deletes what this host recorded about things that are over and
older than --older-than (a duration back from now: 30d, 2w; or a local
date):
  command_log       agent history's records
  agent_events      status and message events
  runs              runs of agents that were cleaned up
  session_reports   last reports of ended sessions no agent owns
  messages          delivered or failed messages (never held ones)
  jobs              finished agent run jobs, with the script each ran
  session_usage     cached token counts not refreshed since (recounted
                    from the transcript when next needed)
With --logs it also deletes the terminal logs and transcript lists in
logs/ of agents no longer recorded, not written since then.

It never touches recorded agents, their state or held messages, friction,
tasks, scripts, untracked sessions, or any harness's transcripts.

--dry-run prints what would go and changes nothing. Otherwise prune first
backs the database up (agent manage backup; --no-backup skips that), and
afterwards returns the freed space to the filesystem."#,
    example: r#"  agent manage prune --older-than 30d --dry-run
  agent manage prune --older-than 30d --logs"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent manage prune`.
#[derive(clap::Args, Debug, Clone)]
pub struct PruneArgs {
    #[arg(long = "dry-run", help = "Print what would be deleted; change nothing")]
    pub dry_run: bool,
    #[arg(
        long = "logs",
        help = "Also delete the logs of agents no longer recorded"
    )]
    pub logs: bool,
    #[arg(long = "no-backup", help = "Don't back the database up first")]
    pub no_backup: bool,
    #[arg(
        long = "older-than",
        value_name = "string",
        default_value = "",
        help = "What counts as old: a duration back from now (30d, 2w) or a local date (required)"
    )]
    pub older_than: String,
    /// The positional arguments, checked against PRUNE.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn prune_def() -> Def {
    leaf!(PRUNE, PruneArgs, run_prune)
}

pub fn run_prune(ctx: &Ctx, args: &PruneArgs) -> anyhow::Result<()> {
    let req = ManagePruneRequest {
        older_than: args.older_than.clone(),
        dry_run: args.dry_run,
        logs: args.logs,
        no_backup: args.no_backup,
    };
    let store = ctx.store()?;
    exec_prune_with_sink(ctx, store, &req, None, None, |s| ctx.write_out(s))?;
    Ok(())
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
    let before = parse_since(&req.older_than, Local::now())
        .with_context(|| format!("--older-than {}", req.older_than))?;
    let cutoff = Time::parse_rfc3339(&before.to_rfc3339()).map_err(|e| anyhow::anyhow!("{e}"))?;

    let mut old_logs = Vec::new();
    if req.logs {
        let names: HashSet<String> = store.list_agents()?.into_iter().map(|a| a.name).collect();
        for (path, size) in departed_logs(&ctx.cfg().log_dir, &names) {
            let written = std::fs::metadata(&path)
                .and_then(|m| m.modified())
                .ok()
                .map(DateTime::<Utc>::from);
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
            before.with_timezone(&Local).format("%Y-%m-%d %H:%M")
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
