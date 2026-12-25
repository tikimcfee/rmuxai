//! `agent fleet` (`docs/FLEET.md`; the work is `agent_fleet::fleet`). It is also
//! what this host's bus answers op `fleet` with (`remote_ops.rs`).
use std::time::Duration;

use agent_bus::{FleetAgent, FleetHost, FleetView, RpcClient};
use agent_fleet::fleet;
use agent_service::AgentService;
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::remote::{call_remote, canonical_host, is_remote_host, trusted_hosts};
use super::root::Ctx;

// `agent fleet`

pub const DOC: Doc = Doc {
    use_line: "fleet",
    short: "Show the agents of this host and every linked peer, and what needs a look",
    long: r#"Fleet shows one view across this host and every peer its bus trusts,
asked at once (3s each). For each host: which agent has focus (agent
focus), its agents as a tree (nesting helpers under their parent) with flags
on the ones that need a look, its running jobs (agent run), handoff docs older
than their repo's last commit, and its open friction. Sections with
nothing in them are left out.

Each flag is decided from the store and the CLIs' own records:
  stuck: waiting 14m              waiting on a person for over 10 minutes
  stuck: 3 held, oldest 12m       3 or more held messages, or one older than 10 minutes
  ended (quit), still recorded    ended, and not cleaned up
  name mismatch: session is "x"   the CLI's session name or title isn't the agent's name
  restart failed (gen N): ...     the agent's last turn-boundary restart failed
  restart interrupted (gen N)     a scheduled restart was interrupted by bus shutdown

A peer that doesn't answer (its bus is down, not linked, or doesn't list
fleet in its --remote-ops) is shown as unreachable, with why. With no bus
running here, fleet shows this host only. --host shows one host.

--report prints a baseline per host instead: agents by status and by
backend, sessions in the last 7 days by harness, messages sent per day
over 7 days, friction open and resolved by kind, and sessions running for
over 3 days with how often each was compacted.

--json prints the view as one JSON document: {"at", "hosts": [...]}, each
host as docs/FLEET.md describes (with its "report" under --report).

--flat prints one compact JSON object per agent (JSON lines), flattening
nested children and stamping "host" on each line for line-oriented readers."#,
    example: r#"  agent fleet
  agent fleet --host hub
  agent fleet --report
  agent fleet --json
  agent fleet --flat"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent fleet`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Show only this host (default: this host and every trusted peer)",
    )]
    pub host: String,
    #[arg(long = "json", help = "Print the view as one JSON document")]
    pub json: bool,
    #[arg(
        long = "flat",
        help = "Print one flat JSON line per agent across hosts (flattening nested children)"
    )]
    pub flat: bool,
    #[arg(long = "report", help = "Print each host's baseline numbers instead of its tree")]
    pub report: bool,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.flat && args.report {
        anyhow::bail!("--flat cannot be combined with --report");
    }
    if args.flat && args.json {
        anyhow::bail!("--flat already emits JSON lines; don't pass --json");
    }
    let view = if args.host.is_empty() {
        gather_view(ctx, args.report)?
    } else {
        agent_bus::validate_host(&args.host)?;
        let host = canonical_host(ctx, &args.host);
        let one = if is_remote_host(ctx, &host) {
            let opts = fleet::Options {
                report: args.report,
                ..Default::default()
            };
            // One host asked for by name: one that doesn't answer (or that
            // nobody knows) is the command's error, naming the hosts this
            // one knows, as for any name@host.
            call_remote(ctx, &host, |c| fleet::try_query_host(c, &host, &opts))?
        } else {
            local_host(ctx.service()?, args.report)?
        };
        FleetView {
            at: agent_bus::time_now(),
            hosts: vec![one],
        }
    };
    if args.flat {
        return write_flat_jsonl(ctx, &view);
    }
    if args.json {
        return ctx.print_json(&view);
    }
    if args.report {
        return ctx.write_out(&fleet::render_report(&view));
    }
    let mut rendered = fleet::render(&view);
    if args.host.is_empty() {
        let active_tasks = load_local_active_tasks(ctx);
        let landed_uncleaned = load_local_landed_uncleaned_artifacts(ctx);
        let plan = agent_fleet::reconcile::reconcile_plan_with_artifacts(
            &active_tasks,
            &landed_uncleaned,
            &view.hosts,
            &std::collections::BTreeSet::new(),
            view.at,
            &agent_fleet::reconcile::ReconcileConfig {
                tasks: ctx.cfg().tasks.clone(),
                ..Default::default()
            },
        );
        if !plan.findings.is_empty() {
            rendered.push_str("\nreconcile:\n");
            for f in &plan.findings {
                rendered.push_str(&format!(
                    "  [{}] {}\n",
                    f.kind.as_str(),
                    super::task_route::clean_line(&f.summary)
                ));
            }
        }
    }
    ctx.write_out(&rendered)
}

/// Best-effort local read of active tasks on a task-store host for `agent fleet`
/// reconcile surfacing (never touches the network or fails `agent fleet`).
fn load_local_active_tasks(ctx: &Ctx) -> Vec<agent_bus::TaskItem> {
    if !super::task_route::local_holds_task_store(ctx) {
        return Vec::new();
    }
    let Ok(svc) = ctx.service() else {
        return Vec::new();
    };
    let host = super::task_route::local_verified_host(ctx);
    let caller = agent_service::TaskCaller::local(&host, "fleet", None);
    match svc.tasks(
        &caller,
        agent_bus::TaskRequest::new(agent_bus::TaskAction::List(agent_bus::TaskListRequest {
            state: Some(agent_bus::TaskState::Active),
            ..Default::default()
        })),
    ) {
        Ok(agent_bus::TaskReply::Items(items)) => items,
        _ => Vec::new(),
    }
}

/// Best-effort local read of landed+uncleaned artifacts on a task-store host
/// for `agent fleet` reconcile surfacing.
fn load_local_landed_uncleaned_artifacts(ctx: &Ctx) -> Vec<agent_bus::TaskArtifact> {
    if !super::task_route::local_holds_task_store(ctx) {
        return Vec::new();
    }
    let Ok(svc) = ctx.service() else {
        return Vec::new();
    };
    let host = super::task_route::local_verified_host(ctx);
    let caller = agent_service::TaskCaller::local(&host, "fleet", None);
    match svc.tasks(
        &caller,
        agent_bus::TaskRequest::new(agent_bus::TaskAction::Artifacts(
            agent_bus::TaskArtifactsRequest {
                landed: true,
                uncleaned: true,
                ..Default::default()
            },
        )),
    ) {
        Ok(agent_bus::TaskReply::Artifacts(arts)) => arts,
        _ => Vec::new(),
    }
}

#[derive(Serialize)]
struct FlatFleetAgent<'a> {
    host: &'a str,
    name: &'a str,
    status: &'a str,
    spawned_by: &'a str,
    backend: &'a str,
    session: &'a str,
    namespace: &'a str,
    live: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    attached: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resumable: Option<bool>,
}

fn push_flat_agents<'a>(
    host: &'a str,
    agents: &'a [FleetAgent],
    out: &mut Vec<FlatFleetAgent<'a>>,
) {
    for a in agents {
        out.push(FlatFleetAgent {
            host,
            name: &a.name,
            status: &a.status,
            spawned_by: &a.spawned_by,
            backend: &a.backend,
            session: &a.session,
            namespace: &a.namespace,
            live: a.live,
            attached: a.attached,
            resumable: a.resumable,
        });
        push_flat_agents(host, &a.children, out);
    }
}

fn write_flat_jsonl(ctx: &Ctx, view: &FleetView) -> anyhow::Result<()> {
    let mut rows = Vec::new();
    for h in &view.hosts {
        if h.reachable {
            push_flat_agents(&h.host, &h.agents, &mut rows);
        } else if !h.error.is_empty() {
            ctx.hint(format!("{}: unreachable ({})", h.host, h.error));
        } else {
            ctx.hint(format!("{}: unreachable", h.host));
        }
    }
    let mut buf = String::new();
    for row in &rows {
        buf.push_str(&serde_json::to_string(row)?);
        buf.push('\n');
    }
    ctx.write_out(&buf)
}

/// This host and every trusted peer, each peer asked through the bus. With no
/// bus running, this host alone, said in a hint.
pub(crate) fn gather_view(ctx: &Ctx, report: bool) -> anyhow::Result<FleetView> {
    let local = local_host(ctx.service()?, report)?;
    let opts = fleet::Options {
        report,
        ..Default::default()
    };
    let peers = trusted_hosts(ctx);
    match ctx.bus_connect() {
        Ok(nc) => {
            let rpc = RpcClient::new(nc.clone(), Duration::ZERO);
            let view = fleet::gather(local, Some(&rpc), &peers, &opts);
            nc.close();
            Ok(view)
        }
        Err(e) if agent_bus::is_no_bus(&e) => {
            let hint = if peers.is_empty() {
                "no agent bus runs here, so this is this host only (agent bus start links it to other hosts)".to_string()
            } else {
                format!(
                    "no agent bus runs here, so this is this host only, without {} (agent bus start)",
                    peers.join(", ")
                )
            };
            ctx.hint(hint);
            Ok(fleet::gather(local, None, &peers, &opts))
        }
        Err(e) => Err(e.context("connecting to the agent bus")),
    }
}

/// This binary's build metadata for [`fleet::local`] and [`fleet::rpc_handler`].
pub(crate) fn host_build() -> fleet::HostBuild {
    fleet::HostBuild {
        build: agent_buildinfo::id(),
        build_revision: agent_buildinfo::full_revision(),
        local_changes: agent_buildinfo::local_changes(),
    }
}

/// This host's part of the view (fleet::local reads each agent's CLI
/// session name back, so a name that isn't the agent's is flagged). The
/// bus's fleet op answers with the same (fleet::rpc_handler).
fn local_host(svc: &AgentService, report: bool) -> anyhow::Result<FleetHost> {
    let opts = fleet::Options {
        report,
        ..Default::default()
    };
    let live_cfg = svc.live_config();
    fleet::local(svc, svc.storage(), &live_cfg, &host_build(), &opts)
}

#[cfg(test)]
#[path = "fleet_test.rs"]
pub(crate) mod fleet_test;
