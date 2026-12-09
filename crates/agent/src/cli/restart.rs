//! `agent restart`: event-driven turn-boundary restart for one agent, `--self`,
//! stale agents (`--stale-practice`, `--stale-cli`, `--stale`), one host
//! (`--host`), or the whole fleet (`--fleet`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use agent_base::types::resumable_backend;
use agent_bus::{
    AgentRef, Context, DEFAULT_RPC_TIMEOUT, RestartRequest, RestartResponse, RpcClient,
};
use agent_fleet::{fleet, run as fleet_run};
use agent_service::{AGENT_STATUS_ENDED, one_line};
use clap::{ArgMatches, FromArgMatches as _};
use serde::Serialize;

use super::bus_restart::{
    active_agent_jobs, agy_screen_running_tasks, format_jobs_summary, restart_missing_cwd_reason,
};
use super::command::{ArgRule, Cmd, Def, Doc};
use super::flags;
use super::remote::{call_remote, canonical_host, parse_target, trusted_hosts};
use super::root::Ctx;
use super::task_route::local_verified_host;

pub const DOC: Doc = Doc {
    use_line: "restart <name[@host]> | --self | --cancel <name[@host]> | --stale-practice | --stale-cli | --stale | --all [--host <H> | --fleet]",
    short: "Restart agents at their turn boundary with handoff preservation and fresh rules/CLI",
    long: r#"Restart brings one or more agents onto the latest Practice Store version,
installed harness CLI version, or refreshed session state cleanly at a turn
boundary — event-driven (no polling loops or periodic timers; failure-bound
timeouts only), without dropping in-flight work.

For each target agent, the target host's bus controller (`RestartController`):
  1. Optionally runs non-destructive `practice apply` (--apply-practice) BEFORE
     stopping the agent so an apply failure never strands a running agent.
  2. Subscribes to the agent's status, lifecycle, and host changed events
     (`CHANGED_JOBS`) before inspecting status.
  3. If the agent is mid-turn (processing, including background subagent turns)
     or has running `agent run` jobs, waits event-driven for them to finish
     (continuing through mid-turn permission prompts, and holding OS `ExitWatch`
     descriptors on blocking job processes so a killed runner wakes and settles
     immediately), unless --now is passed. Already-ended agents revive directly.
     Visible agy footer task counts are shown as an informational note only.
  4. With --with-handoff, asks the agent to update its handoff doc and waits
     for that turn to finish.
  5. Re-verifies idle and zero running jobs, sends `/exit`, waits event-driven
     for ended, drains exiting CLI PIDs via OS events, and revives the agent
     unconditionally on its own conversation with its persisted `_launch_spec`,
     fresh rules/CLI, and re-brief from its handoff doc.

Self-restart (`--self`), bulk scheduling, and cancellation:
  An agent (including a lead) can restart itself cleanly with `agent restart
  --self`. The bus controller arms its turn-end watch BEFORE returning so the
  caller finishes its turn, triggers `Stop -> idle`, and is restarted and
  re-briefed automatically.
  In bulk mode (`--stale-practice`, `--stale-cli`, `--stale`, or `--all`),
  the host controller restarts idle/ended targets with no running jobs
  synchronously and detaches busy targets (or agents with running `agent run`
  jobs) with no short turn-wait deadline (pass --timeout to cap the wait;
  /exit, handoff, PID reap and relaunch stay bounded). The output names what
  each waiting agent is waiting on, plus any failed or interrupted restarts
  recorded on the scoped hosts, and the calling agent is ALWAYS scheduled last
  with `--detach`.
  An in-flight pre-exit wait can be aborted with `agent restart --cancel
  <name[@host]>` or superseded immediately with `agent restart --now
  <name[@host]>`. Once `/exit` or relaunch has begun, cancellation is refused.
  Targeting `--host <H>` or `--fleet` requires a filter (`--stale*` or `--all`)
  so fresh agents are never restarted accidentally.

Use `--dry-run` to preview targets, staleness, and planned actions without
changing anything."#,
    example: r#"  agent restart helper
  agent restart helper@hub --with-handoff
  agent restart --self --handoff docs/lanes/lead.md
  agent restart --cancel helper
  agent restart --now helper
  agent restart --stale-practice --dry-run
  agent restart --stale-practice
  agent restart --stale --fleet --dry-run
  agent restart --stale --host laptop
  agent restart --all --host laptop --dry-run"#,
    args: ArgRule::Custom(restart_args),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "self",
        help = "Restart the calling agent itself at the end of its current turn (always detached)"
    )]
    pub self_agent: bool,
    #[arg(
        long = "stale-practice",
        help = "Select agents whose practice_ver is older than their host's active practice snapshot"
    )]
    pub stale_practice: bool,
    #[arg(
        long = "stale-cli",
        help = "Select agents whose harness CLI version differs from the installed CLI"
    )]
    pub stale_cli: bool,
    #[arg(
        long = "stale",
        help = "Select agents stale on either practice_ver or harness CLI version"
    )]
    pub stale: bool,
    #[arg(
        long = "all",
        help = "Select every resumable agent in scope (this host, --host <H>, or --fleet), even if not stale"
    )]
    pub all: bool,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Scope bulk restart (--stale* or --all) to a specific host"
    )]
    pub host: String,
    #[arg(
        long = "fleet",
        help = "Scope bulk restart (--stale* or --all) across all live linked hosts"
    )]
    pub fleet: bool,
    #[arg(
        long = "dry-run",
        help = "Preview which agents would be restarted or skipped without changing anything"
    )]
    pub dry_run: bool,
    #[arg(
        long = "now",
        help = "Skip waiting for a busy turn to finish (supersedes a waiting restart and force-stops if /exit times out)"
    )]
    pub now: bool,
    #[arg(
        long = "cancel",
        help = "Cancel an in-flight pre-exit restart for an agent without starting a new one"
    )]
    pub cancel: bool,
    #[arg(
        long = "handoff",
        value_name = "string",
        default_value = "",
        help = "Explicit handoff doc path (single-agent or --self)"
    )]
    pub handoff: String,
    #[arg(
        long = "with-handoff",
        help = "Ask running agents to write/refresh their handoff doc before exiting"
    )]
    pub with_handoff: bool,
    #[arg(
        long = "no-brief",
        help = "Revive restarted agents without sending a re-brief"
    )]
    pub no_brief: bool,
    #[arg(
        long = "apply-practice",
        help = "Run non-destructive practice apply on the target host before stopping/relaunching"
    )]
    pub apply_practice: bool,
    #[arg(
        long = "detach",
        help = "Return as soon as the host controller has armed its turn-end watch"
    )]
    pub detach: bool,
    #[arg(
        long = "timeout",
        value_name = "duration",
        value_parser = flags::parse_duration,
        help = "Failure-bound timeout waiting for turn end (default: unbounded for scheduled/detached waits, 10m for synchronous waits)"
    )]
    pub timeout: Option<Duration>,
    #[arg(long = "json", help = "Print the restart plan or results as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn restart_args(_cmd: &Cmd, m: &ArgMatches, args: &[String]) -> anyhow::Result<()> {
    let f = Args::from_arg_matches(m)?;
    let has_filter = f.stale_practice || f.stale_cli || f.stale || f.all;
    let has_scope = !f.host.trim().is_empty() || f.fleet;
    let has_bulk = has_filter || has_scope;
    if !f.host.trim().is_empty() && f.fleet {
        anyhow::bail!("choose either --host <H> or --fleet, not both");
    }
    if f.cancel {
        if has_bulk
            || f.now
            || f.dry_run
            || f.with_handoff
            || !f.handoff.trim().is_empty()
            || f.apply_practice
            || f.no_brief
            || f.detach
            || f.timeout.is_some()
        {
            anyhow::bail!(
                "--cancel only takes `<name[@host]>` (or `--self`) and `--json`, not restart options or bulk selectors"
            );
        }
        if f.self_agent {
            if !args.is_empty() {
                anyhow::bail!("--self cannot be combined with an agent name");
            }
            return Ok(());
        }
        if args.len() != 1 {
            anyhow::bail!("--cancel requires one agent (`agent restart --cancel <name[@host]>`) or `--self`");
        }
        return Ok(());
    }
    if f.self_agent {
        if !args.is_empty() || has_bulk {
            anyhow::bail!("--self cannot be combined with an agent name or bulk selectors");
        }
        return Ok(());
    }
    if has_scope && !has_filter {
        anyhow::bail!(
            "--host and --fleet require a selector (--stale-practice, --stale-cli, --stale, or --all); preview first with --dry-run"
        );
    }
    if has_bulk {
        if !args.is_empty() {
            anyhow::bail!(
                "bulk selectors (--stale*, --all, --host, --fleet) pick targets themselves: omit positional agent names"
            );
        }
        if !f.handoff.trim().is_empty() {
            anyhow::bail!(
                "--handoff applies to a single agent or --self (use --with-handoff for bulk restarts)"
            );
        }
        return Ok(());
    }
    if args.len() != 1 {
        anyhow::bail!(
            "specify one agent (`agent restart <name[@host]>`), `--self`, `--cancel <name[@host]>`, or a bulk selector (`--stale-practice`, `--stale-cli`, `--stale`, `--all`)"
        );
    }
    Ok(())
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

#[derive(Debug, Clone)]
struct Candidate {
    host: String,
    name: String,
    backend: String,
    spawned_by: String,
    adopted: bool,
    status: String,
    event: String,
    detail: String,
    running_jobs: Vec<(i64, String)>,
    agy_screen_tasks: usize,
    practice_ver: u64,
    host_practice_ver: u64,
    practice_stale: bool,
    cli_version: String,
    cli_stale: bool,
    restart_state: String,
    restart_gen: u64,
    restart_error: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RestartPriorFailure {
    pub host: String,
    pub name: String,
    pub state: String,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RestartReportEntry {
    pub host: String,
    pub name: String,
    pub action: String,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub detached: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

#[derive(Debug, Clone, Serialize)]
pub struct RestartReport {
    pub dry_run: bool,
    pub entries: Vec<RestartReportEntry>,
    pub restarted: usize,
    pub scheduled: usize,
    pub skipped: usize,
    pub failed: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub prior_failures: Vec<RestartPriorFailure>,
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if let Some(t) = args.timeout
        && t.is_zero()
    {
        anyhow::bail!("--timeout must be greater than 0");
    }
    let own_host = local_verified_host(ctx);
    let caller = ctx.caller_agent();
    let requested_by = if caller.is_empty() {
        String::new()
    } else {
        format!("{caller}@{own_host}")
    };
    let timeout_ms = args
        .timeout
        .map_or(0, |d| d.as_millis().min(u64::MAX as u128) as u64);

    if args.self_agent {
        if caller.is_empty() {
            anyhow::bail!(
                "--self can only be used from inside a spawned agent (AGENT_NAME is not set); name an agent explicitly instead"
            );
        }
        return run_single(
            ctx,
            args,
            &own_host,
            &caller,
            true,
            true,
            &requested_by,
            timeout_ms,
        );
    }

    let has_bulk = args.stale_practice
        || args.stale_cli
        || args.stale
        || args.all
        || !args.host.trim().is_empty()
        || args.fleet;
    if !has_bulk {
        let (r, remote) = parse_target(ctx, &args.args[0])?;
        let target_host = if remote { r.host } else { own_host.clone() };
        let is_self = !caller.is_empty() && r.name == caller && target_host == own_host;
        return run_single(
            ctx,
            args,
            &target_host,
            &r.name,
            is_self,
            args.detach || is_self,
            &requested_by,
            timeout_ms,
        );
    }

    run_bulk(ctx, args, &own_host, &caller, &requested_by, timeout_ms)
}

#[allow(clippy::too_many_arguments)]
fn run_single(
    ctx: &Ctx,
    args: &Args,
    host: &str,
    name: &str,
    is_self: bool,
    detach: bool,
    requested_by: &str,
    timeout_ms: u64,
) -> anyhow::Result<()> {
    let own_host = local_verified_host(ctx);
    let label = if host == own_host {
        name.to_string()
    } else {
        format!("{name}@{host}")
    };

    if args.cancel {
        let req = RestartRequest {
            agent: name.to_string(),
            cancel: true,
            requested_by: requested_by.to_string(),
            ..Default::default()
        };
        let resp = send_restart_rpc(ctx, &own_host, host, req)?;
        if args.json {
            return ctx.print_json(&resp);
        }
        if !resp.error.is_empty() {
            anyhow::bail!("cancel restart {label} failed: {}", resp.error);
        }
        if resp.skipped {
            return ctx.write_out(&format!("No restart in progress for {label}.\n"));
        }
        return ctx.write_out(&format!(
            "Cancelled restart for {label} (gen {}).\n",
            resp.generation
        ));
    }

    let local_cand = if host == own_host {
        local_candidate_for(ctx, &own_host, name)
    } else {
        None
    };

    if args.dry_run {
        let skip_reason = if host == own_host {
            ctx.service()
                .ok()
                .and_then(|svc| svc.agent(name).ok())
                .and_then(|agent| restart_missing_cwd_reason(ctx, &agent))
        } else {
            None
        };
        let prior_failures = local_cand
            .as_ref()
            .and_then(prior_failure_of)
            .into_iter()
            .collect();
        let (entry, restarted, scheduled, skipped) = if let Some(reason) = skip_reason {
            (
                RestartReportEntry {
                    host: host.to_string(),
                    name: name.to_string(),
                    action: "skip".to_string(),
                    generation: 0,
                    detached: false,
                    detail: reason,
                },
                0,
                0,
                1,
            )
        } else {
            let wait_why = (!args.now)
                .then(|| local_cand.as_ref().and_then(waiting_reason))
                .flatten();
            let agy_note = local_cand.as_ref().and_then(agy_screen_note);
            let base = match (&wait_why, &local_cand) {
                (Some(w), Some(c)) => combine_detail(Some(w.as_str()), &format_drift(c)),
                (Some(w), None) => w.clone(),
                (None, Some(c)) => format_drift(c),
                (None, None) => String::new(),
            };
            let detail = combine_detail(agy_note.as_deref(), &base);
            (
                RestartReportEntry {
                    host: host.to_string(),
                    name: name.to_string(),
                    action: if detach {
                        "would-schedule-detached".to_string()
                    } else if args.now {
                        "would-restart-now".to_string()
                    } else if local_cand
                        .as_ref()
                        .is_some_and(|c| c.status == "idle" && !c.running_jobs.is_empty())
                    {
                        "would-wait-for-jobs".to_string()
                    } else {
                        "would-restart-at-turn-end".to_string()
                    },
                    generation: 0,
                    detached: detach,
                    detail,
                },
                usize::from(!detach),
                usize::from(detach),
                0,
            )
        };
        let report = RestartReport {
            dry_run: true,
            entries: vec![entry],
            restarted,
            scheduled,
            skipped,
            failed: 0,
            prior_failures,
        };
        return emit_report(ctx, args.json, &report);
    }

    let handoff = if !args.handoff.trim().is_empty() && host == own_host {
        if args.with_handoff {
            let p = std::path::PathBuf::from(args.handoff.trim());
            let abs = if p.is_absolute() {
                p
            } else {
                std::env::current_dir().unwrap_or_default().join(p)
            };
            abs.to_string_lossy().into_owned()
        } else {
            super::revive::handoff_file(args.handoff.trim())?
        }
    } else {
        args.handoff.trim().to_string()
    };

    let req = RestartRequest {
        agent: name.to_string(),
        now: args.now,
        handoff,
        with_handoff: args.with_handoff,
        no_brief: args.no_brief,
        apply_practice: args.apply_practice,
        detach,
        detach_if_busy: false,
        cancel: false,
        timeout_ms,
        reason: if args.self_agent {
            "self".to_string()
        } else {
            "manual".to_string()
        },
        requested_by: requested_by.to_string(),
    };
    let resp = send_restart_rpc(ctx, &own_host, host, req)?;
    if args.json {
        return ctx.print_json(&resp);
    }
    if let Some(note) = local_cand.as_ref().and_then(agy_screen_note) {
        ctx.write_out(&format!("Note ({label}): {note}.\n"))?;
    }
    if !resp.error.is_empty() {
        anyhow::bail!(
            "restart {label} (gen {}) failed: {}",
            resp.generation,
            resp.error
        );
    }
    if resp.skipped {
        let reason = if resp.skip_reason.is_empty() {
            "skipped".to_string()
        } else {
            resp.skip_reason
        };
        ctx.write_out(&format!("Skipped {label}: {reason}.\n"))
    } else if resp.detached {
        let hint = if is_self {
            "Finish your turn to trigger it.".to_string()
        } else if let Some(why) = (!args.now)
            .then(|| local_cand.as_ref().and_then(waiting_reason))
            .flatten()
        {
            format!("It will restart at its next turn boundary ({why}).")
        } else {
            "It will restart at its next turn boundary (now, if idle).".to_string()
        };
        ctx.write_out(&format!(
            "Scheduled turn-boundary restart for {label} (gen {}, phase {}). {hint}\n",
            resp.generation, resp.phase
        ))
    } else {
        let mut line = format!(
            "Restarted {label} (gen {}, phase {}",
            resp.generation, resp.phase
        );
        if resp.old_practice_ver != resp.new_practice_ver || resp.new_practice_ver > 0 {
            line += &format!(
                ", practice v{} -> v{}",
                resp.old_practice_ver, resp.new_practice_ver
            );
        }
        if !resp.new_cli_version.is_empty() && resp.old_cli_version != resp.new_cli_version {
            line += &format!(
                ", cli {} -> {}",
                resp.old_cli_version, resp.new_cli_version
            );
        }
        line.push_str(").\n");
        ctx.write_out(&line)
    }
}

fn run_bulk(
    ctx: &Ctx,
    args: &Args,
    own_host: &str,
    caller: &str,
    requested_by: &str,
    timeout_ms: u64,
) -> anyhow::Result<()> {
    let candidates = gather_candidates(ctx, args, own_host)?;
    let all_prior_failures: Vec<RestartPriorFailure> =
        candidates.iter().filter_map(prior_failure_of).collect();
    let filter_practice = args.stale_practice || args.stale;
    let filter_cli = args.stale_cli || args.stale;
    let filtering_stale = filter_practice || filter_cli;

    let mut selected: Vec<Candidate> = Vec::new();
    let mut report = RestartReport {
        dry_run: args.dry_run,
        entries: Vec::new(),
        restarted: 0,
        scheduled: 0,
        skipped: 0,
        failed: 0,
        prior_failures: Vec::new(),
    };

    for c in candidates {
        if filtering_stale {
            let matches = (filter_practice && c.practice_stale) || (filter_cli && c.cli_stale);
            if !matches {
                continue;
            }
        }
        if c.adopted {
            report.skipped += 1;
            report.entries.push(RestartReportEntry {
                host: c.host,
                name: c.name,
                action: "skip".into(),
                generation: 0,
                detached: false,
                detail: "adopted session".into(),
            });
            continue;
        }
        if !resumable_backend(&c.backend) {
            report.skipped += 1;
            report.entries.push(RestartReportEntry {
                host: c.host,
                name: c.name,
                action: "skip".into(),
                generation: 0,
                detached: false,
                detail: format!("backend {:?} is not resumable", c.backend),
            });
            continue;
        }
        if c.host == own_host
            && let Some(reason) = ctx
                .service()
                .ok()
                .and_then(|svc| svc.agent(&c.name).ok())
                .and_then(|agent| restart_missing_cwd_reason(ctx, &agent))
        {
            report.skipped += 1;
            report.entries.push(RestartReportEntry {
                host: c.host,
                name: c.name,
                action: "skip".into(),
                generation: 0,
                detached: false,
                detail: reason,
            });
            continue;
        }
        selected.push(c);
    }

    // Order selected targets:
    // 1. Non-self agents first (idle/ended before processing; parents before helpers per host).
    // 2. Calling agent (`caller@own_host`) ALWAYS VERY LAST (detached) so it never deadlocks.
    let ordered = order_candidates(selected, own_host, caller);

    let mut handled_ok: HashSet<(String, String)> = HashSet::new();
    let mut failed_names: Vec<String> = Vec::new();

    for c in ordered {
        let is_self = !caller.is_empty() && c.name == caller && c.host == own_host;
        // In bulk mode, the host controller is the single authority deciding
        // whether a target detaches (`detach_if_busy`, L2): idle/ended agents
        // with no running jobs restart synchronously while busy agents detach
        // immediately so one long turn or heavy job never stalls the loop or
        // prevents scheduling `--self` last.
        let wait_why = (!args.now).then(|| waiting_reason(&c)).flatten();
        let agy_note = agy_screen_note(&c);
        let is_busy = wait_why.is_some();
        let force_detach = args.detach || is_self;
        let drift_detail = format_drift(&c);

        if args.dry_run {
            let would_detach = force_detach || is_busy;
            let action = if is_self {
                "would-restart-self-last"
            } else if c.status == AGENT_STATUS_ENDED.as_str() {
                "would-revive-ended"
            } else if is_busy && c.status == "idle" && !c.running_jobs.is_empty() {
                "would-wait-for-jobs"
            } else if is_busy {
                "would-schedule-turn-end"
            } else if args.detach {
                "would-schedule-detached"
            } else {
                "would-restart-now"
            };
            if would_detach {
                report.scheduled += 1;
            } else {
                report.restarted += 1;
            }
            let base = combine_detail(wait_why.as_deref(), &drift_detail);
            let detail = combine_detail(agy_note.as_deref(), &base);
            report.entries.push(RestartReportEntry {
                host: c.host,
                name: c.name,
                action: action.to_string(),
                generation: 0,
                detached: would_detach,
                detail,
            });
            continue;
        }

        let req = RestartRequest {
            agent: c.name.clone(),
            now: args.now && !is_self,
            handoff: String::new(),
            with_handoff: args.with_handoff,
            no_brief: args.no_brief,
            apply_practice: args.apply_practice,
            detach: force_detach,
            detach_if_busy: !force_detach && !args.now,
            cancel: false,
            timeout_ms,
            reason: if filtering_stale {
                "stale".to_string()
            } else {
                "bulk".to_string()
            },
            requested_by: requested_by.to_string(),
        };
        match send_restart_rpc(ctx, own_host, &c.host, req) {
            Ok(resp) => {
                if !resp.error.is_empty() {
                    report.failed += 1;
                    failed_names.push(format!("{}@{}", c.name, c.host));
                    report.entries.push(RestartReportEntry {
                        host: c.host,
                        name: c.name,
                        action: "failed".to_string(),
                        generation: resp.generation,
                        detached: false,
                        detail: resp.error,
                    });
                    continue;
                }
                if resp.skipped {
                    report.skipped += 1;
                    report.entries.push(RestartReportEntry {
                        host: c.host,
                        name: c.name,
                        action: "skip".to_string(),
                        generation: resp.generation,
                        detached: false,
                        detail: if resp.skip_reason.is_empty() {
                            "skipped".to_string()
                        } else {
                            resp.skip_reason
                        },
                    });
                    continue;
                }
                handled_ok.insert((c.host.clone(), c.name.clone()));
                if resp.detached {
                    report.scheduled += 1;
                } else {
                    report.restarted += 1;
                }
                let base_detail = if resp.detached {
                    match &wait_why {
                        Some(why) => format!("{why} ({drift_detail})"),
                        None if is_self => format!("waiting for own turn end ({drift_detail})"),
                        None if resp.phase == "waiting_jobs" => {
                            format!("waiting on running jobs ({drift_detail})")
                        }
                        None if resp.phase == "waiting_turn_end" => {
                            format!("waiting on active turn ({drift_detail})")
                        }
                        None => format!("scheduled ({drift_detail})"),
                    }
                } else {
                    format!(
                        "practice v{} -> v{}",
                        resp.old_practice_ver, resp.new_practice_ver
                    )
                };
                let detail = combine_detail(agy_note.as_deref(), &base_detail);
                report.entries.push(RestartReportEntry {
                    host: c.host,
                    name: c.name,
                    action: resp.phase,
                    generation: resp.generation,
                    detached: resp.detached,
                    detail,
                });
            }
            Err(e) => {
                report.failed += 1;
                failed_names.push(format!("{}@{}", c.name, c.host));
                report.entries.push(RestartReportEntry {
                    host: c.host,
                    name: c.name,
                    action: "failed".to_string(),
                    generation: 0,
                    detached: false,
                    detail: format!("{e:#}"),
                });
            }
        }
    }

    report.prior_failures = all_prior_failures
        .into_iter()
        .filter(|pf| !handled_ok.contains(&(pf.host.clone(), pf.name.clone())))
        .collect();

    emit_report(ctx, args.json, &report)?;
    if report.failed > 0 {
        anyhow::bail!(
            "{} agent(s) failed to restart: {}",
            report.failed,
            failed_names.join(", ")
        );
    }
    Ok(())
}

fn send_restart_rpc(
    ctx: &Ctx,
    own_host: &str,
    target_host: &str,
    req: RestartRequest,
) -> anyhow::Result<RestartResponse> {
    let ref_ = AgentRef {
        name: req.agent.clone(),
        host: target_host.to_string(),
    };
    if target_host == own_host {
        let nc = ctx.bus_connect().map_err(|e| {
            e.context(format!(
                "agent restart requires this host's bus (`agent bus start`) to drive event-driven turn-boundary restarts (for an already-ended agent without a bus, run `agent revive {}`)",
                req.agent
            ))
        })?;
        let rpc = RpcClient::new(nc.clone(), DEFAULT_RPC_TIMEOUT);
        let res = rpc.restart(&Context::background(), &ref_, req);
        nc.close();
        return res;
    }
    call_remote(ctx, target_host, |rpc| {
        rpc.restart(&Context::background(), &ref_, req.clone())
    })
}

fn gather_candidates(ctx: &Ctx, args: &Args, own_host: &str) -> anyhow::Result<Vec<Candidate>> {
    let host_filter = args.host.trim();
    if !args.fleet && host_filter.is_empty() {
        return local_candidates(ctx, own_host);
    }
    if !args.fleet {
        agent_bus::validate_host(host_filter)?;
        let target = canonical_host(ctx, host_filter);
        if target == own_host {
            return local_candidates(ctx, own_host);
        }
        let fh = call_remote(ctx, &target, |rpc| {
            fleet::try_query_host(rpc, &target, &fleet::Options::default())
        })?;
        return Ok(candidates_from_fleet_host(fh));
    }

    let opts = fleet::Options::default();
    let local = fleet::local(
        ctx.service()?,
        ctx.store()?,
        ctx.cfg(),
        &super::fleet::host_build(),
        &opts,
    )?;
    let peers = trusted_hosts(ctx);
    let view = match ctx.bus_connect() {
        Ok(nc) => {
            let rpc = RpcClient::new(nc.clone(), Duration::ZERO);
            let v = fleet::gather(local, Some(&rpc), &peers, &opts);
            nc.close();
            v
        }
        Err(e) => {
            return Err(e.context("fleet restart requires a running agent bus"));
        }
    };

    let mut out = Vec::new();
    for fh in view.hosts {
        if !fh.error.is_empty() {
            ctx.hint(format!(
                "skipping unreachable host {}: {}",
                fh.host, fh.error
            ));
            continue;
        }
        if fh.host == own_host {
            out.extend(local_candidates(ctx, own_host)?);
        } else {
            out.extend(candidates_from_fleet_host(fh));
        }
    }
    Ok(out)
}

fn flatten_fleet_agents(
    host: &str,
    host_ver: u64,
    jobs_by_agent: &HashMap<String, Vec<(i64, String)>>,
    agents: Vec<agent_bus::FleetAgent>,
    out: &mut Vec<Candidate>,
) {
    for a in agents {
        let children = a.children;
        let running_jobs = jobs_by_agent.get(&a.name).cloned().unwrap_or_default();
        out.push(Candidate {
            host: host.to_string(),
            name: a.name,
            backend: a.backend,
            spawned_by: a.spawned_by,
            adopted: a.adopted,
            status: a.status,
            event: a.event,
            detail: a.detail,
            running_jobs,
            agy_screen_tasks: 0,
            practice_ver: a.practice_ver,
            host_practice_ver: host_ver,
            practice_stale: a.practice_stale,
            cli_version: a.cli_version,
            cli_stale: a.cli_stale,
            restart_state: a.restart_state,
            restart_gen: a.restart_gen,
            restart_error: a.restart_error,
        });
        flatten_fleet_agents(host, host_ver, jobs_by_agent, children, out);
    }
}

fn candidates_from_fleet_host(fh: agent_bus::FleetHost) -> Vec<Candidate> {
    let mut jobs_by_agent: HashMap<String, Vec<(i64, String)>> = HashMap::new();
    for j in &fh.jobs {
        if !j.by.is_empty() {
            jobs_by_agent
                .entry(j.by.clone())
                .or_default()
                .push((j.id, j.script.clone()));
        }
    }
    let mut out = Vec::new();
    flatten_fleet_agents(
        &fh.host,
        fh.practice_ver,
        &jobs_by_agent,
        fh.agents,
        &mut out,
    );
    out
}

fn local_candidate_for(ctx: &Ctx, own_host: &str, name: &str) -> Option<Candidate> {
    let svc = ctx.service().ok()?;
    let a = svc.agent(name).ok()?;
    let info = svc.status_info(&a.name).ok();
    let (status, event, detail) = match info {
        Some(i) => (i.status.to_string(), i.event, i.detail),
        None => (String::new(), String::new(), String::new()),
    };
    let running_jobs = ctx
        .store()
        .ok()
        .map(|s| active_agent_jobs(s, &a.name))
        .unwrap_or_default();
    let agy_screen_tasks = if status == "idle" && a.backend == "agy" {
        agy_screen_running_tasks(svc, &a.name)
    } else {
        0
    };
    let st = svc.agent_staleness(&a, status == AGENT_STATUS_ENDED.as_str());
    Some(Candidate {
        host: own_host.to_string(),
        name: a.name.clone(),
        backend: a.backend.clone(),
        spawned_by: a.spawned_by.clone(),
        adopted: a.adopted,
        status,
        event,
        detail,
        running_jobs,
        agy_screen_tasks,
        practice_ver: st.practice_ver,
        host_practice_ver: st.active_practice_ver,
        practice_stale: st.practice_stale,
        cli_version: st.cli_version,
        cli_stale: st.cli_stale,
        restart_state: svc.restart_state(&a.name),
        restart_gen: svc.restart_gen(&a.name),
        restart_error: svc.restart_error(&a.name),
    })
}

fn local_candidates(ctx: &Ctx, own_host: &str) -> anyhow::Result<Vec<Candidate>> {
    let svc = ctx.service()?;
    let agents = svc.list()?;
    let mut jobs_by_agent: HashMap<String, Vec<(i64, String)>> = HashMap::new();
    if let Ok(store) = ctx.store()
        && let Ok(jobs) = fleet_run::list(store, false)
    {
        for j in jobs {
            if j.running() && !j.by.is_empty() {
                jobs_by_agent
                    .entry(j.by)
                    .or_default()
                    .push((j.id, j.script));
            }
        }
    }
    let mut out = Vec::with_capacity(agents.len());
    for a in &agents {
        let (status, event, detail) = match svc.status_info(&a.name) {
            Ok(i) => (i.status.to_string(), i.event, i.detail),
            Err(_) => (String::new(), String::new(), String::new()),
        };
        let running_jobs = jobs_by_agent.remove(&a.name).unwrap_or_default();
        let agy_screen_tasks = if status == "idle" && a.backend == "agy" {
            agy_screen_running_tasks(svc, &a.name)
        } else {
            0
        };
        let st = svc.agent_staleness(a, status == AGENT_STATUS_ENDED.as_str());
        out.push(Candidate {
            host: own_host.to_string(),
            name: a.name.clone(),
            backend: a.backend.clone(),
            spawned_by: a.spawned_by.clone(),
            adopted: a.adopted,
            status,
            event,
            detail,
            running_jobs,
            agy_screen_tasks,
            practice_ver: st.practice_ver,
            host_practice_ver: st.active_practice_ver,
            practice_stale: st.practice_stale,
            cli_version: st.cli_version,
            cli_stale: st.cli_stale,
            restart_state: svc.restart_state(&a.name),
            restart_gen: svc.restart_gen(&a.name),
            restart_error: svc.restart_error(&a.name),
        });
    }
    Ok(out)
}

fn order_candidates(list: Vec<Candidate>, own_host: &str, caller: &str) -> Vec<Candidate> {
    let mut by_host: BTreeMap<String, Vec<Candidate>> = BTreeMap::new();
    let mut self_item: Option<Candidate> = None;
    for c in list {
        if !caller.is_empty() && c.name == caller && c.host == own_host {
            self_item = Some(c);
        } else {
            by_host.entry(c.host.clone()).or_default().push(c);
        }
    }
    let mut ordered = Vec::new();
    for (host, mut group) in by_host {
        let by_name: HashMap<String, String> = group
            .iter()
            .map(|c| (c.name.clone(), c.spawned_by.clone()))
            .collect();
        let depth_of = |name: &str| -> usize {
            let mut seen = HashSet::new();
            let mut cur = name;
            let mut d = 0usize;
            while let Some(raw) = by_name.get(cur) {
                let p = match raw.trim().split_once('@') {
                    Some((n, h)) if h == host => n,
                    Some(_) => break,
                    None if !raw.trim().is_empty() => raw.trim(),
                    _ => break,
                };
                if p == cur || !by_name.contains_key(p) || !seen.insert(p) {
                    break;
                }
                d += 1;
                cur = p;
            }
            d
        };
        let readiness_rank = |c: &Candidate| -> u8 {
            if c.status == "idle" && c.running_jobs.is_empty() {
                0
            } else if c.status == "ended" {
                1
            } else {
                2
            }
        };
        group.sort_by(|a, b| {
            readiness_rank(a)
                .cmp(&readiness_rank(b))
                .then_with(|| depth_of(&a.name).cmp(&depth_of(&b.name)))
                .then_with(|| a.name.cmp(&b.name))
        });
        ordered.extend(group);
    }
    if let Some(me) = self_item {
        ordered.push(me);
    }
    ordered
}

fn waiting_reason(c: &Candidate) -> Option<String> {
    if c.status == AGENT_STATUS_ENDED.as_str() {
        return None;
    }
    let mut parts = Vec::new();
    if !c.running_jobs.is_empty() {
        parts.push(format_jobs_summary(&c.running_jobs));
    }
    if c.status == "processing" {
        let d = one_line(&c.detail);
        if c.event == "Stop" && !d.is_empty() {
            parts.push(d);
        } else if !d.is_empty() {
            parts.push(format!("active turn ({})", cap_str(&d, 80)));
        } else {
            parts.push("active turn".to_string());
        }
    } else if c.status == "waiting" {
        let d = one_line(&c.detail);
        if !d.is_empty() {
            parts.push(format!("prompt ({})", cap_str(&d, 80)));
        } else {
            parts.push("prompt".to_string());
        }
    } else if c.status == "idle" {
        // agy footer task counts are informational only (see `agy_screen_note`).
    } else if !c.status.is_empty() {
        parts.push(format!("status={}", c.status));
    }
    if parts.is_empty() {
        None
    } else {
        Some(format!("waiting on {}", parts.join("; ")))
    }
}

/// Informational CLI note when an idle `agy` screen footer still shows running
/// tasks. Does not block or detach a restart because agy emits no hook when a
/// background task ends without a new turn (M1).
fn agy_screen_note(c: &Candidate) -> Option<String> {
    (c.agy_screen_tasks > 0).then(|| format!("agy shows {} background tasks", c.agy_screen_tasks))
}

fn prior_failure_of(c: &Candidate) -> Option<RestartPriorFailure> {
    if !matches!(c.restart_state.as_str(), "failed" | "interrupted") {
        return None;
    }
    Some(RestartPriorFailure {
        host: c.host.clone(),
        name: c.name.clone(),
        state: c.restart_state.clone(),
        generation: c.restart_gen,
        error: one_line(&c.restart_error),
    })
}

fn cap_str(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let cut: String = s.chars().take(max_chars.saturating_sub(1)).collect();
        format!("{cut}…")
    }
}

fn combine_detail(prefix: Option<&str>, base: &str) -> String {
    match (prefix.filter(|p| !p.is_empty()), base.is_empty()) {
        (Some(p), true) => p.to_string(),
        (Some(p), false) => format!("{p}; {base}"),
        (None, _) => base.to_string(),
    }
}

fn format_drift(c: &Candidate) -> String {
    let mut parts = Vec::new();
    parts.push(format!("status={}", if c.status.is_empty() { "unknown" } else { &c.status }));
    if c.practice_stale {
        parts.push(format!(
            "practice=v{}->v{}",
            c.practice_ver, c.host_practice_ver
        ));
    }
    if c.cli_stale {
        parts.push(format!("cli_stale({})", c.cli_version));
    }
    if matches!(c.restart_state.as_str(), "failed" | "interrupted") {
        let mut s = if c.restart_gen > 0 {
            format!("prev_restart={}(gen {})", c.restart_state, c.restart_gen)
        } else {
            format!("prev_restart={}", c.restart_state)
        };
        let err = one_line(&c.restart_error);
        if !err.is_empty() {
            s += &format!(": {}", cap_str(&err, 80));
        }
        parts.push(s);
    }
    parts.join(", ")
}

fn emit_report(ctx: &Ctx, json: bool, report: &RestartReport) -> anyhow::Result<()> {
    if json {
        return ctx.print_json(report);
    }
    let mut out = String::new();
    if report.entries.is_empty() {
        out.push_str("No matching agents to restart.\n");
    } else {
        let header = if report.dry_run {
            "Restart dry run:"
        } else {
            "Restart summary:"
        };
        out += &format!("{header}\n");
        for e in &report.entries {
            let target = format!("{}@{}", e.name, e.host);
            let gen_col = if e.generation > 0 {
                format!("gen={}", e.generation)
            } else {
                String::new()
            };
            out += &format!(
                "  {:<26} {:<24} {:<7} {}\n",
                target, e.action, gen_col, e.detail
            );
        }
        out += &format!(
            "Total: {} restarted, {} scheduled, {} skipped, {} failed.\n",
            report.restarted, report.scheduled, report.skipped, report.failed
        );
    }
    if !report.prior_failures.is_empty() {
        out.push_str("Recorded restart failures/interruptions:\n");
        for pf in &report.prior_failures {
            let target = format!("{}@{}", pf.name, pf.host);
            let gen_col = if pf.generation > 0 {
                format!("gen={}", pf.generation)
            } else {
                String::new()
            };
            let label = format!("restart {}", pf.state);
            let err = cap_str(&pf.error, 120);
            if err.is_empty() {
                out += &format!("  {:<26} {:<24} {}\n", target, label, gen_col);
            } else {
                out += &format!("  {:<26} {:<24} {:<7} {}\n", target, label, gen_col, err);
            }
        }
    }
    ctx.write_out(&out)
}
