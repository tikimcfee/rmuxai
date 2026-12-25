//! Query, reconcile, artifact, and snapshot commands: `list`, `reconcile`, `show`,
//! `artifacts`, `export`, `import`.

use std::fmt::Write as _;
use std::str::FromStr as _;

use agent_base::gostd::os;
use agent_bus::{
    DEFAULT_RPC_TIMEOUT, RpcClient, TaskAction, TaskArtifactKind, TaskArtifactsRequest,
    TaskImportRequest, TaskListRequest, TaskReply, TaskState,
};
use anyhow::Context as _;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::root::Ctx;
use crate::cli::task_route::{
    call_task_artifacts, call_task_list, call_task_op, clean_line, local_holds_task_store,
    local_verified_host,
};

use super::format::{
    format_artifact_table, format_task_detail, format_task_table_with_cfg, waiting_target_count,
};
use super::parse_cli_state;

// `agent task list`

pub const LIST: Doc = Doc {
    use_line: "list",
    short: "List fleet work items",
    long: r#"List prints open, active and blocked items by default (pass `--all` to include
done and cancelled), with their badges: the check (passed at a revision, stale
against a newer head, or none), the landing, and installs still waiting."#,
    example: r#"  agent task list
  agent task list --source glyph3d-rs --state active --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ListArgs {
    #[arg(
        long = "state",
        value_name = "string",
        default_value = "",
        help = "Filter by state: open, active, blocked, done, cancelled"
    )]
    pub state: String,
    #[arg(
        long = "owner",
        value_name = "string",
        default_value = "",
        help = "Filter by owner (name@host)"
    )]
    pub owner: String,
    // TODO(task-source): remove "repo" flag alias one release after task-source.
    #[arg(
        long = "source",
        alias = "repo",
        value_name = "string",
        default_value = "",
        help = "Filter by source name"
    )]
    pub source: String,
    #[arg(
        long = "parent",
        value_name = "string",
        default_value = "",
        help = "Filter by parent task ID"
    )]
    pub parent: String,
    #[arg(long = "all", help = "Include terminal states (done, cancelled)")]
    pub all: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or all active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print tasks as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn list_def() -> Def {
    leaf!(LIST, ListArgs, run_list)
}

pub fn run_list(ctx: &Ctx, args: &ListArgs) -> anyhow::Result<()> {
    let state = parse_cli_state(&args.state)?;
    let req = TaskListRequest {
        state,
        owner: args.owner.clone(),
        source: args.source.clone(),
        parent_id: args.parent.clone(),
        all: args.all,
        ..Default::default()
    };
    let items = call_task_list(ctx, &args.store, req)?;
    if args.json {
        return ctx.print_json(&items);
    }
    if items.is_empty() {
        return ctx.write_out("No tasks match.\n");
    }
    let show_waiting = items.iter().any(|it| waiting_target_count(it) > 0);
    ctx.write_out(&format_task_table_with_cfg(
        &items,
        show_waiting,
        agent_bus::time_now(),
        &ctx.cfg().tasks,
    ))
}

// `agent task reconcile`

pub const RECONCILE: Doc = Doc {
    use_line: "reconcile",
    short: "Run one model-free task and fleet check-in/stall reconciliation pass",
    long: r#"Reconcile checks active tasks and live fleet state against five deterministic
predicates — check-in threshold (--budget, at 1x and 2x), stale silence window
(suppressed while the claimant is actively processing), dead/missing owner,
idle agent with held messages, and aged waiting prompt — and on the task store
host delivers new one-shot alerts to the waiting sender or live lead/parent
(or the live owner itself as a self check-in on owner-only tasks) while
auto-clearing resolved alert keys.

Pass `--dry-run` to inspect findings from any host without sending alerts or
updating persisted dedupe keys."#,
    example: r#"  agent task reconcile --dry-run
  agent task reconcile --dry-run --json
  agent task reconcile"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ReconcileArgs {
    #[arg(
        long = "dry-run",
        help = "Inspect findings without sending alerts or updating dedupe keys"
    )]
    pub dry_run: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print findings and alert deliveries as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn reconcile_def() -> Def {
    leaf!(RECONCILE, ReconcileArgs, run_reconcile)
}

pub fn run_reconcile(ctx: &Ctx, args: &ReconcileArgs) -> anyhow::Result<()> {
    let now = agent_bus::time_now();
    let local_host = local_verified_host(ctx);
    let target_is_local = args.store.trim().is_empty()
        || args.store.trim().eq_ignore_ascii_case(&local_host)
        || args.store.trim().eq_ignore_ascii_case(&ctx.cfg().host);

    let res = if local_holds_task_store(ctx) && target_is_local {
        let svc = ctx.service()?;
        let peers = crate::cli::remote::trusted_hosts(ctx);
        let build = crate::cli::fleet::host_build();
        match ctx.bus_connect() {
            Ok(nc) => {
                let rpc = RpcClient::new(nc.clone(), DEFAULT_RPC_TIMEOUT);
                let out = crate::cli::bus_reconcile::run_reconcile_pass(
                    &local_host,
                    svc,
                    Some(&rpc),
                    &peers,
                    &build,
                    now,
                    args.dry_run,
                    None,
                );
                nc.close();
                out?
            }
            Err(e) if agent_bus::is_no_bus(&e) => crate::cli::bus_reconcile::run_reconcile_pass(
                &local_host,
                svc,
                None,
                &[],
                &build,
                now,
                args.dry_run,
                None,
            )?,
            Err(e) => return Err(e.context("connecting to the agent bus")),
        }
    } else {
        if !args.dry_run {
            anyhow::bail!(
                "alert delivery and dedupe persistence run on the task-store host; pass --dry-run to inspect findings from this host"
            );
        }
        let mut tasks = call_task_list(
            ctx,
            &args.store,
            TaskListRequest {
                state: Some(TaskState::Active),
                ..Default::default()
            },
        )?;
        let landed_uncleaned = call_task_artifacts(
            ctx,
            &args.store,
            TaskArtifactsRequest {
                landed: true,
                uncleaned: true,
                ..Default::default()
            },
        )
        .unwrap_or_default();
        if !landed_uncleaned.is_empty() {
            let mut seen: std::collections::BTreeSet<String> =
                tasks.iter().map(|t| t.id.clone()).collect();
            for art in &landed_uncleaned {
                if art.item_id.is_empty() || !seen.insert(art.item_id.clone()) {
                    continue;
                }
                if let Ok(TaskReply::Detail(detail)) = call_task_op(
                    ctx,
                    &args.store,
                    Some(&art.item_id),
                    TaskAction::Show {
                        id: art.item_id.clone(),
                    },
                    None,
                ) {
                    tasks.push(detail.item);
                }
            }
        }
        let view = crate::cli::fleet::gather_view(ctx, false)?;
        let plan = agent_fleet::reconcile::reconcile_plan_with_artifacts(
            &tasks,
            &landed_uncleaned,
            &view.hosts,
            &std::collections::BTreeSet::new(),
            now,
            &agent_fleet::reconcile::ReconcileConfig {
                tasks: ctx.cfg().tasks.clone(),
                ..Default::default()
            },
        );
        crate::cli::bus_reconcile::ReconcileRunResult {
            dry_run: true,
            findings: plan.findings,
            delivered: Vec::new(),
            errors: Vec::new(),
        }
    };

    if args.json {
        return ctx.print_json(&res);
    }
    if res.findings.is_empty() {
        return ctx.write_out("No overdue tasks or fleet stalls.\n");
    }
    let mut out = String::new();
    for f in &res.findings {
        let target = f
            .recipient
            .as_deref()
            .map(|r| format!(" -> {r}"))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "[{}] {}{target}",
            f.kind.as_str(),
            clean_line(&f.summary)
        );
    }
    if !res.delivered.is_empty() {
        let _ = writeln!(out, "Delivered {} alert(s).", res.delivered.len());
    }
    for e in &res.errors {
        let _ = writeln!(out, "error: {}", clean_line(e));
    }
    ctx.write_out(&out)
}

// `agent task show`

pub const SHOW: Doc = Doc {
    use_line: "show <id>",
    aliases: &["get"],
    short: "Show full detail for a task",
    long: "Show prints an item's metadata, badges (check against the current head, landing, installs), resolution and links, revision refs, dependencies, children, installs, artifacts, and notes timeline.",
    example: r#"  agent task show hub-t1
  agent task show hub-t1 --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ShowArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print full detail as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn show_def() -> Def {
    leaf!(SHOW, ShowArgs, run_show)
}

pub fn run_show(ctx: &Ctx, args: &ShowArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::Show { id: id.to_string() },
        None,
    )?;
    let TaskReply::Detail(detail) = reply else {
        anyhow::bail!("unexpected task show reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&detail);
    }
    ctx.write_out(&format_task_detail(&detail))
}

// `agent task artifacts`

pub const ARTIFACTS: Doc = Doc {
    use_line: "artifacts [id]",
    short: "List cleanup artifacts or mark one cleaned",
    long: "Artifacts lists tracked checkouts, lines, agents, jobs, and friction items linked to tasks (for cleanup queries; nothing is deleted automatically), or marks an artifact cleaned with `--mark-cleaned ID`.",
    example: r#"  agent task artifacts hub-t1
  agent task artifacts --landed --uncleaned
  agent task artifacts --landed --uncleaned --host laptop --source rmuxai --json
  agent task artifacts --mark-cleaned 4"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ArtifactsArgs {
    #[arg(long = "landed", help = "Only artifacts on done tasks")]
    pub landed: bool,
    #[arg(long = "uncleaned", help = "Only artifacts not yet marked cleaned")]
    pub uncleaned: bool,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Filter by host"
    )]
    pub host: String,
    // TODO(task-source): remove "repo" flag alias one release after task-source.
    #[arg(
        long = "source",
        alias = "repo",
        value_name = "string",
        default_value = "",
        help = "Filter by source name"
    )]
    pub source: String,
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "",
        help = "Filter by kind: checkout, line, agent, job, friction"
    )]
    pub kind: String,
    #[arg(
        long = "mark-cleaned",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Mark this artifact ID as cleaned"
    )]
    pub mark_cleaned: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn artifacts_def() -> Def {
    leaf!(ARTIFACTS, ArtifactsArgs, run_artifacts)
}

pub fn run_artifacts(ctx: &Ctx, args: &ArtifactsArgs) -> anyhow::Result<()> {
    if ctx.changed("mark-cleaned") || args.mark_cleaned > 0 {
        if args.mark_cleaned <= 0 {
            anyhow::bail!("--mark-cleaned requires a positive artifact ID");
        }
        let target_id = args
            .args
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty());
        let reply = call_task_op(
            ctx,
            &args.store,
            target_id,
            TaskAction::MarkArtifactCleaned {
                artifact_id: args.mark_cleaned,
            },
            None,
        )?;
        let TaskReply::Artifact(art) = reply else {
            anyhow::bail!("unexpected mark-cleaned reply: {reply:?}");
        };
        if args.json {
            return ctx.print_json(&art);
        }
        return ctx.write_out(&format!(
            "Marked artifact #{} ({}, {}) on {} cleaned.\n",
            art.id,
            art.kind.as_str(),
            clean_line(&art.ref_value),
            clean_line(&art.item_id),
        ));
    }

    let kind = if args.kind.trim().is_empty() {
        None
    } else {
        Some(TaskArtifactKind::from_str(args.kind.trim())?)
    };
    let req = TaskArtifactsRequest {
        item_id: args
            .args
            .first()
            .map(|s| s.trim().to_string())
            .unwrap_or_default(),
        landed: args.landed,
        uncleaned: args.uncleaned,
        host: args.host.clone(),
        source: args.source.clone(),
        kind,
    };
    let arts = call_task_artifacts(ctx, &args.store, req)?;
    if args.json {
        return ctx.print_json(&arts);
    }
    if arts.is_empty() {
        return ctx.write_out("No artifacts match.\n");
    }
    ctx.write_out(&format_artifact_table(&arts))
}

// `agent task export`

pub const EXPORT: Doc = Doc {
    use_line: "export",
    short: "Export all tasks as JSONL",
    long: "Export dumps the store's metadata, tasks (with their links), refs, deps, notes, installs, and artifacts as JSONL (for backups, hub moves, or dream reads).",
    example: "  agent task export --json",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ExportArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Emit JSONL records (same as default)")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn export_def() -> Def {
    leaf!(EXPORT, ExportArgs, run_export)
}

pub fn run_export(ctx: &Ctx, args: &ExportArgs) -> anyhow::Result<()> {
    let reply = call_task_op(ctx, &args.store, None, TaskAction::Export, None)?;
    let TaskReply::Export(exp) = reply else {
        anyhow::bail!("unexpected task export reply: {reply:?}");
    };
    let mut out = exp.jsonl;
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    ctx.write_out(&out)
}

// `agent task import`

pub const IMPORT: Doc = Doc {
    use_line: "import [file]",
    short: "Import tasks from a JSONL snapshot on the store host",
    long: "Import loads a JSONL snapshot produced by `agent task export` into this host's store (refused from remote callers; validates IDs, prefixes, and revisions; a snapshot from an older schema is refused).",
    example: r#"  agent task import snapshot.jsonl
  agent task import --stdin --json"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ImportArgs {
    #[arg(long = "stdin", help = "Read JSONL snapshot from stdin")]
    pub stdin: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print import summary as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn import_def() -> Def {
    leaf!(IMPORT, ImportArgs, run_import)
}

pub fn run_import(ctx: &Ctx, args: &ImportArgs) -> anyhow::Result<()> {
    let path = args.args.first().map(String::as_str);
    let jsonl = match (args.stdin, path) {
        (true, Some(_)) => anyhow::bail!("give a snapshot file or --stdin, not both"),
        (false, None) => anyhow::bail!("give a snapshot file path or pass --stdin"),
        (true, None) | (false, Some("-")) => {
            let bytes = ctx.read_stdin().context("reading JSONL from stdin")?;
            String::from_utf8(bytes).context("JSONL on stdin is not valid UTF-8")?
        }
        (false, Some(file)) => {
            let bytes = os::read_file(file).with_context(|| format!("reading {file}"))?;
            String::from_utf8(bytes).with_context(|| format!("{file} is not valid UTF-8"))?
        }
    };
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::Import(TaskImportRequest { jsonl }),
        None,
    )?;
    let TaskReply::Import(imp) = reply else {
        anyhow::bail!("unexpected task import reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&imp);
    }
    let prefixes = if imp.prefixes_added.is_empty() {
        String::new()
    } else {
        format!(" (prefixes added: {})", imp.prefixes_added.join(", "))
    };
    ctx.write_out(&format!(
        "Imported {} tasks, {} refs, {} notes, {} artifacts{prefixes}.\n",
        imp.items, imp.refs, imp.notes, imp.artifacts,
    ))
}
