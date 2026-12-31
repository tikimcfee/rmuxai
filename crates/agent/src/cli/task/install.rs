//! Check and install badge verification commands: `check`, `install-check`, `record-install`.

use std::fmt::Write as _;
use std::sync::Arc;

use agent_base::gostd::strconv::quote;
use agent_bus::{
    BatchChildProof, DEFAULT_RPC_TIMEOUT, RpcClient, TaskAction, TaskCheckReply, TaskInstallSource,
    TaskItem, TaskListRequest, TaskRecordCheckRequest, TaskRecordInstallRequest, TaskReply,
    TaskState,
};
use agent_source::Source as _;

use crate::cli::bus_installs::run_install_check_once;
use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::root::Ctx;
use crate::cli::task_route::{
    call_task_list, call_task_op, caller_actor, clean_line, local_holds_task_store,
    local_verified_host,
};
use crate::cli::task_source;

use super::{emit_task_meter, if_version, short_sha};

// `agent task check`

pub const CHECK: Doc = Doc {
    use_line: "check <id> --job <n>",
    short: "Record a finished local `agent run` job as check evidence on a task",
    long: r#"Check sends a finished local `agent run` job row to the task store as
check evidence (the same `record_check` call `agent run --task` makes at job
end). Use this to report a job whose store call failed while the store was
unreachable.

The check passes, and the store stamps the task's check badge (`check_rev` =
the head revision), only when the job ran the source's registered promoted check
script by name with no arguments, exited 0, had no local changes
(`local_changes == 0`), matched the task's head revision, and the task is open,
active or blocked. Either way it records a `check` note; a check never moves a
state. When a parent batch task's check passes, every direct open, active or
blocked child for the same source whose head revision is an ancestor of the
checked revision gets its check badge stamped too."#,
    example: r#"  agent task check hub-t1 --job 17
  agent task check hub-t1 --job 17 --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct CheckArgs {
    #[arg(
        long = "job",
        value_name = "int",
        value_parser = flags::parse_int,
        help = "Local `agent run` job ID to report to the task store"
    )]
    pub job: Option<i64>,
    #[arg(
        long = "if-version",
        alias = "version",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Record only while the task is at this version (from agent task show)"
    )]
    pub if_version: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the check reply as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn check_def() -> Def {
    leaf!(CHECK, CheckArgs, run_check)
}

pub fn run_check(ctx: &Ctx, args: &CheckArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let Some(job_id) = args.job else {
        anyhow::bail!("--job <n> is required: agent task check {id} --job <n>");
    };
    if job_id <= 0 {
        anyhow::bail!("--job requires a positive job ID, got {job_id}");
    }
    let Some(j) = agent_fleet::run::show_with_hook(
        ctx.store()?,
        job_id,
        Some(&|id| ctx.publish_changed(agent_bus::CHANGED_JOBS, &id.to_string())),
    )?
    else {
        anyhow::bail!("no local job {job_id} (agent run --list --all lists them)");
    };
    if j.running() {
        anyhow::bail!(
            "job {job_id} is still running; wait for it to finish before recording its check"
        );
    }
    if !j.task_item_id.is_empty() && !j.task_item_id.eq_ignore_ascii_case(id) {
        anyhow::bail!(
            "local job {job_id} was recorded for task {}, not {}",
            quote(&j.task_item_id),
            quote(id)
        );
    }
    if !j.args.is_empty() {
        anyhow::bail!(
            "local job {job_id} ran with script arguments ({:?}); task checks must run with no arguments",
            j.args
        );
    }
    let batch_children = if !j.not_run
        && j.exit_code == Some(0)
        && j.local_changes == 0
        && !j.source_dir.trim().is_empty()
        && !j.revision.trim().is_empty()
    {
        collect_batch_child_proofs(ctx, &args.store, id, &j.source_dir, &j.revision)
    } else {
        Vec::new()
    };
    let req = TaskRecordCheckRequest {
        item_id: id.to_string(),
        job_id: j.id,
        script: j.script,
        promoted_script: j.promoted,
        sha256: j.sha256,
        cwd: j.cwd,
        source_dir: j.source_dir,
        source: j.source,
        revision: j.revision,
        local_changes: j.local_changes,
        exit_code: j.exit_code,
        not_run: j.not_run,
        batch_children,
        expected_version: if_version(ctx, args.if_version),
    };
    let reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::RecordCheck(req),
        None,
    )?;
    let TaskReply::CheckRecorded(rep) = reply else {
        anyhow::bail!("unexpected task check reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&rep);
    }
    if rep.passed {
        let batch_summary = format_batch_check_summary(&rep);
        ctx.write_out(&format!(
            "Recorded check for task {} (job {}: passed at {}, v{}){batch_summary}.\n",
            clean_line(&rep.item.id),
            job_id,
            short_sha(&rep.item.check_rev, 12),
            rep.item.version,
        ))?;
    } else {
        ctx.write_out(&format!(
            "Recorded check note on task {} (job {}, stayed {}: {}).\n",
            clean_line(&rep.item.id),
            job_id,
            rep.item.state.as_str(),
            clean_line(&rep.reason),
        ))?;
    }
    emit_task_meter(ctx, &rep.item);
    Ok(())
}

/// Scans the open, active and blocked direct children of `parent_id` and
/// returns verified `BatchChildProof` entries for those whose head revision is
/// an ancestor of `checked_rev` inside `source_dir`.
pub(crate) fn collect_batch_child_proofs(
    ctx: &Ctx,
    store_flag: &str,
    parent_id: &str,
    source_dir: &str,
    checked_rev: &str,
) -> Vec<BatchChildProof> {
    if source_dir.trim().is_empty() || checked_rev.trim().is_empty() {
        return Vec::new();
    }
    let Ok(children) = call_task_list(
        ctx,
        store_flag,
        TaskListRequest {
            parent_id: parent_id.to_string(),
            ..Default::default()
        },
    ) else {
        return Vec::new();
    };
    if children.is_empty() {
        return Vec::new();
    }
    let Ok(src) = agent_source::open(std::path::Path::new(source_dir)) else {
        return Vec::new();
    };
    let checkout_url = task_source::required_remote_url(&src).unwrap_or_default();
    let mut proofs = Vec::new();
    for child in children {
        let Ok(TaskReply::Detail(detail)) = call_task_op(
            ctx,
            store_flag,
            Some(&child.id),
            TaskAction::Show {
                id: child.id.clone(),
            },
            None,
        ) else {
            continue;
        };
        let item_source = detail.item.source.trim();
        let Some(head) = detail.refs.iter().find(|r| {
            r.is_head && !item_source.is_empty() && r.source.eq_ignore_ascii_case(item_source)
        }) else {
            continue;
        };
        if !checkout_url.is_empty()
            && !head.source_url.trim().is_empty()
            && !checkout_url.eq_ignore_ascii_case(head.source_url.trim())
        {
            continue;
        }
        if src.contains(&head.revision, checked_rev).unwrap_or(false) {
            proofs.push(BatchChildProof {
                item_id: child.id,
                revision: head.revision.clone(),
                source_url: if !checkout_url.is_empty() {
                    checkout_url.clone()
                } else {
                    head.source_url.clone()
                },
            });
        }
    }
    proofs
}

/// Formats a human-readable suffix describing any batch children whose check
/// badge a parent check stamped, or skipped.
pub(crate) fn format_batch_check_summary(rep: &TaskCheckReply) -> String {
    let mut parts = Vec::new();
    if !rep.batch_checked.is_empty() {
        let ids: Vec<String> = rep
            .batch_checked
            .iter()
            .map(|c| clean_line(&c.id))
            .collect();
        parts.push(format!(
            "+ {} batch {}: {}",
            rep.batch_checked.len(),
            if rep.batch_checked.len() == 1 {
                "child"
            } else {
                "children"
            },
            ids.join(", ")
        ));
    }
    if !rep.batch_skipped.is_empty() {
        let skipped: Vec<String> = rep
            .batch_skipped
            .iter()
            .map(|s| format!("{} ({})", clean_line(&s.id), clean_line(&s.reason)))
            .collect();
        parts.push(format!("skipped: {}", skipped.join("; ")));
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(" [{}]", parts.join("; "))
    }
}

// `agent task install-check`

pub const INSTALL_CHECK: Doc = Doc {
    use_line: "install-check [id] [--host <host>]",
    short: "Re-check landed tasks against target hosts' running builds on the store host",
    long: r#"Install-check runs an on-demand install containment check on the store host for
one landed task (`<id>`) or every landed `rmuxai` task (optionally narrowed to
`--host <host>`).

Useful right after updating the store host's registered checkout or after a
transient peer outage. Reads each waiting target's running build (`OP_FLEET`, or
local buildinfo for the store host itself), checks containment against the
task's `landed_rev` on the store host's registered checkout, and records
verified installs (or skip notes) on done tasks."#,
    example: r#"  agent task install-check
  agent task install-check hub-t4 --host laptop
  agent task install-check --json"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct InstallCheckArgs {
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Check only this target host"
    )]
    pub host: String,
    #[arg(long = "json", help = "Print install-check summary as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn install_check_def() -> Def {
    leaf!(INSTALL_CHECK, InstallCheckArgs, run_install_check)
}

pub fn run_install_check(ctx: &Ctx, args: &InstallCheckArgs) -> anyhow::Result<()> {
    if !local_holds_task_store(ctx) {
        anyhow::bail!(
            "task install-check must run on the task store host (this host does not hold the task store role)"
        );
    }
    let store_host = local_verified_host(ctx);
    let caller_agent = caller_actor(ctx);
    let rpc = ctx
        .bus_connect()
        .ok()
        .map(|nc| RpcClient::new(nc, DEFAULT_RPC_TIMEOUT));
    let item_id = args
        .args
        .first()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty());
    let host_filter = (!args.host.trim().is_empty()).then_some(args.host.trim());
    let local_build: crate::cli::bus_installs::LocalBuildFn =
        Arc::new(crate::cli::fleet::host_build);
    let summary = run_install_check_once(
        ctx.service()?,
        &store_host,
        &caller_agent,
        rpc.as_ref(),
        item_id,
        host_filter,
        &local_build,
    )?;
    if args.json {
        return ctx.print_json(&summary);
    }
    let mut out = format!(
        "Install check ({} landed task(s)): {} installed, {} skipped.\n",
        summary.checked_tasks,
        summary.installed.len(),
        summary.skipped.len(),
    );
    for rec in &summary.installed {
        let _ = writeln!(
            out,
            "  installed {} on {} ({}, {})",
            clean_line(&rec.item_id),
            clean_line(&rec.host),
            short_sha(&rec.build_revision, 12),
            clean_line(&rec.state),
        );
    }
    for skip in &summary.skipped {
        if skip.host.is_empty() {
            let _ = writeln!(
                out,
                "  skipped   {}: {}",
                clean_line(&skip.item_id),
                clean_line(&skip.reason),
            );
        } else {
            let _ = writeln!(
                out,
                "  skipped   {} on {}: {}",
                clean_line(&skip.item_id),
                clean_line(&skip.host),
                clean_line(&skip.reason),
            );
        }
    }
    ctx.write_out(&out)
}

// `agent task record-install`

pub const RECORD_INSTALL: Doc = Doc {
    use_line: "record-install <id> --host <host> --revision <rev> [--dir DIR]",
    short: "Record a verified host install for a landed task",
    long: r#"Record-install verifies locally in a checkout of the task's source (`--dir`,
default current directory) that `--revision` contains the task's `landed_rev`,
then records an install row for `--host` on the task store (recording the
caller's verified host as `checked_on`).

Refuses if the task is not done with a `landed_rev`, if no local checkout is
available, if `--revision` has local changes, or if `--revision` does not
contain the task's `landed_rev`. Installs are a badge (`installs n/m`): the task
stays done. Recording an install on a parent batch task also propagates to any
landed direct child targeting `--host` whose `landed_rev` is an ancestor of
`--revision` (listing propagated and skipped children)."#,
    example: r#"  agent task record-install hub-t4 --host laptop --revision 60c8777e --dir /srv/glyph3d-rs
  agent task record-install hub-t4 --host phone --revision 60c8777e --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RecordInstallArgs {
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Target host where the build was installed"
    )]
    pub host: String,
    #[arg(
        long = "revision",
        value_name = "string",
        default_value = "",
        help = "Installed build revision to verify for containment"
    )]
    pub revision: String,
    #[arg(
        long = "dir",
        alias = "cwd",
        value_name = "string",
        default_value = "",
        help = "Local checkout directory of the task's source (default: current directory, else the source's checkout registered on the store host)"
    )]
    pub dir: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the updated task as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn record_install_def() -> Def {
    leaf!(RECORD_INSTALL, RecordInstallArgs, run_record_install)
}

/// Outcome of propagating a parent's `record-install` to its direct landed
/// batch children targeting the same host.
#[derive(Default)]
struct BatchInstallPropagation {
    propagated: Vec<TaskItem>,
    skipped: Vec<(String, String)>,
}

impl BatchInstallPropagation {
    fn is_empty(&self) -> bool {
        self.propagated.is_empty() && self.skipped.is_empty()
    }
}

fn propagate_batch_installs(
    ctx: &Ctx,
    store: &str,
    src: &agent_source::LocalSource,
    parent_id: &str,
    item_source: &str,
    host: &str,
    build_revision: &str,
) -> BatchInstallPropagation {
    let mut out = BatchInstallPropagation::default();
    let Ok(children) = call_task_list(
        ctx,
        store,
        TaskListRequest {
            state: Some(TaskState::Done),
            source: item_source.to_string(),
            parent_id: parent_id.to_string(),
            all: true,
            ..Default::default()
        },
    ) else {
        return out;
    };
    let checkout_url = task_source::required_remote_url(src).unwrap_or_default();
    for child in children {
        if !child
            .target_hosts
            .iter()
            .any(|h| h.eq_ignore_ascii_case(host))
        {
            continue;
        }
        if child
            .installed_hosts
            .iter()
            .any(|h| h.eq_ignore_ascii_case(host))
        {
            continue;
        }
        let Ok(TaskReply::Detail(cdetail)) = call_task_op(
            ctx,
            store,
            Some(&child.id),
            TaskAction::Show {
                id: child.id.clone(),
            },
            None,
        ) else {
            out.skipped
                .push((child.id, "failed to load child detail".to_string()));
            continue;
        };
        let child_target_rev = cdetail.item.landed_rev.trim();
        if child_target_rev.is_empty() {
            out.skipped
                .push((child.id, "no landed_rev recorded".to_string()));
            continue;
        }
        let child_url = cdetail
            .refs
            .iter()
            .find(|r| {
                r.is_head && !item_source.is_empty() && r.source.eq_ignore_ascii_case(item_source)
            })
            .or_else(|| {
                cdetail
                    .refs
                    .iter()
                    .find(|r| r.is_head && item_source.is_empty())
            })
            .map(|r| r.source_url.trim().to_string())
            .unwrap_or_default();
        if !checkout_url.is_empty()
            && !child_url.is_empty()
            && !checkout_url.eq_ignore_ascii_case(&child_url)
        {
            out.skipped
                .push((child.id, "source URL mismatch".to_string()));
            continue;
        }
        match src.contains(child_target_rev, build_revision) {
            Ok(true) => {
                match call_task_op(
                    ctx,
                    store,
                    Some(&child.id),
                    TaskAction::RecordInstall(TaskRecordInstallRequest {
                        item_id: child.id.clone(),
                        host: host.to_string(),
                        build_revision: build_revision.to_string(),
                        source: TaskInstallSource::Manual,
                    }),
                    None,
                ) {
                    Ok(TaskReply::Item(citem)) => out.propagated.push(citem),
                    Ok(other) => out
                        .skipped
                        .push((child.id, format!("unexpected reply: {other:?}"))),
                    Err(e) => out.skipped.push((child.id, format!("{e:#}"))),
                }
            }
            Ok(false) => {
                out.skipped.push((
                    child.id,
                    format!(
                        "revision {} is not an ancestor of {}",
                        short_sha(child_target_rev, 12),
                        short_sha(build_revision, 12),
                    ),
                ));
            }
            Err(e) => {
                out.skipped
                    .push((child.id, format!("containment check failed: {e:#}")));
            }
        }
    }
    out
}

pub fn run_record_install(ctx: &Ctx, args: &RecordInstallArgs) -> anyhow::Result<()> {
    let id = args.args[0].trim();
    let host = args.host.trim();
    let rev_input = args.revision.trim();
    if host.is_empty() {
        anyhow::bail!(
            "--host <host> is required: agent task record-install {id} --host <host> --revision <rev> [--dir DIR]"
        );
    }
    if rev_input.is_empty() {
        anyhow::bail!(
            "--revision <rev> is required: agent task record-install {id} --host {host} --revision <rev> [--dir DIR]"
        );
    }
    let show_reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::Show { id: id.to_string() },
        None,
    )?;
    let TaskReply::Detail(detail) = show_reply else {
        anyhow::bail!("unexpected task show reply while recording install: {show_reply:?}");
    };
    let target_rev = detail.item.landed_rev.trim();
    if target_rev.is_empty() {
        anyhow::bail!(
            "cannot record install on {}: it has no landing (land-check stamps landed_rev when it reaches the published line)",
            quote(id)
        );
    }
    let item_source = detail.item.source.trim();
    let head_ref = detail
        .refs
        .iter()
        .find(|r| r.is_head && !item_source.is_empty() && r.source.eq_ignore_ascii_case(item_source))
        .or_else(|| {
            detail
                .refs
                .iter()
                .find(|r| r.is_head && item_source.is_empty())
        })
        .ok_or_else(|| {
            if item_source.is_empty() {
                anyhow::anyhow!(
                    "cannot record install on {}: task has no head revision ref to verify source URL against",
                    quote(id)
                )
            } else {
                anyhow::anyhow!(
                    "cannot record install on {}: task has no head revision ref for source {item_source:?} to verify source URL against",
                    quote(id)
                )
            }
        })?;

    let src = task_source::open_task_source(
        ctx,
        &args.store,
        item_source,
        &args.dir,
        "--dir",
        &task_source::caller_cwd(ctx)?,
    )?;
    let build_revision =
        task_source::verify_install_containment(&src, target_rev, &head_ref.source_url, rev_input)?;

    let reply = call_task_op(
        ctx,
        &args.store,
        Some(id),
        TaskAction::RecordInstall(TaskRecordInstallRequest {
            item_id: id.to_string(),
            host: host.to_string(),
            build_revision: build_revision.clone(),
            source: TaskInstallSource::Manual,
        }),
        None,
    )?;
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task record-install reply: {reply:?}");
    };

    // Auto-propagate parent `record-install` to direct landed (done with
    // `landed_rev`) children targeting `host` whose landed revision is an
    // ancestor of `build_revision` in the verified checkout.
    let batch = propagate_batch_installs(
        ctx,
        &args.store,
        &src,
        &item.id,
        item_source,
        host,
        &build_revision,
    );

    if args.json {
        if !ctx.quiet() && !batch.is_empty() {
            let mut note = String::new();
            if !batch.propagated.is_empty() {
                let ids: Vec<String> = batch
                    .propagated
                    .iter()
                    .map(|c| {
                        format!(
                            "{} ({}, v{})",
                            clean_line(&c.id),
                            c.state.as_str(),
                            c.version
                        )
                    })
                    .collect();
                let _ = write!(note, "also recorded on batch children: {}", ids.join(", "));
            }
            if !batch.skipped.is_empty() {
                if !note.is_empty() {
                    note.push_str("; ");
                }
                let sk: Vec<String> = batch
                    .skipped
                    .iter()
                    .map(|(cid, r)| format!("{} ({})", clean_line(cid), clean_line(r)))
                    .collect();
                let _ = write!(note, "skipped batch children: {}", sk.join(", "));
            }
            let _ = writeln!(ctx.err(), "record-install: {note}");
        }
        return ctx.print_json_raw(&item.to_json_string()?);
    }
    let mut out = format!(
        "Recorded install of {} on {} for task {} ({}, v{}).\n",
        short_sha(&build_revision, 12),
        clean_line(host),
        clean_line(&item.id),
        item.state.as_str(),
        item.version,
    );
    if !batch.propagated.is_empty() {
        let ids: Vec<String> = batch
            .propagated
            .iter()
            .map(|c| {
                format!(
                    "{} ({}, v{})",
                    clean_line(&c.id),
                    c.state.as_str(),
                    c.version
                )
            })
            .collect();
        let _ = writeln!(
            out,
            "Also recorded on {} contained batch {} on {}: {}",
            batch.propagated.len(),
            if batch.propagated.len() == 1 {
                "child"
            } else {
                "children"
            },
            clean_line(host),
            ids.join(", "),
        );
    }
    if !batch.skipped.is_empty() {
        let sk: Vec<String> = batch
            .skipped
            .iter()
            .map(|(cid, r)| format!("{} ({})", clean_line(cid), clean_line(r)))
            .collect();
        let _ = writeln!(
            out,
            "Skipped {} batch {} on {}: {}",
            batch.skipped.len(),
            if batch.skipped.len() == 1 {
                "child"
            } else {
                "children"
            },
            clean_line(host),
            sk.join("; "),
        );
    }
    ctx.write_out(&out)
}
