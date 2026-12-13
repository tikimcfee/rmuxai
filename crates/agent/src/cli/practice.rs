//! `agent practice` — central practice store inspection, validation,
//! monotonic snapshot publishing, git-safe harness materialization, prompt
//! rendering, and standalone `PreToolUse` hook evaluation.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::PathBuf;

use agent_base::gostd::filepath;
use agent_bus::{
    CHANGED_PRACTICE, DEFAULT_RPC_TIMEOUT, RpcClient, TaskAction, TaskKind, TaskListRequest,
    TaskReply, TaskRequest,
};
use agent_practice::materialize::{
    ApplyOptions, PlanAction, execute_apply, load_applied_manifest_checked, plan_apply,
};
use agent_practice::render::{RenderOptions, render_bundle};
use agent_practice::snapshot::{
    HostPracticeConfig, load_active, load_host_config, load_snapshot_version, publish,
    save_host_config,
};
use agent_practice::store::{CheckIssue, CheckNote, IssueSeverity, PracticeStore, check_repo};
use agent_practice::view::{
    EditCommitInput, apply_unified_diff, build_store_view, edit_and_commit, is_editable_store_path,
    read_head_file,
};
use agent_service::{TaskCaller, friction_is_open, practice_proposal_to_wire};
use agent_store::task_items::TaskItemFilter;
use agent_store::{Store, parse_task_id};
use agent_wire::{
    FrictionCite, PROPOSAL_ACTION_ACCEPT, PROPOSAL_ACTION_COMMENT, PROPOSAL_ACTION_DECLINE,
    PROPOSAL_ACTION_WITHDRAW, PROPOSAL_STATUS_OPEN, PracticeEditRequest, PracticeEditResponse,
    PracticeProposal, PracticeProposalAnswerRequest, PracticeProposalAnswerResponse,
    PracticeProposeRequest, PracticeProposeResponse, PracticeRubbing, PracticeView,
};
use anyhow::{Context, bail};
use serde::Serialize;

use super::bus_practice::publish_practice_changed_id;
use super::command::{ArgRule, Def, Doc};
use super::remote;
use super::root::Ctx;
use super::task_route::{
    TaskBusContext, call_task_op_as, caller_actor, clean_inline_multiline, clean_line,
    clean_multiline_indented, ensure_store_schema_for_action, is_agent_or_ai_caller,
};

// `agent practice`

pub const DOC: Doc = Doc {
    use_line: "practice",
    short: "Manage centralized agent rules, hooks, skills, roles, and profiles",
    long: r#"Practice manages the central store of standing agent rules, declarative
PreToolUse guardrails, shared skills, roles, and settings profiles across
every harness (claude, agy, aider, shell).

  status      show configured source, active revision, applied harness views, and stale agents
  check       validate the store (frontmatter, INDEX.md coverage, 20 KB budgets) and optional repo
  publish     validate the source store and publish an immutable monotonic snapshot (vN)
  sync        pull the latest published practice snapshot from the hub over the bus
  apply       plan (default) or materialize (--apply) harness rules, skills, roles, and hooks
  render      print the deterministic rendered prompt bundle for a host, harness, role, and repo
  set-source  configure this host's authoritative practice store directory
  propose     propose a change to a practice store file (stored in the hub task DB)
  proposals   list or inspect practice change proposals
  answer      accept (with patch, person-only), decline, comment on, or withdraw a proposal
  hook        evaluate PreToolUse guardrails from stdin (for interactive agy plugin hooks)"#,
    example: r#"  agent practice status
  agent practice set-source ~/practice-store
  agent practice check --repo ~/src/myrepo
  agent practice publish
  agent practice sync
  agent practice apply --apply
  agent practice render --harness claude --role reviewer
  agent practice propose rules/10-how-to-work.md --why "clarify batch rule"
  agent practice proposals"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            status_def(),
            check_def(),
            publish_def(),
            sync_def(),
            apply_def(),
            render_def(),
            set_source_def(),
            propose_def(),
            proposals_def(),
            answer_def(),
            hook_def(),
        ],
    )
}

fn data_dir_of(ctx: &Ctx) -> PathBuf {
    PathBuf::from(filepath::dir(&ctx.cfg().database_path))
}

fn resolve_source(ctx: &Ctx, flag_source: &str) -> anyhow::Result<PathBuf> {
    if !flag_source.is_empty() {
        return Ok(expand_tilde(flag_source));
    }
    let cfg = load_host_config(data_dir_of(ctx))?;
    if !cfg.source.is_empty() {
        return Ok(expand_tilde(&cfg.source));
    }
    bail!(
        "no practice store configured: pass --source <dir> or run `agent practice set-source <dir>`"
    )
}

fn expand_tilde(raw: &str) -> PathBuf {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default();
    agent_practice::expand_home(raw, &home)
}

// `agent practice status`

pub const STATUS_DOC: Doc = Doc {
    use_line: "status",
    short: "Show active practice revision, applied harness state, and stale agents",
    long: r#"Status reports the configured practice store source, active published or
cached revision, materialized harness versions, and any live local agents
running an older practice revision or CLI version. It lists the repo overlays
`apply --repo` materialized, with the version each was applied at, and flags
stale ones and ones whose directory is gone.

--host HOST asks another host's bus for its status, store host or leaf (the
`practice` op, which that host's --remote-ops must allow; a host that allows
it shares its store source directory, applied versions, repo overlay paths
and stale agent names). A host that doesn't allow `practice`, or isn't
linked, doesn't answer."#,
    example: "  agent practice status\n  agent practice status --json\n  agent practice status --host laptop-2",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct StatusArgs {
    #[arg(long = "json", help = "Print status as JSON")]
    pub json: bool,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Show another host's practice status over the bus"
    )]
    pub host: String,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn status_def() -> Def {
    leaf!(STATUS_DOC, StatusArgs, run_status)
}

fn run_status(ctx: &Ctx, args: &StatusArgs) -> anyhow::Result<()> {
    if !args.host.is_empty() {
        agent_bus::validate_host(&args.host)?;
    }
    let report = if remote::is_remote_host(ctx, &args.host) {
        remote_practice_status(ctx, &remote::canonical_host(ctx, &args.host))?
    } else {
        let stale_agents = ctx
            .service()
            .map(|svc| svc.practice_stale_agents())
            .unwrap_or_default();
        agent_service::practice_status_report(
            &data_dir_of(ctx),
            &ctx.cfg().host,
            stale_agents,
        )?
    };
    if args.json {
        return ctx.print_json(&report);
    }
    ctx.write_out(&format_practice_status(&report))
}

/// Asks `host` for its practice status over the bus. A host that doesn't
/// answer is reported as the bus error says; a host that answers with an
/// error gets a hint for the case that it predates the action, worded as a
/// possibility since the error itself isn't inspected.
fn remote_practice_status(ctx: &Ctx, host: &str) -> anyhow::Result<agent_bus::PracticeStatus> {
    remote::call_remote(ctx, host, |c| {
        c.practice_status(&agent_bus::Context::background(), host)
    })
    .map_err(|e| {
        let refused = e
            .chain()
            .any(|c| c.downcast_ref::<agent_bus::RemoteError>().is_some());
        if refused {
            e.context(format!(
                "host {host} refused practice status (if host {host}'s agent predates `practice status --host`, update it)"
            ))
        } else {
            e.context(format!("asking host {host} for its practice status"))
        }
    })
}

/// The text `agent practice status` prints for `report`.
pub(crate) fn format_practice_status(report: &agent_bus::PracticeStatus) -> String {
    let mut out = format!("Practice on {}:\n", report.host);
    if report.source.is_empty() {
        out += "  source:   (not configured)\n";
    } else {
        out += &format!("  source:   {}\n", report.source);
    }
    if report.active_ver == 0 {
        out += "  active:   none (run `agent practice publish`)\n";
    } else {
        out += &format!(
            "  active:   {} v{} ({}{})\n",
            report.store_id,
            report.active_ver,
            report.active_sha,
            if report.git_rev.is_empty() {
                String::new()
            } else {
                format!(", git {}", report.git_rev)
            }
        );
    }
    if report.applied_ver == 0 {
        out += "  applied:  none (run `agent practice apply --apply`)\n";
    } else {
        let hs: Vec<String> = report
            .harnesses
            .iter()
            .map(|(h, v)| format!("{h}=v{v}"))
            .collect();
        out += &format!(
            "  applied:  v{}{}{}\n",
            report.applied_ver,
            if hs.is_empty() {
                String::new()
            } else {
                format!(" ({})", hs.join(", "))
            },
            if report.drift { " [drift]" } else { "" }
        );
    }
    if !report.stale_agents.is_empty() {
        out += &format!("  stale agents ({}):\n", report.stale_agents.len());
        for a in &report.stale_agents {
            let mut tags = Vec::new();
            if a.practice_stale {
                if a.practice_ver == 0 {
                    tags.push("practice pre-practice".to_string());
                } else {
                    tags.push(format!("practice v{}", a.practice_ver));
                }
            }
            if a.cli_stale {
                tags.push(format!("cli {}", a.cli_version));
            }
            out += &format!("    {} ({}): {}\n", a.name, a.backend, tags.join(", "));
        }
    }
    if !report.repo_overlays.is_empty() {
        let stale = report.repo_overlays.iter().filter(|o| o.stale).count();
        let missing = report.repo_overlays.iter().filter(|o| o.missing).count();
        let mut counts = format!("{}", report.repo_overlays.len());
        if stale > 0 {
            counts += &format!(", {stale} stale");
        }
        if missing > 0 {
            counts += &format!(", {missing} gone");
        }
        out += &format!("  repo overlays ({counts}):\n");
        for o in &report.repo_overlays {
            let ver = match (o.ver_source.as_str(), o.practice_ver) {
                (_, 0) => "version unknown".to_string(),
                ("header", v) => format!("v{v} (from its header)"),
                (_, v) => format!("v{v}"),
            };
            let mut tags = String::new();
            if o.parent_missing {
                tags += " [gone: kept, the directory that held it is missing too (an unmounted volume?)]";
            } else if o.missing {
                tags += " [gone: the next apply forgets it]";
            } else if o.stale {
                tags += " [stale]";
            }
            out += &format!("    {} {ver}{tags}\n", o.root);
        }
    }
    out
}

// `agent practice check`

pub const CHECK_DOC: Doc = Doc {
    use_line: "check",
    short: "Validate the practice store and optionally audit a repository",
    long: r#"Check validates practice.toml, frontmatter, unique rule IDs, override
targets, INDEX.md coverage, and per-host always-on byte budgets (<20 KB).
With --repo, also audits a repository for AGENTS.md size, CLAUDE.md bridge,
and cross-harness skill parity. Exits 1 if any error is found."#,
    example: r#"  agent practice check
  agent practice check --source ~/practice-store
  agent practice check --repo ~/src/myrepo"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct CheckArgs {
    #[arg(
        long = "source",
        value_name = "string",
        default_value = "",
        help = "Practice store directory (defaults to configured source or active snapshot)"
    )]
    pub source: String,
    #[arg(
        long = "repo",
        value_name = "string",
        default_value = "",
        help = "Also audit this repository for AGENTS.md and skill parity"
    )]
    pub repo: String,
    #[arg(long = "json", help = "Print findings as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn check_def() -> Def {
    leaf!(CHECK_DOC, CheckArgs, run_check)
}

#[derive(Serialize)]
struct CheckReportJson {
    store_root: String,
    errors: usize,
    warnings: usize,
    issues: Vec<CheckIssue>,
    /// Budget overrides `--repo` applied (`[budgets.repo_agents_md]`).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    notes: Vec<CheckNote>,
}

fn run_check(ctx: &Ctx, args: &CheckArgs) -> anyhow::Result<()> {
    let store_root = match resolve_source(ctx, &args.source) {
        Ok(p) => p,
        Err(e) => {
            if let Some(active) = load_active(data_dir_of(ctx))? {
                active.snapshot_dir
            } else {
                return Err(e);
            }
        }
    };
    let store = PracticeStore::load(&store_root)?;
    let mut issues = store.validate();
    let mut notes = Vec::new();
    if !args.repo.is_empty() {
        let repo = expand_tilde(&args.repo);
        let found = check_repo(&repo, &store.manifest);
        issues.extend(found.issues);
        notes = found.notes;
    }

    let errors = issues
        .iter()
        .filter(|i| i.severity == IssueSeverity::Error)
        .count();
    let warnings = issues
        .iter()
        .filter(|i| i.severity == IssueSeverity::Warning)
        .count();

    if args.json {
        ctx.print_json(&CheckReportJson {
            store_root: store_root.display().to_string(),
            errors,
            warnings,
            issues,
            notes,
        })?;
    } else if issues.is_empty() {
        let mut out = format!(
            "Practice store {} is valid ({} rules, {} skills, {} roles, 0 issues).\n",
            store_root.display(),
            store.rules.len(),
            store.skills.len(),
            store.roles.len(),
        );
        for note in &notes {
            out += &format!("  [note] {}: {}\n", note.path, note.message);
        }
        ctx.write_out(&out)?;
    } else {
        let mut out = format!(
            "Practice check for {}: {} error(s), {} warning(s):\n",
            store_root.display(),
            errors,
            warnings
        );
        for issue in &issues {
            let sev = match issue.severity {
                IssueSeverity::Error => "ERROR",
                IssueSeverity::Warning => "WARN ",
            };
            out += &format!("  [{sev}] {}: {}\n", issue.path, issue.message);
        }
        for note in &notes {
            out += &format!("  [note] {}: {}\n", note.path, note.message);
        }
        ctx.write_out(&out)?;
    }

    if errors > 0 {
        bail!("practice check failed with {errors} error(s)");
    }
    Ok(())
}

// `agent practice publish`

pub const PUBLISH_DOC: Doc = Doc {
    use_line: "publish",
    short: "Validate and publish an immutable monotonic practice snapshot",
    long: r#"Publish validates the practice store, computes its deterministic SHA-256,
writes an immutable snapshot under <data dir>/practice/snapshots/vN, and
atomically swaps the current symlink. It does not rewrite ~/.claude or
~/.gemini files (use `agent practice apply --apply` for that)."#,
    example: "  agent practice publish\n  agent practice publish --source ~/practice-store",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct PublishArgs {
    #[arg(
        long = "source",
        value_name = "string",
        default_value = "",
        help = "Practice store directory (defaults to configured source)"
    )]
    pub source: String,
    #[arg(long = "force", help = "Publish a new revision even if content is unchanged")]
    pub force: bool,
    #[arg(long = "json", help = "Print publish result as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn publish_def() -> Def {
    leaf!(PUBLISH_DOC, PublishArgs, run_publish)
}

fn run_publish(ctx: &Ctx, args: &PublishArgs) -> anyhow::Result<()> {
    let source = resolve_source(ctx, &args.source)?;
    let ddir = data_dir_of(ctx);
    let outcome = publish(&source, &ddir, args.force)?;
    if outcome.changed {
        match ctx.bus_connect() {
            Ok(nc) => super::bus_practice::publish_practice_changed(
                &nc,
                &ctx.cfg().host,
                outcome.meta.practice_ver,
            ),
            Err(_) if !args.json => {
                let _ = writeln!(
                    ctx.err(),
                    "note: local bus is not running; leaves will sync when this host's bus next comes up"
                );
            }
            Err(_) => {}
        }
    }
    if args.json {
        return ctx.print_json(&outcome);
    }
    if outcome.changed {
        ctx.write_out(&format!(
            "Published {} v{} ({}, {} files, {} bytes) -> {}\n",
            outcome.meta.store_id,
            outcome.meta.practice_ver,
            outcome.meta.short_sha(),
            outcome.meta.file_count,
            outcome.meta.total_bytes,
            outcome.snapshot_dir
        ))
    } else {
        ctx.write_out(&format!(
            "Unchanged: {} is already at v{} ({}).\n",
            outcome.meta.store_id,
            outcome.meta.practice_ver,
            outcome.meta.short_sha()
        ))
    }
}

// `agent practice sync`

pub const SYNC_DOC: Doc = Doc {
    use_line: "sync",
    short: "Pull the latest published practice snapshot from a store host over the bus",
    long: r#"Sync discovers the host advertising serves/practice on the bus (or uses
--from <host>), verifies the immutable snapshot's SHA-256, monotonic version,
and schema, and installs it into this host's local read-only practice cache.
Does not rewrite harness configs (run `agent practice apply --apply` for that)."#,
    example: "  agent practice sync\n  agent practice sync --from hub\n  agent practice sync --json",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SyncArgs {
    #[arg(
        long = "from",
        value_name = "string",
        default_value = "",
        help = "Practice store host to sync from (defaults to the sole host advertising serves/practice)"
    )]
    pub from: String,
    #[arg(
        long = "switch-store",
        help = "Allow replacing the local cache with a snapshot from a different store_id"
    )]
    pub switch_store: bool,
    #[arg(long = "json", help = "Print sync result as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn sync_def() -> Def {
    leaf!(SYNC_DOC, SyncArgs, run_sync)
}

fn run_sync(ctx: &Ctx, args: &SyncArgs) -> anyhow::Result<()> {
    let ddir = data_dir_of(ctx);
    let hcfg = load_host_config(&ddir)?;
    if !hcfg.source.trim().is_empty() {
        bail!(
            "this host is configured as a practice store source ({}); run `agent practice publish` locally instead of syncing from a peer",
            hcfg.source
        );
    }
    let nc = ctx.bus_connect().context("connecting to local bus")?;
    let from = (!args.from.is_empty()).then_some(args.from.as_str());
    let outcome = super::bus_practice::sync_practice_once(
        &nc,
        &ctx.cfg().host,
        &ddir,
        from,
        args.switch_store,
        agent_bus::DEFAULT_RPC_TIMEOUT,
    )?;
    match outcome {
        None => {
            if args.json {
                ctx.print_json(&serde_json::json!({"changed": false, "active_ver": 0}))
            } else {
                ctx.write_out("Store host has no published practice snapshot yet.\n")
            }
        }
        Some(res) => {
            if args.json {
                return ctx.print_json(&res);
            }
            let short_sha = &res.content_sha256[..res.content_sha256.len().min(12)];
            if res.changed {
                ctx.write_out(&format!(
                    "Synced {} v{} ({short_sha}) from {} -> {}\n",
                    res.store_id, res.practice_ver, res.from_host, res.snapshot_dir
                ))
            } else {
                ctx.write_out(&format!(
                    "Already up to date: {} v{} ({short_sha}) from {}.\n",
                    res.store_id, res.practice_ver, res.from_host
                ))
            }
        }
    }
}

// `agent practice apply`

pub const APPLY_DOC: Doc = Doc {
    use_line: "apply",
    short: "Plan (default) or materialize harness rules, skills, roles, and hooks",
    long: r#"Apply renders the practice snapshot into harness discovery locations (Claude
Code, agy plugin, aider conventions), or — with --repo <dir> — materializes
only that git repository's git-excluded overlay and skill bridges without
touching any global harness config.

When --repo is given without --global, apply touches nothing global (nor the
host's applied version) and renders from the host's currently applied snapshot
so worktree hooks never roll onto an unapplied synced revision. Pass --global
with --repo to apply both global and repo targets from the active snapshot, or
--latest with --repo to apply only the repo from the latest active snapshot.

Dry-run by default: prints the exact planned actions and touches nothing.
Pass --apply to perform the mutations. Existing unmanaged files or skill
directories block until --adopt-existing is passed (originals are backed up
under <data dir>/practice/backups/ before replacement)."#,
    example: r#"  agent practice apply
  agent practice apply --apply
  agent practice apply --harness agy --apply
  agent practice apply --repo ~/src/myrepo --apply
  agent practice apply --repo ~/src/myrepo --global --apply"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ApplyArgs {
    #[arg(long = "apply", help = "Execute the plan on disk (default is dry-run)")]
    pub apply: bool,
    #[arg(
        long = "harness",
        value_name = "string",
        default_value = "",
        help = "Materialize only this harness: claude, agy, or aider"
    )]
    pub harness: String,
    #[arg(
        long = "repo",
        value_name = "string",
        default_value = "",
        help = "Materialize only this git repo's overlay and skill bridges (.git/info/exclude), touching nothing global"
    )]
    pub repo: String,
    #[arg(
        long = "global",
        help = "Also materialize global harness config when combined with --repo"
    )]
    pub global: bool,
    #[arg(
        long = "latest",
        help = "With --repo, render from the latest active snapshot even if not yet applied globally"
    )]
    pub latest: bool,
    #[arg(
        long = "adopt-existing",
        help = "Back up and adopt existing unmanaged files or skill directories"
    )]
    pub adopt_existing: bool,
    #[arg(
        long = "force",
        help = "Also replace conflicting foreign symlinks"
    )]
    pub force: bool,
    #[arg(long = "json", help = "Print the plan as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn apply_def() -> Def {
    leaf!(APPLY_DOC, ApplyArgs, run_apply)
}

fn run_apply(ctx: &Ctx, args: &ApplyArgs) -> anyhow::Result<()> {
    if args.latest && args.repo.is_empty() {
        bail!("--latest applies only with --repo");
    }
    if args.latest && args.global {
        bail!(
            "--latest cannot be combined with --global (`--global` always applies the latest active snapshot)"
        );
    }
    let ddir = data_dir_of(ctx);
    let Some(active) = load_active(&ddir)? else {
        bail!("no active practice snapshot: run `agent practice publish` first");
    };
    let active_ver = active.meta.practice_ver;
    let repo_dir = (!args.repo.is_empty()).then(|| expand_tilde(&args.repo));
    let repo_only = repo_dir.is_some() && !args.global;
    let snapshot = if repo_only && !args.latest {
        match load_applied_manifest_checked(&ddir)?.filter(|m| m.practice_ver > 0) {
            Some(m) => {
                let snap =
                    load_snapshot_version(&ddir, m.practice_ver, &m.content_sha256, &m.store_id)?
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "applied practice snapshot v{} is missing on disk (active is v{}); run `agent practice apply --apply` or pass `--latest`",
                                m.practice_ver,
                                active_ver
                            )
                        })?;
                if !m.store_id.is_empty() && snap.meta.store_id != m.store_id {
                    bail!(
                        "applied practice store {} v{} does not match cached snapshot store {}; run `agent practice apply --apply` or pass `--latest`",
                        m.store_id,
                        m.practice_ver,
                        snap.meta.store_id
                    );
                }
                snap
            }
            None => {
                bail!(
                    "practice store is not applied globally on this host yet (active: {} v{}); run `agent practice apply --apply` first, or pass `--latest` with `--repo` to apply only this repo from the unapplied snapshot",
                    active.meta.store_id,
                    active_ver
                );
            }
        }
    } else {
        active
    };

    let home = std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| anyhow::anyhow!("$HOME is not set"))?;
    let claude_config_dir = std::env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let bin = ctx.cfg().agent_binary.clone();
    let agent_skill_markdown = (!bin.is_empty()).then(|| agent_fleet::skill::skill_markdown(&bin));

    let harnesses = if args.harness.is_empty() {
        Vec::new()
    } else {
        vec![args.harness.clone()]
    };

    let opts = ApplyOptions {
        host: ctx.cfg().host.clone(),
        home,
        claude_config_dir,
        agent_binary: bin,
        agent_skill_markdown,
        harnesses,
        repo_dir,
        include_global: args.global,
        adopt_existing: args.adopt_existing,
        force: args.force,
    };

    let plan = if args.apply {
        let p = execute_apply(&snapshot, &ddir, &opts)?;
        ctx.publish_changed(agent_bus::CHANGED_PRACTICE, &format!("v{}", p.practice_ver));
        p
    } else {
        plan_apply(&snapshot, &ddir, &opts)?
    };

    if args.json {
        return ctx.print_json(&plan);
    }

    let verb = if args.apply { "Applied" } else { "Plan for" };
    let scope_note = if repo_only {
        if plan.practice_ver != active_ver {
            format!(", repo-only; active v{active_ver}")
        } else {
            ", repo-only".to_string()
        }
    } else {
        String::new()
    };
    let mut out = format!(
        "{verb} {} v{} (harnesses: {}{scope_note}):\n",
        plan.store_id,
        plan.practice_ver,
        if plan.harnesses.is_empty() {
            "none detected".to_string()
        } else {
            plan.harnesses.join(", ")
        }
    );
    for action in &plan.actions {
        match action {
            PlanAction::WriteFile {
                path,
                harness,
                bytes,
                create,
                backup_existing,
                ..
            } => {
                let tag = if *create {
                    "create"
                } else if *backup_existing {
                    "adopt "
                } else {
                    "update"
                };
                out += &format!("  [{tag}] ({harness}) {path} ({bytes} B)\n");
            }
            PlanAction::CreateSymlink {
                target,
                link,
                harness,
                backup_existing,
                ..
            } => {
                let tag = if *backup_existing { "adopt " } else { "link  " };
                out += &format!("  [{tag}] ({harness}) {link} -> {target}\n");
            }
            PlanAction::AddGitExclude {
                exclude_file,
                pattern,
            } => {
                out += &format!("  [ignore] {pattern} in {exclude_file}\n");
            }
            PlanAction::PruneFile { path, .. } => {
                out += &format!("  [prune]  file {path}\n");
            }
            PlanAction::PruneSymlink { path, .. } => {
                out += &format!("  [prune]  link {path}\n");
            }
            PlanAction::RemoveDir {
                path,
                harness,
                backup_existing,
            } => {
                let tag = if *backup_existing { "adopt " } else { "remove" };
                out += &format!("  [{tag}] ({harness}) remove legacy dir {path}\n");
            }
            PlanAction::Unchanged { path, harness, .. } => {
                out += &format!("  [ok]     ({harness}) {path}\n");
            }
            PlanAction::Blocked { path, reason } => {
                out += &format!("  [BLOCK]  {path}: {reason}\n");
            }
            PlanAction::ForgetRepo { repo_root } => {
                let verb = if args.apply { "forgot" } else { "forget" };
                out += &format!(
                    "  [forget] {verb} repo {repo_root}: its directory is gone (applied.json record only)\n"
                );
            }
        }
    }
    for note in &plan.notes {
        out += &format!("  [note]   {note}\n");
    }
    if !plan.backups.is_empty() {
        out += "\nBackups created before adoption:\n";
        for b in &plan.backups {
            out += &format!("  {} -> {}\n", b.original, b.backup);
        }
    }
    if !args.apply {
        if plan.has_blocked() {
            out += "\nDry-run only. Resolve the blocked path(s) listed above before re-running with --apply.\n";
        } else if plan.mutation_count() > 0 {
            out += &format!(
                "\nDry-run only ({} change(s)). Re-run with --apply to materialize.\n",
                plan.mutation_count()
            );
        } else {
            out += "\nAlready up to date.\n";
        }
    }
    ctx.write_out(&out)
}

// `agent practice render`

pub const RENDER_DOC: Doc = Doc {
    use_line: "render",
    short: "Render a deterministic prompt bundle for a host, harness, role, and repo",
    long: r#"Render prints the effective always-on rules (plus optional repo AGENTS.md
and role overlay) to stdout for inspection, cloud sessions, or custom CLIs."#,
    example: "  agent practice render --harness claude\n  agent practice render --harness markdown --role reviewer",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RenderArgs {
    #[arg(
        long = "source",
        value_name = "string",
        default_value = "",
        help = "Read directly from a store directory instead of the active snapshot"
    )]
    pub source: String,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Target host scope (defaults to this host)"
    )]
    pub host: String,
    #[arg(
        long = "harness",
        value_name = "string",
        default_value = "markdown",
        help = "Target harness: claude, agy, aider, shell, or markdown"
    )]
    pub harness: String,
    #[arg(
        long = "role",
        value_name = "string",
        default_value = "",
        help = "Include a role overlay (roles/<name>.md)"
    )]
    pub role: String,
    #[arg(
        long = "repo",
        value_name = "string",
        default_value = "",
        help = "Include this repo's AGENTS.md / CLAUDE.md"
    )]
    pub repo: String,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn render_def() -> Def {
    leaf!(RENDER_DOC, RenderArgs, run_render)
}

fn run_render(ctx: &Ctx, args: &RenderArgs) -> anyhow::Result<()> {
    let host = if args.host.is_empty() {
        ctx.cfg().host.clone()
    } else {
        args.host.clone()
    };
    let opts = RenderOptions {
        host,
        harness: args.harness.clone(),
        role: args.role.clone(),
        repo_dir: (!args.repo.is_empty()).then(|| expand_tilde(&args.repo)),
    };
    let rendered = if !args.source.is_empty() {
        let store = PracticeStore::load(expand_tilde(&args.source))?;
        render_bundle(&store, None, &opts)
    } else if let Some(active) = load_active(data_dir_of(ctx))? {
        render_bundle(&active.store, Some(&active.meta), &opts)
    } else {
        let source = resolve_source(ctx, "")?;
        let store = PracticeStore::load(&source)?;
        render_bundle(&store, None, &opts)
    };
    ctx.write_out(&rendered)
}

// `agent practice set-source`

pub const SET_SOURCE_DOC: Doc = Doc {
    use_line: "set-source <dir>",
    short: "Configure this host's authoritative practice store directory",
    long: r#"Set-source records the path to the git-backed Practice Store directory
in <data dir>/practice/config.json after verifying practice.toml loads."#,
    example: "  agent practice set-source ~/practice-store",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SetSourceArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn set_source_def() -> Def {
    leaf!(SET_SOURCE_DOC, SetSourceArgs, run_set_source)
}

fn run_set_source(ctx: &Ctx, args: &SetSourceArgs) -> anyhow::Result<()> {
    let raw = &args.args[0];
    let path = expand_tilde(raw);
    let abs = std::fs::canonicalize(&path)
        .with_context(|| format!("resolving practice store {}", path.display()))?;
    let store = PracticeStore::load(&abs)?;
    let ddir = data_dir_of(ctx);
    let mut cfg: HostPracticeConfig = load_host_config(&ddir)?;
    cfg.source = abs.to_string_lossy().into_owned();
    save_host_config(&ddir, &cfg)?;
    ctx.write_out(&format!(
        "Configured practice source {} (store_id: {}).\n",
        cfg.source, store.manifest.store_id
    ))
}

// `agent practice hook`

pub const HOOK_DOC: Doc = Doc {
    use_line: "hook",
    short: "Evaluate practice PreToolUse guardrails from stdin",
    long: r#"Hook reads a harness PreToolUse JSON payload from stdin and prints a
harness-native deny, ask, or warn payload if an enabled policy in
hooks/policies.toml matches (such as stop-by-pid). Exits 0 on allow or error so
interactive sessions are never broken by hook I/O."#,
    example: "  agent practice hook --harness agy --event PreToolUse < payload.json",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct PracticeHookArgs {
    #[arg(
        long = "harness",
        value_name = "string",
        default_value = "agy",
        help = "Harness payload format: agy or claude"
    )]
    pub harness: String,
    #[arg(
        long = "event",
        value_name = "string",
        default_value = "PreToolUse",
        help = "Hook event name (only PreToolUse is evaluated)"
    )]
    pub event: String,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn hook_def() -> Def {
    leaf!(HOOK_DOC, PracticeHookArgs, run_hook)
}

fn run_hook(ctx: &Ctx, args: &PracticeHookArgs) -> anyhow::Result<()> {
    if args.event != "PreToolUse" {
        return Ok(());
    }
    let Ok(payload) = ctx.read_stdin() else {
        return Ok(());
    };
    let ddir = data_dir_of(ctx);
    if let Some(deny) =
        agent_practice::guard::evaluate_pre_tool_use_payload(&ddir, &args.harness, &payload)
    {
        let mut out = ctx.out();
        let _ = out.write_all(&deny).and_then(|()| out.flush());
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Practice View builder + local control.sock write ops (`practice_edit`,
// `practice_propose`, `practice_proposal_answer`)
// ---------------------------------------------------------------------------

/// Configured local practice store root on this host, or `None` on leaf hosts.
pub(crate) fn configured_store_root(ctx: &Ctx) -> anyhow::Result<Option<PathBuf>> {
    let ddir = data_dir_of(ctx);
    let cfg = load_host_config(&ddir)?;
    if cfg.source.trim().is_empty() {
        return Ok(None);
    }
    Ok(Some(expand_tilde(&cfg.source)))
}

/// Builds `HostView.practice` for this host (`Slice::Practice`).
/// Returns `Ok(None)` when this host does not own a configured practice store.
/// Scrubs free-text fields via `agent_dream::scrub::redact` when serving a
/// remote peer (`!is_local_caller`) and sets `editable = is_local_caller`.
pub(crate) fn build_local_practice_view(
    ctx: &Ctx,
    store: &Store,
    is_local_caller: bool,
) -> anyhow::Result<Option<PracticeView>> {
    let Some(store_root) = configured_store_root(ctx)? else {
        return Ok(None);
    };
    let ddir = data_dir_of(ctx);
    let mut view = build_store_view(&store_root, &ddir, is_local_caller)?;

    let proposals = store.list_practice_proposals(true, 50)?;
    view.proposals_seq = store.practice_proposals_seq()?;
    view.proposals = proposals.into_iter().map(practice_proposal_to_wire).collect();

    let local_host = ctx.cfg().host.clone();
    let mut by_path: BTreeMap<String, Vec<FrictionCite>> = BTreeMap::new();
    let local_reports = store.list_task_items(&TaskItemFilter {
        kind: "report".to_string(),
        all: false,
        ..Default::default()
    })?;
    if !local_reports.is_empty() {
        let import_meta = store.list_report_import_meta().unwrap_or_default();
        let votes = store.list_report_vote_counts().unwrap_or_default();
        for r in local_reports {
            let (_, body_practice, _) = super::friction::parse_report_body(&r.body);
            let p = import_meta
                .get(&r.id)
                .and_then(|m| m.get("practice_path"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(body_practice)
                .unwrap_or("");
            if p.is_empty() {
                continue;
            }
            let seq = parse_task_id(&r.id).map(|(_, n)| n).unwrap_or(0);
            let host = if r.origin_host.is_empty() {
                local_host.clone()
            } else {
                r.origin_host
            };
            by_path.entry(p.to_string()).or_default().push(FrictionCite {
                id: seq,
                item_id: r.id.clone(),
                host,
                summary: r.title,
                status: "open".to_string(),
                votes: votes.get(&r.id).copied().unwrap_or(0),
            });
        }
    } else if let Ok(TaskReply::Items(items)) = super::task_route::call_task_op(
        ctx,
        "",
        None,
        TaskAction::List(TaskListRequest {
            kind: Some(TaskKind::Report),
            all: false,
            ..Default::default()
        }),
        None,
    ) {
        for item in items {
            let p = super::friction::report_practice_path(&item, None);
            if p.is_empty() {
                continue;
            }
            let seq = parse_task_id(&item.id).map(|(_, n)| n).unwrap_or(0);
            let host = if item.origin_host.is_empty() {
                local_host.clone()
            } else {
                item.origin_host
            };
            by_path.entry(p).or_default().push(FrictionCite {
                id: seq,
                item_id: item.id,
                host,
                summary: item.title,
                status: "open".to_string(),
                votes: 0,
            });
        }
    }
    view.rubbing = by_path
        .into_iter()
        .map(|(path, items)| PracticeRubbing {
            path,
            open: items.len() as u64,
            items,
        })
        .collect();

    if !is_local_caller {
        scrub_practice_view(&mut view);
    }
    Ok(Some(view))
}

/// Scrubs all free-text fields in `PracticeView` before crossing the bus to a
/// remote fleet peer and marks the view and every item non-editable.
fn scrub_practice_view(view: &mut PracticeView) {
    let scrub = |s: &mut String| {
        if !s.is_empty() {
            *s = agent_dream::scrub::redact(s);
        }
    };
    view.editable = false;
    for c in &mut view.unpublished {
        scrub(&mut c.by);
        scrub(&mut c.subject);
    }
    for item in &mut view.items {
        item.editable = false;
        scrub(&mut item.title);
        scrub(&mut item.summary);
        scrub(&mut item.content);
    }
    for cl in &mut view.changelog {
        scrub(&mut cl.heading);
        scrub(&mut cl.what);
        scrub(&mut cl.why);
        scrub(&mut cl.hypothesis);
        scrub(&mut cl.measure);
        scrub(&mut cl.result);
        scrub(&mut cl.body);
    }
    for prop in &mut view.proposals {
        scrub(&mut prop.what);
        scrub(&mut prop.why);
        scrub(&mut prop.patch);
        scrub(&mut prop.proposed_by);
        for note in &mut prop.notes {
            scrub(&mut note.by);
            scrub(&mut note.text);
        }
    }
    for r in &mut view.rubbing {
        for item in &mut r.items {
            scrub(&mut item.summary);
        }
    }
}

/// Verified caller identity for local practice write ops (`control.sock` peer
/// resolution or local CLI invocation). Fails closed on `Unknown`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PeerCaller {
    /// Verified local person (no agent ancestor and no agent environment markers).
    Person,
    /// Verified local agent name (from pane/cgroup/background walk or `AGENT_NAME`).
    Agent(String),
    /// Person-started AI CLI session (`CLAUDECODE` / `AI_AGENT` set with no
    /// recorded agent): allowed to propose/comment/withdraw attributed to its
    /// session label (e.g. `claude-session`), but refused on edit/accept/decline.
    AiSession(String),
    /// Fail-closed: caller identity could not be verified (walk or environ read failed).
    Unknown(String),
}

impl PeerCaller {
    pub(crate) fn from_cli(ctx: &Ctx) -> Self {
        let name = ctx.caller_agent();
        if !name.trim().is_empty() {
            return Self::Agent(name);
        }
        let actor = caller_actor(ctx);
        if !actor.trim().is_empty() {
            return Self::AiSession(actor);
        }
        if is_agent_or_ai_caller(ctx) {
            return Self::AiSession("ai-session".into());
        }
        Self::Person
    }

    pub(crate) fn require_person(&self, op: &str) -> anyhow::Result<()> {
        match self {
            Self::Person => Ok(()),
            Self::Agent(name) => bail!(
                "agent-caller: {op} is person-only (caller resolved as agent {name:?}); use `agent practice propose` instead"
            ),
            Self::AiSession(label) => bail!(
                "agent-caller: {op} is person-only (caller resolved as AI session {label:?}); use `agent practice propose` instead"
            ),
            Self::Unknown(reason) => bail!(
                "agent-caller: {op} is person-only and caller verification failed closed ({reason})"
            ),
        }
    }

    pub(crate) fn verified_agent(&self) -> anyhow::Result<&str> {
        match self {
            Self::Person => Ok(""),
            Self::Agent(name) => Ok(name.as_str()),
            Self::AiSession(label) => Ok(label.as_str()),
            Self::Unknown(reason) => bail!(
                "agent-caller: caller identity could not be verified ({reason})"
            ),
        }
    }
}

/// Matches two practice friction cites: v3 cites key on their canonical hub
/// `item_id` (since `host` carries `origin_host` rather than which host serves
/// the row); pre-v3 cites without `item_id` fall back to `(id, host)`.
fn cite_matches(a: &FrictionCite, b: &FrictionCite) -> bool {
    if !a.item_id.is_empty() && !b.item_id.is_empty() {
        a.item_id.eq_ignore_ascii_case(&b.item_id)
    } else {
        a.id == b.id && a.host.eq_ignore_ascii_case(&b.host)
    }
}

/// Folds open peer `FrictionRow`s with a non-empty `practice_path` into the
/// store host's `PracticeView.rubbing` so counts are fleet-wide.
pub(crate) fn fold_peer_rubbing(hosts: &mut [agent_manage::HostView]) {
    let Some(store_idx) = hosts.iter().position(|h| h.practice.is_some()) else {
        return;
    };
    let store_host = hosts[store_idx].host.clone();
    let mut extras: Vec<(String, FrictionCite)> = Vec::new();
    for h in hosts.iter() {
        if h.host.eq_ignore_ascii_case(&store_host) || !h.reachable {
            continue;
        }
        for f in &h.friction {
            let p = f.practice_path.trim();
            if p.is_empty() || !friction_is_open(&f.status) {
                continue;
            }
            extras.push((
                p.to_string(),
                FrictionCite {
                    id: f.id,
                    item_id: f.item_id.clone(),
                    host: h.host.clone(),
                    summary: f.summary.clone(),
                    status: f.status.clone(),
                    votes: f.votes,
                },
            ));
        }
    }
    if extras.is_empty() {
        return;
    }
    let Some(practice) = hosts[store_idx].practice.as_mut() else {
        return;
    };
    let mut by_path: BTreeMap<String, Vec<FrictionCite>> = BTreeMap::new();
    for r in std::mem::take(&mut practice.rubbing) {
        by_path.insert(r.path, r.items);
    }
    for (path, cite) in extras {
        let list = by_path.entry(path).or_default();
        if let Some(existing) = list.iter_mut().find(|c| cite_matches(c, &cite)) {
            if cite.votes > existing.votes {
                existing.votes = cite.votes;
            }
            if existing.item_id.is_empty() && !cite.item_id.is_empty() {
                existing.item_id = cite.item_id;
            }
        } else {
            list.push(cite);
        }
    }
    practice.rubbing = by_path
        .into_iter()
        .map(|(path, mut items)| {
            items.sort_by(|a, b| b.votes.cmp(&a.votes).then_with(|| b.id.cmp(&a.id)));
            PracticeRubbing {
                path,
                open: items.len() as u64,
                items,
            }
        })
        .collect();
}

/// Dispatches one proposal [`TaskAction`] either directly on a local task store
/// or via `OP_TASKS` over a live bus connection (zero `bus.sock` reconnects).
fn dispatch_proposal_action(
    ctx: &Ctx,
    store_flag: &str,
    action: TaskAction,
    caller_agent: &str,
    live_bus: Option<TaskBusContext<'_>>,
) -> anyhow::Result<TaskReply> {
    if let Some(bus) = live_bus {
        if bus.serves_tasks && store_flag.trim().is_empty() {
            let caller = TaskCaller::local(bus.own_host, caller_agent, None);
            let req = TaskRequest::new(action).with_from(caller_agent);
            return ctx.service()?.tasks(&caller, req);
        }
        let client = RpcClient::new(bus.nc.clone(), DEFAULT_RPC_TIMEOUT);
        let stores = agent_bus::task_store_hosts(bus.nc)?;
        let target = if !store_flag.trim().is_empty() {
            store_flag.trim().to_string()
        } else {
            match stores.as_slice() {
                [only] => only.clone(),
                [] => bail!("no host currently advertises serves/tasks"),
                many => bail!(
                    "more than one host advertises serves/tasks ({}): pass --store <host>",
                    many.join(", ")
                ),
            }
        };
        ensure_store_schema_for_action(
            ctx,
            &client,
            bus.bus_ctx,
            Some(&target),
            caller_agent,
            &action,
        )?;
        let req = TaskRequest::new(action).with_from(caller_agent);
        return client.call_tasks(bus.bus_ctx, Some(&target), &req);
    }
    call_task_op_as(ctx, store_flag, None, caller_agent, action, None)
}

fn append_warning(dst: &mut String, msg: String) {
    if msg.is_empty() {
        return;
    }
    if !dst.is_empty() {
        dst.push_str("; ");
    }
    dst.push_str(&msg);
}

fn configured_author_name(ctx: &Ctx) -> String {
    let ddir = data_dir_of(ctx);
    load_host_config(&ddir)
        .map(|c| c.author_name.trim().to_string())
        .unwrap_or_default()
}

fn emit_practice_changed(ctx: &Ctx, live_bus: Option<TaskBusContext<'_>>, id: &str) {
    if let Some(bus) = live_bus {
        publish_practice_changed_id(bus.nc, bus.own_host, id);
    } else {
        ctx.publish_changed(CHANGED_PRACTICE, id);
    }
}

/// Executes `OP_PRACTICE_EDIT`: validates person-only caller, store-host
/// ownership, branch/cleanliness/CAS/check, commits via `GitSource::writer`,
/// emits `changed(practice)` immediately after the commit lands, and links an
/// optional proposal as accepted (surfacing any link error as a warning rather
/// than failing a landed commit).
pub(crate) fn exec_practice_edit(
    ctx: &Ctx,
    req: &PracticeEditRequest,
    live_bus: Option<TaskBusContext<'_>>,
    caller: &PeerCaller,
) -> anyhow::Result<PracticeEditResponse> {
    caller.require_person("practice_edit")?;
    let Some(store_root) = configured_store_root(ctx)? else {
        bail!(
            "not-store-host: this host does not own the practice store; run on the store host or use practice_propose"
        );
    };
    if req.proposal < 0 {
        bail!("invalid proposal id {}: expected >= 0", req.proposal);
    }
    let mut proposed_by = String::new();
    if req.proposal > 0 {
        // Pre-verify proposal exists, is open, and matches path BEFORE committing.
        let reply = dispatch_proposal_action(
            ctx,
            "",
            TaskAction::PracticeProposalShow { id: req.proposal },
            "",
            live_bus,
        )?;
        let TaskReply::PracticeProposal(prop) = reply else {
            bail!("unexpected proposal show reply");
        };
        if prop.status != PROPOSAL_STATUS_OPEN {
            bail!(
                "practice proposal #{} is already {:?}, cannot accept",
                prop.id,
                prop.status
            );
        }
        if prop.path.trim() != req.path.trim() {
            bail!(
                "path: proposal #{} targets {:?}, not {:?}",
                prop.id,
                prop.path,
                req.path
            );
        }
        proposed_by = prop.proposed_by;
    }

    let ddir = data_dir_of(ctx);
    let mut resp = edit_and_commit(
        &store_root,
        &ddir,
        &EditCommitInput {
            path: req.path.clone(),
            content: req.content.clone(),
            why: req.why.clone(),
            base_blob: req.base_blob.clone(),
            author_name: configured_author_name(ctx),
            author_email: String::new(),
            proposed_by,
        },
    )?;

    // Emit changed(practice) immediately once the git commit has landed so
    // views never miss the new HEAD even if linking the proposal fails.
    emit_practice_changed(ctx, live_bus, "");

    if req.proposal > 0
        && let Err(e) = dispatch_proposal_action(
            ctx,
            "",
            TaskAction::PracticeProposalAnswer {
                id: req.proposal,
                answer_action: PROPOSAL_ACTION_ACCEPT.to_string(),
                note: req.why.trim().to_string(),
                commit: resp.commit.clone(),
            },
            "",
            live_bus,
        )
    {
        append_warning(
            &mut resp.warning,
            format!(
                "proposal #{} link failed after commit {} landed: {e:#}",
                req.proposal,
                &resp.commit[..resp.commit.len().min(12)]
            ),
        );
    }

    Ok(resp)
}

/// Executes `OP_PRACTICE_PROPOSE`: stores a proposal in the hub task DB.
pub(crate) fn exec_practice_propose(
    ctx: &Ctx,
    store_flag: &str,
    req: PracticeProposeRequest,
    live_bus: Option<TaskBusContext<'_>>,
    caller: &PeerCaller,
) -> anyhow::Result<PracticeProposeResponse> {
    let caller_agent = caller.verified_agent()?;
    if !is_editable_store_path(req.path.trim()) {
        bail!(
            "path: {:?} is not an editable practice store file",
            req.path.trim()
        );
    }
    let reply = dispatch_proposal_action(
        ctx,
        store_flag,
        TaskAction::PracticeProposalCreate(req),
        caller_agent,
        live_bus,
    )?;
    let TaskReply::PracticeProposal(prop) = reply else {
        bail!("unexpected practice proposal create reply: {reply:?}");
    };
    Ok(PracticeProposeResponse { id: prop.id })
}

/// Executes `OP_PRACTICE_PROPOSAL_ANSWER`: accept (with patch, local store host
/// person-only), decline, comment, or withdraw.
pub(crate) fn exec_practice_proposal_answer(
    ctx: &Ctx,
    store_flag: &str,
    req: &PracticeProposalAnswerRequest,
    live_bus: Option<TaskBusContext<'_>>,
    caller: &PeerCaller,
) -> anyhow::Result<PracticeProposalAnswerResponse> {
    if req.id < 1 {
        bail!("invalid practice proposal id {}: expected >= 1", req.id);
    }
    let action = req.action.trim();
    match action {
        PROPOSAL_ACTION_ACCEPT => {
            caller.require_person("accepting practice proposals")?;
            let Some(store_root) = configured_store_root(ctx)? else {
                bail!(
                    "not-store-host: accepting practice proposals is local-only on the practice store host"
                );
            };
            let show_reply = dispatch_proposal_action(
                ctx,
                store_flag,
                TaskAction::PracticeProposalShow { id: req.id },
                "",
                live_bus,
            )?;
            let TaskReply::PracticeProposal(prop) = show_reply else {
                bail!("unexpected proposal show reply");
            };
            if prop.status != PROPOSAL_STATUS_OPEN {
                bail!(
                    "practice proposal #{} is already {:?}, cannot accept",
                    prop.id,
                    prop.status
                );
            }
            if !is_editable_store_path(&prop.path) {
                bail!("path: {:?} is not an editable practice store file", prop.path);
            }
            if prop.patch.trim().is_empty() {
                bail!(
                    "patch: proposal #{} has no patch; edit {} with proposal={} (via the wall's Practice tab) to accept",
                    prop.id,
                    prop.path,
                    prop.id
                );
            }
            let (current_blob, orig) = read_head_file(&store_root, &prop.path)?;
            let patched = apply_unified_diff(&orig, &prop.patch)?;
            let ddir = data_dir_of(ctx);
            let edit_resp = edit_and_commit(
                &store_root,
                &ddir,
                &EditCommitInput {
                    path: prop.path.clone(),
                    content: patched,
                    why: prop.what.clone(),
                    base_blob: current_blob,
                    author_name: configured_author_name(ctx),
                    author_email: String::new(),
                    proposed_by: prop.proposed_by.clone(),
                },
            )?;
            // Emit changed(practice) immediately once the git commit has landed.
            emit_practice_changed(ctx, live_bus, "");
            let mut warning = edit_resp.warning;
            let note = if req.note.trim().is_empty() {
                prop.what.clone()
            } else {
                req.note.trim().to_string()
            };
            if let Err(e) = dispatch_proposal_action(
                ctx,
                store_flag,
                TaskAction::PracticeProposalAnswer {
                    id: req.id,
                    answer_action: PROPOSAL_ACTION_ACCEPT.to_string(),
                    note,
                    commit: edit_resp.commit.clone(),
                },
                "",
                live_bus,
            ) {
                append_warning(
                    &mut warning,
                    format!(
                        "proposal #{} link failed after commit {} landed: {e:#}",
                        req.id,
                        &edit_resp.commit[..edit_resp.commit.len().min(12)]
                    ),
                );
            }
            Ok(PracticeProposalAnswerResponse {
                commit: edit_resp.commit,
                warning,
            })
        }
        PROPOSAL_ACTION_DECLINE => {
            caller.require_person("declining practice proposals")?;
            let _ = dispatch_proposal_action(
                ctx,
                store_flag,
                TaskAction::PracticeProposalAnswer {
                    id: req.id,
                    answer_action: action.to_string(),
                    note: req.note.trim().to_string(),
                    commit: String::new(),
                },
                "",
                live_bus,
            )?;
            Ok(PracticeProposalAnswerResponse {
                commit: String::new(),
                warning: String::new(),
            })
        }
        PROPOSAL_ACTION_COMMENT | PROPOSAL_ACTION_WITHDRAW => {
            let caller_agent = caller.verified_agent()?;
            let _ = dispatch_proposal_action(
                ctx,
                store_flag,
                TaskAction::PracticeProposalAnswer {
                    id: req.id,
                    answer_action: action.to_string(),
                    note: req.note.trim().to_string(),
                    commit: String::new(),
                },
                caller_agent,
                live_bus,
            )?;
            Ok(PracticeProposalAnswerResponse {
                commit: String::new(),
                warning: String::new(),
            })
        }
        other => bail!(
            "invalid practice proposal action {other:?}: expected accept, decline, comment, or withdraw"
        ),
    }
}

// `agent practice propose`

pub const PROPOSE_DOC: Doc = Doc {
    use_line: "propose <file> --why <text> [--what <summary>] [--patch <FILE>]",
    short: "Propose a change to a practice store file",
    long: r#"Propose files a change proposal for a practice store file (stored in the
hub task database beside friction and surfaced in the wall's Practice tab).

Both agents and people may propose changes. Proposer attribution always
comes from the verified caller (agent@host, or person). Optional --patch
attaches a unified diff that a person can accept in one step."#,
    example: r#"  agent practice propose rules/10-how-to-work.md --why "clarify batch rule"
  agent practice propose rules/10-how-to-work.md --what "Clarify batch gate" --why "avoids double runs" --patch fix.diff"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ProposeArgs {
    #[arg(
        long = "why",
        value_name = "string",
        default_value = "",
        help = "Why this change is proposed (required)"
    )]
    pub why: String,
    #[arg(
        long = "what",
        value_name = "string",
        default_value = "",
        help = "One-line summary of the change (defaults to the first line of --why)"
    )]
    pub what: String,
    #[arg(
        long = "patch",
        value_name = "string",
        default_value = "",
        help = "Optional unified diff file to attach to the proposal"
    )]
    pub patch: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: auto-resolved)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the created proposal response as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn propose_def() -> Def {
    leaf!(PROPOSE_DOC, ProposeArgs, run_propose)
}

fn run_propose(ctx: &Ctx, args: &ProposeArgs) -> anyhow::Result<()> {
    let path = args.args[0].trim().to_string();
    let why = args.why.trim().to_string();
    if why.is_empty() {
        bail!("--why is required: agent practice propose <file> --why \"...\"");
    }
    let what = if args.what.trim().is_empty() {
        let first = why.lines().next().unwrap_or("").trim();
        first.chars().take(120).collect()
    } else {
        args.what.trim().to_string()
    };
    let patch = if args.patch.trim().is_empty() {
        String::new()
    } else {
        std::fs::read_to_string(args.patch.trim())
            .with_context(|| format!("reading --patch {}", args.patch))?
    };

    let req = PracticeProposeRequest {
        path: path.clone(),
        what,
        why,
        patch,
        base_blob: String::new(),
    };
    let caller = PeerCaller::from_cli(ctx);
    let resp = exec_practice_propose(ctx, &args.store, req, None, &caller)?;
    if args.json {
        return ctx.print_json(&resp);
    }
    let boundary_note = if agent_practice::view::is_boundary_path(&path) {
        " [boundary candidate]"
    } else {
        ""
    };
    ctx.write_out(&format!(
        "Filed practice proposal #{} on {}{boundary_note}.\n",
        resp.id, path
    ))
}

// `agent practice proposals`

pub const PROPOSALS_DOC: Doc = Doc {
    use_line: "proposals [--all] [--show <id>]",
    short: "List or show practice change proposals",
    long: r#"Proposals lists open practice change proposals stored in the hub task DB
(or open plus recent closed proposals with --all), or prints one proposal
in full with --show <id>."#,
    example: r#"  agent practice proposals
  agent practice proposals --all --json
  agent practice proposals --show 3"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ProposalsArgs {
    #[arg(long = "all", help = "Include recent closed proposals (up to 50)")]
    pub all: bool,
    #[arg(
        long = "show",
        value_name = "int",
        help = "Show one proposal by ID in full"
    )]
    pub show: Option<i64>,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: auto-resolved)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print proposals as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn proposals_def() -> Def {
    leaf!(PROPOSALS_DOC, ProposalsArgs, run_proposals)
}

fn run_proposals(ctx: &Ctx, args: &ProposalsArgs) -> anyhow::Result<()> {
    if let Some(id) = args.show {
        if id < 1 {
            bail!("invalid practice proposal id {id}: expected >= 1");
        }
        let reply = call_task_op_as(
            ctx,
            &args.store,
            None,
            &ctx.caller_agent(),
            TaskAction::PracticeProposalShow { id },
            None,
        )?;
        let TaskReply::PracticeProposal(prop) = reply else {
            bail!("unexpected proposal show reply: {reply:?}");
        };
        if args.json {
            return ctx.print_json(&prop);
        }
        return ctx.write_out(&format_proposal_detail(&prop));
    }

    let reply = call_task_op_as(
        ctx,
        &args.store,
        None,
        &ctx.caller_agent(),
        TaskAction::PracticeProposalList {
            include_closed: args.all,
            limit_closed: 50,
        },
        None,
    )?;
    let TaskReply::PracticeProposals(rep) = reply else {
        bail!("unexpected proposals list reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&rep.proposals);
    }
    if rep.proposals.is_empty() {
        return ctx.write_out("No practice proposals.\n");
    }
    let mut out = String::new();
    for p in &rep.proposals {
        let boundary = if p.loosens_boundary_candidate {
            " [boundary]"
        } else {
            ""
        };
        let patch_tag = if p.patch.is_empty() { "" } else { " [patch]" };
        let commit_tag = if p.commit.is_empty() {
            String::new()
        } else {
            let short = clean_line(&p.commit);
            format!(" ({})", &short[..short.len().min(12)])
        };
        out.push_str(&format!(
            "#{} [{}] {} — {} (by {}){boundary}{patch_tag}{commit_tag}\n",
            p.id,
            clean_line(&p.status),
            clean_line(&p.path),
            clean_line(&p.what),
            clean_line(&p.proposed_by),
        ));
    }
    ctx.write_out(&out)
}

fn format_proposal_detail(p: &PracticeProposal) -> String {
    let mut out = format!(
        "#{} [{}] {}\n",
        p.id,
        clean_line(&p.status),
        clean_line(&p.path)
    );
    out.push_str(&format!("  what: {}\n", clean_line(&p.what)));
    out.push_str(&format!(
        "  why:  {}\n",
        clean_inline_multiline(&p.why, "        ")
    ));
    out.push_str(&format!(
        "  by:   {} at {}\n",
        clean_line(&p.proposed_by),
        clean_line(&p.created_at)
    ));
    if p.loosens_boundary_candidate {
        out.push_str("  flag: loosens_boundary_candidate\n");
    }
    if !p.base_blob.is_empty() {
        out.push_str(&format!("  base: {}\n", clean_line(&p.base_blob)));
    }
    if !p.commit.is_empty() {
        out.push_str(&format!("  commit: {}\n", clean_line(&p.commit)));
    }
    if !p.patch.is_empty() {
        out.push_str("\nPatch:\n");
        out.push_str(&clean_multiline_indented(&p.patch, "  "));
        out.push('\n');
    }
    if !p.notes.is_empty() {
        out.push_str("\nNotes:\n");
        for n in &p.notes {
            out.push_str(&format!(
                "  - [{}] {} ({}): {}\n",
                clean_line(&n.kind),
                clean_line(&n.by),
                clean_line(&n.at),
                clean_inline_multiline(&n.text, "    "),
            ));
        }
    }
    out
}

// `agent practice answer`

pub const ANSWER_DOC: Doc = Doc {
    use_line: "answer <id> <accept|decline|comment|withdraw> [--note <text>]",
    short: "Answer a practice change proposal (accept, decline, comment, or withdraw)",
    long: r#"Answer records a decision or comment on a practice proposal:
  accept    apply the proposal's patch and commit on the practice store host (person-only)
  decline   mark the proposal declined with an optional --note (person-only)
  comment   add a note to the proposal (requires --note)
  withdraw  withdraw an open proposal (proposer or person)"#,
    example: r#"  agent practice answer 3 accept --note "looks good"
  agent practice answer 3 decline --note "too broad"
  agent practice answer 3 comment --note "what about laptop?"
  agent practice answer 3 withdraw --note "superseded""#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct AnswerArgs {
    #[arg(
        long = "note",
        value_name = "string",
        default_value = "",
        help = "Optional note for accept/decline/withdraw; required for comment"
    )]
    pub note: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: auto-resolved)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print the answer response as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn answer_def() -> Def {
    leaf!(ANSWER_DOC, AnswerArgs, run_answer)
}

fn run_answer(ctx: &Ctx, args: &AnswerArgs) -> anyhow::Result<()> {
    let id: i64 = args.args[0]
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid proposal id {:?}", args.args[0]))?;
    let action = args.args[1].trim().to_string();
    let caller = PeerCaller::from_cli(ctx);
    let req = PracticeProposalAnswerRequest {
        id,
        action: action.clone(),
        note: args.note.clone(),
    };
    let resp = exec_practice_proposal_answer(ctx, &args.store, &req, None, &caller)?;
    if args.json {
        return ctx.print_json(&resp);
    }
    let mut out = if !resp.commit.is_empty() {
        format!(
            "Accepted practice proposal #{id} (committed {}).\n",
            &resp.commit[..resp.commit.len().min(12)]
        )
    } else {
        format!("Recorded {action} on practice proposal #{id}.\n")
    };
    if !resp.warning.is_empty() {
        out.push_str(&format!("warning: {}\n", clean_line(&resp.warning)));
    }
    ctx.write_out(&out)
}

#[cfg(test)]
#[path = "practice_ops_test.rs"]
mod practice_ops_test;
