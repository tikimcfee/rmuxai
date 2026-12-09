//! `agent practice` — central practice store inspection, validation,
//! monotonic snapshot publishing, git-safe harness materialization, prompt
//! rendering, and standalone `PreToolUse` hook evaluation.

use std::io::Write as _;
use std::path::PathBuf;

use agent_base::gostd::filepath;
use agent_practice::materialize::{
    ApplyOptions, PlanAction, execute_apply, load_applied_manifest, load_applied_manifest_checked,
    plan_apply,
};
use agent_practice::render::{RenderOptions, render_bundle};
use agent_practice::snapshot::{
    HostPracticeConfig, load_active, load_host_config, load_snapshot_version, publish,
    save_host_config,
};
use agent_practice::store::{CheckIssue, IssueSeverity, PracticeStore, check_repo};
use anyhow::{Context, bail};
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;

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
  hook        evaluate PreToolUse guardrails from stdin (for interactive agy plugin hooks)"#,
    example: r#"  agent practice status
  agent practice set-source ~/practice-store
  agent practice check --repo ~/src/myrepo
  agent practice publish
  agent practice sync
  agent practice apply --apply
  agent practice render --harness claude --role reviewer"#,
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
running an older practice revision or CLI version."#,
    example: "  agent practice status\n  agent practice status --json",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct StatusArgs {
    #[arg(long = "json", help = "Print status as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn status_def() -> Def {
    leaf!(STATUS_DOC, StatusArgs, run_status)
}

#[derive(Serialize)]
struct StaleAgentOut {
    name: String,
    backend: String,
    practice_ver: u64,
    practice_stale: bool,
    cli_version: String,
    cli_stale: bool,
}

#[derive(Serialize)]
struct PracticeStatusJson {
    host: String,
    source: String,
    store_id: String,
    active_ver: u64,
    active_sha: String,
    git_rev: String,
    applied_ver: u64,
    drift: bool,
    harnesses: std::collections::BTreeMap<String, u64>,
    stale_agents: Vec<StaleAgentOut>,
}

fn run_status(ctx: &Ctx, args: &StatusArgs) -> anyhow::Result<()> {
    let ddir = data_dir_of(ctx);
    let hcfg = load_host_config(&ddir)?;
    let active = load_active(&ddir)?;
    let applied = load_applied_manifest(&ddir);

    let active_ver = active.as_ref().map_or(0, |a| a.meta.practice_ver);
    let applied_ver = applied.as_ref().map_or(0, |m| m.practice_ver);
    let drift = active_ver > 0 && applied_ver != active_ver;

    let mut stale_agents = Vec::new();
    if let Ok(svc) = ctx.service()
        && let Ok(store) = ctx.store()
        && let Ok(agents) = store.list_agents()
    {
        for a in agents {
            let is_ended = svc
                .status_info(&a.name)
                .ok()
                .is_some_and(|i| i.status == agent_service::AGENT_STATUS_ENDED);
            let st = svc.agent_staleness(&a, is_ended);
            if st.practice_stale || st.cli_stale {
                stale_agents.push(StaleAgentOut {
                    name: a.name,
                    backend: a.backend,
                    practice_ver: st.practice_ver,
                    practice_stale: st.practice_stale,
                    cli_version: st.cli_version,
                    cli_stale: st.cli_stale,
                });
            }
        }
    }

    let report = PracticeStatusJson {
        host: ctx.cfg().host.clone(),
        source: hcfg.source,
        store_id: active
            .as_ref()
            .map_or_else(String::new, |a| a.meta.store_id.clone()),
        active_ver,
        active_sha: active
            .as_ref()
            .map_or_else(String::new, |a| a.meta.short_sha().to_string()),
        git_rev: active
            .as_ref()
            .map_or_else(String::new, |a| a.meta.git_rev.clone()),
        applied_ver,
        drift,
        harnesses: applied.map(|m| m.harnesses).unwrap_or_default(),
        stale_agents,
    };

    if args.json {
        return ctx.print_json(&report);
    }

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
    ctx.write_out(&out)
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
    if !args.repo.is_empty() {
        let repo = expand_tilde(&args.repo);
        issues.extend(check_repo(
            &repo,
            store.manifest.budgets.max_repo_agents_md_bytes,
        ));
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
        })?;
    } else if issues.is_empty() {
        ctx.write_out(&format!(
            "Practice store {} is valid ({} rules, {} skills, {} roles, 0 issues).\n",
            store_root.display(),
            store.rules.len(),
            store.skills.len(),
            store.roles.len(),
        ))?;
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
        }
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
