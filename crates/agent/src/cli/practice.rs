//! `agent practice` — central practice store inspection, validation,
//! monotonic snapshot publishing, git-safe harness materialization, and prompt
//! rendering.

use std::path::PathBuf;

use agent_base::gostd::filepath;
use agent_practice::materialize::{ApplyChange, ApplyOptions, apply};
use agent_practice::render::{RenderOptions, render_bundle};
use agent_practice::snapshot::{
    HostPracticeConfig, collect_store_files, load_active, load_host_config, publish,
    save_host_config,
};
use agent_practice::store::{CheckIssue, CheckNote, IssueSeverity, PracticeStore, check_repo};
use anyhow::{Context, bail};
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::remote;
use super::root::Ctx;

// `agent practice`

pub const DOC: Doc = Doc {
    use_line: "practice",
    short: "Manage centralized agent rules, skills, and roles",
    long: r#"Practice manages the central store of standing agent rules, shared skills,
and roles across every harness (claude, agy, aider, shell).

  status      show configured source, active revision, applied harness views, and stale agents
  check       validate the store (frontmatter, 20 KB budgets) and optional repo
  publish     validate the source store and publish an immutable monotonic snapshot (vN)
  sync        pull the latest published practice snapshot from the hub over the bus
  apply       unpack the active snapshot into installed harnesses (Claude, agy, aider)
  render      print the deterministic rendered prompt bundle for a host, harness, role, and repo
  set-source  configure this host's authoritative practice store directory"#,
    example: r#"  agent practice status
  agent practice set-source ~/practice-store
  agent practice check --repo ~/src/myrepo
  agent practice publish
  agent practice sync
  agent practice apply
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
running an older practice revision or CLI version.

--host HOST asks another host's bus for its status, store host or leaf (the
`practice` op, which that host's --remote-ops must allow; a host that allows
it shares its store source directory, applied versions, and stale agent
names). A host that doesn't allow `practice`, or isn't linked, doesn't answer."#,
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
        let home = std::env::var_os("HOME")
            .filter(|h| !h.is_empty())
            .map(PathBuf::from);
        let claude_config_dir = std::env::var_os("CLAUDE_CONFIG_DIR")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let disk_env = home
            .as_deref()
            .map(|h| (h, claude_config_dir.as_deref()));
        agent_service::practice_status_report(
            &data_dir_of(ctx),
            &ctx.cfg().host,
            stale_agents,
            disk_env,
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
        out += "  applied:  none (run `agent practice apply`)\n";
    } else {
        let hs: Vec<String> = report
            .harnesses
            .iter()
            .map(|(h, v)| {
                if *v == 0 {
                    format!("{h}=none")
                } else {
                    format!("{h}=v{v}")
                }
            })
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
    out
}

// `agent practice check`

pub const CHECK_DOC: Doc = Doc {
    use_line: "check",
    short: "Validate the practice store and optionally audit a repository",
    long: r#"Check validates practice.toml, store file hygiene (no symlinks),
frontmatter, unique rule IDs, override targets, and per-host always-on byte
budgets (<20 KB). With --repo, also audits a repository for AGENTS.md size,
CLAUDE.md bridge, and cross-harness skill parity. Exits 1 if any error is found."#,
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
    collect_store_files(&store_root)?;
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
~/.gemini files (use `agent practice apply` for that)."#,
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
Does not rewrite harness configs (run `agent practice apply` for that)."#,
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
    short: "Unpack the active practice snapshot into installed harnesses",
    long: r#"Apply unpacks the active practice snapshot into every detected harness on
this host (Claude Code, agy plugin, aider conventions).

Refuses to overwrite existing unmanaged files unless --force is passed
(which backs up originals under <data dir>/practice/backups/ first).
Pass --dry-run to preview changes without touching disk."#,
    example: r#"  agent practice apply
  agent practice apply --dry-run
  agent practice apply --force"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ApplyArgs {
    #[arg(long = "dry-run", help = "Preview changes without modifying disk")]
    pub dry_run: bool,
    #[arg(
        long = "force",
        help = "Back up and replace conflicting unmanaged files, directories, or symlinks"
    )]
    pub force: bool,
    #[arg(long = "json", help = "Print the apply outcome as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn apply_def() -> Def {
    leaf!(APPLY_DOC, ApplyArgs, run_apply)
}

fn run_apply(ctx: &Ctx, args: &ApplyArgs) -> anyhow::Result<()> {
    let ddir = data_dir_of(ctx);
    let Some(snapshot) = load_active(&ddir)? else {
        bail!("no active practice snapshot: run `agent practice publish` first");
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

    let opts = ApplyOptions {
        host: ctx.cfg().host.clone(),
        home,
        claude_config_dir,
        agent_skill_markdown,
        force: args.force,
        dry_run: args.dry_run,
    };

    let outcome = apply(&snapshot, &ddir, &opts)?;
    if !args.dry_run && !outcome.harnesses.is_empty() {
        ctx.publish_changed(
            agent_bus::CHANGED_PRACTICE,
            &format!("v{}", outcome.practice_ver),
        );
    }

    if args.json {
        return ctx.print_json(&outcome);
    }

    if !args.dry_run && outcome.harnesses.is_empty() {
        return ctx.write_out(&format!(
            "No supported harnesses detected for {} v{}; nothing applied.\n",
            outcome.store_id, outcome.practice_ver
        ));
    }

    let verb = if args.dry_run { "Plan for" } else { "Applied" };
    let mut out = format!(
        "{verb} {} v{} (harnesses: {}):\n",
        outcome.store_id,
        outcome.practice_ver,
        if outcome.harnesses.is_empty() {
            "none detected".to_string()
        } else {
            outcome.harnesses.join(", ")
        }
    );
    for change in &outcome.changes {
        match change {
            ApplyChange::Write {
                path,
                harness,
                bytes,
                backup,
            } => {
                out += &format!("  [write]  ({harness}) {path} ({bytes} B)\n");
                if let Some(b) = backup {
                    out += &format!("           backup -> {b}\n");
                }
            }
            ApplyChange::Link {
                link,
                target,
                harness,
                backup,
            } => {
                out += &format!("  [link]   ({harness}) {link} -> {target}\n");
                if let Some(b) = backup {
                    out += &format!("           backup -> {b}\n");
                }
            }
            ApplyChange::Remove { path, harness } => {
                out += &format!("  [remove] ({harness}) {path}\n");
            }
            ApplyChange::Unchanged { path, harness } => {
                out += &format!("  [ok]     ({harness}) {path}\n");
            }
        }
    }
    for conflict in &outcome.conflicts {
        out += &format!("  [BLOCK]  {conflict}\n");
    }
    if args.dry_run {
        if !outcome.conflicts.is_empty() {
            out += "\nDry-run only. Resolve the blocked path(s) above or pass --force.\n";
        } else if outcome.mutation_count() > 0 {
            out += &format!(
                "\nDry-run only ({} change(s)). Re-run without --dry-run to apply.\n",
                outcome.mutation_count()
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
