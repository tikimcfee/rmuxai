//! `agent practice` — central practice store inspection, validation,
//! monotonic snapshot publishing, git-safe harness materialization, and prompt
//! rendering.

use std::collections::BTreeSet;
use std::path::PathBuf;

use agent_base::gostd::filepath;
use agent_bus::{
    FleetPracticeApplyReport, PracticeApplyChange, PracticeApplyRequest, PracticeApplyResponse,
};
use agent_practice::cli_lint::{CliCommandSpec, lint_store_cli_refs};
use agent_practice::materialize::{ApplyChange, ApplyOptions, ApplyOutcome, apply};
use agent_practice::render::{RenderOptions, render_bundle};
use agent_practice::snapshot::{
    HostPracticeConfig, collect_store_files, load_active, load_host_config, publish,
    save_host_config,
};
use agent_practice::store::{
    CheckIssue, DocsClaimCategory, DocsClaimFinding, DocsClaimsReport, IssueSeverity,
    PracticeCheckReport, PracticeStore, check_repo_with_start_here, check_start_here_file,
    start_here_path_for_repo,
};
use anyhow::{Context, bail};

use super::command::{ArgRule, Def, Doc};
use super::remote;
use super::root::Ctx;

// `agent practice`

pub const DOC: Doc = Doc {
    use_line: "practice",
    short: "Manage centralized agent rules, skills, and roles",
    long: r#"Practice manages the central store of standing agent rules, shared skills,
and roles across every harness (claude, agy, shell).

  status      show configured source, active revision, applied harness views, and stale agents
  check       validate the store (frontmatter, 20 KB budgets) and optional repos/docs
  publish     validate the source store and publish an immutable monotonic snapshot (vN)
  sync        pull the latest published practice snapshot from the hub over the bus
  apply       unpack the active snapshot into installed harnesses (locally or across hosts)
  render      print the deterministic rendered prompt bundle for a host, harness, role, and repo
  set-source  configure this host's authoritative practice store directory"#,
    example: r#"  agent practice status
  agent practice set-source ~/practice-store
  agent practice check --repo ~/src/myrepo
  agent practice check --all-repos --docs --json
  agent practice publish
  agent practice sync
  agent practice apply
  agent practice apply --fleet --dry-run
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
    short: "Validate the practice store and optionally audit repositories and docs",
    long: r#"Check validates practice.toml, store file hygiene (no symlinks),
frontmatter, unique rule IDs, override targets, referenced `agent` CLI
commands/flags, and per-host always-on byte budgets (<20 KB).

With --repo, also audits one repository for AGENTS.md size, CLAUDE.md
`@AGENTS.md` bridge, cross-harness skill parity, and its project `start_here.md`
against `max_start_here_bytes`.

With --all-repos, sweeps every registered/known repository on this host (task
store registered sources and dream scope projects) plus this machine's
`start_here.md`. Pass --docs to also run `agent-dream::claims` stale reference
checks across the audited repositories and memory files. Exits 1 if any error
is found."#,
    example: r#"  agent practice check
  agent practice check --source ~/practice-store
  agent practice check --repo ~/src/myrepo
  agent practice check --all-repos --docs --json"#,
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
        help = "Also audit this repository for AGENTS.md, CLAUDE.md bridge, skill parity, and start_here.md"
    )]
    pub repo: String,
    #[arg(
        long = "all-repos",
        help = "Sweep all registered/known repos on this host (task sources + dream scope) and machine start_here.md"
    )]
    pub all_repos: bool,
    #[arg(
        long = "docs",
        help = "Also run agent-dream::claims stale reference checks on audited repos and memory"
    )]
    pub docs: bool,
    #[arg(long = "json", help = "Print findings as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn check_def() -> Def {
    leaf!(CHECK_DOC, CheckArgs, run_check)
}

/// Discovers registered/known local repositories on this host (task store
/// registered sources + dream scope projects), deduplicated by canonical path.
fn discover_known_repos(ctx: &Ctx) -> Vec<PathBuf> {
    let mut seen: BTreeSet<PathBuf> = BTreeSet::new();
    let mut push_dir = |raw: &str| {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return;
        }
        let expanded = expand_tilde(trimmed);
        if expanded.is_dir() {
            let canon = std::fs::canonicalize(&expanded).unwrap_or(expanded);
            seen.insert(canon);
        }
    };

    if let Ok(store) = ctx.store()
        && let Ok(Some(sources)) = store.get_task_sources()
    {
        for dir in sources.values() {
            push_dir(dir);
        }
    }
    if let Ok(scope_dirs) = super::dream::read_scope(ctx) {
        for dir in scope_dirs {
            push_dir(&dir);
        }
    }
    seen.into_iter().collect()
}

fn leads_to_docs_report(
    leads: &agent_dream::claims::Leads,
) -> (DocsClaimsReport, Vec<CheckIssue>) {
    let mut findings = Vec::new();
    let mut issues = Vec::new();

    for a in &leads.agents {
        let msg = format!(
            "stale doc ref: departed agent {:?} mentioned {} time(s)",
            a.agent, a.mentions
        );
        findings.push(DocsClaimFinding {
            category: DocsClaimCategory::Agent,
            path: a.path.clone(),
            line: a.line,
            message: msg.clone(),
        });
        issues.push(CheckIssue {
            severity: IssueSeverity::Warning,
            path: format!("{}:{}", a.path, a.line),
            message: msg,
        });
    }
    for b in &leads.builds {
        let msg = format!(
            "stale doc ref: build id {:?} superseded by {:?} ({}:{})",
            b.claimed, b.repo_token, b.repo_path, b.repo_line
        );
        findings.push(DocsClaimFinding {
            category: DocsClaimCategory::Build,
            path: b.path.clone(),
            line: b.line,
            message: msg.clone(),
        });
        issues.push(CheckIssue {
            severity: IssueSeverity::Warning,
            path: format!("{}:{}", b.path, b.line),
            message: msg,
        });
    }
    for r in &leads.retired {
        let msg = format!(
            "stale doc ref: retired name {:?} -> {:?} ({} hit(s) in {})",
            r.from, r.to, r.count, r.target_kind
        );
        findings.push(DocsClaimFinding {
            category: DocsClaimCategory::Retired,
            path: r.target.clone(),
            line: 0,
            message: msg.clone(),
        });
        issues.push(CheckIssue {
            severity: IssueSeverity::Warning,
            path: r.target.clone(),
            message: msg,
        });
    }
    for u in &leads.units {
        let msg = format!(
            "stale doc ref: systemd user unit {:?} not installed",
            u.unit
        );
        findings.push(DocsClaimFinding {
            category: DocsClaimCategory::Unit,
            path: u.path.clone(),
            line: u.line,
            message: msg.clone(),
        });
        issues.push(CheckIssue {
            severity: IssueSeverity::Warning,
            path: format!("{}:{}", u.path, u.line),
            message: msg,
        });
    }
    for p in &leads.paths {
        let msg = format!(
            "stale doc ref: referenced path {:?} does not exist on disk",
            p.claimed
        );
        findings.push(DocsClaimFinding {
            category: DocsClaimCategory::Path,
            path: p.path.clone(),
            line: p.line,
            message: msg.clone(),
        });
        issues.push(CheckIssue {
            severity: IssueSeverity::Warning,
            path: format!("{}:{}", p.path, p.line),
            message: msg,
        });
    }

    let report = DocsClaimsReport {
        total: findings.len(),
        findings,
        notes: leads.notes.clone(),
    };
    (report, issues)
}

/// Builds the live [`CliCommandSpec`] tree directly from the compiled
/// [`super::root::root_def`] + clap definitions (`<1 ms`, zero subprocesses).
pub(crate) fn agent_cli_spec() -> CliCommandSpec {
    use clap::Args as _;

    // Compute the persistent global flags (`Globals` + `-h`/`--help`) so
    // root-only flags (`--version`, `--json`) stay scoped to root `agent`.
    let globals_cmd = super::flags::go_syntax(
        super::root::Globals::augment_args(clap::Command::new("globals")).arg(
            clap::Arg::new("help")
                .short('h')
                .long("help")
                .action(clap::ArgAction::SetTrue),
        ),
    );
    let mut global_flags = BTreeSet::new();
    for arg in globals_cmd.get_arguments().filter(|a| !a.is_positional()) {
        if let Some(long) = arg.get_long() {
            global_flags.insert(format!("--{long}"));
        }
        if let Some(aliases) = arg.get_all_aliases() {
            for alias in aliases {
                global_flags.insert(format!("--{alias}"));
            }
        }
        if let Some(short) = arg.get_short() {
            global_flags.insert(format!("-{short}"));
        }
        if let Some(short_aliases) = arg.get_all_short_aliases() {
            for alias in short_aliases {
                global_flags.insert(format!("-{alias}"));
            }
        }
    }

    fn build(def: &Def, is_root: bool, global_flags: &BTreeSet<String>) -> CliCommandSpec {
        let parser = def.clap_command();
        let mut long_flags = BTreeSet::new();
        let mut short_flags = BTreeSet::new();
        let mut value_flags = BTreeSet::new();
        let mut non_inherited_flags = BTreeSet::new();
        let mut passthrough_after_positional = parser.is_allow_external_subcommands_set();

        for arg in parser.get_arguments() {
            if arg.is_positional() {
                if arg.is_trailing_var_arg_set() {
                    passthrough_after_positional = true;
                }
                continue;
            }
            let takes_value = !super::flags::is_bool(arg);
            if let Some(long) = arg.get_long() {
                let flag = format!("--{long}");
                if is_root && !global_flags.contains(&flag) {
                    non_inherited_flags.insert(flag.clone());
                }
                if takes_value {
                    value_flags.insert(flag.clone());
                }
                long_flags.insert(flag);
            }
            if let Some(aliases) = arg.get_all_aliases() {
                for alias in aliases {
                    let flag = format!("--{alias}");
                    if is_root && !global_flags.contains(&flag) {
                        non_inherited_flags.insert(flag.clone());
                    }
                    if takes_value {
                        value_flags.insert(flag.clone());
                    }
                    long_flags.insert(flag);
                }
            }
            if let Some(short) = arg.get_short() {
                let flag = format!("-{short}");
                if is_root && !global_flags.contains(&flag) {
                    non_inherited_flags.insert(flag.clone());
                }
                if takes_value {
                    value_flags.insert(flag.clone());
                }
                short_flags.insert(flag);
            }
            if let Some(short_aliases) = arg.get_all_short_aliases() {
                for alias in short_aliases {
                    let flag = format!("-{alias}");
                    if is_root && !global_flags.contains(&flag) {
                        non_inherited_flags.insert(flag.clone());
                    }
                    if takes_value {
                        value_flags.insert(flag.clone());
                    }
                    short_flags.insert(flag);
                }
            }
        }

        let subcommands = def
            .subs
            .iter()
            .map(|sub| build(sub, false, global_flags))
            .collect();

        CliCommandSpec {
            name: def.name().to_string(),
            aliases: def.doc.aliases.iter().map(|s| (*s).to_string()).collect(),
            long_flags,
            short_flags,
            subcommands,
            value_flags,
            passthrough_after_positional,
            non_inherited_flags,
        }
    }

    build(&super::root::root_def(), true, &global_flags)
}

fn run_check(ctx: &Ctx, args: &CheckArgs) -> anyhow::Result<()> {
    if args.all_repos && !args.repo.is_empty() {
        bail!("pass either --repo <dir> or --all-repos, not both");
    }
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
    issues.extend(lint_store_cli_refs(&store, &agent_cli_spec()));
    let mut notes = Vec::new();
    let mut repos_to_check: Vec<PathBuf> = Vec::new();

    if !args.repo.is_empty() {
        repos_to_check.push(expand_tilde(&args.repo));
    } else if args.all_repos {
        repos_to_check = discover_known_repos(ctx);
    }

    let claude_projects = agent_dream::start_here::projects_dir(
        ctx.cfg().claude_projects_dir.as_deref(),
        &super::root::getenv("CLAUDE_CONFIG_DIR"),
        &super::root::getenv("HOME"),
    )
    .map(PathBuf::from);

    let mut repos_checked = Vec::with_capacity(repos_to_check.len());
    for repo in &repos_to_check {
        let canon = std::fs::canonicalize(repo).unwrap_or_else(|_| repo.clone());
        repos_checked.push(canon.display().to_string());
        let start_here_path = claude_projects
            .as_deref()
            .map(|cp| start_here_path_for_repo(cp, &canon));
        let found = check_repo_with_start_here(repo, &store.manifest, start_here_path.as_deref());
        issues.extend(found.issues);
        notes.extend(found.notes);
    }

    if args.all_repos {
        let machine_start_here = data_dir_of(ctx)
            .join("memory")
            .join(agent_dream::start_here::FILE);
        if let Some(issue) = check_start_here_file(
            &machine_start_here,
            store.manifest.budgets.max_start_here_bytes,
        ) {
            issues.push(issue);
        }
    }

    let docs_claims = if args.docs {
        let projects: Vec<String> = if !repos_checked.is_empty() {
            repos_checked.clone()
        } else {
            discover_known_repos(ctx)
                .into_iter()
                .map(|p| p.display().to_string())
                .collect()
        };
        let include_global = args.all_repos || args.repo.is_empty();
        let items = super::dream_claims::collect_standalone_items(ctx, &projects, include_global);
        let leads = super::dream_claims::check(ctx, &items, &projects);
        let (claims_report, claim_issues) = leads_to_docs_report(&leads);
        issues.extend(claim_issues);
        Some(claims_report)
    } else {
        None
    };

    let errors = issues
        .iter()
        .filter(|i| i.severity == IssueSeverity::Error)
        .count();
    let warnings = issues
        .iter()
        .filter(|i| i.severity == IssueSeverity::Warning)
        .count();

    let report = PracticeCheckReport {
        store_root: store_root.display().to_string(),
        errors,
        warnings,
        repos_checked,
        issues,
        notes,
        docs_claims,
    };

    if args.json {
        ctx.print_json(&report)?;
    } else if report.issues.is_empty() {
        let repos_part = if report.repos_checked.is_empty() {
            String::new()
        } else {
            format!(", {} repo(s) audited", report.repos_checked.len())
        };
        let mut out = format!(
            "Practice store {} is valid ({} rules, {} skills, {} roles{repos_part}, 0 issues).\n",
            report.store_root,
            store.rules.len(),
            store.skills.len(),
            store.roles.len(),
        );
        for note in &report.notes {
            out += &format!("  [note] {}: {}\n", note.path, note.message);
        }
        ctx.write_out(&out)?;
    } else {
        let mut out = format!(
            "Practice check for {}: {} error(s), {} warning(s):\n",
            report.store_root, report.errors, report.warnings
        );
        for issue in &report.issues {
            let sev = match issue.severity {
                IssueSeverity::Error => "ERROR",
                IssueSeverity::Warning => "WARN ",
            };
            out += &format!("  [{sev}] {}: {}\n", issue.path, issue.message);
        }
        for note in &report.notes {
            out += &format!("  [note] {}: {}\n", note.path, note.message);
        }
        ctx.write_out(&out)?;
    }

    if report.errors > 0 {
        bail!("practice check failed with {} error(s)", report.errors);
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
                ctx.print_json(&super::bus_practice::PracticeSyncOutcome {
                    from_host: String::new(),
                    store_id: String::new(),
                    practice_ver: 0,
                    content_sha256: String::new(),
                    changed: false,
                    snapshot_dir: String::new(),
                })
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
this host (Claude Code, agy plugin).

Refuses to overwrite existing unmanaged files unless --force is passed
(local-only; backs up originals under <data dir>/practice/backups/ first).
Pass --dry-run to preview changes without touching disk (exits 1 if unmanaged
conflicts are found).

Use --host <H> to materialize an already-synced snapshot on another host over
the agent bus (`practice` op) without SSH, or --fleet to apply across this
host and every trusted peer concurrently. Remote apply is non-destructive and
refuses --force."#,
    example: r#"  agent practice apply
  agent practice apply --dry-run
  agent practice apply --force
  agent practice apply --host laptop-2
  agent practice apply --fleet --dry-run --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ApplyArgs {
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Apply the synced practice snapshot on another host over the bus"
    )]
    pub host: String,
    #[arg(
        long = "fleet",
        help = "Apply the active practice snapshot on this host and every trusted peer"
    )]
    pub fleet: bool,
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

fn wire_apply_change(c: ApplyChange) -> PracticeApplyChange {
    match c {
        ApplyChange::Write {
            path,
            harness,
            bytes,
            backup,
        } => PracticeApplyChange::Write {
            path,
            harness,
            bytes,
            backup,
        },
        ApplyChange::Link {
            link,
            target,
            harness,
            backup,
        } => PracticeApplyChange::Link {
            link,
            target,
            harness,
            backup,
        },
        ApplyChange::Remove { path, harness } => PracticeApplyChange::Remove { path, harness },
        ApplyChange::Unchanged { path, harness } => {
            PracticeApplyChange::Unchanged { path, harness }
        }
    }
}

fn wire_apply_response(host: String, outcome: ApplyOutcome) -> PracticeApplyResponse {
    PracticeApplyResponse {
        host,
        store_id: outcome.store_id,
        practice_ver: outcome.practice_ver,
        content_sha256: outcome.content_sha256,
        dry_run: outcome.dry_run,
        harnesses: outcome.harnesses,
        changes: outcome.changes.into_iter().map(wire_apply_change).collect(),
        conflicts: outcome.conflicts,
        error: String::new(),
    }
}

/// Applies this host's active practice snapshot into detected harnesses and
/// returns the typed [`PracticeApplyResponse`]. Shared by local
/// `agent practice apply`, `--fleet`, and `OP_PRACTICE`'s remote `Apply` RPC.
pub(crate) fn apply_local(
    ctx: &Ctx,
    req: &PracticeApplyRequest,
) -> anyhow::Result<PracticeApplyResponse> {
    let ddir = data_dir_of(ctx);
    let Some(snapshot) = load_active(&ddir)? else {
        bail!("no active practice snapshot: run `agent practice publish` or `agent practice sync` first");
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
        force: req.force,
        dry_run: req.dry_run,
    };

    let outcome = apply(&snapshot, &ddir, &opts)?;
    if !req.dry_run {
        let ver_id = format!("v{}", outcome.practice_ver);
        if let Ok(svc) = ctx.service() {
            let _ = svc.refresh_live_practice_agents(&snapshot, &outcome.harnesses);
            svc.publish_changed_id(agent_bus::CHANGED_PRACTICE, &ver_id);
        } else {
            ctx.publish_changed(agent_bus::CHANGED_PRACTICE, &ver_id);
        }
    }

    Ok(wire_apply_response(ctx.cfg().host.clone(), outcome))
}

pub(crate) fn classify_remote_apply_err(host: &str, err: anyhow::Error) -> anyhow::Error {
    let is_remote_err = err
        .chain()
        .any(|c| c.downcast_ref::<agent_bus::RemoteError>().is_some());
    let text = format!("{err:#}");
    let unsupported = is_remote_err
        && (text.contains("unknown variant")
            || text.contains("unknown action")
            || text.contains("doesn't serve")
            || text.contains("does not serve"));
    if unsupported {
        err.context(format!(
            "host {host} does not support remote practice apply (update agent on {host})"
        ))
    } else {
        err.context(format!("applying practice on host {host}"))
    }
}

fn remote_practice_apply(
    ctx: &Ctx,
    host: &str,
    req: &PracticeApplyRequest,
) -> anyhow::Result<PracticeApplyResponse> {
    remote::call_remote(ctx, host, |c| {
        c.practice_apply(&agent_bus::Context::background(), host, req)
    })
    .map_err(|e| classify_remote_apply_err(host, e))
}

fn format_apply_response(resp: &PracticeApplyResponse) -> String {
    if !resp.error.is_empty() {
        return format!("Practice apply on {} failed: {}\n", resp.host, resp.error);
    }
    let on_host = if resp.host.is_empty() {
        String::new()
    } else {
        format!(" on {}", resp.host)
    };
    if !resp.dry_run && resp.harnesses.is_empty() {
        return format!(
            "No supported harnesses detected for {} v{}{on_host}; recorded v{} as applied.\n",
            resp.store_id, resp.practice_ver, resp.practice_ver
        );
    }

    let verb = if resp.dry_run { "Plan for" } else { "Applied" };
    let mut out = format!(
        "{verb} {} v{}{on_host} (harnesses: {}):\n",
        resp.store_id,
        resp.practice_ver,
        if resp.harnesses.is_empty() {
            "none detected".to_string()
        } else {
            resp.harnesses.join(", ")
        }
    );
    for change in &resp.changes {
        match change {
            PracticeApplyChange::Write {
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
            PracticeApplyChange::Link {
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
            PracticeApplyChange::Remove { path, harness } => {
                out += &format!("  [remove] ({harness}) {path}\n");
            }
            PracticeApplyChange::Unchanged { path, harness } => {
                out += &format!("  [ok]     ({harness}) {path}\n");
            }
        }
    }
    for conflict in &resp.conflicts {
        out += &format!("  [BLOCK]  {conflict}\n");
    }
    if resp.dry_run {
        if !resp.conflicts.is_empty() {
            out += "\nDry-run only. Resolve the blocked path(s) above or pass --force.\n";
        } else if resp.mutation_count() > 0 {
            out += &format!(
                "\nDry-run only ({} change(s)). Re-run without --dry-run to apply.\n",
                resp.mutation_count()
            );
        } else {
            out += "\nAlready up to date.\n";
        }
    }
    out
}

fn run_apply_fleet(ctx: &Ctx, req: &PracticeApplyRequest, json: bool) -> anyhow::Result<()> {
    let local = match apply_local(ctx, req) {
        Ok(resp) => resp,
        Err(e) => PracticeApplyResponse::error_for_host(&ctx.cfg().host, format!("{e:#}")),
    };
    let mut peers = remote::trusted_hosts(ctx);
    peers.sort();
    peers.dedup();
    let mut hosts = Vec::with_capacity(1 + peers.len());
    hosts.push(local);

    if !peers.is_empty() {
        match ctx.bus_connect() {
            Ok(nc) => {
                let rpc = agent_bus::RpcClient::new(nc.clone(), agent_bus::DEFAULT_RPC_TIMEOUT);
                let remote_res: Vec<PracticeApplyResponse> = std::thread::scope(|s| {
                    let handles: Vec<_> = peers
                        .iter()
                        .map(|peer| {
                            let rpc = rpc.clone();
                            let req = req.clone();
                            s.spawn(move || {
                                match rpc.practice_apply(
                                    &agent_bus::Context::background(),
                                    peer,
                                    &req,
                                ) {
                                    Ok(resp) => resp,
                                    Err(e) => {
                                        PracticeApplyResponse::error_for_host(peer, format!("{e:#}"))
                                    }
                                }
                            })
                        })
                        .collect();
                    handles
                        .into_iter()
                        .map(|h| h.join().expect("practice apply worker panicked"))
                        .collect()
                });
                nc.close();
                hosts.extend(remote_res);
            }
            Err(e) => {
                let err_text = format!("{e:#}");
                for peer in peers {
                    hosts.push(PracticeApplyResponse::error_for_host(
                        peer,
                        err_text.clone(),
                    ));
                }
            }
        }
    }

    let fleet = FleetPracticeApplyReport::from_hosts(hosts, req.dry_run);
    if json {
        ctx.print_json(&fleet)?;
    } else {
        let mut out = String::new();
        for (idx, h) in fleet.hosts.iter().enumerate() {
            if idx > 0 {
                out.push('\n');
            }
            out.push_str(&format_apply_response(h));
        }
        ctx.write_out(&out)?;
    }
    if !fleet.ok {
        bail!("practice apply --fleet failed on one or more hosts");
    }
    Ok(())
}

fn run_apply(ctx: &Ctx, args: &ApplyArgs) -> anyhow::Result<()> {
    if args.fleet && !args.host.is_empty() {
        bail!("pass either --host <H> or --fleet, not both");
    }
    if args.fleet && args.force {
        bail!(
            "--force is local-only and cannot be used with --fleet; run `agent practice apply --force` directly on each host"
        );
    }
    let req = PracticeApplyRequest {
        dry_run: args.dry_run,
        force: args.force,
    };
    if args.fleet {
        return run_apply_fleet(ctx, &req, args.json);
    }
    let resp = if !args.host.is_empty() {
        agent_bus::validate_host(&args.host)?;
        let host = remote::canonical_host(ctx, &args.host);
        if remote::is_remote_host(ctx, &host) {
            if args.force {
                bail!(
                    "--force is local-only and cannot be used with --host {host}; run `agent practice apply --force` directly on {host}"
                );
            }
            remote_practice_apply(ctx, &host, &req)?
        } else {
            apply_local(ctx, &req)?
        }
    } else {
        apply_local(ctx, &req)?
    };

    if args.json {
        ctx.print_json(&resp)?;
    } else {
        ctx.write_out(&format_apply_response(&resp))?;
    }
    if !resp.is_ok() {
        if !resp.conflicts.is_empty() {
            bail!(
                "practice apply blocked by {} conflicting path(s)",
                resp.conflicts.len()
            );
        }
        bail!("practice apply failed: {}", resp.error);
    }
    Ok(())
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
        help = "Target harness: claude, agy, shell, or markdown"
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
