//! `agent task config` subcommands (`show`, `checks set/rm`, `sources show/set/rm`)
//! and task store config formatting.

use std::fmt::Write as _;

use agent_base::config::{TaskCheckConfig, validate_task_check_entry};
use agent_base::gostd::os;
use agent_bus::{
    TaskAction, TaskConfigReply, TaskConfigSetCheckRequest, TaskConfigSetSourceRequest, TaskReply,
};
use agent_fleet::run as job;
use agent_source::Source as _;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;
use crate::cli::task_route::{
    call_task_op, clean_line, local_holds_task_store, local_verified_host,
};
use crate::cli::task_source;

use super::short_sha;

// `agent task config`

pub const CONFIG: Doc = Doc {
    use_line: "config",
    short: "Inspect or update task store checks and source checkouts",
    long: r#"Config manages the task store's registered promoted checks (`checks set` /
`checks rm`) and store-host source checkouts (`sources set` / `sources rm`),
persisted in `task_meta` on the store host (falling back to app config values
for checks only when `task_meta` has none).

Mutations (`checks set`, `checks rm`, `sources set`, `sources rm`) are local to
the store host only and refused over the bus from remote callers."#,
    example: r#"  agent task config show
  agent task config checks set rmuxai rmuxai-check --pin
  agent task config checks rm rmuxai
  agent task config sources set rmuxai /srv/rmuxai
  agent task config sources rm rmuxai"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn config_def() -> Def {
    Def::group(
        &CONFIG,
        vec![config_show_def(), config_checks_def(), config_sources_def()],
    )
}

pub const CONFIG_SHOW: Doc = Doc {
    use_line: "show",
    short: "Show registered checks and source checkouts on the task store",
    long: "Show prints the task store's effective registered promoted checks (and any pinned sha256) and store-host source checkouts.",
    example: r#"  agent task config show
  agent task config show --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigShowArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_show_def() -> Def {
    leaf!(CONFIG_SHOW, ConfigShowArgs, run_config_show)
}

pub fn run_config_show(ctx: &Ctx, args: &ConfigShowArgs) -> anyhow::Result<()> {
    let reply = call_task_op(ctx, &args.store, None, TaskAction::ConfigShow, None)?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format_task_config(&cfg))
}

pub const CONFIG_CHECKS: Doc = Doc {
    use_line: "checks",
    short: "Register or remove promoted check scripts per source",
    long: "Checks manages the source -> promoted-script registry in `task_meta` on the store host. Registering a check lets `agent run --task` stamp a task's check badge for that source.",
    example: r#"  agent task config checks set rmuxai rmuxai-check --pin
  agent task config checks rm rmuxai"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn config_checks_def() -> Def {
    Def::group(
        &CONFIG_CHECKS,
        vec![config_checks_set_def(), config_checks_rm_def()],
    )
}

pub const CONFIG_CHECKS_SET: Doc = Doc {
    use_line: "set <source> <promoted-name>",
    short: "Register a promoted check script for a source on the store host",
    long: r#"Set registers `<promoted-name>` as the check script that can move tasks for
`<source>`: a pass stamps their check badge (stored in `task_meta`, store host only).

With `--promote <file>`, promotes `<file>` as `<promoted-name>` on this store
host first (pass `--force` to replace a different script already promoted under
that name), then registers and pins it in one step (`--promote` implies `--pin`).

With `--pin`, also records the promoted script's current `sha256` from this
host's `scripts` table so every host running the check must promote the exact
same script content."#,
    example: r#"  agent task config checks set rmuxai rmuxai-check
  agent task config checks set rmuxai rmuxai-check --pin
  agent task config checks set rmuxai rmuxai-check --pin --promote scripts/check.sh --force"#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigChecksSetArgs {
    #[arg(
        long = "force",
        help = "With --promote: replace a different script already promoted under <promoted-name>"
    )]
    pub force: bool,
    #[arg(
        long = "pin",
        help = "Pin the check to the promoted script's current sha256 in this host's scripts table"
    )]
    pub pin: bool,
    #[arg(
        long = "promote",
        value_name = "string",
        default_value = "",
        help = "Promote <file> as <promoted-name> on this store host before registering (implies --pin)"
    )]
    pub promote: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print updated store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_checks_set_def() -> Def {
    leaf!(
        CONFIG_CHECKS_SET,
        ConfigChecksSetArgs,
        run_config_checks_set
    )
}

pub fn run_config_checks_set(ctx: &Ctx, args: &ConfigChecksSetArgs) -> anyhow::Result<()> {
    let source = args.args[0].trim();
    let script = args.args[1].trim();
    let promote_file = args.promote.trim();
    if args.force && promote_file.is_empty() {
        anyhow::bail!(
            "--force goes with --promote: agent task config checks set <source> <promoted-name> --promote <file> --force"
        );
    }
    let pin = args.pin || !promote_file.is_empty();
    let promoted = if !promote_file.is_empty() {
        validate_task_check_entry(source, &TaskCheckConfig::by_name(script))?;
        let local_host = local_verified_host(ctx);
        let store_arg = args.store.trim();
        if !store_arg.is_empty() && !store_arg.eq_ignore_ascii_case(&local_host) {
            anyhow::bail!(
                "task config checks set --promote is only allowed on the store host {:?} (got --store {:?})",
                local_host,
                store_arg,
            );
        }
        if !local_holds_task_store(ctx) {
            anyhow::bail!(
                "task config checks set --promote must run on the task store host ({} does not hold the task store role)",
                clean_line(&local_host),
            );
        }
        let cwd = match &ctx.run_cwd {
            Some(dir) => dir.clone(),
            None => os::getwd()?,
        };
        let by = {
            let name = ctx.caller_agent();
            if name.is_empty() {
                "user".to_string()
            } else {
                name
            }
        };
        Some(job::promote(
            ctx.store()?,
            &ctx.data_dir(),
            &cwd,
            promote_file,
            Some(script),
            &by,
            args.force,
        )?)
    } else {
        None
    };
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigSetCheck(TaskConfigSetCheckRequest {
            source: source.to_string(),
            script: script.to_string(),
            pin,
        }),
        None,
    )
    .map_err(|err| {
        if let Some(p) = &promoted {
            let psha = short_sha(&p.script.sha256, 12);
            err.context(format!(
                "promoted {} (sha256 {psha}), but registering and pinning it for source {} failed; rerun: agent task config checks set {} {} --pin",
                clean_line(&p.script.name),
                clean_line(source),
                clean_line(source),
                clean_line(script),
            ))
        } else {
            err
        }
    })?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    let pin_note = cfg
        .checks
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(source))
        .filter(|(_, v)| !v.sha256.is_empty())
        .map(|(_, v)| format!(" (pinned sha256={})", short_sha(&v.sha256, 12)))
        .unwrap_or_default();
    let promote_prefix = match &promoted {
        Some(p) => {
            let psha = short_sha(&p.script.sha256, 12);
            let pname = clean_line(&p.script.name);
            let psrc = clean_line(&p.script.source);
            match p.outcome {
                job::PromoteOutcome::New => format!("Promoted {psrc} as {pname} (sha256 {psha}); "),
                job::PromoteOutcome::Unchanged => {
                    format!("{pname} already promoted (sha256 {psha}); ")
                }
                job::PromoteOutcome::Restored => {
                    format!("Restored promoted {pname} (sha256 {psha}); ")
                }
                job::PromoteOutcome::Replaced => {
                    format!("Replaced promoted {pname} with {psrc} (sha256 {psha}); ")
                }
            }
        }
        None => String::new(),
    };
    ctx.write_out(&format!(
        "{promote_prefix}Registered check for source {}: {}{pin_note} (on {}).\n",
        clean_line(source),
        clean_line(script),
        clean_line(&cfg.store_host),
    ))
}

pub const CONFIG_CHECKS_RM: Doc = Doc {
    use_line: "rm <source>",
    short: "Remove a source's registered check on the store host",
    long: "Rm removes `<source>` from the task store's registered checks (store host only). Without a registered check, `agent run --task` stamps no check badge for that source.",
    example: "  agent task config checks rm rmuxai",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigChecksRmArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print updated store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_checks_rm_def() -> Def {
    leaf!(CONFIG_CHECKS_RM, ConfigChecksRmArgs, run_config_checks_rm)
}

pub fn run_config_checks_rm(ctx: &Ctx, args: &ConfigChecksRmArgs) -> anyhow::Result<()> {
    let source = args.args[0].trim();
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigRmCheck {
            source: source.to_string(),
        },
        None,
    )?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format!(
        "Removed registered check for source {} (on {}).\n",
        clean_line(source),
        clean_line(&cfg.store_host),
    ))
}

pub const CONFIG_SOURCES: Doc = Doc {
    use_line: "sources",
    short: "Register, remove, or show store-host source checkout directories",
    long: "Sources manages the `source -> checkout directory` registry in `task_meta` on the store host. Registering a checkout lets the store host's install watcher check containment automatically when target hosts come up.",
    example: r#"  agent task config sources show
  agent task config sources set rmuxai /srv/rmuxai
  agent task config sources rm rmuxai"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn config_sources_def() -> Def {
    Def::group(
        &CONFIG_SOURCES,
        vec![
            config_sources_show_def(),
            config_sources_set_def(),
            config_sources_rm_def(),
        ],
    )
}

pub const CONFIG_SOURCES_SHOW: Doc = Doc {
    use_line: "show",
    short: "Show registered store-host source checkouts",
    long: "Show prints the store host's registered source checkout directories from `task_meta.sources`.",
    example: r#"  agent task config sources show
  agent task config sources show --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigSourcesShowArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or discovered hub)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_sources_show_def() -> Def {
    leaf!(
        CONFIG_SOURCES_SHOW,
        ConfigSourcesShowArgs,
        run_config_sources_show
    )
}

pub fn run_config_sources_show(ctx: &Ctx, args: &ConfigSourcesShowArgs) -> anyhow::Result<()> {
    let reply = call_task_op(ctx, &args.store, None, TaskAction::ConfigShow, None)?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    let mut out = format!("Task store sources ({}):\n", clean_line(&cfg.store_host));
    if cfg.sources.is_empty() {
        out.push_str(
            "  (none — register one with `agent task config sources set <source> <dir>` on the store host)\n",
        );
    } else {
        for (source, dir) in &cfg.sources {
            let _ = writeln!(out, "  {} -> {}", clean_line(source), clean_line(dir));
        }
    }
    ctx.write_out(&out)
}

pub const CONFIG_SOURCES_SET: Doc = Doc {
    use_line: "set <source> <dir>",
    short: "Register a local checkout directory for a source on the store host",
    long: "Set registers `<dir>` as the store host's local checkout directory for `<source>` in `task_meta` (store host only; verifies `<dir>` is a source checkout and records its canonical root path).",
    example: "  agent task config sources set rmuxai /srv/rmuxai",
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigSourcesSetArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print updated store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_sources_set_def() -> Def {
    leaf!(
        CONFIG_SOURCES_SET,
        ConfigSourcesSetArgs,
        run_config_sources_set
    )
}

pub fn run_config_sources_set(ctx: &Ctx, args: &ConfigSourcesSetArgs) -> anyhow::Result<()> {
    let source = args.args[0].trim();
    let raw_dir = args.args[1].trim();
    if raw_dir.is_empty() {
        anyhow::bail!("source checkout directory cannot be empty");
    }
    let opened = task_source::open_source_dir(raw_dir)?;
    let canonical_dir = opened.root().display().to_string();
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigSetSource(TaskConfigSetSourceRequest {
            source: source.to_string(),
            dir: canonical_dir.clone(),
        }),
        None,
    )?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format!(
        "Registered checkout for source {}: {} (on {}).\n",
        clean_line(source),
        clean_line(&canonical_dir),
        clean_line(&cfg.store_host),
    ))
}

pub const CONFIG_SOURCES_RM: Doc = Doc {
    use_line: "rm <source>",
    short: "Remove a source's registered checkout directory on the store host",
    long: "Rm removes `<source>` from the task store's registered source checkouts (store host only). Without a registered checkout, automatic install checks for that source are disabled.",
    example: "  agent task config sources rm rmuxai",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigSourcesRmArgs {
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (must be this host)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print updated store config as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn config_sources_rm_def() -> Def {
    leaf!(
        CONFIG_SOURCES_RM,
        ConfigSourcesRmArgs,
        run_config_sources_rm
    )
}

pub fn run_config_sources_rm(ctx: &Ctx, args: &ConfigSourcesRmArgs) -> anyhow::Result<()> {
    let source = args.args[0].trim();
    let reply = call_task_op(
        ctx,
        &args.store,
        None,
        TaskAction::ConfigRmSource {
            source: source.to_string(),
        },
        None,
    )?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&cfg);
    }
    ctx.write_out(&format!(
        "Removed registered checkout for source {} (on {}).\n",
        clean_line(source),
        clean_line(&cfg.store_host),
    ))
}

pub(crate) fn format_task_config(cfg: &TaskConfigReply) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Task store config ({}):", clean_line(&cfg.store_host));
    if cfg.checks.is_empty() {
        out.push_str(
            "  checks: (none — register one with `agent task config checks set <source> <promoted-name>`)\n",
        );
    } else {
        out.push_str("  checks:\n");
        for (source, chk) in &cfg.checks {
            if chk.sha256.is_empty() {
                let _ = writeln!(
                    out,
                    "    {} -> {}",
                    clean_line(source),
                    clean_line(&chk.name)
                );
            } else {
                let _ = writeln!(
                    out,
                    "    {} -> {} (pinned sha256={})",
                    clean_line(source),
                    clean_line(&chk.name),
                    short_sha(&chk.sha256, 12),
                );
            }
        }
    }
    if cfg.sources.is_empty() {
        out.push_str(
            "  sources: (none — register one with `agent task config sources set <source> <dir>`)\n",
        );
    } else {
        out.push_str("  sources:\n");
        for (source, dir) in &cfg.sources {
            let _ = writeln!(out, "    {} -> {}", clean_line(source), clean_line(dir));
        }
    }
    for (source, tip) in &cfg.land_scans {
        let _ = writeln!(
            out,
            "  land_scan: {} at {}",
            clean_line(source),
            short_sha(tip, 12)
        );
    }
    if !cfg.install_watcher_status.is_empty() {
        let _ = writeln!(
            out,
            "  install_watcher: {}",
            clean_line(&cfg.install_watcher_status)
        );
    }
    out
}
