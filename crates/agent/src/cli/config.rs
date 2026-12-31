//! `agent config [--json]`: inspect effective settings from `<data dir>/config.json`,
//! environment variables, CLI flags, and built-in defaults.

use std::fmt::Write as _;

use agent_base::config::{self, Config, ConfigMeta};
use agent_base::gostd::time::format_duration;
use serde::Serialize;
use serde_json::json;

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;

pub const DOC: Doc = Doc {
    use_line: "config",
    short: "Show effective settings from config.json, environment, flags, and defaults",
    long: r#"Config prints the resolved <data dir>/config.json path, any unknown-key
warnings from loading it, and each effective setting with its provenance
(flag, env, config, or default).

Precedence is flag > env > config > default (except `host`, where an explicit
`"host"` in config.json overrides `AGENT_HOST`). CLI flags override
config.json for one run: boolean flags negate with --flag=false (e.g.
--quiet=false), and string flags clear a configured value with an empty string
(e.g. --effort "", --model "", --for-bot "", --usage-budget "", --memory-max "").

When agent bus run is running, edits to <data dir>/config.json apply live to
the bus (spawn.*, manage.*, run.*, focus.*, resume.*, quiet, default_scrollback,
startup_delay, submit_wait, and transcript dirs);
startup-fixed keys (host, database_path, log_dir, state_dir, termd_namespace,
termd_binary, g3d_binary, agent_binary, backend, session_prefix, and tasks.*)
require a bus restart.

For remote spawns (agent spawn name@host), the target host's own
spawn.models and spawn.effort apply when --model / --effort are omitted; the
caller's local spawn config does not apply to remote hosts."#,
    example: r#"  agent config
  agent config --json
  agent config --backend claude -q --json
  agent config check"#,
    args: ArgRule::Exact(0),
    ..Doc::DEFAULT
};

pub const CHECK_DOC: Doc = Doc {
    use_line: "check",
    short: "Exit 0 iff config.json exists and loads with no warnings",
    long: r#"Check verifies that <data dir>/config.json exists and loads cleanly with zero
unknown-key warnings. Exits 0 when clean, non-zero otherwise.

With --json, prints {"ok", "path", "exists", "warnings"}."#,
    example: r#"  agent config check
  agent config check --json"#,
    args: ArgRule::Exact(0),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent config`.
#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    /// The positional arguments, checked against DOC.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    Def {
        subs: vec![check_def()],
        ..leaf!(DOC, Args, run)
    }
}

pub fn check_def() -> Def {
    leaf!(CHECK_DOC, Args, run_check)
}

#[derive(Debug, Serialize)]
struct ConfigCheckOut {
    ok: bool,
    path: String,
    exists: bool,
    warnings: Vec<String>,
}

pub fn run_check(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let report = build_report(ctx);
    let ok = report.exists && report.warnings.is_empty();
    if args.json {
        ctx.print_json(&ConfigCheckOut {
            ok,
            path: report.path.clone(),
            exists: report.exists,
            warnings: report.warnings.clone(),
        })?;
    } else if ok {
        ctx.write_out(&format!("config-check: clean ({})\n", report.path))?;
    }
    if !report.exists {
        anyhow::bail!("config.json not found at {}", report.path);
    }
    if !report.warnings.is_empty() {
        anyhow::bail!(
            "config.json at {} has {} warning(s): {}",
            report.path,
            report.warnings.len(),
            report.warnings.join("; ")
        );
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct ConfigReport {
    path: String,
    exists: bool,
    warnings: Vec<String>,
    settings: Vec<SettingEntry>,
}

#[derive(Debug, Serialize)]
struct SettingEntry {
    key: String,
    value: serde_json::Value,
    source: &'static str,
    default: serde_json::Value,
}

fn source_for(meta: &ConfigMeta, key: &str, flag_override: bool) -> &'static str {
    if flag_override {
        return "flag";
    }
    if meta.env_keys.contains(key) {
        return "env";
    }
    if meta.set_keys.contains(key) {
        return "config";
    }
    "default"
}

fn opt_str_value(v: &Option<String>) -> serde_json::Value {
    match v {
        Some(s) => serde_json::Value::String(s.clone()),
        None => serde_json::Value::Null,
    }
}

pub(crate) fn config_health(ctx: &Ctx) -> (String, bool, Vec<String>) {
    let report = build_report(ctx);
    (report.path, report.exists, report.warnings)
}

fn build_report(ctx: &Ctx) -> ConfigReport {
    let cfg = ctx.cfg();
    let meta = &ctx.config_meta;
    let defaults = config::static_default_config();

    let path = if !meta.path.is_empty() {
        meta.path.clone()
    } else {
        config::data_dir_config_path(&ctx.data_dir())
    };
    let mut warnings: Vec<String> = meta
        .unknown_keys
        .iter()
        .map(|k| format!("unknown config key {k:?} (ignored)"))
        .collect();
    match super::bus_identity::load_bus_settings(ctx) {
        Ok(Some(bus_settings)) => {
            let bus_path = super::bus_identity::bus_settings_path(ctx);
            if let Err(e) = super::bus_identity::check_bus_settings_from(
                &bus_settings,
                super::bus_identity::BusOpsSource::SavedFile(&bus_path),
            ) {
                warnings.push(format!("{e:#}"));
            }
        }
        Ok(None) => {}
        Err(e) => warnings.push(format!("{e:#}")),
    }

    let mut settings = Vec::new();
    let mut push = |key: &str,
                    value: serde_json::Value,
                    default: serde_json::Value,
                    flag_override: bool| {
        let source = source_for(meta, key, flag_override);
        settings.push(SettingEntry {
            key: key.to_string(),
            value,
            source,
            default,
        });
    };

    push("quiet", json!(ctx.quiet()), json!(defaults.quiet), ctx.changed("quiet"));
    push(
        "backend",
        json!(cfg.backend),
        json!(defaults.backend),
        !ctx.globals.backend.is_empty(),
    );
    push("host", json!(cfg.host), json!(defaults.host), false);
    push(
        "termd_namespace",
        json!(cfg.termd_namespace),
        json!(defaults.termd_namespace),
        !ctx.globals.termd_ns.is_empty(),
    );
    push(
        "default_scrollback",
        json!(cfg.default_scrollback),
        json!(defaults.default_scrollback),
        false,
    );
    push(
        "startup_delay",
        json!(format_duration(cfg.startup_delay)),
        json!(format_duration(defaults.startup_delay)),
        false,
    );
    push(
        "submit_wait",
        json!(format_duration(cfg.submit_wait)),
        json!(format_duration(defaults.submit_wait)),
        false,
    );
    push(
        "claude_projects_dir",
        opt_str_value(&cfg.claude_projects_dir),
        opt_str_value(&defaults.claude_projects_dir),
        false,
    );
    push(
        "agy_brain_dir",
        opt_str_value(&cfg.agy_brain_dir),
        opt_str_value(&defaults.agy_brain_dir),
        false,
    );
    push(
        "kimi_sessions_dir",
        opt_str_value(&cfg.kimi_sessions_dir),
        opt_str_value(&defaults.kimi_sessions_dir),
        false,
    );

    // run.*
    push(
        "run.memory_high",
        json!(cfg.run.memory_high),
        json!(defaults.run.memory_high),
        false,
    );
    push(
        "run.memory_max",
        json!(cfg.run.memory_max),
        json!(defaults.run.memory_max),
        false,
    );
    push(
        "run.memory_swap_max",
        json!(cfg.run.memory_swap_max),
        json!(defaults.run.memory_swap_max),
        false,
    );
    for (slot, count) in &cfg.run.slots {
        let key = format!("run.slots.{slot}");
        push(&key, json!(count), serde_json::Value::Null, false);
    }

    // spawn.*
    push(
        "spawn.effort",
        json!(cfg.spawn.effort),
        json!(defaults.spawn.effort),
        false,
    );
    for (backend, model) in &cfg.spawn.models {
        let key = format!("spawn.models.{backend}");
        push(&key, json!(model), json!(""), false);
    }

    // focus.*
    push(
        "focus.for_bot",
        json!(cfg.focus.for_bot),
        json!(defaults.focus.for_bot),
        false,
    );

    // resume.*
    push(
        "resume.ready_command",
        json!(cfg.resume.ready_command),
        json!(defaults.resume.ready_command),
        false,
    );
    push(
        "resume.ready_timeout",
        json!(format_duration(cfg.resume.ready_timeout)),
        json!(format_duration(defaults.resume.ready_timeout)),
        false,
    );

    // tasks.*
    let default_budget_str = config::format_duration_short(config::DEFAULT_TASK_BUDGET.as_secs());
    let eff_default_budget = if cfg.tasks.default_budget.is_empty() {
        default_budget_str.as_str()
    } else {
        cfg.tasks.default_budget.as_str()
    };
    push(
        "tasks.default_budget",
        json!(eff_default_budget),
        json!(default_budget_str),
        false,
    );
    push(
        "tasks.stale_after",
        json!(cfg.tasks.stale_after),
        json!(defaults.tasks.stale_after),
        false,
    );
    for (src, chk) in &cfg.tasks.checks {
        let key = format!("tasks.checks.{src}");
        push(
            &key,
            json!({
                "name": chk.name,
                "sha256": chk.sha256,
            }),
            serde_json::Value::Null,
            false,
        );
    }

    // Ensure `Config` type is used cleanly even if defaults fields evolve.
    let _: &Config = cfg;

    ConfigReport {
        path,
        exists: meta.exists,
        warnings,
        settings,
    }
}

fn format_display_value(key: &str, v: &serde_json::Value) -> String {
    let is_discovery_dir = matches!(
        key,
        "claude_projects_dir" | "agy_brain_dir" | "kimi_sessions_dir"
    );
    match v {
        serde_json::Value::Null if is_discovery_dir => "(auto)".to_string(),
        serde_json::Value::Null => "(unset)".to_string(),
        serde_json::Value::String(s) if s.is_empty() && is_discovery_dir => {
            "(disabled)".to_string()
        }
        serde_json::Value::String(s) if s.is_empty() => "(unset)".to_string(),
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Array(arr) if key == "resume.ready_command" && arr.is_empty() => {
            "(unset)".to_string()
        }
        serde_json::Value::Array(arr) if key == "resume.ready_command" => {
            let argv: Vec<String> = arr
                .iter()
                .map(|x| x.as_str().map(str::to_string).unwrap_or_else(|| x.to_string()))
                .collect();
            super::resume_ready::format_ready_command(&argv)
        }
        serde_json::Value::Array(arr) if arr.is_empty() => "(all)".to_string(),
        serde_json::Value::Array(arr) => arr
            .iter()
            .map(|x| x.as_str().map(str::to_string).unwrap_or_else(|| x.to_string()))
            .collect::<Vec<_>>()
            .join(","),
        serde_json::Value::Object(_) => v.to_string(),
    }
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let report = build_report(ctx);
    if args.json {
        return ctx.print_json(&report);
    }
    let mut out = String::new();
    let state = if report.exists {
        "present"
    } else {
        "not found; using defaults"
    };
    let _ = writeln!(out, "Config file: {} ({state})", report.path);
    if !report.warnings.is_empty() {
        let _ = writeln!(out, "Warnings:");
        for w in &report.warnings {
            let _ = writeln!(out, "  {w}");
        }
    }
    let _ = writeln!(out);
    let key_w = report
        .settings
        .iter()
        .map(|s| s.key.len())
        .max()
        .unwrap_or(3)
        .max(3);
    let vals: Vec<String> = report
        .settings
        .iter()
        .map(|s| format_display_value(&s.key, &s.value))
        .collect();
    let val_w = vals.iter().map(|v| v.len()).max().unwrap_or(5).max(5);
    let src_w = report
        .settings
        .iter()
        .map(|s| s.source.len())
        .max()
        .unwrap_or(6)
        .max(6);
    let defs: Vec<String> = report
        .settings
        .iter()
        .map(|s| format_display_value(&s.key, &s.default))
        .collect();
    let _ = writeln!(
        out,
        "{:<key_w$}  {:<val_w$}  {:<src_w$}  DEFAULT",
        "KEY", "VALUE", "SOURCE"
    );
    for ((entry, val), def) in report.settings.iter().zip(vals.iter()).zip(defs.iter()) {
        let _ = writeln!(
            out,
            "{:<key_w$}  {:<val_w$}  {:<src_w$}  {}",
            entry.key, val, entry.source, def
        );
    }
    ctx.write_out(&out)
}
