//! CLI entry point for standalone zero-DB `disk-sweep`.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::SystemTime;

use disk_sweep::{SweepConfig, collect_active_cwds, format_report, sweep};

const USAGE: &str = "\
Usage: disk-sweep [--apply] [--json] [--dev <dir>] [--vt <dir>] [--idle-days <N>] [-h|--help]

Dry run by default; pass --apply to remove eligible worktrees, orphan build dirs, and scratch.
Environment (used when the matching flag is omitted):
  IDLE_DAYS       Minimum idle age in days (default: 2)
  DISK_SWEEP_DEV  Repos root (default: $HOME/dev)
  DISK_SWEEP_VT   Temp/build dir root (default: /var/tmp)";

enum Parsed {
    Help,
    Run { cfg: SweepConfig, json: bool },
}

fn parse_args<I, S>(args: I) -> Result<Parsed, String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut it = args.into_iter().map(Into::into);
    let _prog = it.next();

    let mut apply = false;
    let mut json = false;
    let mut dev_override: Option<PathBuf> = None;
    let mut vt_override: Option<PathBuf> = None;
    let mut idle_override: Option<u64> = None;

    while let Some(arg) = it.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(Parsed::Help),
            "--apply" => apply = true,
            "--json" => json = true,
            "--dev" => {
                let v = it.next().ok_or("--dev requires a path")?;
                dev_override = Some(PathBuf::from(v));
            }
            s if s.starts_with("--dev=") => {
                dev_override = Some(PathBuf::from(&s["--dev=".len()..]));
            }
            "--vt" => {
                let v = it.next().ok_or("--vt requires a path")?;
                vt_override = Some(PathBuf::from(v));
            }
            s if s.starts_with("--vt=") => {
                vt_override = Some(PathBuf::from(&s["--vt=".len()..]));
            }
            "--idle-days" => {
                let v = it.next().ok_or("--idle-days requires an integer")?;
                let parsed = v.parse::<u64>().map_err(|_| {
                    format!("--idle-days must be a non-negative integer (got {v:?})")
                })?;
                idle_override = Some(parsed);
            }
            s if s.starts_with("--idle-days=") => {
                let v = &s["--idle-days=".len()..];
                let parsed = v.parse::<u64>().map_err(|_| {
                    format!("--idle-days must be a non-negative integer (got {v:?})")
                })?;
                idle_override = Some(parsed);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    let dev_dir = match dev_override {
        Some(d) => d,
        None => {
            if let Some(v) = std::env::var_os("DISK_SWEEP_DEV").filter(|v| !v.is_empty()) {
                PathBuf::from(v)
            } else if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
                PathBuf::from(home).join("dev")
            } else {
                return Err(
                    "HOME is unset or empty; pass --dev <dir> or set DISK_SWEEP_DEV".to_string(),
                );
            }
        }
    };
    let vt_dir = vt_override.unwrap_or_else(|| {
        if let Some(v) = std::env::var_os("DISK_SWEEP_VT").filter(|v| !v.is_empty()) {
            PathBuf::from(v)
        } else {
            PathBuf::from("/var/tmp")
        }
    });
    let idle_days = match idle_override {
        Some(n) => n,
        None => match std::env::var_os("IDLE_DAYS") {
            Some(raw) if !raw.is_empty() => {
                let s = raw.into_string().map_err(|_| {
                    "IDLE_DAYS must be valid UTF-8 non-negative integer".to_string()
                })?;
                s.parse::<u64>()
                    .map_err(|_| format!("IDLE_DAYS must be a non-negative integer (got {s:?})"))?
            }
            _ => 2,
        },
    };

    Ok(Parsed::Run {
        cfg: SweepConfig {
            dev_dir,
            vt_dir,
            idle_days,
            apply,
            now: SystemTime::now(),
        },
        json,
    })
}

fn main() -> ExitCode {
    let (cfg, json) = match parse_args(std::env::args()) {
        Ok(Parsed::Help) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Ok(Parsed::Run { cfg, json }) => (cfg, json),
        Err(msg) => {
            eprintln!("disk-sweep: {msg}");
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };

    let active_cwds = collect_active_cwds();
    let report = sweep(&cfg, &active_cwds);
    if json {
        match serde_json::to_string_pretty(&report) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("disk-sweep: json serialization failed: {e}");
                return ExitCode::from(1);
            }
        }
    } else {
        print!("{}", format_report(&report));
    }
    let has_errors = report.items.iter().any(|i| i.action == "error");
    if has_errors {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}
