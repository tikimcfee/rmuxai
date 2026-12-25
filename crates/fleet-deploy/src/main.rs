//! CLI entry point for `fleet-deploy`.

use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, error::ErrorKind};
use serde::Serialize;

use fleet_deploy::{
    DeployOptions, Filter, InitReport, SystemRunner, compute_plan, engine, format,
    load_validated_config, probe_status, resolve_config_path, validate_config_report,
    validate_filter_names, validate_git_rev,
};

const EXAMPLE_CONFIG: &str = include_str!("../../../docs/fleet-deploy.example.toml");

const EXIT_OK: u8 = 0;
const EXIT_RUNTIME_ERR: u8 = 1;
const EXIT_USAGE_OR_CONFIG_ERR: u8 = 2;

#[derive(Debug, Parser)]
#[command(
    name = "fleet-deploy",
    version,
    about = "Config-driven multi-host build, preflight, and binary deployment CLI",
    long_about = "Reads an explicit TOML endpoint inventory (default ~/.config/fleet-deploy/endpoints.toml), \
                  probes live endpoint status/drift, deduplicates local builds per (package, target), \
                  enforces endpoint preflights, and deploys binaries atomically with SHA-256 verification.\n\n\
                  Exit codes: 0 ok, 1 runtime/deploy/preflight failure, 2 CLI usage or config error, 75 partial unreachable."
)]
struct Cli {
    /// Path to endpoint inventory TOML (default: ~/.config/fleet-deploy/endpoints.toml)
    #[arg(long, global = true, value_name = "PATH")]
    config: Option<PathBuf>,

    /// Emit machine-readable JSON output
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Probe live endpoint status and drift without mutating anything
    Status {
        /// Restrict to one or more named endpoints (repeatable; includes disabled endpoints)
        #[arg(long = "endpoint", value_name = "NAME")]
        endpoints: Vec<String>,

        /// Restrict to one or more named packages (repeatable)
        #[arg(long = "package", value_name = "NAME")]
        packages: Vec<String>,
    },

    /// Compute a dry-run deployment plan without building or pushing
    Plan {
        /// Restrict to one or more named endpoints (repeatable; includes disabled endpoints)
        #[arg(long = "endpoint", value_name = "NAME")]
        endpoints: Vec<String>,

        /// Restrict to one or more named packages (repeatable)
        #[arg(long = "package", value_name = "NAME")]
        packages: Vec<String>,

        /// Target git revision instead of HEAD
        #[arg(long, value_name = "REV")]
        rev: Option<String>,

        /// Mark local builds as skipped (use already-built artifacts)
        #[arg(long)]
        skip_build: bool,
    },

    /// Deploy packages to endpoints (dry-run by default; pass --apply to execute)
    Push {
        /// Execute builds, transfers, and post-install actions (default is dry-run)
        #[arg(long)]
        apply: bool,

        /// Restrict to one or more named endpoints (repeatable; includes disabled endpoints)
        #[arg(long = "endpoint", value_name = "NAME")]
        endpoints: Vec<String>,

        /// Restrict to one or more named packages (repeatable)
        #[arg(long = "package", value_name = "NAME")]
        packages: Vec<String>,

        /// Target git revision instead of HEAD
        #[arg(long, value_name = "REV")]
        rev: Option<String>,

        /// Skip local build commands and push already-built outputs
        #[arg(long)]
        skip_build: bool,

        /// Skip post_install.restart_cmd on endpoints
        #[arg(long)]
        no_restart: bool,

        /// Force re-running remote-build, command, and post_install even when up-to-date
        #[arg(long)]
        force: bool,

        /// Continue deploying remaining endpoints after a hard failure
        #[arg(long)]
        continue_on_error: bool,
    },

    /// Validate config syntax, dependency order, and resolved SSH destinations
    Validate,

    /// Write the example endpoints.toml config file
    Init {
        /// Destination file path (default: --config or ~/.config/fleet-deploy/endpoints.toml)
        #[arg(long, value_name = "PATH")]
        output: Option<PathBuf>,

        /// Overwrite an existing file at the destination path
        #[arg(long)]
        force: bool,
    },
}

fn print_json<T: Serialize>(value: &T) -> ExitCode {
    match serde_json::to_string_pretty(value) {
        Ok(s) => {
            println!("{s}");
            ExitCode::from(EXIT_OK)
        }
        Err(err) => {
            eprintln!("fleet-deploy: json serialization failed: {err}");
            ExitCode::from(EXIT_RUNTIME_ERR)
        }
    }
}

fn run_validate(config_arg: Option<PathBuf>, json: bool) -> ExitCode {
    let loaded = match load_validated_config(config_arg) {
        Ok(v) => v,
        Err(err) => {
            eprintln!("fleet-deploy: {err:#}");
            return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
        }
    };
    let report = match validate_config_report(&loaded.path, &loaded.config, &loaded.bus_ssh_map) {
        Ok(r) => r,
        Err(err) => {
            eprintln!("fleet-deploy: {err:#}");
            return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
        }
    };

    if json {
        return print_json(&report);
    }

    print!(
        "{}",
        format::format_validation(&loaded.path, &loaded.config, &loaded.bus_ssh_map)
    );
    ExitCode::from(EXIT_OK)
}

fn run_init(
    config_arg: Option<PathBuf>,
    output: Option<PathBuf>,
    force: bool,
    json: bool,
) -> ExitCode {
    let dest = match resolve_config_path(output.or(config_arg)) {
        Ok(p) => p,
        Err(err) => {
            eprintln!("fleet-deploy: {err:#}");
            return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
        }
    };

    let existed = dest.exists();
    if existed && !force {
        eprintln!(
            "fleet-deploy: {} already exists; pass --force to overwrite",
            dest.display()
        );
        return ExitCode::from(EXIT_RUNTIME_ERR);
    }

    let write_res: Result<()> = (|| {
        if let Some(parent) = dest.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .with_context(|| format!("creating parent directory {}", parent.display()))?;
        }
        fs::write(&dest, EXAMPLE_CONFIG)
            .with_context(|| format!("writing example config to {}", dest.display()))?;
        Ok(())
    })();

    if let Err(err) = write_res {
        eprintln!("fleet-deploy: {err:#}");
        return ExitCode::from(EXIT_RUNTIME_ERR);
    }

    if json {
        return print_json(&InitReport {
            path: dest.display().to_string(),
            written: true,
            overwritten: existed,
        });
    }

    if existed {
        println!("Overwrote example config at {}", dest.display());
    } else {
        println!("Wrote example config to {}", dest.display());
    }
    ExitCode::from(EXIT_OK)
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => {
            let code = match err.kind() {
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => EXIT_OK,
                _ => EXIT_USAGE_OR_CONFIG_ERR,
            };
            let _ = err.print();
            return ExitCode::from(code);
        }
    };

    let json = cli.json;
    match cli.command {
        Command::Validate => run_validate(cli.config, json),
        Command::Init { output, force } => run_init(cli.config, output, force, json),
        Command::Status {
            endpoints,
            packages,
        } => {
            let loaded = match load_validated_config(cli.config) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
                }
            };
            if let Err(err) = validate_filter_names(&loaded.config, &endpoints, &packages) {
                eprintln!("fleet-deploy: {err:#}");
                return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
            }
            let filter = Filter {
                endpoints,
                packages,
                rev: None,
            };
            match probe_status(&loaded.config, &filter) {
                Ok(report) => {
                    if json {
                        print_json(&report)
                    } else {
                        print!("{}", format::format_status(&report));
                        ExitCode::from(EXIT_OK)
                    }
                }
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    ExitCode::from(EXIT_RUNTIME_ERR)
                }
            }
        }
        Command::Plan {
            endpoints,
            packages,
            rev,
            skip_build,
        } => {
            if let Some(r) = &rev
                && let Err(err) = validate_git_rev(r)
            {
                eprintln!("fleet-deploy: {err:#}");
                return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
            }
            let loaded = match load_validated_config(cli.config) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
                }
            };
            if let Err(err) = validate_filter_names(&loaded.config, &endpoints, &packages) {
                eprintln!("fleet-deploy: {err:#}");
                return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
            }
            let filter = Filter {
                endpoints,
                packages,
                rev,
            };
            match compute_plan(&loaded.config, &filter, skip_build) {
                Ok(plan) => {
                    if json {
                        print_json(&plan)
                    } else {
                        print!("{}", format::format_plan(&plan));
                        ExitCode::from(EXIT_OK)
                    }
                }
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    ExitCode::from(EXIT_RUNTIME_ERR)
                }
            }
        }
        Command::Push {
            apply,
            endpoints,
            packages,
            rev,
            skip_build,
            no_restart,
            force,
            continue_on_error,
        } => {
            if let Some(r) = &rev
                && let Err(err) = validate_git_rev(r)
            {
                eprintln!("fleet-deploy: {err:#}");
                return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
            }
            let loaded = match load_validated_config(cli.config) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
                }
            };
            if let Err(err) = validate_filter_names(&loaded.config, &endpoints, &packages) {
                eprintln!("fleet-deploy: {err:#}");
                return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
            }
            let opts = DeployOptions {
                filter: Filter {
                    endpoints,
                    packages,
                    rev,
                },
                apply,
                skip_build,
                no_restart,
                force,
                continue_on_error,
            };
            let runner = SystemRunner::new();
            match engine::deploy(&loaded.config, &runner, &opts) {
                Ok(report) => {
                    let exit = report.exit_code();
                    if json {
                        if let Err(err) =
                            serde_json::to_string_pretty(&report).map(|s| println!("{s}"))
                        {
                            eprintln!("fleet-deploy: json serialization failed: {err}");
                            return ExitCode::from(EXIT_RUNTIME_ERR);
                        }
                    } else {
                        print!("{}", format::format_deploy(&report));
                    }
                    ExitCode::from(exit)
                }
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    ExitCode::from(EXIT_RUNTIME_ERR)
                }
            }
        }
    }
}
