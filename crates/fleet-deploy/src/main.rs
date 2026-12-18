//! CLI entry point for `fleet-deploy`.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, error::ErrorKind};
use serde::Serialize;

use fleet_deploy::config::{
    DeployConfig, Transport, default_config_path, expand_tilde, load_bus_ssh_map, load_config,
    resolve_ssh_dest, topo_sort_packages, validate_endpoint_ssh_dests, validate_filter_names,
    validate_git_rev,
};
use fleet_deploy::engine;
use fleet_deploy::format;
use fleet_deploy::runner::{DeployOptions, Filter};
use fleet_deploy::transport::SystemRunner;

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

#[derive(Debug, Serialize)]
struct ValidationJson {
    valid: bool,
    config_path: String,
    packages_order: Vec<String>,
    endpoints: Vec<ValidatedEndpointJson>,
}

#[derive(Debug, Serialize)]
struct ValidatedEndpointJson {
    name: String,
    host: String,
    transport: Transport,
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    ssh_dest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    g3d_ns: Option<String>,
    packages: Vec<String>,
}

#[derive(Debug, Serialize)]
struct InitJson {
    path: String,
    written: bool,
    overwritten: bool,
}

fn resolve_config_path(explicit: Option<PathBuf>) -> Result<PathBuf> {
    match explicit {
        Some(p) => Ok(expand_tilde(&p.to_string_lossy())),
        None => default_config_path(),
    }
}

fn load_validated_config(
    explicit: Option<PathBuf>,
) -> Result<(PathBuf, DeployConfig, BTreeMap<String, String>)> {
    let path = resolve_config_path(explicit)?;
    let cfg = load_config(&path)?;
    let bus_ssh_map = load_bus_ssh_map(&cfg)?;
    validate_endpoint_ssh_dests(&cfg, &bus_ssh_map)?;
    Ok((path, cfg, bus_ssh_map))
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
    let (path, cfg, bus_ssh_map) = match load_validated_config(config_arg) {
        Ok(v) => v,
        Err(err) => {
            eprintln!("fleet-deploy: {err:#}");
            return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
        }
    };
    let pkg_order = match topo_sort_packages(&cfg) {
        Ok(o) => o,
        Err(err) => {
            eprintln!("fleet-deploy: {err:#}");
            return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
        }
    };

    if json {
        let endpoints = cfg
            .endpoints
            .iter()
            .map(|(name, ep)| {
                let host = ep.host.clone().unwrap_or_else(|| name.clone());
                let ssh_dest = match ep.transport {
                    Transport::Local => None,
                    Transport::Ssh | Transport::G3dAqua => {
                        Some(resolve_ssh_dest(name, ep, &bus_ssh_map))
                    }
                };
                let g3d_ns = (ep.transport == Transport::G3dAqua).then(|| ep.g3d_ns.clone());
                let packages = pkg_order
                    .iter()
                    .filter(|p| ep.packages.contains_key(*p))
                    .cloned()
                    .collect();
                ValidatedEndpointJson {
                    name: name.clone(),
                    host,
                    transport: ep.transport,
                    enabled: ep.enabled,
                    ssh_dest,
                    g3d_ns,
                    packages,
                }
            })
            .collect();
        let report = ValidationJson {
            valid: true,
            config_path: path.display().to_string(),
            packages_order: pkg_order,
            endpoints,
        };
        return print_json(&report);
    }

    print!("{}", format::format_validation(&path, &cfg, &bus_ssh_map));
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
        return print_json(&InitJson {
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
            let (_path, cfg, _bus_ssh_map) = match load_validated_config(cli.config) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
                }
            };
            if let Err(err) = validate_filter_names(&cfg, &endpoints, &packages) {
                eprintln!("fleet-deploy: {err:#}");
                return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
            }
            let filter = Filter {
                endpoints,
                packages,
                rev: None,
            };
            let runner = SystemRunner::new();
            match engine::status(&cfg, &runner, &filter) {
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
            let (_path, cfg, _bus_ssh_map) = match load_validated_config(cli.config) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
                }
            };
            if let Err(err) = validate_filter_names(&cfg, &endpoints, &packages) {
                eprintln!("fleet-deploy: {err:#}");
                return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
            }
            let filter = Filter {
                endpoints,
                packages,
                rev,
            };
            let runner = SystemRunner::new();
            match engine::plan_with_skip_build(&cfg, &runner, &filter, skip_build) {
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
            let (_path, cfg, _bus_ssh_map) = match load_validated_config(cli.config) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("fleet-deploy: {err:#}");
                    return ExitCode::from(EXIT_USAGE_OR_CONFIG_ERR);
                }
            };
            if let Err(err) = validate_filter_names(&cfg, &endpoints, &packages) {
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
            match engine::deploy(&cfg, &runner, &opts) {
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
