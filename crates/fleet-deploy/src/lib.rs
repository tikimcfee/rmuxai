//! Config-driven multi-host build, preflight, and binary deployment library.
//!
//! Exposes typed `Serialize + Deserialize` status, validation, plan, and deploy
//! report structs alongside read-only config/status/plan helpers so future Rust
//! UIs and external tools can inspect deployment state directly without shell
//! scraping.

pub mod config;
pub mod engine;
pub mod format;
pub mod runner;
pub mod transport;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Deserialize, Serialize};

pub use config::{
    BuildTarget, DefaultsConfig, DeployConfig, EndpointConfig, EndpointPackage, PackageConfig,
    PostInstall, PreflightCheck, RunOn, Strategy, TemplateVars, Transport, default_config_path,
    expand_tilde, load_bus_ssh_map, load_config, resolve_ssh_dest, topo_sort_packages,
    validate_endpoint_ssh_dests, validate_filter_names, validate_git_rev,
};
pub use runner::{
    ActionKind, BuildReport, CmdOutput, DeployEntryReport, DeployOptions, DeployOutcome,
    DeployPlan, DeployReport, DriftState, ExecMode, FileTransfer, Filter, PackageStatus,
    PlannedBuild, PlannedDeploy, PreflightResult, Runner, StatusReport, TargetHost,
};
pub use transport::SystemRunner;

/// Canonical alias for `fleet-deploy status` reports consumed by UI clients.
pub type DeployStatusReport = runner::StatusReport;

/// Canonical alias for one `(endpoint, package)` status entry in
/// [`DeployStatusReport`].
pub type EndpointPackageStatus = runner::PackageStatus;

/// Exit code when no hard error occurred, but one or more selected endpoints
/// were unreachable (matches BSD `EX_TEMPFAIL`).
pub const EXIT_PARTIAL_UNREACHABLE: u8 = 75;

/// Validated configuration loaded from disk together with resolved `bus/ssh.json`
/// fallback mappings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedConfig {
    pub path: PathBuf,
    pub config: DeployConfig,
    pub bus_ssh_map: BTreeMap<String, String>,
}

/// Structured output of `fleet-deploy validate --json` and library config
/// validation checks.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationReport {
    pub valid: bool,
    pub config_path: String,
    pub packages_order: Vec<String>,
    pub endpoints: Vec<ValidatedEndpoint>,
}

/// One validated endpoint summary inside [`ValidationReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidatedEndpoint {
    pub name: String,
    pub host: String,
    pub transport: Transport,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ssh_dest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub g3d_ns: Option<String>,
    #[serde(default)]
    pub packages: Vec<String>,
}

/// Structured output of `fleet-deploy init --json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InitReport {
    pub path: String,
    pub written: bool,
    pub overwritten: bool,
}

/// Resolves an optional explicit `--config` path (expanding leading `~/`) or
/// falls back to [`default_config_path`].
pub fn resolve_config_path(explicit: Option<PathBuf>) -> Result<PathBuf> {
    match explicit {
        Some(p) => Ok(expand_tilde(&p.to_string_lossy())),
        None => default_config_path(),
    }
}

/// Loads, parses, and validates an `endpoints.toml` inventory together with
/// `bus/ssh.json` fallback destinations (read-only).
pub fn load_validated_config(explicit: Option<PathBuf>) -> Result<LoadedConfig> {
    let path = resolve_config_path(explicit)?;
    let config = load_config(&path)?;
    let bus_ssh_map = load_bus_ssh_map(&config)?;
    validate_endpoint_ssh_dests(&config, &bus_ssh_map)?;
    Ok(LoadedConfig {
        path,
        config,
        bus_ssh_map,
    })
}

/// Builds a typed [`ValidationReport`] for an already-loaded configuration
/// without performing any network or subprocess I/O.
pub fn validate_config_report(
    path: &Path,
    cfg: &DeployConfig,
    bus_ssh_map: &BTreeMap<String, String>,
) -> Result<ValidationReport> {
    let pkg_order = topo_sort_packages(cfg)?;
    let endpoints = cfg
        .endpoints
        .iter()
        .map(|(name, ep)| {
            let host = ep.host.clone().unwrap_or_else(|| name.clone());
            let ssh_dest = match ep.transport {
                Transport::Local => None,
                Transport::Ssh | Transport::G3dAqua => {
                    Some(resolve_ssh_dest(name, ep, bus_ssh_map))
                }
            };
            let g3d_ns = (ep.transport == Transport::G3dAqua).then(|| ep.g3d_ns.clone());
            let packages = pkg_order
                .iter()
                .filter(|p| ep.packages.contains_key(*p))
                .cloned()
                .collect();
            ValidatedEndpoint {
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
    Ok(ValidationReport {
        valid: true,
        config_path: path.display().to_string(),
        packages_order: pkg_order,
        endpoints,
    })
}

/// Probes live read-only status across selected endpoints and packages using
/// [`SystemRunner`].
pub fn probe_status(cfg: &DeployConfig, filter: &Filter) -> Result<DeployStatusReport> {
    let runner = SystemRunner::new();
    probe_status_with(cfg, &runner, filter)
}

/// Probes live read-only status using a caller-supplied [`Runner`] (for tests
/// or custom transports).
pub fn probe_status_with(
    cfg: &DeployConfig,
    runner: &dyn Runner,
    filter: &Filter,
) -> Result<DeployStatusReport> {
    validate_filter_names(cfg, &filter.endpoints, &filter.packages)?;
    engine::status(cfg, runner, filter)
}

/// Computes a read-only dry-run [`DeployPlan`] using [`SystemRunner`].
pub fn compute_plan(cfg: &DeployConfig, filter: &Filter, skip_build: bool) -> Result<DeployPlan> {
    let runner = SystemRunner::new();
    compute_plan_with(cfg, &runner, filter, skip_build)
}

/// Computes a read-only dry-run [`DeployPlan`] using a caller-supplied
/// [`Runner`].
pub fn compute_plan_with(
    cfg: &DeployConfig,
    runner: &dyn Runner,
    filter: &Filter,
    skip_build: bool,
) -> Result<DeployPlan> {
    if let Some(r) = &filter.rev {
        validate_git_rev(r)?;
    }
    validate_filter_names(cfg, &filter.endpoints, &filter.packages)?;
    engine::plan_with_skip_build(cfg, runner, filter, skip_build)
}

#[cfg(test)]
mod lib_tests {
    use super::*;

    #[test]
    fn root_report_types_round_trip_serde_and_validate_config() {
        let cfg: DeployConfig = toml::from_str(
            r#"
[packages.alpha]
repo = "~/src/alpha"
version_cmd = "alpha --version"

[packages.beta]
repo = "~/src/beta"
depends_on = ["alpha"]

[endpoints.node-a]
transport = "local"
[endpoints.node-a.packages.alpha]
strategy = "push"
target = "linux-x86_64"
bin_dir = "~/.local/bin"

[endpoints.node-b]
transport = "ssh"
ssh = "node-b"
[endpoints.node-b.packages.beta]
strategy = "push"
target = "linux-x86_64"
bin_dir = "~/.local/bin"
"#,
        )
        .unwrap();

        let report = validate_config_report(
            Path::new("/etc/fleet-deploy/endpoints.toml"),
            &cfg,
            &BTreeMap::new(),
        )
        .unwrap();
        assert!(report.valid);
        assert_eq!(report.packages_order, vec!["alpha", "beta"]);
        assert_eq!(report.endpoints.len(), 2);
        let raw = serde_json::to_string(&report).unwrap();
        assert_eq!(
            serde_json::from_str::<ValidationReport>(&raw).unwrap(),
            report
        );

        let status = DeployStatusReport {
            entries: vec![EndpointPackageStatus {
                endpoint: "node-a".into(),
                package: "alpha".into(),
                strategy: Strategy::Push,
                reachable: true,
                drift: DriftState::Outdated,
                desired_rev: Some("abcdef1".into()),
                installed_version: Some("0.1.0 1234567".into()),
                preflights: vec![PreflightResult {
                    name: "disk".into(),
                    passed: true,
                    detail: "ok".into(),
                }],
                detail: Some("installed 1234567 != desired abcdef1".into()),
            }],
        };
        let status_json = serde_json::to_string(&status).unwrap();
        assert_eq!(
            serde_json::from_str::<DeployStatusReport>(&status_json).unwrap(),
            status
        );

        let init = InitReport {
            path: "/etc/fleet-deploy/endpoints.toml".into(),
            written: true,
            overwritten: false,
        };
        assert_eq!(
            serde_json::from_str::<InitReport>(&serde_json::to_string(&init).unwrap()).unwrap(),
            init
        );
    }
}
