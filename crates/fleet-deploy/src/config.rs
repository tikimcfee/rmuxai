//! Configuration schema, loading, validation, dependency ordering, semver
//! helpers, and safe command template rendering for `fleet-deploy`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

/// Top-level `endpoints.toml` schema.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployConfig {
    #[serde(default)]
    pub defaults: DefaultsConfig,
    #[serde(default)]
    pub packages: BTreeMap<String, PackageConfig>,
    #[serde(default)]
    pub endpoints: BTreeMap<String, EndpointConfig>,
}

/// Optional controller-wide defaults.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefaultsConfig {
    /// Optional path to `rmuxai`'s `bus/ssh.json` used as fallback when an SSH
    /// endpoint omits `ssh`. Defaults to `~/.local/bin/.rmuxai/bus/ssh.json`.
    #[serde(default)]
    pub bus_ssh_json: Option<String>,
    /// Path to `agent` CLI used when a package enables `install_check = true`.
    /// Defaults to `~/.local/bin/agent`.
    #[serde(default)]
    pub agent_bin: Option<String>,
    /// SSH `ConnectTimeout` in seconds (default: 15).
    #[serde(default = "default_ssh_connect_timeout")]
    pub ssh_connect_timeout_secs: u64,
}

fn default_ssh_connect_timeout() -> u64 {
    15
}

impl Default for DefaultsConfig {
    fn default() -> Self {
        Self {
            bus_ssh_json: None,
            agent_bin: None,
            ssh_connect_timeout_secs: default_ssh_connect_timeout(),
        }
    }
}

/// Package definition: source repo, version probe, dependency order, and local
/// build targets.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackageConfig {
    /// Optional local git checkout path (supports leading `~/`).
    #[serde(default)]
    pub repo: Option<String>,
    /// If true, refuse to build or deploy when `repo` has uncommitted changes.
    #[serde(default)]
    pub require_clean: bool,
    /// Optional command run on an endpoint to report its installed version.
    #[serde(default)]
    pub version_cmd: Option<String>,
    /// Optional minimum semver (e.g. `"1.6.3"`) for non-git packages (`repo`
    /// omitted): `status`/`plan`/`push` compare `extract_semver(installed)`
    /// against this floor and skip updates when already satisfied unless
    /// `--force` is passed.
    #[serde(default)]
    pub min_version: Option<String>,
    /// Packages that must deploy before this package when deploying multiple
    /// packages in one run (e.g. `["agy"]` before `rmuxai`).
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// Local build recipes keyed by target name (e.g. `"linux-x86_64"`).
    #[serde(default)]
    pub builds: BTreeMap<String, BuildTarget>,
}

/// Local build command and produced output files for one `(package, target)`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildTarget {
    /// Command executed in the package `repo` (or current dir if `repo` is
    /// omitted) to produce `outputs`.
    pub cmd: String,
    /// Output files produced by `cmd` and pushed to endpoints using this target.
    #[serde(default)]
    pub outputs: Vec<OutputSpec>,
}

/// One built artifact mapped to its destination name on an endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputSpec {
    /// Source file path (relative to `package.repo` unless absolute).
    pub src: String,
    /// Destination file name inside the endpoint's `bin_dir` (or relative path
    /// without `..`).
    pub dst: String,
    /// Octal mode applied on install (default: `"0755"`).
    #[serde(default = "default_output_mode")]
    pub mode: String,
}

fn default_output_mode() -> String {
    "0755".to_string()
}

/// Transport used to reach an endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Transport {
    /// This machine (direct local execution and filesystem installs).
    Local,
    /// Remote host reached via non-interactive multiplexed SSH.
    Ssh,
    /// Remote macOS host reached via SSH, executing `remote-build` commands
    /// inside its Aqua `g3d-termd` daemon (`g3d --ns <g3d_ns> new --clean`) so
    /// Apple `codesign` can access the unlocked login keychain.
    G3dAqua,
}

/// Installable endpoint in the fleet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointConfig {
    pub transport: Transport,
    /// Fleet bus host name (defaults to the endpoint's map key).
    #[serde(default)]
    pub host: Option<String>,
    /// Explicit SSH destination (`host` or `user@host` or `~/.ssh/config`
    /// alias). If omitted on `ssh`/`g3d-aqua`, falls back to `bus/ssh.json`,
    /// then the endpoint name.
    #[serde(default)]
    pub ssh: Option<String>,
    /// `g3d-termd` namespace used by `g3d-aqua` transport (default: `"agents"`).
    #[serde(default = "default_g3d_ns")]
    pub g3d_ns: String,
    /// Build target key matching `packages.<pkg>.builds.<target>` (required for
    /// `push` bindings unless overridden per package).
    #[serde(default)]
    pub target: Option<String>,
    /// Default destination directory on the endpoint for `push` outputs
    /// (e.g. `"~/.local/bin"`).
    #[serde(default)]
    pub bin_dir: Option<String>,
    /// Optional `PATH` prefix prepended on remote SSH commands.
    #[serde(default)]
    pub path_prefix: Option<String>,
    /// Whether this endpoint participates in default (unfiltered) runs.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Packages deployed to this endpoint, keyed by package name.
    #[serde(default)]
    pub packages: BTreeMap<String, EndpointPackage>,
}

fn default_g3d_ns() -> String {
    "agents".to_string()
}

fn default_true() -> bool {
    true
}

/// How a package is deployed to one endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Strategy {
    /// Build locally once per `(package, target)`, verify SHA-256, skip if
    /// unchanged, and atomically replace outputs with `.prev` backups.
    Push,
    /// Run a build/install command directly on the endpoint (inside `g3d-aqua`
    /// when `transport = "g3d-aqua"`).
    RemoteBuild,
    /// Run a custom command either on the `controller` (e.g. `device-sync ship`)
    /// or on the `endpoint` (e.g. `agy update`).
    Command,
}

/// Where a `command` strategy executes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunOn {
    #[default]
    Endpoint,
    Controller,
}

/// Per-endpoint binding for a single package.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointPackage {
    pub strategy: Strategy,
    /// Optional override of `endpoint.target` for `push` strategy.
    #[serde(default)]
    pub target: Option<String>,
    /// Optional override of `endpoint.bin_dir` for `push` strategy.
    #[serde(default)]
    pub bin_dir: Option<String>,
    /// When true (with `strategy = "push"`), install outputs via non-interactive
    /// `sudo -n` (`sudo -n install`, `.prev` backup, atomic `sudo -n mv -f`) so
    /// root-owned `bin_dir` paths such as `/usr/local/bin` can be deployed safely.
    #[serde(default)]
    pub use_sudo: bool,
    /// Execution host for `command` strategy (`endpoint` or `controller`).
    #[serde(default)]
    pub run_on: RunOn,
    /// Working directory for `remote-build` or `command` strategy.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Command template for `remote-build` or `command` strategy.
    /// Only the six known placeholders (`{rev}`, `{short_rev}`, `{endpoint}`,
    /// `{host}`, `{ssh}`, `{bin_dir}`) are substituted; all other braces
    /// (`${VAR}`, `awk '{print $1}'`, inline JSON) pass through untouched.
    #[serde(default)]
    pub cmd: Option<String>,
    /// Preflight checks executed on the endpoint before deploying.
    #[serde(default)]
    pub preflight: Vec<PreflightCheck>,
    /// Optional verification, restart, and health checks executed after deploy.
    #[serde(default)]
    pub post_install: PostInstall,
}

/// Endpoint preflight gate evaluated before applying changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreflightCheck {
    pub name: String,
    pub cmd: String,
    /// Minimum required semantic version (e.g. `"1.6.0"`) compared against the
    /// first `X.Y.Z` (or `X.Y`) token found in stdout.
    #[serde(default)]
    pub min_version: Option<String>,
    /// Optional substring that must appear in stdout.
    #[serde(default)]
    pub expect_contains: Option<String>,
}

/// Post-install verification, service restart, and health steps.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostInstall {
    /// Command run on the endpoint to verify config/state (e.g.
    /// `agent config --json -q`).
    #[serde(default)]
    pub verify_cmd: Option<String>,
    /// When true, parse `verify_cmd` stdout as JSON and require empty stderr,
    /// `"exists": true` (if present), and `"warnings": []`.
    #[serde(default)]
    pub expect_json_empty_warnings: bool,
    /// Optional restart command run on the endpoint (skipped by `--no-restart`).
    #[serde(default)]
    pub restart_cmd: Option<String>,
    /// Optional health/version check command run on the endpoint after restart.
    #[serde(default)]
    pub health_cmd: Option<String>,
    /// When true, run `<agent_bin> task install-check --host <host>` on the
    /// controller after deploy succeeds.
    #[serde(default)]
    pub install_check: bool,
}

/// Returns the default config path (`~/.config/fleet-deploy/endpoints.toml`).
pub fn default_config_path() -> Result<PathBuf> {
    let home = std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .ok_or_else(|| anyhow::anyhow!("HOME is unset; pass --config <PATH>"))?;
    Ok(PathBuf::from(home)
        .join(".config")
        .join("fleet-deploy")
        .join("endpoints.toml"))
}

/// Expands a leading `~` or `~/` using the current `HOME` environment variable.
pub fn expand_tilde(path: &str) -> PathBuf {
    if let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty()) {
        if path == "~" {
            return PathBuf::from(home);
        }
        if let Some(rest) = path.strip_prefix("~/") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(path)
}

/// Loads and validates a `DeployConfig` from a TOML file on disk.
pub fn load_config(path: &Path) -> Result<DeployConfig> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("reading fleet-deploy config {}", path.display()))?;
    let cfg: DeployConfig =
        toml::from_str(&text).with_context(|| format!("parsing TOML config {}", path.display()))?;
    validate_config(&cfg)?;
    Ok(cfg)
}

/// Reads `rmuxai`'s `bus/ssh.json` host -> SSH destination map if present.
/// Missing file returns an empty map; invalid JSON returns an error.
/// Individual entries are validated only when resolved by an endpoint via
/// [`resolve_ssh_dest_checked`], so an unused malformed entry for another host
/// does not break commands targeting unrelated endpoints.
pub fn load_bus_ssh_map(cfg: &DeployConfig) -> Result<BTreeMap<String, String>> {
    let path = match &cfg.defaults.bus_ssh_json {
        Some(p) => expand_tilde(p),
        None => expand_tilde("~/.local/bin/.rmuxai/bus/ssh.json"),
    };
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("reading bus ssh map {}", path.display()))?;
    let map: BTreeMap<String, String> = serde_json::from_str(&text)
        .with_context(|| format!("parsing bus ssh map {}", path.display()))?;
    Ok(map)
}

/// Validates resolved SSH destinations for all SSH / `g3d-aqua` endpoints
/// against `bus_ssh_map`.
pub fn validate_endpoint_ssh_dests(
    cfg: &DeployConfig,
    bus_ssh_map: &BTreeMap<String, String>,
) -> Result<()> {
    for (ep_name, ep) in &cfg.endpoints {
        if ep.transport == Transport::Local {
            continue;
        }
        let _ = resolve_ssh_dest_checked(ep_name, ep, bus_ssh_map)?;
    }
    Ok(())
}

/// Resolves and validates the SSH destination for an endpoint (failing if the
/// endpoint's explicit `ssh` or matched `bus/ssh.json` entry is invalid).
pub fn resolve_ssh_dest_checked(
    endpoint_name: &str,
    ep: &EndpointConfig,
    bus_ssh_map: &BTreeMap<String, String>,
) -> Result<String> {
    if let Some(explicit) = ep.ssh.as_deref() {
        let trimmed = explicit.trim();
        validate_ssh_dest(trimmed)
            .with_context(|| format!("endpoint {endpoint_name:?} ssh destination"))?;
        return Ok(trimmed.to_string());
    }
    let host = ep.host.as_deref().unwrap_or(endpoint_name);
    if let Some(mapped) = bus_ssh_map
        .get(host)
        .or_else(|| bus_ssh_map.get(endpoint_name))
    {
        let trimmed = mapped.trim();
        validate_ssh_dest(trimmed).with_context(|| {
            format!("bus ssh map entry for endpoint {endpoint_name:?} (host {host:?})")
        })?;
        return Ok(trimmed.to_string());
    }
    validate_ssh_dest(endpoint_name)
        .with_context(|| format!("endpoint {endpoint_name:?} default ssh destination"))?;
    Ok(endpoint_name.to_string())
}

/// Validates `--endpoint` and `--package` filter names against `cfg` (usage
/// error on unknown names).
pub fn validate_filter_names(
    cfg: &DeployConfig,
    endpoints: &[String],
    packages: &[String],
) -> Result<()> {
    for name in endpoints {
        if !cfg.endpoints.contains_key(name) {
            bail!("unknown endpoint {name:?}");
        }
    }
    for name in packages {
        if !cfg.packages.contains_key(name) {
            bail!("unknown package {name:?}");
        }
    }
    Ok(())
}

/// Resolves the SSH destination for an endpoint: explicit `endpoint.ssh`, else
/// `bus_ssh_map[host]`, else `bus_ssh_map[endpoint_name]`, else `endpoint_name`.
pub fn resolve_ssh_dest(
    endpoint_name: &str,
    ep: &EndpointConfig,
    bus_ssh_map: &BTreeMap<String, String>,
) -> String {
    if let Some(explicit) = ep.ssh.as_deref().filter(|s| !s.trim().is_empty()) {
        return explicit.trim().to_string();
    }
    let host = ep.host.as_deref().unwrap_or(endpoint_name);
    if let Some(mapped) = bus_ssh_map
        .get(host)
        .or_else(|| bus_ssh_map.get(endpoint_name))
        .filter(|s| !s.trim().is_empty())
    {
        return mapped.trim().to_string();
    }
    endpoint_name.to_string()
}

/// Resolves the controller's `agent` binary path.
pub fn resolve_agent_bin(cfg: &DeployConfig) -> PathBuf {
    match &cfg.defaults.agent_bin {
        Some(p) => expand_tilde(p),
        None => expand_tilde("~/.local/bin/agent"),
    }
}

/// Validates structural invariants of a parsed [`DeployConfig`].
pub fn validate_config(cfg: &DeployConfig) -> Result<()> {
    if cfg.defaults.ssh_connect_timeout_secs == 0 {
        bail!("defaults.ssh_connect_timeout_secs must be >= 1");
    }

    // Validate package definitions and dependency graph.
    for (pkg_name, pkg) in &cfg.packages {
        validate_identifier(pkg_name, "package name")?;
        if let Some(mv) = &pkg.min_version {
            parse_semver(mv).with_context(|| format!("package {pkg_name:?} min_version"))?;
            if pkg.repo.is_some() {
                bail!("package {pkg_name:?} cannot set both repo and min_version");
            }
            if pkg.version_cmd.is_none() {
                bail!("package {pkg_name:?} sets min_version without version_cmd");
            }
        }
        for dep in &pkg.depends_on {
            if !cfg.packages.contains_key(dep) {
                bail!("package {pkg_name:?} depends_on unknown package {dep:?}");
            }
            if dep == pkg_name {
                bail!("package {pkg_name:?} cannot depend on itself");
            }
        }
        for (target_name, build) in &pkg.builds {
            validate_identifier(target_name, "build target name")?;
            if build.cmd.trim().is_empty() {
                bail!("package {pkg_name:?} build target {target_name:?} has empty cmd");
            }
            if build.outputs.is_empty() {
                bail!("package {pkg_name:?} build target {target_name:?} must list >= 1 output");
            }
            for out in &build.outputs {
                if out.src.trim().is_empty() {
                    bail!("package {pkg_name:?} target {target_name:?} has empty output src");
                }
                validate_relative_dst(&out.dst).with_context(|| {
                    format!("package {pkg_name:?} target {target_name:?} output dst")
                })?;
                validate_octal_mode(&out.mode).with_context(|| {
                    format!("package {pkg_name:?} target {target_name:?} output mode")
                })?;
            }
        }
    }

    // Ensure depends_on graph is acyclic.
    let _ = topo_sort_packages(cfg)?;

    // Validate endpoints and bindings.
    for (ep_name, ep) in &cfg.endpoints {
        validate_identifier(ep_name, "endpoint name")?;
        if let Some(host) = &ep.host {
            validate_identifier(host, "endpoint host")?;
        }
        if let Some(ssh) = &ep.ssh {
            validate_ssh_dest(ssh).with_context(|| format!("endpoint {ep_name:?} ssh"))?;
        }
        if ep.transport == Transport::G3dAqua {
            validate_identifier(&ep.g3d_ns, "g3d_ns")
                .with_context(|| format!("endpoint {ep_name:?} g3d_ns"))?;
        }
        for (pkg_name, binding) in &ep.packages {
            let Some(pkg) = cfg.packages.get(pkg_name) else {
                bail!("endpoint {ep_name:?} references unknown package {pkg_name:?}");
            };
            for pf in &binding.preflight {
                if pf.name.trim().is_empty() || pf.cmd.trim().is_empty() {
                    bail!(
                        "endpoint {ep_name:?} package {pkg_name:?} has preflight with empty name or cmd"
                    );
                }
                if let Some(mv) = &pf.min_version {
                    parse_semver(mv).with_context(|| {
                        format!(
                            "endpoint {ep_name:?} package {pkg_name:?} preflight {:?} min_version",
                            pf.name
                        )
                    })?;
                }
            }
            match binding.strategy {
                Strategy::Push => {
                    if pkg.min_version.is_some() {
                        bail!(
                            "endpoint {ep_name:?} package {pkg_name:?} uses push strategy, which does not support package min_version"
                        );
                    }
                    let target = binding
                        .target
                        .as_deref()
                        .or(ep.target.as_deref())
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "endpoint {ep_name:?} package {pkg_name:?} uses strategy \"push\" without a target"
                            )
                        })?;
                    let Some(build) = pkg.builds.get(target) else {
                        bail!(
                            "endpoint {ep_name:?} package {pkg_name:?} references unknown build target {target:?}"
                        );
                    };
                    let bin_dir = binding
                        .bin_dir
                        .as_deref()
                        .or(ep.bin_dir.as_deref())
                        .filter(|s| !s.trim().is_empty())
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "endpoint {ep_name:?} package {pkg_name:?} uses strategy \"push\" without a bin_dir"
                            )
                        })?;
                    validate_bin_dir(bin_dir).with_context(|| {
                        format!("endpoint {ep_name:?} package {pkg_name:?} bin_dir")
                    })?;
                    if binding.use_sudo {
                        validate_sudo_bin_dir(bin_dir).with_context(|| {
                            format!("endpoint {ep_name:?} package {pkg_name:?} bin_dir")
                        })?;
                        for out in &build.outputs {
                            validate_sudo_mode(&out.mode).with_context(|| {
                                format!(
                                    "endpoint {ep_name:?} package {pkg_name:?} target {target:?} output {:?} mode",
                                    out.dst
                                )
                            })?;
                        }
                    }
                }
                Strategy::RemoteBuild | Strategy::Command => {
                    if binding.use_sudo {
                        bail!(
                            "endpoint {ep_name:?} package {pkg_name:?} sets use_sudo = true, which is only supported with strategy \"push\""
                        );
                    }
                    let cmd = binding
                        .cmd
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "endpoint {ep_name:?} package {pkg_name:?} requires non-empty cmd"
                            )
                        })?;
                    validate_command_template(cmd).with_context(|| {
                        format!("endpoint {ep_name:?} package {pkg_name:?} cmd")
                    })?;
                }
            }
        }
    }

    Ok(())
}

/// Returns packages sorted in dependency order (`depends_on` first, alphabetical
/// tie-breaking). Fails if a dependency cycle exists.
pub fn topo_sort_packages(cfg: &DeployConfig) -> Result<Vec<String>> {
    let mut indegree: BTreeMap<&str, usize> = BTreeMap::new();
    let mut dependents: BTreeMap<&str, Vec<&str>> = BTreeMap::new();

    for name in cfg.packages.keys() {
        indegree.insert(name.as_str(), 0);
        dependents.insert(name.as_str(), Vec::new());
    }
    for (name, pkg) in &cfg.packages {
        let mut seen = BTreeSet::new();
        for dep in &pkg.depends_on {
            if seen.insert(dep.as_str()) {
                *indegree.get_mut(name.as_str()).unwrap() += 1;
                dependents
                    .get_mut(dep.as_str())
                    .unwrap()
                    .push(name.as_str());
            }
        }
    }

    let mut ready: BTreeSet<&str> = indegree
        .iter()
        .filter_map(|(&k, &deg)| (deg == 0).then_some(k))
        .collect();
    let mut ordered = Vec::with_capacity(cfg.packages.len());

    while let Some(&next) = ready.iter().next() {
        ready.remove(next);
        ordered.push(next.to_string());
        for &child in &dependents[next] {
            let deg = indegree.get_mut(child).unwrap();
            *deg -= 1;
            if *deg == 0 {
                ready.insert(child);
            }
        }
    }

    if ordered.len() != cfg.packages.len() {
        let stuck: Vec<&str> = indegree
            .into_iter()
            .filter_map(|(k, deg)| (deg > 0).then_some(k))
            .collect();
        bail!("package dependency cycle involving: {}", stuck.join(", "));
    }
    Ok(ordered)
}

/// Safe template variable context for `command` / `remote-build` templates.
#[derive(Debug, Clone, Default)]
pub struct TemplateVars<'a> {
    pub rev: Option<&'a str>,
    pub short_rev: Option<&'a str>,
    pub endpoint: &'a str,
    pub host: &'a str,
    pub ssh: &'a str,
    pub bin_dir: &'a str,
}

const ALLOWED_PLACEHOLDERS: &[&str] = &["rev", "short_rev", "endpoint", "host", "ssh", "bin_dir"];

/// Validates a command template (non-empty). Only the six known placeholders
/// (`{rev}`, `{short_rev}`, `{endpoint}`, `{host}`, `{ssh}`, `{bin_dir}`) are
/// substituted by [`render_command_template`]; all other braces (e.g.
/// `${HOME}`, `awk '{print}'`, `curl -w '%{http_code}'`, `jq '{version}'`,
/// inline JSON) pass through verbatim.
pub fn validate_command_template(template: &str) -> Result<()> {
    if template.trim().is_empty() {
        bail!("command template must not be empty");
    }
    Ok(())
}

/// Renders a command template by substituting only the six known `{name}`
/// placeholders after validating the interpolated values against unsafe
/// characters. Any other `{...}` text (`${VAR}`, `awk '{...}'`, inline JSON)
/// is preserved verbatim.
pub fn render_command_template(template: &str, vars: &TemplateVars<'_>) -> Result<String> {
    validate_command_template(template)?;
    if let Some(r) = vars.rev {
        validate_git_rev(r)?;
    }
    if let Some(r) = vars.short_rev {
        validate_git_rev(r)?;
    }
    validate_identifier(vars.endpoint, "endpoint")?;
    validate_identifier(vars.host, "host")?;
    if !vars.ssh.is_empty() {
        validate_ssh_dest(vars.ssh)?;
    }
    if !vars.bin_dir.is_empty() {
        validate_bin_dir(vars.bin_dir)?;
    }

    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        let before = &rest[..open];
        let after = &rest[open + 1..];
        if let Some(close) = after.find('}') {
            let key = &after[..close];
            // Never substitute shell/format constructs like `${host}`, `%{host}`, or `{{host}}`.
            if !before.ends_with('$')
                && !before.ends_with('%')
                && !before.ends_with('{')
                && ALLOWED_PLACEHOLDERS.contains(&key)
            {
                out.push_str(before);
                let val = match key {
                    "rev" => vars.rev.ok_or_else(|| {
                        anyhow::anyhow!("template uses {{rev}} but package has no repo/rev")
                    })?,
                    "short_rev" => vars.short_rev.ok_or_else(|| {
                        anyhow::anyhow!("template uses {{short_rev}} but package has no repo/rev")
                    })?,
                    "endpoint" => vars.endpoint,
                    "host" => vars.host,
                    "ssh" => vars.ssh,
                    "bin_dir" => vars.bin_dir,
                    _ => unreachable!("checked against ALLOWED_PLACEHOLDERS"),
                };
                out.push_str(val);
                rest = &after[close + 1..];
                continue;
            }
        }
        out.push_str(before);
        out.push('{');
        rest = after;
    }
    out.push_str(rest);
    Ok(out)
}

/// Parses a `major.minor[.patch]` semantic version string.
pub fn parse_semver(s: &str) -> Result<(u64, u64, u64)> {
    let trimmed = s.trim().trim_start_matches('v');
    let core = trimmed.split(['-', '+', ' ']).next().unwrap_or_default();
    let mut parts = core.split('.');
    let major: u64 = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("empty version {s:?}"))?
        .parse()
        .with_context(|| format!("invalid major version in {s:?}"))?;
    let minor: u64 = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("missing minor version in {s:?}"))?
        .parse()
        .with_context(|| format!("invalid minor version in {s:?}"))?;
    let patch: u64 = match parts.next() {
        Some(p) => p
            .parse()
            .with_context(|| format!("invalid patch version in {s:?}"))?,
        None => 0,
    };
    if parts.next().is_some() {
        bail!("too many version components in {s:?}");
    }
    Ok((major, minor, patch))
}

/// Extracts the first `X.Y.Z` (or `X.Y`) version token from arbitrary command
/// output (e.g. `"1.6.0"`, `"agent 0.2.0 03772ac"`, `"v2.1.352 (Claude Code)"`).
pub fn extract_semver(output: &str) -> Option<(u64, u64, u64)> {
    for token in output.split(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | ',' | ';')) {
        let candidate = token.trim_start_matches('v');
        if candidate.chars().next().is_some_and(|c| c.is_ascii_digit())
            && candidate.contains('.')
            && let Ok(v) = parse_semver(candidate)
        {
            return Some(v);
        }
    }
    None
}

/// Validates a git revision or ref name passed via `--rev` or resolved from git.
pub fn validate_git_rev(rev: &str) -> Result<()> {
    if rev.is_empty() || rev.starts_with('-') || rev.contains("..") {
        bail!("invalid git revision {rev:?}");
    }
    if !rev
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-'))
    {
        bail!("invalid character in git revision {rev:?}");
    }
    Ok(())
}

/// Validates an SSH destination (matching `rmuxai`'s `bus ssh` rules).
pub fn validate_ssh_dest(dest: &str) -> Result<()> {
    if dest.is_empty() || dest.starts_with('-') {
        bail!("invalid ssh destination {dest:?}");
    }
    if !dest.bytes().all(|b| {
        b.is_ascii_alphanumeric()
            || matches!(b, b'.' | b'_' | b'@' | b':' | b'%' | b'[' | b']' | b'-')
    }) {
        bail!("invalid ssh destination {dest:?}");
    }
    Ok(())
}

fn validate_identifier(name: &str, kind: &str) -> Result<()> {
    if name.is_empty() || name.starts_with('-') {
        bail!("invalid {kind} {name:?}");
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        bail!("invalid {kind} {name:?}: use letters, digits, '.', '_', or '-'");
    }
    Ok(())
}

fn validate_relative_dst(dst: &str) -> Result<()> {
    if dst.is_empty() || dst.starts_with('/') || dst.starts_with('-') {
        bail!("must be a relative path inside bin_dir (got {dst:?})");
    }
    for comp in Path::new(dst).components() {
        match comp {
            std::path::Component::Normal(s) => {
                let s = s.to_string_lossy();
                if s.bytes().any(|b| {
                    matches!(
                        b,
                        b'\0' | b'\n' | b'\r' | b'\'' | b'"' | b'$' | b'`' | b';' | b'&' | b'|'
                    )
                }) {
                    bail!("disallowed shell character in dst {dst:?}");
                }
            }
            _ => bail!("disallowed path component in dst {dst:?}"),
        }
    }
    Ok(())
}

fn validate_bin_dir(dir: &str) -> Result<()> {
    if dir.trim().is_empty() {
        bail!("bin_dir must not be empty");
    }
    if dir.bytes().any(|b| {
        matches!(
            b,
            b'\0' | b'\n' | b'\r' | b'\'' | b'"' | b'$' | b'`' | b';' | b'&' | b'|' | b' ' | b'\t'
        )
    }) {
        bail!("disallowed character in bin_dir {dir:?}");
    }
    Ok(())
}

/// Additional `bin_dir` restriction when `use_sudo = true`: must be an absolute
/// path starting with `/` (rejecting leading `~/` or relative paths and `..`
/// components) so root-owned installs never target a user home directory.
pub fn validate_sudo_bin_dir(dir: &str) -> Result<()> {
    validate_bin_dir(dir)?;
    if dir == "~" || dir.starts_with("~/") {
        bail!(
            "bin_dir {dir:?} must be an absolute path when use_sudo = true (leading '~/' is disallowed)"
        );
    }
    if !dir.starts_with('/') {
        bail!("bin_dir {dir:?} must be an absolute path starting with '/' when use_sudo = true");
    }
    if Path::new(dir)
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        bail!("bin_dir {dir:?} must not contain '..' when use_sudo = true");
    }
    Ok(())
}

fn validate_octal_mode(mode: &str) -> Result<u32> {
    if !(3..=4).contains(&mode.len()) || !mode.bytes().all(|b| (b'0'..=b'7').contains(&b)) {
        bail!("invalid octal mode {mode:?} (expected e.g. \"0755\")");
    }
    Ok(u32::from_str_radix(mode, 8)?)
}

/// Validates an octal permission mode for `use_sudo = true`, rejecting special
/// permission bits (setuid, setgid, sticky: anything `> 0o777`).
pub fn validate_sudo_mode(mode: &str) -> Result<u32> {
    let bits = validate_octal_mode(mode)?;
    if bits > 0o777 {
        bail!(
            "mode {mode:?} sets special permission bits (setuid/setgid/sticky), which is disallowed with use_sudo = true (must be <= 0777)"
        );
    }
    Ok(bits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_parse_and_extract() {
        assert_eq!(parse_semver("1.6.0").unwrap(), (1, 6, 0));
        assert_eq!(parse_semver("v2.1").unwrap(), (2, 1, 0));
        assert_eq!(parse_semver("1.6.0-rc1").unwrap(), (1, 6, 0));
        assert!(parse_semver("1.6.0.1").is_err());

        assert_eq!(extract_semver("1.6.0\n"), Some((1, 6, 0)));
        assert_eq!(
            extract_semver("agent 0.2.0 03772ac 2026-12-18"),
            Some((0, 2, 0))
        );
        assert_eq!(
            extract_semver("Claude Code v2.1.352 (macOS)"),
            Some((2, 1, 352))
        );
        assert_eq!(extract_semver("no version here"), None);
    }

    #[test]
    fn topo_sort_orders_dependencies_and_detects_cycles() {
        let cfg: DeployConfig = toml::from_str(
            r#"
            [packages.rmuxai]
            depends_on = ["agy", "g3d-termd"]
            [packages.agy]
            [packages.g3d-termd]
            "#,
        )
        .unwrap();
        validate_config(&cfg).unwrap();
        assert_eq!(
            topo_sort_packages(&cfg).unwrap(),
            vec!["agy", "g3d-termd", "rmuxai"]
        );

        let cyclic: DeployConfig = toml::from_str(
            r#"
            [packages.a]
            depends_on = ["b"]
            [packages.b]
            depends_on = ["a"]
            "#,
        )
        .unwrap();
        assert!(validate_config(&cyclic).is_err());
    }

    #[test]
    fn template_render_and_validation() {
        let vars = TemplateVars {
            rev: Some("03772ac387b4"),
            short_rev: Some("03772ac"),
            endpoint: "phone",
            host: "phone",
            ssh: "phone-alias",
            bin_dir: "~/.local/bin",
        };
        assert_eq!(
            render_command_template("device-sync ship --agent {rev} --to {ssh}", &vars).unwrap(),
            "device-sync ship --agent 03772ac387b4 --to phone-alias"
        );
        // Ordinary shell/format braces pass through verbatim (S2).
        assert_eq!(
            render_command_template(
                r#"echo "${HOME}" "${host}" {host} | awk '{print}' && curl -w '%{http_code}' && jq '{version}'"#,
                &vars
            )
            .unwrap(),
            r#"echo "${HOME}" "${host}" phone | awk '{print}' && curl -w '%{http_code}' && jq '{version}'"#
        );

        let bad_vars = TemplateVars {
            rev: Some("03772ac; rm -rf /"),
            ..vars
        };
        assert!(render_command_template("ship {rev}", &bad_vars).is_err());
    }

    #[test]
    fn resolve_ssh_falls_back_to_bus_ssh_map() {
        let ep: EndpointConfig = toml::from_str(
            r#"
            transport = "ssh"
            "#,
        )
        .unwrap();
        let bus_map = BTreeMap::from([("phone".to_string(), "phone-alias".to_string())]);
        assert_eq!(resolve_ssh_dest("phone", &ep, &bus_map), "phone-alias");
        assert_eq!(resolve_ssh_dest("tablet", &ep, &bus_map), "tablet");
    }

    #[test]
    fn validate_rejects_bad_g3d_ns_and_bad_used_bus_ssh_entry_only() {
        let bad_ns: DeployConfig = toml::from_str(
            r#"
            [endpoints.laptop]
            transport = "g3d-aqua"
            g3d_ns = "a;b c"
            "#,
        )
        .unwrap();
        assert!(validate_config(&bad_ns).is_err());

        let dir = tempfile::tempdir().unwrap();
        let ssh_json = dir.path().join("ssh.json");
        std::fs::write(
            &ssh_json,
            r#"{"otherhost": "", "phone": "-oProxyCommand=evil", "good": "good-alias"}"#,
        )
        .unwrap();
        // Unused bad entry ("otherhost": "") must not fail configs that don't reference it (R4).
        let ok_cfg: DeployConfig = toml::from_str(&format!(
            "[defaults]\nbus_ssh_json = {:?}\n[endpoints.good]\ntransport = \"ssh\"\n",
            ssh_json.to_str().unwrap()
        ))
        .unwrap();
        let map = load_bus_ssh_map(&ok_cfg).unwrap();
        validate_endpoint_ssh_dests(&ok_cfg, &map).unwrap();

        // A bad entry referenced by a configured endpoint IS rejected (D8).
        let bad_cfg: DeployConfig = toml::from_str(&format!(
            "[defaults]\nbus_ssh_json = {:?}\n[endpoints.phone]\ntransport = \"ssh\"\n",
            ssh_json.to_str().unwrap()
        ))
        .unwrap();
        assert!(validate_endpoint_ssh_dests(&bad_cfg, &map).is_err());
    }

    #[test]
    fn validate_package_min_version() {
        let ok_cfg: DeployConfig = toml::from_str(
            r#"
            [packages.agy]
            version_cmd = "agy --version"
            min_version = "1.6.3"
            "#,
        )
        .unwrap();
        validate_config(&ok_cfg).unwrap();

        let bad_cfg: DeployConfig = toml::from_str(
            r#"
            [packages.agy]
            version_cmd = "agy --version"
            min_version = "not-a-semver"
            "#,
        )
        .unwrap();
        assert!(validate_config(&bad_cfg).is_err());

        let with_repo: DeployConfig = toml::from_str(
            r#"
            [packages.agy]
            repo = "~/dev/agy"
            version_cmd = "agy --version"
            min_version = "1.6.3"
            "#,
        )
        .unwrap();
        assert!(validate_config(&with_repo).is_err());

        let no_vcmd: DeployConfig = toml::from_str(
            r#"
            [packages.agy]
            min_version = "1.6.3"
            "#,
        )
        .unwrap();
        assert!(validate_config(&no_vcmd).is_err());

        let on_push: DeployConfig = toml::from_str(
            r#"
            [packages.agy]
            version_cmd = "agy --version"
            min_version = "1.6.3"
            [packages.agy.builds.host]
            cmd = "true"
            outputs = [{ src = "a", dst = "a" }]
            [endpoints.hub]
            transport = "local"
            target = "host"
            bin_dir = "~/.local/bin"
            [endpoints.hub.packages.agy]
            strategy = "push"
            "#,
        )
        .unwrap();
        assert!(validate_config(&on_push).is_err());
    }

    #[test]
    fn validate_use_sudo_defaults_false_and_only_allows_push() {
        let default_cfg: DeployConfig = toml::from_str(
            r#"
            [packages.tool]
            [packages.tool.builds.linux]
            cmd = "true"
            outputs = [{ src = "a", dst = "a" }]
            [endpoints.box1]
            transport = "ssh"
            target = "linux"
            bin_dir = "/usr/local/bin"
            [endpoints.box1.packages.tool]
            strategy = "push"
            "#,
        )
        .unwrap();
        validate_config(&default_cfg).unwrap();
        assert!(!default_cfg.endpoints["box1"].packages["tool"].use_sudo);

        let sudo_push: DeployConfig = toml::from_str(
            r#"
            [packages.tool]
            [packages.tool.builds.linux]
            cmd = "true"
            outputs = [{ src = "a", dst = "a" }]
            [endpoints.box1]
            transport = "ssh"
            target = "linux"
            bin_dir = "/usr/local/bin"
            [endpoints.box1.packages.tool]
            strategy = "push"
            use_sudo = true
            "#,
        )
        .unwrap();
        validate_config(&sudo_push).unwrap();
        assert!(sudo_push.endpoints["box1"].packages["tool"].use_sudo);

        for strategy in ["remote-build", "command"] {
            let bad: DeployConfig = toml::from_str(&format!(
                r#"
                [packages.tool]
                [endpoints.box1]
                transport = "ssh"
                [endpoints.box1.packages.tool]
                strategy = "{strategy}"
                cmd = "true"
                use_sudo = true
                "#
            ))
            .unwrap();
            let err = validate_config(&bad).unwrap_err();
            assert!(
                format!("{err:#}").contains("use_sudo"),
                "{strategy}: {err:#}"
            );
        }
    }

    #[test]
    fn validate_use_sudo_rejects_special_mode_bits_and_non_absolute_bin_dir() {
        for special_mode in ["4755", "2755", "1755", "6755"] {
            let cfg: DeployConfig = toml::from_str(&format!(
                r#"
                [packages.tool]
                [packages.tool.builds.linux]
                cmd = "true"
                outputs = [{{ src = "a", dst = "a", mode = "{special_mode}" }}]
                [endpoints.box1]
                transport = "ssh"
                target = "linux"
                bin_dir = "/usr/local/bin"
                [endpoints.box1.packages.tool]
                strategy = "push"
                use_sudo = true
                "#
            ))
            .unwrap();
            let err = validate_config(&cfg).unwrap_err();
            assert!(
                format!("{err:#}").contains("special permission bits"),
                "mode {special_mode} must fail with use_sudo: {err:#}"
            );
        }

        // Standard 3- and 4-digit modes <= 0777 remain valid with use_sudo.
        for ok_mode in ["755", "0755", "0644"] {
            let cfg: DeployConfig = toml::from_str(&format!(
                r#"
                [packages.tool]
                [packages.tool.builds.linux]
                cmd = "true"
                outputs = [{{ src = "a", dst = "a", mode = "{ok_mode}" }}]
                [endpoints.box1]
                transport = "ssh"
                target = "linux"
                bin_dir = "/usr/local/bin"
                [endpoints.box1.packages.tool]
                strategy = "push"
                use_sudo = true
                "#
            ))
            .unwrap();
            validate_config(&cfg).unwrap_or_else(|e| panic!("mode {ok_mode} failed: {e:#}"));
        }

        // `~/` and relative `bin_dir` (and `..`) must be rejected when use_sudo = true.
        for bad_dir in ["~/.local/bin", "~", "relative/bin", "/usr/local/../bin"] {
            let cfg: DeployConfig = toml::from_str(&format!(
                r#"
                [packages.tool]
                [packages.tool.builds.linux]
                cmd = "true"
                outputs = [{{ src = "a", dst = "a", mode = "0755" }}]
                [endpoints.box1]
                transport = "ssh"
                target = "linux"
                bin_dir = "{bad_dir}"
                [endpoints.box1.packages.tool]
                strategy = "push"
                use_sudo = true
                "#
            ))
            .unwrap();
            let err = validate_config(&cfg).unwrap_err();
            assert!(
                format!("{err:#}").contains("use_sudo"),
                "bin_dir {bad_dir:?} must fail with use_sudo: {err:#}"
            );
        }
    }
}
