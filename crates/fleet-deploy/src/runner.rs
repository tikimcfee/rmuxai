//! Execution abstraction (`Runner`) and shared report/plan types used across
//! `transport`, `engine`, `format`, and `main`.

use std::path::Path;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::{EndpointConfig, Strategy, Transport};

/// Raw outcome of running one local or remote subprocess.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CmdOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl CmdOutput {
    pub fn success(&self) -> bool {
        self.exit_code == 0
    }
}

/// How a command should execute on a remote endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecMode {
    /// Local host shell (`sh -c`).
    Local,
    /// Direct non-interactive SSH command.
    Ssh,
    /// SSH command wrapped inside `g3d --ns <ns> new --clean` (macOS Aqua
    /// keychain signing session) using an event-driven FIFO completion barrier.
    G3dAqua { ns: String },
}

/// Resolved endpoint target passed to [`Runner`] methods.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetHost {
    pub name: String,
    pub host: String,
    pub transport: Transport,
    pub ssh_dest: String,
    pub g3d_ns: String,
    pub path_prefix: Option<String>,
    pub ssh_connect_timeout_secs: u64,
}

impl TargetHost {
    pub fn from_config(
        name: &str,
        ep: &EndpointConfig,
        ssh_dest: String,
        ssh_connect_timeout_secs: u64,
    ) -> Self {
        Self {
            name: name.to_string(),
            host: ep.host.clone().unwrap_or_else(|| name.to_string()),
            transport: ep.transport,
            ssh_dest,
            g3d_ns: ep.g3d_ns.clone(),
            path_prefix: ep.path_prefix.clone(),
            ssh_connect_timeout_secs,
        }
    }
}

/// Specification for atomically installing one file on a [`TargetHost`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileTransfer {
    pub local_src: std::path::PathBuf,
    pub remote_bin_dir: String,
    pub remote_dst_rel: String,
    pub mode: String,
    pub sha256: String,
    pub use_sudo: bool,
}

/// Side-effect boundary for `fleet-deploy` (real implementation in
/// [`crate::transport::SystemRunner`]; deterministic mocks in tests).
pub trait Runner: Send + Sync {
    /// Runs a command on the controller machine in optional `cwd`.
    fn run_local(&self, cmd: &str, cwd: Option<&Path>) -> Result<CmdOutput>;

    /// Runs a command on `target` using `mode`, optionally in `cwd`.
    fn run_on_target(
        &self,
        target: &TargetHost,
        mode: &ExecMode,
        cmd: &str,
        cwd: Option<&str>,
    ) -> Result<CmdOutput>;

    /// Fast reachability probe for `target` (local always returns `Ok(true)`).
    fn probe_reachable(&self, target: &TargetHost) -> Result<bool>;

    /// Reads the lowercase hex SHA-256 of `<bin_dir>/<dst_rel>` on `target`, or
    /// `Ok(None)` if the destination file does not yet exist.
    fn read_file_sha256(
        &self,
        target: &TargetHost,
        bin_dir: &str,
        dst_rel: &str,
    ) -> Result<Option<String>>;

    /// Atomically installs `transfer.local_src` to `<remote_bin_dir>/<remote_dst_rel>`
    /// on `target` with `.prev` backup of any differing existing file,
    /// `chmod <mode>`, and post-write SHA-256 verification.
    fn install_file(&self, target: &TargetHost, transfer: &FileTransfer) -> Result<()>;

    /// Creates (or updates) a small marker file `<bin_dir>/<rel>` on `target`
    /// (used to record a pending post-install/restart across interrupted runs).
    fn touch_marker(&self, target: &TargetHost, bin_dir: &str, rel: &str) -> Result<()>;

    /// Removes a marker file `<bin_dir>/<rel>` on `target` if present.
    fn remove_marker(&self, target: &TargetHost, bin_dir: &str, rel: &str) -> Result<()>;
}

/// Computes lowercase hex SHA-256 of an in-memory byte slice.
pub fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Computes lowercase hex SHA-256 of a local file by streaming it.
pub fn sha256_file(path: &Path) -> Result<String> {
    use std::io::Read as _;
    let mut f = std::fs::File::open(path)
        .with_context(|| format!("opening {} for sha256", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f
            .read(&mut buf)
            .with_context(|| format!("reading {} for sha256", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

/// Selection filter for `status`, `plan`, and `push`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filter {
    /// Endpoint names to include (empty = all enabled endpoints).
    pub endpoints: Vec<String>,
    /// Package names to include (empty = all configured packages).
    pub packages: Vec<String>,
    /// Optional explicit revision override (`--rev`).
    pub rev: Option<String>,
}

/// Execution options for [`crate::engine::deploy`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeployOptions {
    pub filter: Filter,
    /// Dry-run unless `apply == true`.
    pub apply: bool,
    /// Skip local build commands and push already-built artifacts.
    pub skip_build: bool,
    /// Skip `post_install.restart_cmd`.
    pub no_restart: bool,
    /// Force re-running `remote-build`, `command`, and `post_install` even when
    /// the endpoint appears up-to-date.
    pub force: bool,
    /// Continue deploying remaining endpoints after a hard failure.
    pub continue_on_error: bool,
}

/// Outcome of a single preflight check on an endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightResult {
    pub name: String,
    pub passed: bool,
    pub detail: String,
}

/// Drift classification for `fleet-deploy status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DriftState {
    UpToDate,
    Outdated,
    Unbuilt,
    PreflightFailed,
    Unreachable,
    Unknown,
}

/// Status of one `(endpoint, package)` pair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageStatus {
    pub endpoint: String,
    pub package: String,
    pub strategy: Strategy,
    pub reachable: bool,
    pub drift: DriftState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desired_rev: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub installed_version: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preflights: Vec<PreflightResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Full output of `fleet-deploy status`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusReport {
    pub entries: Vec<PackageStatus>,
}

impl StatusReport {
    pub fn has_unreachable(&self) -> bool {
        self.entries.iter().any(|e| !e.reachable)
    }
}

/// Planned deduplicated local build step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedBuild {
    pub package: String,
    pub target: String,
    pub cmd: String,
    pub cwd: Option<String>,
    pub skipped: bool,
}

/// Planned action for one `(endpoint, package)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ActionKind {
    Apply,
    SkipUpToDate,
    SkipUnreachable,
    BlockedPreflight,
}

/// Detailed dry-run plan entry for one `(endpoint, package)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedDeploy {
    pub endpoint: String,
    pub package: String,
    pub strategy: Strategy,
    pub action: ActionKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desired_rev: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preflights: Vec<PreflightResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Full output of `fleet-deploy plan` (or `push` without `--apply`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployPlan {
    pub builds: Vec<PlannedBuild>,
    pub items: Vec<PlannedDeploy>,
}

/// Execution result state for one `(endpoint, package)` deploy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeployOutcome {
    DryRun,
    Deployed,
    UpToDate,
    Unreachable,
    PreflightFailed,
    Failed,
}

/// Execution report entry for one `(endpoint, package)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployEntryReport {
    pub endpoint: String,
    pub package: String,
    pub strategy: Strategy,
    pub outcome: DeployOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desired_rev: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version_after: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preflights: Vec<PreflightResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions_taken: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub duration_ms: u64,
}

/// Build execution report for one deduplicated `(package, target)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildReport {
    pub package: String,
    pub target: String,
    pub cmd: String,
    pub skipped: bool,
    pub succeeded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub duration_ms: u64,
}

/// Full output of `fleet-deploy push [--apply]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployReport {
    pub apply: bool,
    pub builds: Vec<BuildReport>,
    pub entries: Vec<DeployEntryReport>,
}

impl DeployReport {
    /// Computes direct CLI exit code:
    /// - `1` if any build or endpoint failed or failed preflight;
    /// - `75` if no hard failure occurred, but >= 1 endpoint was unreachable;
    /// - `0` otherwise.
    pub fn exit_code(&self) -> u8 {
        if self.builds.iter().any(|b| !b.succeeded)
            || self.entries.iter().any(|e| {
                matches!(
                    e.outcome,
                    DeployOutcome::Failed | DeployOutcome::PreflightFailed
                )
            })
        {
            return 1;
        }
        if self
            .entries
            .iter()
            .any(|e| e.outcome == DeployOutcome::Unreachable)
        {
            return crate::EXIT_PARTIAL_UNREACHABLE;
        }
        0
    }
}
