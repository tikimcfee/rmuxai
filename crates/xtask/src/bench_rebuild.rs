//! `xtask bench-rebuild`: isolated Cargo rebuild cache-contract and regression harness.
//!
//! Adapted from Blood's `bdev bench-rebuild` (`v0.0.28`) for Cargo + copy-on-write worktrees:
//! stages an isolated disposable `git clone --local --quiet --no-hardlinks` copy of this
//! repository in a private `0700` scratch directory outside the checkout, builds into an isolated
//! `CARGO_TARGET_DIR`, and asserts fail-closed rebuild & artifact-parity contracts across:
//!
//! 1. `cold` (1 run): `compiled_units >= 1`, records `baseline_sha256`.
//! 2. `noop` (`runs` runs): `compiled_units == 0` and `sha256 == baseline_sha256`.
//! 3. `wt_cow` (1 run unless `--skip-wt-cow`): clones `<scratch>/target` via `cp -a --reflink=auto`
//!    (stripping `incremental/`) + clones `<scratch>/repo` into a sibling, asserts
//!    `fresh_units > 0` and `hit_ratio >= 0.80`.
//! 4. `edit_leaf` (`runs` runs) + `revert_leaf` (1 run): appends a uniquely tagged
//!    `#[doc(hidden)] #[inline(never)] pub fn __bench_rebuild_leaf_probe() -> u32` to the leaf
//!    crate's `src/lib.rs`, asserting `compiled_units >= 1` and `sha256 != baseline_sha256`;
//!    reverts exact original bytes and asserts `compiled_units >= 1` and
//!    `sha256 == baseline_sha256`.
//! 5. `edit_mid` (`runs` runs) + `revert_mid` (1 run): same probe on `crates/agent-wire/src/lib.rs`,
//!    asserting `compiled_units >= 2` and `sha256 != baseline_sha256`, then reverting and
//!    asserting `compiled_units >= 2` and `sha256 == baseline_sha256`.
//!
//! Note on artifact hashing: under `[profile.dev]` incremental compilation, `rustc` embeds a
//! random per-session suffix in each `.rcgu.o` member name inside `.rlib` archives, so raw `.rlib`
//! bytes differ across incremental recompiles even when reverted to identical source. Cargo emits
//! the crate's deterministic `.rmeta` right beside `.rlib` in `compiler-artifact.filenames`;
//! `.rmeta` hashes the full crate metadata + HIR-body-dependent SVH without random session IDs,
//! so we verify `.rlib` exists when emitted and hash `.rmeta` (falling back to `.rlib` only if no
//! `.rmeta` is present).

use crate::run::{capture, run as run_program};
use crate::wt::{clone_tree, strip_incremental_dirs};
use clap::{Args, ValueEnum};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read as _, Write as _};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::Instant;

pub const SCHEMA_VERSION: u32 = 1;
const MIN_RUNS: usize = 1;
const MAX_RUNS: usize = 20;
const MIN_WT_COW_HIT_RATIO: f64 = 0.80;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Slice {
    /// `-p agent-wire -p agent-base --lib` (fast cold build, `agent-wire` -> `agent-base` cascade).
    #[default]
    Core,
    /// `-p agent-wire -p agent-bus --lib` (includes `vendor/zenoh` to catch `build.rs` cache-busters).
    Bus,
}

impl Slice {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Core => "core",
            Self::Bus => "bus",
        }
    }

    fn cargo_args(self) -> &'static [&'static str] {
        match self {
            Self::Core => &["-p", "agent-wire", "-p", "agent-base", "--lib"],
            Self::Bus => &["-p", "agent-wire", "-p", "agent-bus", "--lib"],
        }
    }

    fn leaf_lib_name(self) -> &'static str {
        match self {
            Self::Core => "agent_base",
            Self::Bus => "agent_bus",
        }
    }

    fn leaf_file(self) -> &'static str {
        match self {
            Self::Core => "crates/agent-base/src/lib.rs",
            Self::Bus => "crates/agent-bus/src/lib.rs",
        }
    }

    fn mid_file(self) -> &'static str {
        "crates/agent-wire/src/lib.rs"
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    #[default]
    Table,
    Json,
}

#[derive(Args, Debug, Clone)]
pub struct BenchRebuildArgs {
    /// Crate slice to benchmark (`core` or `bus`).
    #[arg(long, value_enum, default_value_t = Slice::Core)]
    pub slice: Slice,
    /// Timed runs per repeated scenario (`noop`, `edit_leaf`, `edit_mid`; 1..=20).
    #[arg(long, default_value_t = 3, value_name = "N")]
    pub runs: usize,
    /// Parent directory for the private 0700 scratch directory (default: /var/tmp if dir, else
    /// temp dir). Benchmarks HEAD (not uncommitted edits); dropped on normal exit (Ctrl-C leaves
    /// scratch in /var/tmp to age out).
    #[arg(long, value_name = "DIR")]
    pub work_dir: Option<PathBuf>,
    /// Write schema-1 JSON report (or comparison report in offline mode) atomically to this path.
    #[arg(long, value_name = "FILE")]
    pub out: Option<PathBuf>,
    /// Output format on stdout.
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    pub format: OutputFormat,
    /// Baseline schema-1 JSON report to compare against.
    #[arg(long, value_name = "BASE.json")]
    pub compare: Option<PathBuf>,
    /// Candidate schema-1 JSON report for offline comparison (requires `--compare`).
    #[arg(long, value_name = "NEW.json", requires = "compare")]
    pub candidate: Option<PathBuf>,
    /// Maximum allowed median wall-time regression percentage (finite, >= 0.0).
    #[arg(long, default_value_t = 15.0, value_name = "PCT")]
    pub max_regression_pct: f64,
    /// Minimum absolute median wall-time delta in ms before flagging a regression (finite, >= 0.0).
    #[arg(long, default_value_t = 20.0, value_name = "MS")]
    pub noise_floor_ms: f64,
    /// Exit 1 on timing regression or missing comparison row (live cache/parity contract failures
    /// always exit 1).
    #[arg(long)]
    pub fail_on_regression: bool,
    /// Skip the sibling copy-on-write worktree scenario (`wt_cow`).
    #[arg(long)]
    pub skip_wt_cow: bool,
    /// Retain the scratch directory on exit instead of removing it.
    #[arg(long)]
    pub keep_work: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Sample {
    pub wall_ms: f64,
    pub compiled_units: usize,
    pub fresh_units: usize,
    pub hit_ratio: f64,
    pub sha256: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub compiled_unit_names: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ScenarioRow {
    pub scenario: String,
    pub runs: usize,
    pub ok: bool,
    pub median_wall_ms: f64,
    pub min_wall_ms: f64,
    pub max_wall_ms: f64,
    pub median_compiled_units: f64,
    pub median_fresh_units: f64,
    pub median_hit_ratio: f64,
    pub samples: Vec<Sample>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BenchReport {
    pub schema: u32,
    pub repo: String,
    pub slice: Slice,
    pub git_rev: String,
    pub rustc_version: String,
    pub cargo_version: String,
    pub runs: usize,
    pub baseline_sha256: String,
    pub all_ok: bool,
    pub failures: Vec<String>,
    pub rows: Vec<ScenarioRow>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompareStatus {
    Pass,
    Regressed,
    Missing,
    ContractFail,
    Invalid,
}

impl CompareStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Regressed => "REGRESSED",
            Self::Missing => "MISSING",
            Self::ContractFail => "CONTRACT_FAIL",
            Self::Invalid => "INVALID",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CompareRow {
    pub scenario: String,
    pub base_median_ms: Option<f64>,
    pub cand_median_ms: Option<f64>,
    pub delta_ms: Option<f64>,
    pub delta_pct: Option<f64>,
    pub status: CompareStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CompareReport {
    pub schema: u32,
    pub max_regression_pct: f64,
    pub noise_floor_ms: f64,
    pub passed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    pub failures: Vec<String>,
    pub rows: Vec<CompareRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CargoBuildSummary {
    pub compiled_units: usize,
    pub fresh_units: usize,
    pub compiled_unit_names: Vec<String>,
    pub leaf_rmeta: Option<PathBuf>,
    pub leaf_rlib: Option<PathBuf>,
}

impl CargoBuildSummary {
    pub fn hit_ratio(&self) -> f64 {
        let total = self.compiled_units + self.fresh_units;
        if total == 0 {
            0.0
        } else {
            self.fresh_units as f64 / total as f64
        }
    }
}

#[derive(Deserialize)]
struct CargoMessage {
    reason: String,
    #[serde(default)]
    fresh: Option<bool>,
    #[serde(default)]
    target: Option<CargoTarget>,
    #[serde(default)]
    filenames: Vec<String>,
}

#[derive(Deserialize)]
struct CargoTarget {
    name: String,
    #[serde(default)]
    kind: Vec<String>,
}

struct ScratchGuard {
    path: PathBuf,
    keep: bool,
}

impl ScratchGuard {
    fn create(parent: &Path, keep: bool) -> Result<Self, String> {
        fs::create_dir_all(parent)
            .map_err(|e| format!("cannot create work-dir {}: {e}", parent.display()))?;
        let dir = tempfile::Builder::new()
            .prefix("rmuxai-bench-rebuild-")
            .tempdir_in(parent)
            .map_err(|e| format!("cannot create scratch dir in {}: {e}", parent.display()))?;
        let path = dir.keep();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
                .map_err(|e| format!("cannot chmod 0700 {}: {e}", path.display()))?;
        }
        if keep {
            eprintln!("bench-rebuild: keeping scratch dir {}", path.display());
        }
        Ok(Self { path, keep })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScratchGuard {
    fn drop(&mut self) {
        if !self.keep
            && let Err(e) = fs::remove_dir_all(&self.path)
            && e.kind() != io::ErrorKind::NotFound
        {
            eprintln!(
                "bench-rebuild: warning: failed to remove {}: {e}",
                self.path.display()
            );
        }
    }
}

pub fn validate_args(args: &BenchRebuildArgs) -> Result<(), String> {
    if !(MIN_RUNS..=MAX_RUNS).contains(&args.runs) {
        return Err(format!(
            "--runs must be in {MIN_RUNS}..={MAX_RUNS}, got {}",
            args.runs
        ));
    }
    if !args.max_regression_pct.is_finite() || args.max_regression_pct < 0.0 {
        return Err(format!(
            "--max-regression-pct must be finite and >= 0.0, got {}",
            args.max_regression_pct
        ));
    }
    if !args.noise_floor_ms.is_finite() || args.noise_floor_ms < 0.0 {
        return Err(format!(
            "--noise-floor-ms must be finite and >= 0.0, got {}",
            args.noise_floor_ms
        ));
    }
    if args.candidate.is_some() && args.compare.is_none() {
        return Err("--candidate requires --compare".to_owned());
    }
    Ok(())
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if matches!(out.components().next_back(), Some(Component::Normal(_))) {
                    out.pop();
                } else if !matches!(
                    out.components().next_back(),
                    Some(Component::RootDir | Component::Prefix(_))
                ) {
                    out.push(comp);
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// Resolves `path` to a canonical form by canonicalizing its deepest existing ancestor and
/// appending any non-existent trailing components.
fn canonicalize_best_effort(path: &Path) -> PathBuf {
    let mut probe = path;
    let mut tail = Vec::new();
    loop {
        if let Ok(canon) = fs::canonicalize(probe) {
            let mut full = canon;
            for part in tail.into_iter().rev() {
                full.push(part);
            }
            return lexical_normalize(&full);
        }
        let Some(name) = probe.file_name() else {
            return lexical_normalize(path);
        };
        tail.push(name.to_os_string());
        match probe.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => probe = parent,
            _ => return lexical_normalize(path),
        }
    }
}

/// Refuses any `work_dir` equal to or nested inside `repo_root`, checking both lexical
/// normalization and symlink-resolved canonical ancestry.
pub fn ensure_outside_repo(repo_root: &Path, work_dir: &Path) -> Result<(), String> {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
    let abs_repo = if repo_root.is_absolute() {
        repo_root.to_path_buf()
    } else {
        cwd.join(repo_root)
    };
    let abs_work = if work_dir.is_absolute() {
        work_dir.to_path_buf()
    } else {
        cwd.join(work_dir)
    };

    let lex_repo = lexical_normalize(&abs_repo);
    let lex_work = lexical_normalize(&abs_work);
    if lex_work == lex_repo || lex_work.starts_with(&lex_repo) {
        return Err(format!(
            "--work-dir {} must be outside the repository {}",
            work_dir.display(),
            repo_root.display()
        ));
    }

    let canon_repo = canonicalize_best_effort(&lex_repo);
    let canon_work = canonicalize_best_effort(&lex_work);
    if canon_work == canon_repo || canon_work.starts_with(&canon_repo) {
        return Err(format!(
            "--work-dir {} resolves inside the repository {} (via {})",
            work_dir.display(),
            repo_root.display(),
            canon_work.display()
        ));
    }
    Ok(())
}

/// Parses `cargo build --message-format=json` stdout lines, counting `compiler-artifact` units
/// (`compiled_units` when `fresh == false`, `fresh_units` when `fresh == true`) and locating the
/// leaf library crate's `.rmeta` and `.rlib` paths.
pub fn parse_cargo_json(stdout: &str, leaf_lib_name: &str) -> Result<CargoBuildSummary, String> {
    let mut compiled_units = 0usize;
    let mut fresh_units = 0usize;
    let mut compiled_unit_names = Vec::new();
    let mut leaf_rmeta = None;
    let mut leaf_rlib = None;

    for (idx, raw) in stdout.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || !line.starts_with('{') {
            continue;
        }
        let msg: CargoMessage = serde_json::from_str(line)
            .map_err(|e| format!("invalid Cargo JSON on line {}: {e}", idx + 1))?;
        if msg.reason != "compiler-artifact" {
            continue;
        }
        if msg.fresh.unwrap_or(false) {
            fresh_units += 1;
        } else {
            compiled_units += 1;
            if let Some(target) = &msg.target {
                compiled_unit_names.push(target.name.clone());
            }
        }
        if let Some(target) = &msg.target
            && target.name == leaf_lib_name
            && target.kind.iter().any(|k| k == "lib" || k == "rlib")
        {
            for file in &msg.filenames {
                if file.ends_with(".rmeta") {
                    leaf_rmeta = Some(PathBuf::from(file));
                } else if file.ends_with(".rlib") {
                    leaf_rlib = Some(PathBuf::from(file));
                }
            }
        }
    }

    Ok(CargoBuildSummary {
        compiled_units,
        fresh_units,
        compiled_unit_names,
        leaf_rmeta,
        leaf_rlib,
    })
}

fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file = File::open(path)
        .map_err(|e| format!("cannot open artifact {} to hash: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("cannot read artifact {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    Ok(hex)
}

fn hash_leaf_artifact(summary: &CargoBuildSummary, leaf_lib_name: &str) -> Result<String, String> {
    if let Some(rlib) = &summary.leaf_rlib {
        let meta =
            fs::metadata(rlib).map_err(|e| format!("missing leaf rlib {}: {e}", rlib.display()))?;
        if meta.len() == 0 {
            return Err(format!("leaf rlib {} is empty", rlib.display()));
        }
    }
    let target_artifact = summary
        .leaf_rmeta
        .as_deref()
        .or(summary.leaf_rlib.as_deref())
        .ok_or_else(|| {
            format!("Cargo JSON emitted no .rmeta or .rlib artifact for leaf crate {leaf_lib_name}")
        })?;
    sha256_file(target_artifact)
}

fn stats(values: &[f64]) -> (f64, f64, f64) {
    if values.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let n = sorted.len();
    let median = if n % 2 == 1 {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
    };
    (median, sorted[0], sorted[n - 1])
}

fn summarize_row(scenario: &str, samples: Vec<Sample>, failures: &mut Vec<String>) -> ScenarioRow {
    let mut ok = !samples.is_empty();
    for (idx, sample) in samples.iter().enumerate() {
        if !sample.ok {
            ok = false;
            let detail = sample.reason.as_deref().unwrap_or("contract violation");
            failures.push(format!("{scenario}[{}]: {detail}", idx + 1));
        }
    }
    let walls: Vec<f64> = samples.iter().map(|s| s.wall_ms).collect();
    let compiled: Vec<f64> = samples.iter().map(|s| s.compiled_units as f64).collect();
    let fresh: Vec<f64> = samples.iter().map(|s| s.fresh_units as f64).collect();
    let ratios: Vec<f64> = samples.iter().map(|s| s.hit_ratio).collect();
    let (median_wall_ms, min_wall_ms, max_wall_ms) = stats(&walls);
    let (median_compiled_units, _, _) = stats(&compiled);
    let (median_fresh_units, _, _) = stats(&fresh);
    let (median_hit_ratio, _, _) = stats(&ratios);

    ScenarioRow {
        scenario: scenario.to_owned(),
        runs: samples.len(),
        ok,
        median_wall_ms,
        min_wall_ms,
        max_wall_ms,
        median_compiled_units,
        median_fresh_units,
        median_hit_ratio,
        samples,
    }
}

enum Contract<'a> {
    Cold,
    Noop {
        baseline_sha256: &'a str,
    },
    WtCow,
    Edit {
        min_compiled: usize,
        baseline_sha256: &'a str,
    },
    Revert {
        min_compiled: usize,
        baseline_sha256: &'a str,
    },
}

fn check_contract(
    contract: Contract<'_>,
    compiled_units: usize,
    fresh_units: usize,
    hit_ratio: f64,
    sha256: &str,
    compiled_unit_names: &[String],
) -> Option<String> {
    let unit_list = || -> String {
        if compiled_unit_names.is_empty() {
            String::new()
        } else {
            format!(" (recompiled: {})", compiled_unit_names.join(", "))
        }
    };
    match contract {
        Contract::Cold => {
            if compiled_units < 1 {
                Some(format!(
                    "expected compiled_units >= 1, got {compiled_units}"
                ))
            } else {
                None
            }
        }
        Contract::Noop { baseline_sha256 } => {
            let mut errs = Vec::new();
            if compiled_units != 0 {
                errs.push(format!(
                    "expected compiled_units == 0 on noop, got {compiled_units}{}",
                    unit_list()
                ));
            }
            if sha256 != baseline_sha256 {
                errs.push(format!(
                    "noop sha256 mismatch: got {sha256}, baseline {baseline_sha256}"
                ));
            }
            (!errs.is_empty()).then(|| errs.join("; "))
        }
        Contract::WtCow => {
            let mut errs = Vec::new();
            if fresh_units == 0 {
                errs.push("expected fresh_units > 0 in CoW sibling worktree".to_owned());
            }
            if hit_ratio < MIN_WT_COW_HIT_RATIO {
                errs.push(format!(
                    "CoW hit ratio {hit_ratio:.3} < required {MIN_WT_COW_HIT_RATIO:.2} \
                     (fresh={fresh_units}, compiled={compiled_units}{})",
                    unit_list()
                ));
            }
            (!errs.is_empty()).then(|| errs.join("; "))
        }
        Contract::Edit {
            min_compiled,
            baseline_sha256,
        } => {
            let mut errs = Vec::new();
            if compiled_units < min_compiled {
                errs.push(format!(
                    "expected compiled_units >= {min_compiled}, got {compiled_units}{}",
                    unit_list()
                ));
            }
            if sha256 == baseline_sha256 {
                errs.push(format!(
                    "expected artifact sha256 to change from baseline {baseline_sha256}"
                ));
            }
            (!errs.is_empty()).then(|| errs.join("; "))
        }
        Contract::Revert {
            min_compiled,
            baseline_sha256,
        } => {
            let mut errs = Vec::new();
            if compiled_units < min_compiled {
                errs.push(format!(
                    "expected compiled_units >= {min_compiled}, got {compiled_units}{}",
                    unit_list()
                ));
            }
            if sha256 != baseline_sha256 {
                errs.push(format!(
                    "revert sha256 mismatch: got {sha256}, expected baseline {baseline_sha256}"
                ));
            }
            (!errs.is_empty()).then(|| errs.join("; "))
        }
    }
}

fn run_cargo_sample(
    repo_dir: &Path,
    target_dir: &Path,
    slice: Slice,
    contract: Contract<'_>,
) -> Result<Sample, String> {
    let t0 = Instant::now();
    let out = Command::new("cargo")
        .arg("build")
        .args(slice.cargo_args())
        .arg("--message-format=json")
        .current_dir(repo_dir)
        .env("CARGO_TARGET_DIR", target_dir)
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .output()
        .map_err(|e| format!("cannot run cargo build: {e}"))?;
    let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let tail: Vec<&str> = stderr.lines().rev().take(20).collect();
        let tail_joined = tail.into_iter().rev().collect::<Vec<_>>().join("\n");
        return Err(format!(
            "cargo build failed ({}) in {}:\n{tail_joined}",
            out.status,
            repo_dir.display()
        ));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let summary = parse_cargo_json(&stdout, slice.leaf_lib_name())?;
    let sha256 = hash_leaf_artifact(&summary, slice.leaf_lib_name())?;
    let hit_ratio = summary.hit_ratio();
    let reason = check_contract(
        contract,
        summary.compiled_units,
        summary.fresh_units,
        hit_ratio,
        &sha256,
        &summary.compiled_unit_names,
    );
    Ok(Sample {
        wall_ms,
        compiled_units: summary.compiled_units,
        fresh_units: summary.fresh_units,
        hit_ratio,
        sha256,
        ok: reason.is_none(),
        compiled_unit_names: summary.compiled_unit_names,
        reason,
    })
}

fn probe_snippet(symbol: &str, run_idx: usize) -> String {
    let pad = "_".repeat(run_idx);
    let val = 0x5242_0000u32.wrapping_add(run_idx as u32);
    format!(
        "\n// bench-rebuild probe {run_idx} {pad}\n\
         #[doc(hidden)]\n\
         #[inline(never)]\n\
         pub fn {symbol}() -> u32 {{\n    {val:#010x}\n}}\n"
    )
}

fn write_bytes(path: &Path, bytes: &[u8]) -> Result<(), String> {
    fs::write(path, bytes).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

fn default_work_dir() -> PathBuf {
    let var_tmp = Path::new("/var/tmp");
    if var_tmp.is_dir() {
        var_tmp.to_path_buf()
    } else {
        std::env::temp_dir()
    }
}

fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|e| format!("cannot create parent dir {}: {e}", parent.display()))?;
    let mut json =
        serde_json::to_string_pretty(value).map_err(|e| format!("json serialize: {e}"))?;
    json.push('\n');
    let mut tmp = tempfile::NamedTempFile::new_in(parent)
        .map_err(|e| format!("cannot create temp file in {}: {e}", parent.display()))?;
    tmp.write_all(json.as_bytes())
        .and_then(|()| tmp.flush())
        .map_err(|e| format!("cannot write temp file for {}: {e}", path.display()))?;
    tmp.persist(path)
        .map_err(|e| format!("cannot atomically persist {}: {}", path.display(), e.error))?;
    Ok(())
}

pub fn load_report(path: &Path) -> Result<BenchReport, String> {
    let raw = fs::read_to_string(path)
        .map_err(|e| format!("cannot read report {}: {e}", path.display()))?;
    let report: BenchReport = serde_json::from_str(&raw)
        .map_err(|e| format!("cannot parse report {}: {e}", path.display()))?;
    if report.schema != SCHEMA_VERSION {
        return Err(format!(
            "unsupported report schema {} in {} (expected {SCHEMA_VERSION})",
            report.schema,
            path.display()
        ));
    }
    Ok(report)
}

pub fn compare_reports(
    base: &BenchReport,
    cand: &BenchReport,
    max_regression_pct: f64,
    noise_floor_ms: f64,
) -> CompareReport {
    let mut failures = Vec::new();
    let mut warnings = Vec::new();
    if base.schema != SCHEMA_VERSION {
        failures.push(format!(
            "baseline report schema {} != expected {SCHEMA_VERSION}",
            base.schema
        ));
    }
    if cand.schema != SCHEMA_VERSION {
        failures.push(format!(
            "candidate report schema {} != expected {SCHEMA_VERSION}",
            cand.schema
        ));
    }
    if base.repo != cand.repo {
        failures.push(format!(
            "repo mismatch: baseline={} candidate={}",
            base.repo, cand.repo
        ));
    }
    if base.slice != cand.slice {
        failures.push(format!(
            "slice mismatch: baseline={} candidate={}",
            base.slice.as_str(),
            cand.slice.as_str()
        ));
    }
    if base.rustc_version != cand.rustc_version {
        warnings.push(format!(
            "rustc_version differs: baseline=\"{}\" candidate=\"{}\"",
            base.rustc_version, cand.rustc_version
        ));
    }
    if base.runs != cand.runs {
        warnings.push(format!(
            "measured runs differ: baseline={} candidate={}",
            base.runs, cand.runs
        ));
    }
    if !base.all_ok {
        failures.push(format!(
            "baseline report failed contracts (all_ok=false): {}",
            base.failures.join("; ")
        ));
    }
    if !cand.all_ok {
        failures.push(format!(
            "candidate report failed contracts (all_ok=false): {}",
            cand.failures.join("; ")
        ));
    }

    let cand_by_name: BTreeMap<&str, &ScenarioRow> = cand
        .rows
        .iter()
        .map(|row| (row.scenario.as_str(), row))
        .collect();

    let mut rows = Vec::with_capacity(base.rows.len());
    for base_row in &base.rows {
        let Some(cand_row) = cand_by_name.get(base_row.scenario.as_str()) else {
            failures.push(format!(
                "missing scenario in candidate: {}",
                base_row.scenario
            ));
            rows.push(CompareRow {
                scenario: base_row.scenario.clone(),
                base_median_ms: Some(base_row.median_wall_ms),
                cand_median_ms: None,
                delta_ms: None,
                delta_pct: None,
                status: CompareStatus::Missing,
            });
            continue;
        };

        if !base_row.median_wall_ms.is_finite()
            || base_row.median_wall_ms < 0.0
            || !cand_row.median_wall_ms.is_finite()
            || cand_row.median_wall_ms < 0.0
        {
            failures.push(format!(
                "invalid median_wall_ms in {}: base={}, cand={}",
                base_row.scenario, base_row.median_wall_ms, cand_row.median_wall_ms
            ));
            rows.push(CompareRow {
                scenario: base_row.scenario.clone(),
                base_median_ms: Some(base_row.median_wall_ms),
                cand_median_ms: Some(cand_row.median_wall_ms),
                delta_ms: None,
                delta_pct: None,
                status: CompareStatus::Invalid,
            });
            continue;
        }

        let delta_ms = cand_row.median_wall_ms - base_row.median_wall_ms;
        let delta_pct = if base_row.median_wall_ms > 0.0 {
            Some((delta_ms / base_row.median_wall_ms) * 100.0)
        } else if delta_ms == 0.0 {
            Some(0.0)
        } else {
            None
        };

        let status = if !cand_row.ok {
            failures.push(format!(
                "scenario {} failed contract in candidate",
                base_row.scenario
            ));
            CompareStatus::ContractFail
        } else {
            let pct_exceeded = match delta_pct {
                Some(pct) => pct > max_regression_pct,
                None => delta_ms > 0.0,
            };
            if pct_exceeded && delta_ms > noise_floor_ms {
                let pct_label = delta_pct
                    .map(|p| format!("{p:+.1}%"))
                    .unwrap_or_else(|| "+inf%".to_owned());
                failures.push(format!(
                    "scenario {} regressed: {:.1}ms -> {:.1}ms ({delta_ms:+.1}ms, {pct_label}; \
                     limits: >{max_regression_pct:.1}% and >{noise_floor_ms:.1}ms)",
                    base_row.scenario, base_row.median_wall_ms, cand_row.median_wall_ms
                ));
                CompareStatus::Regressed
            } else {
                CompareStatus::Pass
            }
        };

        rows.push(CompareRow {
            scenario: base_row.scenario.clone(),
            base_median_ms: Some(base_row.median_wall_ms),
            cand_median_ms: Some(cand_row.median_wall_ms),
            delta_ms: Some(delta_ms),
            delta_pct,
            status,
        });
    }

    CompareReport {
        schema: SCHEMA_VERSION,
        max_regression_pct,
        noise_floor_ms,
        passed: failures.is_empty(),
        warnings,
        failures,
        rows,
    }
}

fn format_report_table(report: &BenchReport) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "repo={} slice={} rev={} runs={} all_ok={}",
        report.repo,
        report.slice.as_str(),
        report.git_rev,
        report.runs,
        report.all_ok
    );
    let _ = writeln!(
        out,
        "rustc=\"{}\" cargo=\"{}\"",
        report.rustc_version, report.cargo_version
    );
    let _ = writeln!(
        out,
        "{:<12} {:>4} {:>5} {:>10} {:>10} {:>10} {:>9} {:>7} {:>6}",
        "scenario", "runs", "ok", "med_ms", "min_ms", "max_ms", "compiled", "fresh", "hit%"
    );
    for row in &report.rows {
        let _ = writeln!(
            out,
            "{:<12} {:>4} {:>5} {:>10.1} {:>10.1} {:>10.1} {:>9.1} {:>7.1} {:>5.1}%",
            row.scenario,
            row.runs,
            row.ok,
            row.median_wall_ms,
            row.min_wall_ms,
            row.max_wall_ms,
            row.median_compiled_units,
            row.median_fresh_units,
            row.median_hit_ratio * 100.0
        );
    }
    for f in &report.failures {
        let _ = writeln!(out, "FAIL: {f}");
    }
    out
}

fn format_compare_table(cmp: &CompareReport) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "compare passed={} max_regression_pct={:.1}% noise_floor_ms={:.1}ms",
        cmp.passed, cmp.max_regression_pct, cmp.noise_floor_ms
    );
    let _ = writeln!(
        out,
        "{:<12} {:>10} {:>10} {:>10} {:>9} {:<13}",
        "scenario", "base_ms", "cand_ms", "delta_ms", "delta%", "status"
    );
    for row in &cmp.rows {
        let base_s = row
            .base_median_ms
            .map(|v| format!("{v:.1}"))
            .unwrap_or_else(|| "-".to_owned());
        let cand_s = row
            .cand_median_ms
            .map(|v| format!("{v:.1}"))
            .unwrap_or_else(|| "-".to_owned());
        let dms_s = row
            .delta_ms
            .map(|v| format!("{v:+.1}"))
            .unwrap_or_else(|| "-".to_owned());
        let dpct_s = row
            .delta_pct
            .map(|v| format!("{v:+.1}%"))
            .unwrap_or_else(|| "-".to_owned());
        let _ = writeln!(
            out,
            "{:<12} {:>10} {:>10} {:>10} {:>9} {:<13}",
            row.scenario,
            base_s,
            cand_s,
            dms_s,
            dpct_s,
            row.status.as_str()
        );
    }
    for w in &cmp.warnings {
        let _ = writeln!(out, "WARN: {w}");
    }
    for f in &cmp.failures {
        let _ = writeln!(out, "FAIL: {f}");
    }
    out
}

fn execute_suite(args: &BenchRebuildArgs) -> Result<BenchReport, String> {
    let repo_root = PathBuf::from(
        capture(Command::new("git").args(["rev-parse", "--show-toplevel"]))?.trim_end(),
    );
    let git_rev = capture(Command::new("git").arg("-C").arg(&repo_root).args([
        "rev-parse",
        "--short",
        "HEAD",
    ]))?
    .trim()
    .to_owned();
    let rustc_version = capture(
        Command::new("rustc")
            .arg("--version")
            .current_dir(&repo_root),
    )?
    .trim()
    .to_owned();
    let cargo_version = capture(
        Command::new("cargo")
            .arg("--version")
            .current_dir(&repo_root),
    )?
    .trim()
    .to_owned();

    let work_parent = args.work_dir.clone().unwrap_or_else(default_work_dir);
    ensure_outside_repo(&repo_root, &work_parent)?;
    let scratch = ScratchGuard::create(&work_parent, args.keep_work)?;

    let staged_repo = scratch.path().join("repo");
    let staged_target = scratch.path().join("target");
    run_program(
        Command::new("git")
            .args(["clone", "--local", "--quiet", "--no-hardlinks", "--"])
            .arg(&repo_root)
            .arg(&staged_repo),
    )?;

    let leaf_path = staged_repo.join(args.slice.leaf_file());
    let mid_path = staged_repo.join(args.slice.mid_file());
    let leaf_orig = fs::read(&leaf_path)
        .map_err(|e| format!("cannot read staged leaf file {}: {e}", leaf_path.display()))?;
    let mid_orig = fs::read(&mid_path)
        .map_err(|e| format!("cannot read staged mid file {}: {e}", mid_path.display()))?;

    let mut failures = Vec::new();
    let mut rows = Vec::new();

    // 1. cold (1 run)
    let cold_sample = run_cargo_sample(&staged_repo, &staged_target, args.slice, Contract::Cold)?;
    let baseline_sha256 = cold_sample.sha256.clone();
    rows.push(summarize_row("cold", vec![cold_sample], &mut failures));

    // 2. noop (`runs` runs)
    let mut noop_samples = Vec::with_capacity(args.runs);
    for _ in 0..args.runs {
        noop_samples.push(run_cargo_sample(
            &staged_repo,
            &staged_target,
            args.slice,
            Contract::Noop {
                baseline_sha256: &baseline_sha256,
            },
        )?);
    }
    rows.push(summarize_row("noop", noop_samples, &mut failures));

    // 3. wt_cow (1 run unless --skip-wt-cow)
    if !args.skip_wt_cow {
        let cow_repo = scratch.path().join("repo-cow");
        let cow_target = scratch.path().join("target-cow");
        // Clone target before repo so git writes fresh mtimes on workspace sources (matching `wt start`).
        clone_tree(&staged_target, &cow_target)?;
        strip_incremental_dirs(&cow_target)?;
        run_program(
            Command::new("git")
                .args(["clone", "--local", "--quiet", "--no-hardlinks", "--"])
                .arg(&staged_repo)
                .arg(&cow_repo),
        )?;
        let cow_sample = run_cargo_sample(&cow_repo, &cow_target, args.slice, Contract::WtCow)?;
        rows.push(summarize_row("wt_cow", vec![cow_sample], &mut failures));
    }

    // 4. edit_leaf (`runs` runs) + revert_leaf (1 run)
    let mut edit_leaf_samples = Vec::with_capacity(args.runs);
    for i in 1..=args.runs {
        let mut edited = leaf_orig.clone();
        edited.extend_from_slice(probe_snippet("__bench_rebuild_leaf_probe", i).as_bytes());
        write_bytes(&leaf_path, &edited)?;
        edit_leaf_samples.push(run_cargo_sample(
            &staged_repo,
            &staged_target,
            args.slice,
            Contract::Edit {
                min_compiled: 1,
                baseline_sha256: &baseline_sha256,
            },
        )?);
    }
    rows.push(summarize_row("edit_leaf", edit_leaf_samples, &mut failures));

    write_bytes(&leaf_path, &leaf_orig)?;
    let revert_leaf_sample = run_cargo_sample(
        &staged_repo,
        &staged_target,
        args.slice,
        Contract::Revert {
            min_compiled: 1,
            baseline_sha256: &baseline_sha256,
        },
    )?;
    rows.push(summarize_row(
        "revert_leaf",
        vec![revert_leaf_sample],
        &mut failures,
    ));

    // 5. edit_mid (`runs` runs) + revert_mid (1 run)
    let mut edit_mid_samples = Vec::with_capacity(args.runs);
    for i in 1..=args.runs {
        let mut edited = mid_orig.clone();
        edited.extend_from_slice(probe_snippet("__bench_rebuild_mid_probe", i).as_bytes());
        write_bytes(&mid_path, &edited)?;
        edit_mid_samples.push(run_cargo_sample(
            &staged_repo,
            &staged_target,
            args.slice,
            Contract::Edit {
                min_compiled: 2,
                baseline_sha256: &baseline_sha256,
            },
        )?);
    }
    rows.push(summarize_row("edit_mid", edit_mid_samples, &mut failures));

    write_bytes(&mid_path, &mid_orig)?;
    let revert_mid_sample = run_cargo_sample(
        &staged_repo,
        &staged_target,
        args.slice,
        Contract::Revert {
            min_compiled: 2,
            baseline_sha256: &baseline_sha256,
        },
    )?;
    rows.push(summarize_row(
        "revert_mid",
        vec![revert_mid_sample],
        &mut failures,
    ));

    let all_ok = failures.is_empty();
    Ok(BenchReport {
        schema: SCHEMA_VERSION,
        repo: "rmuxai".to_owned(),
        slice: args.slice,
        git_rev,
        rustc_version,
        cargo_version,
        runs: args.runs,
        baseline_sha256,
        all_ok,
        failures,
        rows,
    })
}

pub fn run(args: &BenchRebuildArgs) -> Result<(), String> {
    validate_args(args)?;

    // Offline comparison mode: `--compare BASE.json --candidate NEW.json` (no cargo run).
    if let (Some(base_path), Some(cand_path)) = (&args.compare, &args.candidate) {
        let base = load_report(base_path)?;
        let cand = load_report(cand_path)?;
        let cmp = compare_reports(&base, &cand, args.max_regression_pct, args.noise_floor_ms);
        if let Some(out_path) = &args.out {
            atomic_write_json(out_path, &cmp)?;
        }
        match args.format {
            OutputFormat::Table => print!("{}", format_compare_table(&cmp)),
            OutputFormat::Json => {
                let json = serde_json::to_string_pretty(&cmp)
                    .map_err(|e| format!("json serialize: {e}"))?;
                println!("{json}");
            }
        }
        if args.fail_on_regression && !cmp.passed {
            return Err(format!(
                "bench-rebuild comparison failed ({} issue(s))",
                cmp.failures.len()
            ));
        }
        return Ok(());
    }

    let report = execute_suite(args)?;
    if let Some(out_path) = &args.out {
        atomic_write_json(out_path, &report)?;
    }

    if let Some(base_path) = &args.compare {
        let base = load_report(base_path)?;
        let cmp = compare_reports(&base, &report, args.max_regression_pct, args.noise_floor_ms);
        match args.format {
            OutputFormat::Table => {
                print!("{}", format_report_table(&report));
                println!();
                print!("{}", format_compare_table(&cmp));
            }
            OutputFormat::Json => {
                let json = serde_json::to_string_pretty(&cmp)
                    .map_err(|e| format!("json serialize: {e}"))?;
                println!("{json}");
            }
        }
        if !report.all_ok {
            return Err(format!(
                "bench-rebuild contract failure ({} issue(s))",
                report.failures.len()
            ));
        }
        if args.fail_on_regression && !cmp.passed {
            return Err(format!(
                "bench-rebuild comparison failed ({} issue(s))",
                cmp.failures.len()
            ));
        }
        return Ok(());
    }

    match args.format {
        OutputFormat::Table => print!("{}", format_report_table(&report)),
        OutputFormat::Json => {
            let json = serde_json::to_string_pretty(&report)
                .map_err(|e| format!("json serialize: {e}"))?;
            println!("{json}");
        }
    }
    if !report.all_ok {
        return Err(format!(
            "bench-rebuild contract failure ({} issue(s))",
            report.failures.len()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct HarnessCli {
        #[command(flatten)]
        args: BenchRebuildArgs,
    }

    fn sample_report(rows: Vec<(&str, f64, bool)>, all_ok: bool) -> BenchReport {
        BenchReport {
            schema: SCHEMA_VERSION,
            repo: "rmuxai".to_owned(),
            slice: Slice::Core,
            git_rev: "6207c90d".to_owned(),
            rustc_version: "rustc 1.101.0".to_owned(),
            cargo_version: "cargo 1.101.0".to_owned(),
            runs: 3,
            baseline_sha256: "deadbeef".to_owned(),
            all_ok,
            failures: if all_ok {
                Vec::new()
            } else {
                vec!["noop[1]: compiled_units != 0".to_owned()]
            },
            rows: rows
                .into_iter()
                .map(|(name, med, ok)| ScenarioRow {
                    scenario: name.to_owned(),
                    runs: 1,
                    ok,
                    median_wall_ms: med,
                    min_wall_ms: med,
                    max_wall_ms: med,
                    median_compiled_units: 1.0,
                    median_fresh_units: 10.0,
                    median_hit_ratio: 0.9,
                    samples: vec![Sample {
                        wall_ms: med,
                        compiled_units: 1,
                        fresh_units: 10,
                        hit_ratio: 0.9,
                        sha256: "deadbeef".to_owned(),
                        ok,
                        compiled_unit_names: Vec::new(),
                        reason: (!ok).then(|| "failed".to_owned()),
                    }],
                })
                .collect(),
        }
    }

    #[test]
    fn parse_cargo_json_counts_fresh_compiled_and_finds_leaf() {
        let stream = r#"
{"reason":"build-script-executed","package_id":"serde"}
{"reason":"compiler-artifact","target":{"name":"serde","kind":["lib"]},"filenames":["/t/libserde.rlib"],"fresh":true}
{"reason":"compiler-artifact","target":{"name":"agent_wire","kind":["lib"]},"filenames":["/t/libagent_wire.rlib","/t/libagent_wire.rmeta"]}
{"reason":"compiler-artifact","target":{"name":"agent_base","kind":["lib"]},"filenames":["/t/libagent_base.rlib","/t/libagent_base.rmeta"],"fresh":false}
{"reason":"compiler-artifact","target":{"name":"agent_base","kind":["custom-build"]},"filenames":["/t/build_script","/t/build_script.rmeta"],"fresh":true}
{"reason":"build-finished","success":true}
"#;
        let summary = parse_cargo_json(stream, "agent_base").unwrap();
        assert_eq!(summary.compiled_units, 2);
        assert_eq!(summary.fresh_units, 2);
        assert_eq!(summary.compiled_unit_names, ["agent_wire", "agent_base"]);
        assert!((summary.hit_ratio() - 0.5).abs() < 1e-9);
        assert_eq!(
            summary.leaf_rlib.as_deref(),
            Some(Path::new("/t/libagent_base.rlib"))
        );
        assert_eq!(
            summary.leaf_rmeta.as_deref(),
            Some(Path::new("/t/libagent_base.rmeta"))
        );
    }

    #[test]
    fn contracts_stats_summarize_and_atomic_json_roundtrip() {
        let units = vec!["zenoh".to_owned(), "agent_bus".to_owned()];

        assert!(check_contract(Contract::Cold, 1, 0, 0.0, "abc", &units).is_none());
        assert!(check_contract(Contract::Cold, 0, 0, 0.0, "abc", &[]).is_some());

        assert!(
            check_contract(
                Contract::Noop {
                    baseline_sha256: "abc"
                },
                0,
                10,
                1.0,
                "abc",
                &[]
            )
            .is_none()
        );
        let noop_err = check_contract(
            Contract::Noop {
                baseline_sha256: "abc",
            },
            2,
            8,
            0.8,
            "def",
            &units,
        )
        .unwrap();
        assert!(
            noop_err.contains("recompiled: zenoh, agent_bus") && noop_err.contains("sha256"),
            "{noop_err}"
        );

        assert!(check_contract(Contract::WtCow, 2, 18, 0.9, "abc", &[]).is_none());
        assert!(check_contract(Contract::WtCow, 5, 5, 0.5, "abc", &units).is_some());
        assert!(check_contract(Contract::WtCow, 5, 0, 0.0, "abc", &units).is_some());

        assert!(
            check_contract(
                Contract::Edit {
                    min_compiled: 2,
                    baseline_sha256: "abc"
                },
                2,
                8,
                0.8,
                "def",
                &units,
            )
            .is_none()
        );
        assert!(
            check_contract(
                Contract::Edit {
                    min_compiled: 2,
                    baseline_sha256: "abc"
                },
                1,
                9,
                0.9,
                "abc",
                &units,
            )
            .is_some()
        );

        assert!(
            check_contract(
                Contract::Revert {
                    min_compiled: 1,
                    baseline_sha256: "abc"
                },
                1,
                9,
                0.9,
                "abc",
                &units,
            )
            .is_none()
        );
        assert!(
            check_contract(
                Contract::Revert {
                    min_compiled: 1,
                    baseline_sha256: "abc"
                },
                1,
                9,
                0.9,
                "def",
                &units,
            )
            .is_some()
        );

        assert_eq!(stats(&[]), (0.0, 0.0, 0.0));
        assert_eq!(stats(&[30.0, 10.0, 20.0]), (20.0, 10.0, 30.0));
        assert_eq!(stats(&[40.0, 10.0, 20.0, 30.0]), (25.0, 10.0, 40.0));

        let mut failures = Vec::new();
        let row = summarize_row(
            "noop",
            vec![
                Sample {
                    wall_ms: 10.0,
                    compiled_units: 0,
                    fresh_units: 10,
                    hit_ratio: 1.0,
                    sha256: "a".to_owned(),
                    ok: true,
                    compiled_unit_names: Vec::new(),
                    reason: None,
                },
                Sample {
                    wall_ms: 30.0,
                    compiled_units: 2,
                    fresh_units: 8,
                    hit_ratio: 0.8,
                    sha256: "a".to_owned(),
                    ok: false,
                    compiled_unit_names: units,
                    reason: Some("recompiled: zenoh, agent_bus".to_owned()),
                },
            ],
            &mut failures,
        );
        assert!(!row.ok);
        assert_eq!(row.median_wall_ms, 20.0);
        assert_eq!(failures, ["noop[2]: recompiled: zenoh, agent_bus"]);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested/report.json");
        let rep = sample_report(vec![("cold", 123.5, true)], true);
        atomic_write_json(&path, &rep).unwrap();
        assert_eq!(load_report(&path).unwrap(), rep);
    }

    #[test]
    fn comparator_handles_pass_noise_floor_regress_missing_and_contract_fail() {
        let base = sample_report(
            vec![
                ("cold", 10_000.0, true),
                ("noop", 120.0, true),
                ("edit_leaf", 500.0, true),
                ("edit_mid", 800.0, true),
            ],
            true,
        );

        // 1. Pass + noise floor absorption:
        //    - cold +5% (+500ms, within 15%) -> Pass
        //    - noop +15% (+18ms, below 20ms noise floor) -> Pass
        //    - edit_leaf -10% -> Pass
        //    - edit_mid +14% (+112ms, within 15%) -> Pass
        let cand_pass = sample_report(
            vec![
                ("cold", 10_500.0, true),
                ("noop", 138.0, true),
                ("edit_leaf", 450.0, true),
                ("edit_mid", 912.0, true),
            ],
            true,
        );
        let cmp = compare_reports(&base, &cand_pass, 15.0, 20.0);
        assert!(cmp.passed, "{:?}", cmp.failures);
        assert!(cmp.warnings.is_empty());
        assert!(cmp.rows.iter().all(|r| r.status == CompareStatus::Pass));

        // 2. Real regression: edit_leaf +25% AND +125ms > 20ms -> Regressed
        let cand_reg = sample_report(
            vec![
                ("cold", 10_000.0, true),
                ("noop", 120.0, true),
                ("edit_leaf", 625.0, true),
                ("edit_mid", 800.0, true),
            ],
            true,
        );
        let cmp_reg = compare_reports(&base, &cand_reg, 15.0, 20.0);
        assert!(!cmp_reg.passed);
        assert_eq!(cmp_reg.rows[2].status, CompareStatus::Regressed);

        // 3. Zero-baseline handling: 0 -> 0 passes; 0 -> 25ms (> 20ms floor) regresses.
        let z_base = sample_report(vec![("noop", 0.0, true)], true);
        let z_same = sample_report(vec![("noop", 0.0, true)], true);
        let cmp_z0 = compare_reports(&z_base, &z_same, 15.0, 20.0);
        assert!(cmp_z0.passed);
        assert_eq!(cmp_z0.rows[0].delta_pct, Some(0.0));
        let z_slow = sample_report(vec![("noop", 25.0, true)], true);
        let cmp_z1 = compare_reports(&z_base, &z_slow, 15.0, 20.0);
        assert!(!cmp_z1.passed);
        assert_eq!(cmp_z1.rows[0].delta_pct, None);
        assert_eq!(cmp_z1.rows[0].status, CompareStatus::Regressed);

        // 4. Negative median fails as Invalid; repo mismatch fails; rustc mismatch warns only.
        let cand_neg = sample_report(vec![("cold", -1.0, true)], true);
        let cmp_neg = compare_reports(&base, &cand_neg, 15.0, 20.0);
        assert!(!cmp_neg.passed);
        assert_eq!(cmp_neg.rows[0].status, CompareStatus::Invalid);

        let mut wrong_repo = cand_pass.clone();
        wrong_repo.repo = "other".to_owned();
        assert!(!compare_reports(&base, &wrong_repo, 15.0, 20.0).passed);

        let mut diff_rustc = cand_pass.clone();
        diff_rustc.rustc_version = "rustc 1.103.0-nightly".to_owned();
        let cmp_warn = compare_reports(&base, &diff_rustc, 15.0, 20.0);
        assert!(cmp_warn.passed);
        assert!(
            cmp_warn
                .warnings
                .iter()
                .any(|w| w.contains("rustc_version"))
        );

        // 5. Missing row -> Missing & failed
        let cand_missing = sample_report(
            vec![
                ("cold", 10_000.0, true),
                ("noop", 120.0, true),
                ("edit_leaf", 500.0, true),
            ],
            true,
        );
        let cmp_missing = compare_reports(&base, &cand_missing, 15.0, 20.0);
        assert!(!cmp_missing.passed);
        assert_eq!(cmp_missing.rows[3].status, CompareStatus::Missing);

        // 6. Candidate contract failure -> failed even with faster timings
        let cand_bad = sample_report(
            vec![
                ("cold", 9_000.0, true),
                ("noop", 100.0, false),
                ("edit_leaf", 400.0, true),
                ("edit_mid", 700.0, true),
            ],
            false,
        );
        let cmp_bad = compare_reports(&base, &cand_bad, 15.0, 20.0);
        assert!(!cmp_bad.passed);
        assert_eq!(cmp_bad.rows[1].status, CompareStatus::ContractFail);
    }

    #[test]
    fn ancestry_guard_rejects_same_nested_dotdot_and_symlink_into_repo() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("repo");
        let outside = dir.path().join("scratch");
        fs::create_dir_all(repo.join("crates")).unwrap();
        fs::create_dir_all(&outside).unwrap();

        ensure_outside_repo(&repo, &outside).unwrap();
        ensure_outside_repo(&repo, &outside.join("new-sub")).unwrap();

        // Exact repo, nested existing, nested non-existent, and `..` traversal into repo.
        assert!(ensure_outside_repo(&repo, &repo).is_err());
        assert!(ensure_outside_repo(&repo, &repo.join("crates")).is_err());
        assert!(ensure_outside_repo(&repo, &repo.join("nonexistent/sub")).is_err());
        assert!(ensure_outside_repo(&repo, &outside.join("../repo/sub")).is_err());

        // Symlink outside repo pointing inside repo must also be rejected.
        #[cfg(unix)]
        {
            let link = outside.join("sneaky-link");
            std::os::unix::fs::symlink(repo.join("crates"), &link).unwrap();
            assert!(ensure_outside_repo(&repo, &link).is_err());
            assert!(ensure_outside_repo(&repo, &link.join("child")).is_err());
        }
    }

    #[test]
    fn cli_parsing_and_validation() {
        let parsed = HarnessCli::try_parse_from([
            "bench-rebuild",
            "--slice",
            "bus",
            "--runs",
            "5",
            "--format",
            "json",
            "--max-regression-pct",
            "10.5",
            "--noise-floor-ms",
            "25",
            "--fail-on-regression",
            "--skip-wt-cow",
            "--keep-work",
            "--compare",
            "base.json",
            "--candidate",
            "new.json",
        ])
        .unwrap();
        validate_args(&parsed.args).unwrap();
        assert_eq!(parsed.args.slice, Slice::Bus);
        assert_eq!(parsed.args.runs, 5);
        assert_eq!(parsed.args.format, OutputFormat::Json);
        assert!(parsed.args.fail_on_regression);
        assert!(parsed.args.skip_wt_cow);
        assert!(parsed.args.keep_work);

        // `--candidate` without `--compare` is rejected by clap.
        assert!(HarnessCli::try_parse_from(["bench-rebuild", "--candidate", "new.json"]).is_err());

        // Out-of-range `--runs`, negative/NaN thresholds fail validation.
        let mut bad = HarnessCli::try_parse_from(["bench-rebuild"]).unwrap().args;
        bad.runs = 0;
        assert!(validate_args(&bad).is_err());
        bad.runs = 21;
        assert!(validate_args(&bad).is_err());
        bad.runs = 3;
        bad.max_regression_pct = -1.0;
        assert!(validate_args(&bad).is_err());
        bad.max_regression_pct = f64::NAN;
        assert!(validate_args(&bad).is_err());
        bad.max_regression_pct = 15.0;
        bad.noise_floor_ms = f64::INFINITY;
        assert!(validate_args(&bad).is_err());
    }
}
