//! Fast read-only grounding snapshot (`agent ground`): composes multi-repo
//! `agent-source` git state, cross-repo `Cargo.toml` git-rev pin lag (including
//! stale adjacent SHA comments), live fleet + task/artifact state, optional
//! `agent-dream::claims` handoff verification, and `disk-sweep` dry-run summary
//! into one typed `Serialize + Deserialize` [`GroundSnapshot`].
//!
//! Pure analysis functions are separated from local filesystem / `agent-source` /
//! `disk-sweep` I/O so every predicate is deterministically unit-testable without
//! touching live host state.

mod pins;

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use agent_bus::{FleetView, TaskArtifact, TaskItem, TaskState};
use agent_dream::claims::{
    DocText, Leads, PathLead, UnitLead, count_retired_in_docs, default_remote_cues,
    default_renames, extract_build_ids, extract_local_abs_and_home_paths, extract_unit_names,
    find_departed_agent_mentions, match_build_leads, parse_git_grep_builds, unit_exists,
};
use agent_source::{GitSource, Source as _};
use serde::{Deserialize, Serialize};

pub use pins::{
    CargoGitPin, PinCheckSummary, RevCompareOutcome, UncheckedPin, compute_pin_drift_with,
    detect_pin_drift, extract_cargo_git_pins, extract_cargo_git_pins_checked,
    find_stale_comment_shas, is_valid_hex_sha,
};

/// Per-repo read timeout keeping `agent ground` comfortably under 1 second.
pub const GROUND_GIT_TIMEOUT: Duration = Duration::from_millis(800);

/// One linked worktree attached to a repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkedWorktreeState {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    pub locked: bool,
    pub prunable: bool,
}

/// Read-only git state snapshot of one repository via `agent-source`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoGroundState {
    pub name: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_main_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_main_sha: Option<String>,
    /// Commits `origin/main..HEAD` (`None` if counting failed or no `origin/main`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ahead: Option<usize>,
    /// Commits `HEAD..origin/main` (`None` if counting failed or no `origin/main`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub behind: Option<usize>,
    /// Dirty/untracked entries in `git status` (`None` if `git status` failed — fail closed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dirty_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub linked_worktrees: Vec<LinkedWorktreeState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Relationship between a pinned git `rev` and the local upstream repo's `origin/main`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PinRelation {
    #[default]
    Current,
    Behind,
    Ahead,
    UnknownRev,
    InvalidRev,
    Diverged,
    Unchecked,
}

impl PinRelation {
    pub const fn as_str(self) -> &'static str {
        match self {
            PinRelation::Current => "current",
            PinRelation::Behind => "behind",
            PinRelation::Ahead => "ahead",
            PinRelation::UnknownRev => "unknown_rev",
            PinRelation::InvalidRev => "invalid_rev",
            PinRelation::Diverged => "diverged",
            PinRelation::Unchecked => "unchecked",
        }
    }
}

/// An adjacent comment in `Cargo.toml` citing a commit SHA that disagrees with `rev = "..."`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaleCommentSha {
    pub line: usize,
    pub sha: String,
    pub comment: String,
}

/// Cross-repo `Cargo.toml` git-rev pin lag and/or stale adjacent SHA comment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinDrift {
    pub consumer_repo: String,
    pub manifest_path: String,
    pub line: usize,
    pub dependency: String,
    pub git_url: String,
    pub pinned_rev: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_origin_main_sha: Option<String>,
    #[serde(default)]
    pub relation: PinRelation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits_behind: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commits_ahead: Option<usize>,
    /// True when `pinned_rev` lags behind local `origin/main`.
    pub behind_origin_main: bool,
    /// True when `pinned_rev` has genuinely diverged from `origin/main` (neither ancestor nor descendant).
    pub diverged: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stale_comment_shas: Vec<StaleCommentSha>,
}

/// Compact summary of one live agent in [`HostFleetSummary`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBrief {
    pub name: String,
    pub status: String,
    pub backend: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flags: Vec<String>,
}

/// Compact fleet summary for one host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostFleetSummary {
    pub host: String,
    pub reachable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub agent_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<AgentBrief>,
    pub running_jobs: usize,
    pub open_friction: usize,
    pub stale_handoffs: usize,
}

/// Fleet snapshot section of [`GroundSnapshot`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetGroundSummary {
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub degraded_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hosts: Vec<HostFleetSummary>,
}

impl FleetGroundSummary {
    /// Converts a [`FleetView`] into a compact typed summary.
    pub fn from_fleet_view(view: &FleetView, degraded_reason: Option<String>) -> Self {
        fn collect_agents(nodes: &[agent_bus::FleetAgent], out: &mut Vec<AgentBrief>) {
            for a in nodes {
                out.push(AgentBrief {
                    name: a.name.clone(),
                    status: a.status.clone(),
                    backend: a.backend.clone(),
                    flags: a.flags.clone(),
                });
                collect_agents(&a.children, out);
            }
        }

        let hosts = view
            .hosts
            .iter()
            .map(|h| {
                let mut agents = Vec::new();
                collect_agents(&h.agents, &mut agents);
                HostFleetSummary {
                    host: h.host.clone(),
                    reachable: h.reachable && h.error.is_empty(),
                    error: (!h.error.is_empty()).then(|| h.error.clone()),
                    agent_count: agents.len(),
                    agents,
                    running_jobs: h.jobs.len(),
                    open_friction: h.friction.as_ref().map_or(0, |f| f.open.max(0) as usize),
                    stale_handoffs: h.handoffs.len(),
                }
            })
            .collect();
        Self {
            available: true,
            degraded_reason,
            hosts,
        }
    }

    pub fn unavailable(reason: String) -> Self {
        Self {
            available: false,
            degraded_reason: Some(reason),
            hosts: Vec::new(),
        }
    }
}

/// Compact summary of an open/active/blocked task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskBrief {
    pub id: String,
    pub state: String,
    pub priority: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub check_rev: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub head_rev: String,
}

/// Compact summary of a landed-uncleaned cleanup artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactBrief {
    pub id: i64,
    pub item_id: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub host: String,
    pub ref_value: String,
}

/// Open/active tasks and landed-uncleaned artifacts section of [`GroundSnapshot`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskGroundSummary {
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub degraded_reason: Option<String>,
    pub open_count: usize,
    pub active_count: usize,
    pub blocked_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open_and_active: Vec<TaskBrief>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub landed_uncleaned_artifacts: Vec<ArtifactBrief>,
}

impl TaskGroundSummary {
    /// Builds a typed summary from task items and landed-uncleaned artifacts.
    pub fn from_items_and_artifacts(
        items: &[TaskItem],
        artifacts: &[TaskArtifact],
        degraded_reason: Option<String>,
    ) -> Self {
        let mut open_count = 0usize;
        let mut active_count = 0usize;
        let mut blocked_count = 0usize;
        let mut open_and_active = Vec::new();

        for it in items {
            match it.state {
                TaskState::Open => {
                    open_count += 1;
                    open_and_active.push(TaskBrief::from_item(it));
                }
                TaskState::Active => {
                    active_count += 1;
                    open_and_active.push(TaskBrief::from_item(it));
                }
                TaskState::Blocked => {
                    blocked_count += 1;
                }
                TaskState::Done | TaskState::Cancelled => {}
            }
        }
        open_and_active.sort_by(|a, b| {
            a.priority
                .cmp(&b.priority)
                .then_with(|| a.state.cmp(&b.state))
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut landed_uncleaned_artifacts: Vec<ArtifactBrief> = artifacts
            .iter()
            .map(|a| ArtifactBrief {
                id: a.id,
                item_id: a.item_id.clone(),
                kind: a.kind.as_str().to_string(),
                host: a.host.clone(),
                ref_value: a.ref_value.clone(),
            })
            .collect();
        landed_uncleaned_artifacts.sort_by_key(|a| a.id);

        Self {
            available: true,
            degraded_reason,
            open_count,
            active_count,
            blocked_count,
            open_and_active,
            landed_uncleaned_artifacts,
        }
    }

    pub fn unavailable(reason: String) -> Self {
        Self {
            available: false,
            degraded_reason: Some(reason),
            ..Default::default()
        }
    }
}

impl TaskBrief {
    fn from_item(it: &TaskItem) -> Self {
        Self {
            id: it.id.clone(),
            state: it.state.as_str().to_string(),
            priority: it.priority,
            owner: it.owner.clone(),
            source: it.source.clone(),
            title: it.title.clone(),
            check_rev: it.check_rev.clone(),
            head_rev: it.head_rev.clone(),
        }
    }
}

/// Result of running `agent-dream::claims` factual checks on `--handoff FILE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffClaimsSummary {
    pub file: String,
    pub clean: bool,
    pub leads: Leads,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// One candidate item from a `disk-sweep` dry-run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskSweepEntry {
    pub section: String,
    pub action: String,
    pub path: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_kb: Option<u64>,
}

/// Dry-run reclaimable disk summary produced via `disk-sweep`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskSweepSummary {
    pub available: bool,
    pub dev_dir: String,
    pub vt_dir: String,
    pub idle_days: u64,
    pub reclaimable_kb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_usage: Option<String>,
    pub reclaimable_count: usize,
    pub kept_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<DiskSweepEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl DiskSweepSummary {
    /// Converts a [`disk_sweep::SweepReport`] into a typed `Serialize + Deserialize` summary.
    pub fn from_report(report: &disk_sweep::SweepReport) -> Self {
        let mut reclaimable_count = 0usize;
        let mut kept_count = 0usize;
        let items: Vec<DiskSweepEntry> = report
            .items
            .iter()
            .map(|i| {
                if i.action == "would-rm" || i.action == "rm" {
                    reclaimable_count += 1;
                } else if i.action == "keep" {
                    kept_count += 1;
                }
                DiskSweepEntry {
                    section: i.section.to_string(),
                    action: i.action.to_string(),
                    path: i.path.clone(),
                    reason: i.reason.clone(),
                    size_kb: i.size_kb,
                }
            })
            .collect();
        Self {
            available: true,
            dev_dir: report.dev_dir.clone(),
            vt_dir: report.vt_dir.clone(),
            idle_days: report.idle_days,
            reclaimable_kb: report.freed_kb,
            disk_usage: report.disk_before.clone(),
            reclaimable_count,
            kept_count,
            items,
            error: None,
        }
    }

    pub fn unavailable(reason: String) -> Self {
        Self {
            available: false,
            error: Some(reason),
            ..Default::default()
        }
    }
}

/// Complete typed grounding snapshot emitted by `agent ground`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroundSnapshot {
    pub generated_at: String,
    pub elapsed_ms: u64,
    pub repos: Vec<RepoGroundState>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pin_drift: Vec<PinDrift>,
    #[serde(default)]
    pub pin_summary: PinCheckSummary,
    pub fleet: FleetGroundSummary,
    pub tasks: TaskGroundSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_claims: Option<HandoffClaimsSummary>,
    pub disk_sweep: DiskSweepSummary,
}

// ---------------------------------------------------------------------------
// Repo discovery & agent-source inspection
// ---------------------------------------------------------------------------

/// Resolves the deduplicated list of repo directories to inspect.
///
/// When `explicit` is non-empty, only those directories are inspected.
/// Otherwise combines `registered_sources`, the repository containing `cwd`
/// (if any), and immediate child git repositories of `cwd` (e.g. a dev root).
pub fn discover_repos(
    explicit: &[PathBuf],
    cwd: &Path,
    registered_sources: &[PathBuf],
) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if !explicit.is_empty() {
        candidates.extend(explicit.iter().cloned());
    } else {
        for p in registered_sources {
            if p.is_dir() {
                candidates.push(p.clone());
            }
        }
        if let Ok(Some(src)) = agent_source::open_if_present(cwd) {
            candidates.push(src.root().to_path_buf());
            if let Ok(Some(primary)) = src.primary_root() {
                candidates.push(primary);
            }
        } else if let Ok(rd) = std::fs::read_dir(cwd) {
            let mut kids: Vec<PathBuf> = rd
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.is_dir() && p.join(".git").exists())
                .collect();
            kids.sort();
            candidates.extend(kids);
        }
    }

    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for p in candidates {
        let canon = std::fs::canonicalize(&p).unwrap_or(p);
        if seen.insert(canon.clone()) {
            out.push(canon);
        }
    }
    out
}

/// Inspects `repo_dirs` in parallel through `agent-source` (strictly read-only).
/// Any worker panic is reported as a repo error entry (never silently dropped).
pub fn inspect_repos(repo_dirs: &[PathBuf]) -> Vec<RepoGroundState> {
    if repo_dirs.is_empty() {
        return Vec::new();
    }
    std::thread::scope(|scope| {
        let handles: Vec<_> = repo_dirs
            .iter()
            .map(|dir| (dir, scope.spawn(move || inspect_one_repo(dir))))
            .collect();
        handles
            .into_iter()
            .map(|(dir, h)| {
                h.join().unwrap_or_else(|_| RepoGroundState {
                    name: dir
                        .file_name()
                        .map(|s| s.to_string_lossy().into_owned())
                        .unwrap_or_else(|| dir.display().to_string()),
                    path: dir.display().to_string(),
                    remote_url: None,
                    branch: None,
                    head_sha: None,
                    origin_main_ref: None,
                    origin_main_sha: None,
                    ahead: None,
                    behind: None,
                    dirty_count: None,
                    linked_worktrees: Vec::new(),
                    error: Some("repo inspection worker panicked".to_string()),
                })
            })
            .collect()
    })
}

/// Inspects a single repository through `agent-source` with bounded timeout.
/// Fail-closed: any git error populates `error` and leaves the affected count `None`.
pub fn inspect_one_repo(dir: &Path) -> RepoGroundState {
    let name = dir
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| dir.display().to_string());
    let path_str = dir.display().to_string();

    let git = match GitSource::open_with_timeout(dir, GROUND_GIT_TIMEOUT) {
        Ok(g) => g,
        Err(e) => {
            return RepoGroundState {
                name,
                path: path_str,
                remote_url: None,
                branch: None,
                head_sha: None,
                origin_main_ref: None,
                origin_main_sha: None,
                ahead: None,
                behind: None,
                dirty_count: None,
                linked_worktrees: Vec::new(),
                error: Some(format!("{e:#}")),
            };
        }
    };

    let mut errors: Vec<String> = Vec::new();
    let root = git.root().to_path_buf();
    let repo_name = root
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or(name);
    let remote_url = match git.remote_url() {
        Ok(u) => u,
        Err(e) => {
            errors.push(format!("remote_url: {e:#}"));
            None
        }
    };
    let branch = match git.current_line() {
        Ok(b) => b,
        Err(e) => {
            errors.push(format!("current_line: {e:#}"));
            None
        }
    };
    let head_sha = match git.head() {
        Ok(h) => h,
        Err(e) => {
            errors.push(format!("head: {e:#}"));
            None
        }
    };

    let (origin_main_ref, origin_main_sha) = match git.published_default_line() {
        Ok(pl) => (Some(pl.name), Some(pl.tip)),
        Err(_) => match git.line_tip("origin/main") {
            Ok(Some(sha)) => (Some("origin/main".to_string()), Some(sha)),
            Ok(None) => (None, None),
            Err(e) => {
                errors.push(format!("origin/main: {e:#}"));
                (None, None)
            }
        },
    };

    let (ahead, behind) = match (&head_sha, &origin_main_sha) {
        (Some(h), Some(om)) if h.eq_ignore_ascii_case(om) => (Some(0), Some(0)),
        (Some(h), Some(om)) => {
            let a = match git.count_between(om, h) {
                Ok(n) => Some(n),
                Err(e) => {
                    errors.push(format!("ahead count: {e:#}"));
                    None
                }
            };
            let b = match git.count_between(h, om) {
                Ok(n) => Some(n),
                Err(e) => {
                    errors.push(format!("behind count: {e:#}"));
                    None
                }
            };
            (a, b)
        }
        _ => (None, None),
    };

    let dirty_count = match git.status_porcelain() {
        Ok(s) => Some(s.lines().filter(|l| !l.trim().is_empty()).count()),
        Err(e) => {
            errors.push(format!("git status: {e:#}"));
            None
        }
    };

    let linked_worktrees = match git.list_worktrees_porcelain() {
        Ok(p) => parse_linked_worktrees(&p, &root),
        Err(e) => {
            errors.push(format!("worktree list: {e:#}"));
            Vec::new()
        }
    };

    RepoGroundState {
        name: repo_name,
        path: root.display().to_string(),
        remote_url,
        branch,
        head_sha,
        origin_main_ref,
        origin_main_sha,
        ahead,
        behind,
        dirty_count,
        linked_worktrees,
        error: (!errors.is_empty()).then(|| errors.join("; ")),
    }
}

/// Pure parser for `git worktree list --porcelain` excluding the primary checkout.
pub fn parse_linked_worktrees(porcelain: &str, primary_root: &Path) -> Vec<LinkedWorktreeState> {
    let primary_canon =
        std::fs::canonicalize(primary_root).unwrap_or_else(|_| primary_root.to_path_buf());
    let mut entries = Vec::new();

    let mut cur_path: Option<String> = None;
    let mut cur_head: Option<String> = None;
    let mut cur_branch: Option<String> = None;
    let mut cur_locked = false;
    let mut cur_prunable = false;

    let flush = |entries: &mut Vec<LinkedWorktreeState>,
                 path: Option<String>,
                 head: Option<String>,
                 branch: Option<String>,
                 locked: bool,
                 prunable: bool| {
        if let Some(p) = path {
            entries.push(LinkedWorktreeState {
                path: p,
                branch,
                head_sha: head,
                locked,
                prunable,
            });
        }
    };

    for line in porcelain.lines() {
        if let Some(rest) = line.strip_prefix("worktree ") {
            flush(
                &mut entries,
                cur_path.take(),
                cur_head.take(),
                cur_branch.take(),
                cur_locked,
                cur_prunable,
            );
            cur_path = Some(rest.trim().to_string());
            cur_locked = false;
            cur_prunable = false;
        } else if let Some(rest) = line.strip_prefix("HEAD ") {
            cur_head = Some(rest.trim().to_string());
        } else if let Some(rest) = line.strip_prefix("branch ") {
            let short = rest
                .trim()
                .strip_prefix("refs/heads/")
                .unwrap_or(rest.trim());
            cur_branch = Some(short.to_string());
        } else if line == "locked" || line.starts_with("locked ") {
            cur_locked = true;
        } else if line == "prunable" || line.starts_with("prunable ") {
            cur_prunable = true;
        }
    }
    flush(
        &mut entries,
        cur_path,
        cur_head,
        cur_branch,
        cur_locked,
        cur_prunable,
    );

    entries
        .into_iter()
        .enumerate()
        .filter(|(idx, wt)| {
            if *idx == 0 {
                return false;
            }
            let p = Path::new(&wt.path);
            let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
            canon != primary_canon
        })
        .map(|(_, wt)| wt)
        .collect()
}

// ---------------------------------------------------------------------------
// Handoff verification via agent-dream::claims
// ---------------------------------------------------------------------------

/// Inputs for verifying a handoff document via `agent-dream::claims`.
#[derive(Debug, Clone, Default)]
pub struct HandoffCheckInputs {
    pub departed_agents: BTreeSet<String>,
    pub live_agents: Vec<String>,
    pub known_units: Option<BTreeSet<String>>,
    pub home_dir: String,
    pub this_host: String,
    pub other_hosts: Vec<String>,
}

/// Runs deterministic `agent-dream::claims` factual checks on `handoff_file`.
pub fn verify_handoff_claims(
    handoff_file: &Path,
    repos: &[RepoGroundState],
    inputs: &HandoffCheckInputs,
) -> HandoffClaimsSummary {
    let display = handoff_file.display().to_string();
    let text = match std::fs::read_to_string(handoff_file) {
        Ok(t) => t,
        Err(e) => {
            return HandoffClaimsSummary {
                file: display,
                clean: false,
                leads: Leads::default(),
                error: Some(format!("reading handoff file: {e}")),
            };
        }
    };

    let canon = std::fs::canonicalize(handoff_file).unwrap_or_else(|_| handoff_file.to_path_buf());
    let matched_repo = repos.iter().find(|r| {
        let rp = Path::new(&r.path);
        canon.starts_with(rp)
    });

    let doc = DocText {
        path: display.clone(),
        project: matched_repo.map(|r| r.path.clone()),
        is_memory: false,
        memory_dir: None,
        text,
    };

    let mut leads = Leads::default();

    // 1. Departed agent mentions
    if !inputs.departed_agents.is_empty() {
        leads.agents =
            find_departed_agent_mentions(&doc, &inputs.departed_agents, &inputs.live_agents);
    }

    // 2. Build/bundle IDs superseded at matched repo HEAD (if any)
    if let Some(repo) = matched_repo {
        let mut prefixes = BTreeSet::new();
        for line in doc.text.lines() {
            for bid in extract_build_ids(line) {
                prefixes.insert(bid.prefix);
            }
        }
        if !prefixes.is_empty()
            && let Ok(git) = GitSource::open_with_timeout(Path::new(&repo.path), GROUND_GIT_TIMEOUT)
        {
            let pattern = format!(
                "({})-[0-9]+(-[0-9a-fA-F]{{6,}})?",
                prefixes.into_iter().collect::<Vec<_>>().join("|")
            );
            let args = ["-n", "-E", &pattern, "HEAD", "--"];
            if let Ok(Some(grep_out)) = git.grep_revision(&args) {
                let hits = parse_git_grep_builds(&grep_out);
                leads.builds = match_build_leads(&[&doc], &repo.path, &hits);
            }
        }
    }

    // 3. Retired names
    for rule in default_renames() {
        let (count, examples) = count_retired_in_docs(&[&doc], &rule);
        if count > 0 {
            leads.retired.push(agent_dream::claims::RetiredLead {
                target: display.clone(),
                target_kind: "handoff".to_string(),
                project: doc.project.clone(),
                from: rule.from,
                to: rule.to,
                count,
                examples,
            });
        }
    }

    // 4. Systemd user units (when caller supplied known units)
    if let Some(ref known) = inputs.known_units {
        for (line, unit) in extract_unit_names(&doc.text) {
            if !unit_exists(&unit, known) {
                leads.units.push(UnitLead {
                    path: display.clone(),
                    line,
                    unit,
                    project: doc.project.clone(),
                });
            }
        }
    }

    // 5. Backticked absolute and `~/` paths on disk
    let cues = default_remote_cues();
    for (line, claimed) in extract_local_abs_and_home_paths(
        &doc.path,
        &doc.text,
        &inputs.this_host,
        &inputs.other_hosts,
        &cues,
    ) {
        let resolved = if let Some(rest) = claimed.strip_prefix("~/") {
            if inputs.home_dir.is_empty() {
                continue;
            }
            format!("{}/{rest}", inputs.home_dir.trim_end_matches('/'))
        } else {
            claimed.clone()
        };
        if !Path::new(&resolved).exists() {
            leads.paths.push(PathLead {
                path: display.clone(),
                line,
                claimed,
                project: doc.project.clone(),
            });
        }
    }

    let clean = leads.is_empty();
    HandoffClaimsSummary {
        file: display,
        clean,
        leads,
        error: None,
    }
}

// ---------------------------------------------------------------------------
// disk-sweep dry-run integration
// ---------------------------------------------------------------------------

/// Runs `disk-sweep` in strictly read-only dry-run mode and returns a typed summary.
pub fn run_disk_sweep_dry_run(dev_dir: &Path, vt_dir: &Path, idle_days: u64) -> DiskSweepSummary {
    let cfg = disk_sweep::SweepConfig {
        dev_dir: dev_dir.to_path_buf(),
        vt_dir: vt_dir.to_path_buf(),
        idle_days,
        apply: false,
        now: SystemTime::now(),
    };
    let active_cwds = disk_sweep::collect_active_cwds();
    let report = disk_sweep::sweep(&cfg, &active_cwds);
    DiskSweepSummary::from_report(&report)
}

// ---------------------------------------------------------------------------
// Text renderer
// ---------------------------------------------------------------------------

/// Formats a [`GroundSnapshot`] into a compact, scannable plain-text report.
pub fn format_ground_text(s: &GroundSnapshot) -> String {
    fn short(sha: &str) -> &str {
        &sha[..sha.len().min(8)]
    }
    let mut out = String::new();

    let _ = writeln!(out, "Ground snapshot ({} ms)", s.elapsed_ms);

    // 1. Repos
    let _ = writeln!(out, "\nRepos ({}):", s.repos.len());
    if s.repos.is_empty() {
        let _ = writeln!(out, "  (none)");
    } else {
        for r in &s.repos {
            let br = r.branch.as_deref().unwrap_or("(detached)");
            let om = r.origin_main_sha.as_deref().map(short).unwrap_or("-");
            let ahead_s = r
                .ahead
                .map(|n| format!("+{n}"))
                .unwrap_or_else(|| "+?".to_string());
            let behind_s = r
                .behind
                .map(|n| format!("-{n}"))
                .unwrap_or_else(|| "-?".to_string());
            let dirty_s = r
                .dirty_count
                .map(|n| n.to_string())
                .unwrap_or_else(|| "?".to_string());
            let wt = if r.linked_worktrees.is_empty() {
                String::new()
            } else {
                format!(", {} wt", r.linked_worktrees.len())
            };
            if let Some(ref err) = r.error {
                let _ = writeln!(
                    out,
                    "  {:<16} {:<18} origin/main={om} ({ahead_s}/{behind_s}, dirty {dirty_s}{wt}) ERROR: {err}",
                    r.name, br
                );
            } else {
                let _ = writeln!(
                    out,
                    "  {:<16} {:<18} origin/main={om} ({ahead_s}/{behind_s}, dirty {dirty_s}{wt})",
                    r.name, br
                );
            }
        }
    }

    // 2. Pin drift
    let _ = writeln!(
        out,
        "\nPin drift: {} drifted ({} compared, {} unchecked)",
        s.pin_drift.len(),
        s.pin_summary.compared_pins,
        s.pin_summary.unchecked_pins,
    );
    for err in &s.pin_summary.parse_errors {
        let _ = writeln!(out, "  PARSE ERROR: {err}");
    }
    if s.pin_drift.is_empty()
        && s.pin_summary.unchecked_pins == 0
        && s.pin_summary.parse_errors.is_empty()
        && s.pin_summary.compared_pins > 0
    {
        let _ = writeln!(out, "  all compared pins match local origin/main");
    } else {
        for p in &s.pin_drift {
            let mut flags = Vec::new();
            match p.relation {
                PinRelation::Behind => {
                    let n = p
                        .commits_behind
                        .map(|c| format!("{c} behind"))
                        .unwrap_or_else(|| "behind".to_string());
                    flags.push(format!(
                        "{n} origin/main ({})",
                        p.target_origin_main_sha
                            .as_deref()
                            .map(short)
                            .unwrap_or("?")
                    ));
                }
                PinRelation::Ahead => {
                    let n = p
                        .commits_ahead
                        .map(|c| format!("{c} ahead of"))
                        .unwrap_or_else(|| "ahead of".to_string());
                    flags.push(format!(
                        "{n} local origin/main ({})",
                        p.target_origin_main_sha
                            .as_deref()
                            .map(short)
                            .unwrap_or("?")
                    ));
                }
                PinRelation::UnknownRev => {
                    flags.push("commit absent from local upstream clone (fetch needed)".to_string())
                }
                PinRelation::InvalidRev => flags.push("invalid non-hex rev".to_string()),
                PinRelation::Diverged => flags.push("diverged from origin/main".to_string()),
                PinRelation::Current | PinRelation::Unchecked => {}
            }
            for sc in &p.stale_comment_shas {
                flags.push(format!("stale comment L{}: {}", sc.line, sc.sha));
            }
            let _ = writeln!(
                out,
                "  {}:{} {} @ {} -> {}",
                p.consumer_repo,
                p.line,
                p.dependency,
                short(&p.pinned_rev),
                flags.join("; ")
            );
        }
        for u in &s.pin_summary.unchecked {
            let _ = writeln!(
                out,
                "  unchecked {}:{} {} @ {} ({})",
                u.consumer_repo,
                u.line,
                u.dependency,
                short(&u.pinned_rev),
                u.reason
            );
        }
    }

    // 3. Fleet
    if s.fleet.available {
        let total_agents: usize = s.fleet.hosts.iter().map(|h| h.agent_count).sum();
        let degraded = s
            .fleet
            .degraded_reason
            .as_deref()
            .map(|r| format!(" ({r})"))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "\nFleet: {} host(s), {} agent(s){degraded}",
            s.fleet.hosts.len(),
            total_agents
        );
        for h in &s.fleet.hosts {
            if !h.reachable {
                let _ = writeln!(
                    out,
                    "  {:<14} unreachable ({})",
                    h.host,
                    h.error.as_deref().unwrap_or("unknown")
                );
            } else {
                let _ = writeln!(
                    out,
                    "  {:<14} {} agent(s), {} job(s), {} open friction, {} stale handoff(s)",
                    h.host, h.agent_count, h.running_jobs, h.open_friction, h.stale_handoffs
                );
            }
        }
    } else {
        let _ = writeln!(
            out,
            "\nFleet: unavailable ({})",
            s.fleet.degraded_reason.as_deref().unwrap_or("unreachable")
        );
    }

    // 4. Tasks & artifacts
    if s.tasks.available {
        let _ = writeln!(
            out,
            "\nTasks: {} active, {} open, {} blocked; {} landed-uncleaned artifact(s)",
            s.tasks.active_count,
            s.tasks.open_count,
            s.tasks.blocked_count,
            s.tasks.landed_uncleaned_artifacts.len(),
        );
        for t in s.tasks.open_and_active.iter().take(10) {
            let owner = if t.owner.is_empty() { "-" } else { &t.owner };
            let _ = writeln!(
                out,
                "  {:<12} {:<7} {:<16} {}",
                t.id, t.state, owner, t.title
            );
        }
        if s.tasks.open_and_active.len() > 10 {
            let _ = writeln!(
                out,
                "  ... and {} more open/active task(s)",
                s.tasks.open_and_active.len() - 10
            );
        }
    } else {
        let _ = writeln!(
            out,
            "\nTasks: unavailable ({})",
            s.tasks.degraded_reason.as_deref().unwrap_or("unreachable")
        );
    }

    // 5. Handoff claims (when requested)
    if let Some(ref hc) = s.handoff_claims {
        if let Some(ref err) = hc.error {
            let _ = writeln!(out, "\nHandoff claims ({}): ERROR {err}", hc.file);
        } else if hc.clean {
            let _ = writeln!(out, "\nHandoff claims ({}): clean", hc.file);
        } else {
            let _ = writeln!(
                out,
                "\nHandoff claims ({}): {} agent, {} build, {} retired, {} unit, {} path lead(s)",
                hc.file,
                hc.leads.agents.len(),
                hc.leads.builds.len(),
                hc.leads.retired.len(),
                hc.leads.units.len(),
                hc.leads.paths.len(),
            );
        }
    }

    // 6. Disk sweep
    if s.disk_sweep.available {
        let gib = (s.disk_sweep.reclaimable_kb as f64) / 1_048_576.0;
        let disk = s
            .disk_sweep
            .disk_usage
            .as_deref()
            .unwrap_or("disk usage unknown");
        let _ = writeln!(
            out,
            "\nDisk sweep (dry-run): {gib:.2}G reclaimable across {} item(s) ({} kept); {disk}",
            s.disk_sweep.reclaimable_count, s.disk_sweep.kept_count
        );
    } else {
        let _ = writeln!(
            out,
            "\nDisk sweep: unavailable ({})",
            s.disk_sweep.error.as_deref().unwrap_or("skipped")
        );
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_inline_and_subtable_cargo_git_pins_with_adjacent_comments() {
        let toml = r#"
[workspace.dependencies]
# Pinned to old commit abc12345 (before protocol bump)
g3d = { git = "https://github.com/example/g3d-termd", rev = "92c2da547b78290f9153c39d4c6a06b6acbaf2f2", default-features = false }
g3d-wire = { git = "https://github.com/example/g3d-termd", rev = "92c2da547b78290f9153c39d4c6a06b6acbaf2f2" } # matches 92c2da54

# Stale comment: bumped to dead1234
[dependencies.helper]
git = "https://github.com/example/helper"
rev = "feed567890abcdef1234567890abcdef12345678"
"#;
        let pins = extract_cargo_git_pins("Cargo.toml", toml);
        assert_eq!(pins.len(), 3);
        assert_eq!(pins[0].dependency, "g3d");
        assert_eq!(
            pins[0].pinned_rev,
            "92c2da547b78290f9153c39d4c6a06b6acbaf2f2"
        );
        let stale0 = find_stale_comment_shas(&pins[0].pinned_rev, &pins[0].adjacent_comments);
        assert_eq!(stale0.len(), 1);
        assert_eq!(stale0[0].sha, "abc12345");

        let stale1 = find_stale_comment_shas(&pins[1].pinned_rev, &pins[1].adjacent_comments);
        assert!(
            stale1.is_empty(),
            "matching comment SHA must not be flagged"
        );

        assert_eq!(pins[2].dependency, "helper");
        let stale2 = find_stale_comment_shas(&pins[2].pinned_rev, &pins[2].adjacent_comments);
        assert_eq!(stale2.len(), 1);
        assert_eq!(stale2[0].sha, "dead1234");
    }

    #[test]
    fn detects_cross_repo_pin_lag_and_stale_comment_even_when_rev_is_current() {
        let repos = vec![
            RepoGroundState {
                name: "consumer".into(),
                path: "/work/consumer".into(),
                remote_url: Some("https://github.com/example/consumer".into()),
                branch: Some("main".into()),
                head_sha: Some("aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111".into()),
                origin_main_ref: Some("origin/main".into()),
                origin_main_sha: Some("aaaa1111aaaa1111aaaa1111aaaa1111aaaa1111".into()),
                ahead: Some(0),
                behind: Some(0),
                dirty_count: Some(0),
                linked_worktrees: Vec::new(),
                error: None,
            },
            RepoGroundState {
                name: "librepo".into(),
                path: "/work/librepo".into(),
                remote_url: Some("https://github.com/example/librepo".into()),
                branch: Some("main".into()),
                head_sha: Some("519eba8031fb6a2c53446db5fa4e8200ea1007e0".into()),
                origin_main_ref: Some("origin/main".into()),
                origin_main_sha: Some("519eba8031fb6a2c53446db5fa4e8200ea1007e0".into()),
                ahead: Some(0),
                behind: Some(0),
                dirty_count: Some(0),
                linked_worktrees: Vec::new(),
                error: None,
            },
        ];

        let manifests = vec![(
            "consumer".into(),
            "/work/consumer/Cargo.toml".into(),
            r#"
[workspace.dependencies]
lib-old = { git = "https://github.com/example/librepo", rev = "92c2da547b78290f9153c39d4c6a06b6acbaf2f2" }
# Still says old 92c2da54 after bump
lib-fresh = { git = "https://github.com/example/librepo", rev = "519eba8031fb6a2c53446db5fa4e8200ea1007e0" }
"#
            .into(),
        )];

        let (drifts, summary) =
            compute_pin_drift_with(&manifests, &repos, |target, pinned, _om| {
                assert_eq!(target, "/work/librepo");
                assert!(pinned.starts_with("92c2da54"));
                RevCompareOutcome::Behind(4)
            });

        assert_eq!(summary.total_pins, 2);
        assert_eq!(summary.compared_pins, 2);
        assert_eq!(summary.unchecked_pins, 0);
        assert_eq!(drifts.len(), 2);
        assert_eq!(drifts[0].dependency, "lib-old");
        assert_eq!(drifts[0].relation, PinRelation::Behind);
        assert!(drifts[0].behind_origin_main);
        assert_eq!(drifts[0].commits_behind, Some(4));
        assert!(!drifts[0].diverged);

        assert_eq!(drifts[1].dependency, "lib-fresh");
        assert_eq!(drifts[1].relation, PinRelation::Current);
        assert!(!drifts[1].behind_origin_main);
        assert_eq!(drifts[1].stale_comment_shas.len(), 1);
        assert_eq!(drifts[1].stale_comment_shas[0].sha, "92c2da54");
    }

    #[test]
    fn pins_distinguish_unchecked_wrong_owner_ahead_unknown_invalid_and_toml_forms() {
        let repos = vec![RepoGroundState {
            name: "librepo".into(),
            path: "/work/librepo".into(),
            remote_url: Some("noreply@github.com:me/librepo.git".into()),
            branch: Some("main".into()),
            head_sha: Some("519eba8031fb6a2c53446db5fa4e8200ea1007e0".into()),
            origin_main_ref: Some("origin/main".into()),
            origin_main_sha: Some("519eba8031fb6a2c53446db5fa4e8200ea1007e0".into()),
            ahead: Some(0),
            behind: Some(0),
            dirty_count: Some(0),
            linked_worktrees: Vec::new(),
            error: None,
        }];

        let manifest = r#"
[dependencies]
# Different owner must NOT match local `me/librepo`!
other-owner = { git = "https://github.com/someone-else/librepo", rev = "1111aaaa1111aaaa1111aaaa1111aaaa1111aaaa" }
# Invalid non-hex rev
bad-rev = { git = "https://github.com/me/librepo", rev = "--help" }
# Ahead of local origin/main
ahead-dep = {
    git = "https://github.com/me/librepo",
    rev = "aaaa2222bbbb3333cccc4444dddd5555eeee6666",
}
# Commit absent locally (unfetched upstream)
missing-dep.git = "https://github.com/me/librepo"
missing-dep.rev = "bbbb3333cccc4444dddd5555eeee6666ffff7777"

[target.'cfg(unix)'.dependencies.unix-dep]
git = "https://github.com/me/librepo"
rev = "519eba8031fb6a2c53446db5fa4e8200ea1007e0"

[patch.crates-io]
patched = { git = "https://github.com/me/librepo", rev = "92c2da547b78290f9153c39d4c6a06b6acbaf2f2" }

[dependencies.no-rev-dep]
git = "https://github.com/me/librepo"

[[bin]]
name = "demo"
path = "src/main.rs"
"#;

        let (drifts, summary) = compute_pin_drift_with(
            &[("app".into(), "Cargo.toml".into(), manifest.into())],
            &repos,
            |_target, rev, _om| {
                if rev.starts_with("aaaa2222") {
                    RevCompareOutcome::Ahead(2)
                } else if rev.starts_with("bbbb3333") {
                    RevCompareOutcome::UnknownRev
                } else {
                    RevCompareOutcome::Behind(3)
                }
            },
        );

        // 6 actual git+rev pins (no-rev-dep + [[bin]] must NOT fabricate a pin!)
        assert_eq!(summary.total_pins, 6);
        assert_eq!(summary.unchecked_pins, 1);
        assert_eq!(summary.unchecked[0].dependency, "other-owner");
        assert_eq!(summary.compared_pins, 5);

        let by_dep: std::collections::BTreeMap<&str, &PinDrift> =
            drifts.iter().map(|d| (d.dependency.as_str(), d)).collect();
        assert_eq!(by_dep["bad-rev"].relation, PinRelation::InvalidRev);
        assert!(!by_dep["bad-rev"].diverged);
        assert_eq!(by_dep["ahead-dep"].relation, PinRelation::Ahead);
        assert_eq!(by_dep["ahead-dep"].commits_ahead, Some(2));
        assert!(!by_dep["ahead-dep"].diverged);
        assert_eq!(by_dep["missing-dep"].relation, PinRelation::UnknownRev);
        assert!(!by_dep["missing-dep"].diverged);
        assert_eq!(by_dep["patched"].relation, PinRelation::Behind);
        assert!(!by_dep.contains_key("unix-dep"));
    }

    #[test]
    fn stale_comment_sha_handles_commit_urls_uppercase_uuids_prose_and_transitions() {
        let pinned = "519eba8031fb6a2c53446db5fa4e8200ea1007e0";
        let comments = vec![
            (1, "See https://github.com/example/r/commit/92C2DA54".into()),
            (
                2,
                "UUID 1234abcd-5678-90ab-cdef-1234567890ab and sha256: 92c2da547b78".into(),
            ),
            (3, "Wait decade2 and c0ffee1 in prose".into()),
            (4, "bumped from 92c2da54 to 519eba80".into()),
            (5, "moved abc12345 -> 519eba80".into()),
        ];
        let stale = find_stale_comment_shas(pinned, &comments);
        assert_eq!(
            stale.len(),
            1,
            "only /commit/92C2DA54 should flag: {stale:#?}"
        );
        assert_eq!(stale[0].line, 1);
        assert_eq!(stale[0].sha, "92c2da54");
    }

    #[test]
    fn inspect_one_repo_fails_closed_on_corrupt_git_index() {
        let tmp = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(tmp.path())
                .args(args)
                .env("GIT_AUTHOR_NAME", "tester")
                .env("GIT_AUTHOR_EMAIL", "noreply@example.invalid")
                .env("GIT_COMMITTER_NAME", "tester")
                .env("GIT_COMMITTER_EMAIL", "noreply@example.invalid")
                .output()
                .unwrap();
            assert!(out.status.success(), "{args:?}: {:?}", out);
        };
        git(&["init", "-b", "main"]);
        std::fs::write(tmp.path().join("a.txt"), "ok\n").unwrap();
        git(&["add", "."]);
        git(&["commit", "-m", "init"]);

        // Corrupt .git/index so `git status` exits non-zero.
        std::fs::write(tmp.path().join(".git/index"), b"not-a-valid-git-index").unwrap();
        let state = inspect_one_repo(tmp.path());
        assert!(
            state.dirty_count.is_none(),
            "corrupt index must NOT report dirty_count=Some(0): {state:#?}"
        );
        assert!(
            state
                .error
                .as_deref()
                .is_some_and(|e| e.contains("git status")),
            "expected git status error: {state:#?}"
        );
    }

    #[test]
    fn parses_linked_worktrees_excluding_primary() {
        let porcelain = "\
worktree /work/repo
HEAD 1111111111111111111111111111111111111111
branch refs/heads/main

worktree /tmp/repo-wt-feat
HEAD 2222222222222222222222222222222222222222
branch refs/heads/feat
locked standing

worktree /tmp/repo-wt-detached
HEAD 3333333333333333333333333333333333333333
detached
prunable gitdir file points to non-existent location
";
        let wts = parse_linked_worktrees(porcelain, Path::new("/work/repo"));
        assert_eq!(wts.len(), 2);
        assert_eq!(wts[0].path, "/tmp/repo-wt-feat");
        assert_eq!(wts[0].branch.as_deref(), Some("feat"));
        assert!(wts[0].locked);
        assert!(!wts[0].prunable);
        assert_eq!(wts[1].path, "/tmp/repo-wt-detached");
        assert_eq!(wts[1].branch, None);
        assert!(wts[1].prunable);
    }

    #[test]
    fn verifies_handoff_claims_for_missing_paths_and_departed_agents() {
        let dir = tempfile::tempdir().unwrap();
        let existing = dir.path().join("present.txt");
        std::fs::write(&existing, "ok").unwrap();

        let handoff = dir.path().join("HANDOFF.md");
        std::fs::write(
            &handoff,
            "# Handoff\nOwner: helper-old\nSee `~/present.txt` and `~/does-not-exist.txt`.\nOld repo gomuxai mentioned.\n",
        )
        .unwrap();

        let inputs = HandoffCheckInputs {
            departed_agents: BTreeSet::from(["helper-old".to_string()]),
            live_agents: vec!["helper-live".to_string()],
            known_units: None,
            home_dir: dir.path().display().to_string(),
            this_host: "testhost".to_string(),
            other_hosts: Vec::new(),
        };
        let summary = verify_handoff_claims(&handoff, &[], &inputs);
        assert!(!summary.clean);
        assert_eq!(summary.leads.agents.len(), 1);
        assert_eq!(summary.leads.agents[0].agent, "helper-old");
        assert_eq!(summary.leads.paths.len(), 1);
        assert_eq!(summary.leads.paths[0].claimed, "~/does-not-exist.txt");
        assert_eq!(summary.leads.retired.len(), 1);
    }

    #[test]
    fn ground_snapshot_roundtrips_through_serde_json() {
        let snap = GroundSnapshot {
            generated_at: "2026-12-25T12:00:00Z".into(),
            elapsed_ms: 42,
            repos: Vec::new(),
            pin_drift: Vec::new(),
            pin_summary: PinCheckSummary::default(),
            fleet: FleetGroundSummary::unavailable("bus down".into()),
            tasks: TaskGroundSummary::unavailable("bus down".into()),
            handoff_claims: None,
            disk_sweep: DiskSweepSummary::unavailable("skipped".into()),
        };
        let json = serde_json::to_string(&snap).unwrap();
        let back: GroundSnapshot = serde_json::from_str(&json).unwrap();
        assert_eq!(snap, back);
    }

    #[test]
    fn disk_sweep_dry_run_summarizes_orphan_target_without_deleting_it() {
        let tmp = tempfile::tempdir().unwrap();
        let dev = tmp.path().join("dev");
        let vt = tmp.path().join("vt");
        let orphan = vt.join("ghost-target");
        std::fs::create_dir_all(&dev).unwrap();
        std::fs::create_dir_all(&orphan).unwrap();
        std::fs::write(orphan.join("artifact.bin"), vec![0u8; 8192]).unwrap();

        let cfg = disk_sweep::SweepConfig {
            dev_dir: dev,
            vt_dir: vt,
            idle_days: 0,
            apply: false,
            now: SystemTime::now() + Duration::from_secs(60),
        };
        let report = disk_sweep::sweep(&cfg, &[]);
        let summary = DiskSweepSummary::from_report(&report);
        assert!(summary.available);
        assert_eq!(summary.reclaimable_count, 1);
        assert!(orphan.exists(), "dry-run must never delete");
    }
}
