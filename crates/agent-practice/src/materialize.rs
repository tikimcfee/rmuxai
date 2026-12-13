//! Safe, declarative, git-aware harness materializer (`agent practice apply`).
//!
//! Design guarantees:
//! - **Plan by default:** [`plan_apply`] computes every file/symlink/exclude/prune
//!   operation without touching disk; [`execute_apply`] performs it only on explicit
//!   caller request.
//! - **Never clobbers user-owned files:** an unmanaged existing file or foreign
//!   symlink is reported as `Blocked` unless `--adopt-existing` / `--force` is set.
//! - **Stale-link pruning:** every managed file and symlink is recorded in
//!   `<data_dir>/practice/applied.json`; items removed from the Practice Store
//!   are pruned automatically on the next apply.
//! - **Worktree-safe `.git/info/exclude`:** when bridging skills inside a git
//!   repository (`--repo`), anchors each created link in `.git/info/exclude` via
//!   `agent-source` (`GitSource::git_path("info/exclude")`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use agent_source::Source as _;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use serde::{Deserialize, Serialize};

use crate::render::{
    agy_plugin_name, render_agy_hooks_json, render_agy_plugin_json, render_agy_repo_plugin_json,
    render_always_on, render_repo_overlay_for_identity,
};
use crate::repo_id::resolve_repo_identity;
use crate::snapshot::{ActivePractice, PracticeLock, write_file_atomic};
use crate::store::PracticeStore;
use crate::{applied_manifest_path, backups_dir, is_safe_ident, rendered_dir};

/// Marker embedded in managed generated Markdown files.
pub const MANAGED_MARKER: &str = "<!-- rmuxai-practice:managed ";

/// Repo-relative path for Claude Code's git-excluded repo/place practice overlay.
pub const CLAUDE_REPO_OVERLAY_REL: &str = ".claude/rules/99-rmuxai-practice.md";

/// Repo-relative path for `agy`'s git-excluded repo/place workspace plugin.
pub const AGY_REPO_PLUGIN_REL: &str = ".agents/plugins/rmuxai-practice-repo";

/// Recorded state of what `agent practice apply` materialized on this host.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedManifest {
    pub store_id: String,
    pub practice_ver: u64,
    pub content_sha256: String,
    pub applied_at: String,
    /// Per-harness applied revision (`"claude" -> 3`, `"agy" -> 3`).
    #[serde(default)]
    pub harnesses: BTreeMap<String, u64>,
    /// Absolute paths of generated regular files managed by `agent practice`.
    #[serde(default)]
    pub managed_files: BTreeSet<String>,
    /// Absolute paths of global symlinks managed by `agent practice`.
    #[serde(default)]
    pub managed_symlinks: BTreeSet<String>,
    /// Repo-local skill bridge symlinks created by `apply --repo`, keyed by
    /// canonical repository path so global `apply` never prunes repo bridges.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub repo_bridges: BTreeMap<String, BTreeSet<String>>,
    /// Repo-local managed overlay files and scoped skill symlinks created by
    /// `apply --repo`, keyed by canonical repository root path.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub repo_overlays: BTreeMap<String, BTreeSet<String>>,
    /// Practice version each `repo_overlays` root was last applied at, keyed
    /// like `repo_overlays`. A separate map so files written before it load
    /// unchanged (a root missing here reads its version from its overlay's
    /// managed header, see [`repo_overlay_statuses`]).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub repo_overlay_vers: BTreeMap<String, u64>,
}

impl AppliedManifest {
    /// Drops every record of repo `root` (overlays, bridges, versions).
    fn forget_repo(&mut self, root: &str) {
        self.repo_overlays.remove(root);
        self.repo_bridges.remove(root);
        self.repo_overlay_vers.remove(root);
    }

    fn is_repo_bridge(&self, path: &str) -> bool {
        self.repo_bridges.values().any(|set| set.contains(path))
    }

    fn is_repo_overlay(&self, path: &str) -> bool {
        self.repo_overlays.values().any(|set| set.contains(path))
    }
}

/// Record of an existing unmanaged file or directory backed up before adoption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupRecord {
    pub original: String,
    pub backup: String,
}

/// Options controlling [`plan_apply`] and [`execute_apply`].
#[derive(Debug, Clone, Default)]
pub struct ApplyOptions {
    pub host: String,
    pub home: PathBuf,
    pub claude_config_dir: Option<PathBuf>,
    pub agent_binary: String,
    /// Rendered `agent` CLI `SKILL.md` from `rmuxai` itself (optional; when
    /// non-empty, installed alongside store skills so `agent` skill never drifts).
    pub agent_skill_markdown: Option<String>,
    /// Explicit harness filter (`claude`, `agy`, `aider`); empty means all detected.
    pub harnesses: Vec<String>,
    /// Optional git repository to materialize repo/place overlays and skill bridges.
    /// When set, only this repository is touched unless [`Self::include_global`] is also true.
    pub repo_dir: Option<PathBuf>,
    /// When [`Self::repo_dir`] is set, also materialize global harness config files
    /// (`~/.claude/CLAUDE.md`, global skills, roles, agy plugin, aider conventions).
    /// Ignored when `repo_dir` is `None` (which always applies globally).
    pub include_global: bool,
    /// Allow replacing existing unmanaged files (e.g. initial migration of `~/.claude/CLAUDE.md`).
    pub adopt_existing: bool,
    /// Allow replacing conflicting foreign symlinks as well.
    pub force: bool,
}

impl ApplyOptions {
    /// Returns whether global harness materialization runs for this apply call:
    /// true whenever `repo_dir` is `None`, or when `include_global` (`--global`)
    /// is explicitly set alongside `repo_dir`.
    pub fn applies_global(&self) -> bool {
        self.repo_dir.is_none() || self.include_global
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PlanAction {
    WriteFile {
        path: String,
        harness: String,
        bytes: usize,
        #[serde(skip)]
        content: Vec<u8>,
        create: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repo_root: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        backup_existing: bool,
    },
    CreateSymlink {
        target: String,
        link: String,
        harness: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repo_root: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        is_overlay: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        backup_existing: bool,
    },
    AddGitExclude {
        exclude_file: String,
        pattern: String,
    },
    PruneFile {
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repo_root: Option<String>,
    },
    PruneSymlink {
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repo_root: Option<String>,
    },
    RemoveDir {
        path: String,
        harness: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        backup_existing: bool,
    },
    Unchanged {
        path: String,
        harness: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repo_root: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        is_overlay: bool,
    },
    Blocked {
        path: String,
        reason: String,
    },
    /// Drop applied.json's records of a repo root whose directory is gone
    /// (its overlay files went with it, so nothing on disk changes).
    ForgetRepo {
        repo_root: String,
    },
}

/// Complete dry-run or execution plan.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ApplyPlan {
    pub store_id: String,
    pub practice_ver: u64,
    pub content_sha256: String,
    pub harnesses: Vec<String>,
    pub actions: Vec<PlanAction>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backups: Vec<BackupRecord>,
    /// Lines worth saying that change nothing: e.g. a recorded repo root that
    /// couldn't be checked, so its records were kept.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl ApplyPlan {
    pub fn has_blocked(&self) -> bool {
        self.actions
            .iter()
            .any(|a| matches!(a, PlanAction::Blocked { .. }))
    }

    pub fn mutation_count(&self) -> usize {
        self.actions
            .iter()
            .filter(|a| {
                matches!(
                    a,
                    PlanAction::WriteFile { .. }
                        | PlanAction::CreateSymlink { .. }
                        | PlanAction::AddGitExclude { .. }
                        | PlanAction::PruneFile { .. }
                        | PlanAction::PruneSymlink { .. }
                        | PlanAction::RemoveDir { .. }
                        | PlanAction::ForgetRepo { .. }
                )
            })
            .count()
    }
}

/// Loads `<data_dir>/practice/applied.json`, returning `None` if absent or unreadable.
pub fn load_applied_manifest(data_dir: impl AsRef<Path>) -> Option<AppliedManifest> {
    load_applied_manifest_checked(data_dir).ok().flatten()
}

/// Loads `<data_dir>/practice/applied.json`, returning `Ok(None)` only when
/// the file does not exist and surfacing parse/IO errors cleanly.
pub fn load_applied_manifest_checked(
    data_dir: impl AsRef<Path>,
) -> Result<Option<AppliedManifest>> {
    let path = applied_manifest_path(data_dir);
    match fs::read(&path) {
        Ok(bytes) => {
            let m: AppliedManifest = serde_json::from_slice(&bytes)
                .with_context(|| format!("parsing {}", path.display()))?;
            Ok(Some(m))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

/// Verified global materialization state of one harness on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessAppliedState {
    /// Materialized global rules file exists on disk and matches the active snapshot.
    MatchesActive,
    /// Materialized global rules file exists on disk and carries a managed header
    /// for an older revision (`ver < active` or different hash).
    ManagedOlder {
        practice_ver: u64,
        short_sha: String,
    },
    /// Harness has not been applied to this config directory, or the file on disk
    /// was deleted or replaced with an unmanaged file.
    NotApplied,
}

/// Computes the fixed, traversal-safe `agy` plugin directory under `home`.
pub fn agy_plugin_dir(store: &PracticeStore, home: &Path) -> PathBuf {
    home.join(".gemini")
        .join("config")
        .join("plugins")
        .join(agy_plugin_name(store))
}

/// Verifies both `applied.json` and the actual materialized global rules file
/// on disk for `harness` in `(home, claude_config_dir)`.
pub fn inspect_harness_applied(
    data_dir: impl AsRef<Path>,
    harness: &str,
    active: &ActivePractice,
    home: &Path,
    claude_config_dir: Option<&Path>,
) -> HarnessAppliedState {
    let Some(m) = load_applied_manifest(data_dir) else {
        return HarnessAppliedState::NotApplied;
    };
    if m.store_id != active.meta.store_id {
        return HarnessAppliedState::NotApplied;
    }
    let Some(&applied_ver) = m.harnesses.get(harness) else {
        return HarnessAppliedState::NotApplied;
    };
    if applied_ver == 0 {
        return HarnessAppliedState::NotApplied;
    }

    let rules_path = match harness {
        "claude" => claude_config_dir
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".claude"))
            .join("CLAUDE.md"),
        "agy" => agy_plugin_dir(&active.store, home)
            .join("rules")
            .join("AGENTS.md"),
        _ => return HarnessAppliedState::NotApplied,
    };
    let rules_path_str = rules_path.to_string_lossy().into_owned();
    if !m.managed_files.contains(&rules_path_str) {
        return HarnessAppliedState::NotApplied;
    }

    let Ok(text) = fs::read_to_string(&rules_path) else {
        return HarnessAppliedState::NotApplied;
    };
    let Some(first_line) = text.lines().next() else {
        return HarnessAppliedState::NotApplied;
    };
    let Some((disk_store, disk_ver, disk_sha)) = parse_managed_header(first_line) else {
        return HarnessAppliedState::NotApplied;
    };
    if disk_store != active.meta.store_id || disk_ver != applied_ver {
        return HarnessAppliedState::NotApplied;
    }
    if disk_ver == active.meta.practice_ver
        && disk_sha == active.meta.short_sha()
        && m.practice_ver == active.meta.practice_ver
        && m.content_sha256 == active.meta.content_sha256
    {
        HarnessAppliedState::MatchesActive
    } else {
        HarnessAppliedState::ManagedOlder {
            practice_ver: disk_ver,
            short_sha: disk_sha,
        }
    }
}

/// Reports whether `harness` currently has disk-verified global rules matching
/// `active` in `(home, claude_config_dir)`.
pub fn is_harness_applied_at(
    data_dir: impl AsRef<Path>,
    harness: &str,
    active: &ActivePractice,
    home: &Path,
    claude_config_dir: Option<&Path>,
) -> bool {
    matches!(
        inspect_harness_applied(data_dir, harness, active, home, claude_config_dir),
        HarnessAppliedState::MatchesActive
    )
}

/// Verified repo/place overlay materialization state on disk for `harness` in a
/// repository or worktree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepoOverlayAppliedState {
    MatchesActive,
    ManagedOlder {
        practice_ver: u64,
        short_sha: String,
    },
    NotApplied,
}

/// Inspects `<repo>/.claude/rules/99-rmuxai-practice.md` (`claude`) or
/// `<repo>/.agents/plugins/rmuxai-practice-repo/rules/AGENTS.md` (`agy`)
/// against `active`.
pub fn inspect_repo_overlay_applied(
    harness: &str,
    active: &ActivePractice,
    repo_dir: &Path,
) -> RepoOverlayAppliedState {
    let Some(repo_id) = resolve_repo_identity(repo_dir) else {
        return RepoOverlayAppliedState::NotApplied;
    };
    let overlay_path = match harness {
        "claude" => repo_id.repo_root.join(CLAUDE_REPO_OVERLAY_REL),
        "agy" => repo_id
            .repo_root
            .join(AGY_REPO_PLUGIN_REL)
            .join("rules")
            .join("AGENTS.md"),
        _ => return RepoOverlayAppliedState::NotApplied,
    };
    let Ok(text) = fs::read_to_string(&overlay_path) else {
        return RepoOverlayAppliedState::NotApplied;
    };
    let Some(first_line) = text.lines().next() else {
        return RepoOverlayAppliedState::NotApplied;
    };
    let Some((disk_store, disk_ver, disk_sha)) = parse_managed_header(first_line) else {
        return RepoOverlayAppliedState::NotApplied;
    };
    if disk_store != active.meta.store_id {
        return RepoOverlayAppliedState::NotApplied;
    }
    if disk_ver == active.meta.practice_ver && disk_sha == active.meta.short_sha() {
        RepoOverlayAppliedState::MatchesActive
    } else {
        RepoOverlayAppliedState::ManagedOlder {
            practice_ver: disk_ver,
            short_sha: disk_sha,
        }
    }
}

/// Reports whether `harness` already has an up-to-date managed repo/place
/// overlay file materialized inside `repo_dir` matching `active`.
pub fn is_repo_overlay_applied_at(harness: &str, active: &ActivePractice, repo_dir: &Path) -> bool {
    matches!(
        inspect_repo_overlay_applied(harness, active, repo_dir),
        RepoOverlayAppliedState::MatchesActive
    )
}

/// Where a [`RepoOverlayStatus::practice_ver`] came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverlayVerSource {
    /// `applied.json`'s `repo_overlay_vers`, written by apply.
    Applied,
    /// The managed header of one of the root's overlay files (a root recorded
    /// before apply kept versions).
    Header,
    /// Neither: `practice_ver` is 0.
    Unknown,
}

/// One recorded repo overlay root, as `agent practice status` shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoOverlayStatus {
    pub root: String,
    pub practice_ver: u64,
    pub ver_source: OverlayVerSource,
    /// Applied at an older version than `active_ver`, or at an unknown one.
    pub stale: bool,
    /// The root's directory is gone; the next apply forgets it, unless
    /// `parent_missing`.
    pub missing: bool,
    /// The root is gone and so is the directory that held it (maybe an
    /// unmounted volume): apply keeps its records.
    #[serde(default)]
    pub parent_missing: bool,
}

/// Reports each `repo_overlays` root of `manifest` against the active
/// version `active_ver` (0 when none, which marks nothing stale). Reads only
/// the overlay files' first lines, for roots with no recorded version.
pub fn repo_overlay_statuses(
    manifest: &AppliedManifest,
    active_ver: u64,
) -> Vec<RepoOverlayStatus> {
    manifest
        .repo_overlays
        .iter()
        .map(|(root, paths)| {
            let presence = root_presence(root);
            let parent_missing = matches!(presence, RootPresence::GoneWithParent);
            let missing = parent_missing || matches!(presence, RootPresence::Gone);
            let (practice_ver, ver_source) = match manifest.repo_overlay_vers.get(root) {
                Some(&v) => (v, OverlayVerSource::Applied),
                None => paths
                    .iter()
                    .find_map(|p| managed_header_ver(Path::new(p)))
                    .map_or((0, OverlayVerSource::Unknown), |v| {
                        (v, OverlayVerSource::Header)
                    }),
            };
            RepoOverlayStatus {
                root: root.clone(),
                practice_ver,
                ver_source,
                // A gone root is reported as gone, not also as stale.
                stale: !missing && active_ver > 0 && practice_ver < active_ver,
                missing,
                parent_missing,
            }
        })
        .collect()
}

/// The practice version in `path`'s managed header, when it is a regular
/// file that starts with one.
fn managed_header_ver(path: &Path) -> Option<u64> {
    if !fs::symlink_metadata(path).ok()?.is_file() {
        return None;
    }
    let file = fs::File::open(path).ok()?;
    let mut first = String::new();
    std::io::BufRead::read_line(&mut std::io::BufReader::new(file), &mut first).ok()?;
    parse_managed_header(first.trim_end()).map(|(_, ver, _)| ver)
}

fn parse_managed_header(line: &str) -> Option<(String, u64, String)> {
    let rest = line.strip_prefix(MANAGED_MARKER)?;
    let inner = rest.strip_suffix(" -->")?.trim();
    let mut store = None;
    let mut ver = None;
    let mut sha = None;
    for tok in inner.split_whitespace() {
        if let Some(v) = tok.strip_prefix("store=") {
            store = Some(v.to_string());
        } else if let Some(v) = tok.strip_prefix("ver=v") {
            ver = v.parse::<u64>().ok();
        } else if let Some(v) = tok.strip_prefix("sha=") {
            sha = Some(v.to_string());
        }
    }
    Some((store?, ver?, sha?))
}

/// Computes the full materialization plan without mutating disk.
pub fn plan_apply(
    active: &ActivePractice,
    data_dir: impl AsRef<Path>,
    opts: &ApplyOptions,
) -> Result<ApplyPlan> {
    let data_dir = data_dir.as_ref();
    let prev = load_applied_manifest_checked(data_dir)?.unwrap_or_default();

    let harnesses = resolve_harnesses(opts);
    for harness in &harnesses {
        if !matches!(harness.as_str(), "claude" | "agy" | "aider") {
            bail!("unsupported practice apply harness {harness:?} (use claude, agy, or aider)");
        }
    }
    let mut actions = Vec::new();
    let mut desired_files = BTreeSet::new();
    let mut desired_symlinks = BTreeSet::new();

    if opts.applies_global() {
        for harness in &harnesses {
            match harness.as_str() {
                "claude" => plan_claude(
                    active,
                    opts,
                    &prev,
                    &mut desired_files,
                    &mut desired_symlinks,
                    &mut actions,
                )?,
                "agy" => plan_agy(
                    active,
                    opts,
                    &prev,
                    &mut desired_files,
                    &mut desired_symlinks,
                    &mut actions,
                )?,
                "aider" => plan_aider(
                    active,
                    data_dir,
                    opts,
                    &prev,
                    &mut desired_files,
                    &mut actions,
                ),
                _ => unreachable!("validated above"),
            }
        }
    }

    if let Some(ref repo_dir) = opts.repo_dir {
        plan_repo_overlays(active, repo_dir, &harnesses, opts, &prev, &mut actions)?;
        plan_repo_skill_bridges(repo_dir, opts, &prev, &mut actions)?;
    }

    // Only prune stale global items when doing a full (unfiltered) global apply
    // so `--harness claude` does not prune agy's managed files, and never prune
    // repo-local skill bridges or overlays tracked separately.
    if opts.applies_global() && opts.harnesses.is_empty() && opts.repo_dir.is_none() {
        for old_file in &prev.managed_files {
            if !desired_files.contains(old_file)
                && !prev.is_repo_overlay(old_file)
                && Path::new(old_file).is_file()
            {
                actions.push(PlanAction::PruneFile {
                    path: old_file.clone(),
                    repo_root: None,
                });
            }
        }
        for old_link in &prev.managed_symlinks {
            if !desired_symlinks.contains(old_link)
                && !prev.is_repo_bridge(old_link)
                && !prev.is_repo_overlay(old_link)
                && fs::symlink_metadata(old_link).is_ok_and(|m| m.file_type().is_symlink())
            {
                actions.push(PlanAction::PruneSymlink {
                    path: old_link.clone(),
                    repo_root: None,
                });
            }
        }
    }

    let mut notes = Vec::new();
    plan_forget_gone_repos(&prev, &mut actions, &mut notes);

    Ok(ApplyPlan {
        store_id: active.meta.store_id.clone(),
        practice_ver: active.meta.practice_ver,
        content_sha256: active.meta.content_sha256.clone(),
        harnesses,
        actions,
        backups: Vec::new(),
        notes,
    })
}

/// Plans a [`PlanAction::ForgetRepo`] for each recorded repo root (overlays or
/// bridges) whose directory is gone: only when the OS says `NotFound` and the
/// directory that held it still exists. A root that can't be checked, or whose
/// parent is missing too, is kept, with a note saying why.
fn plan_forget_gone_repos(
    prev: &AppliedManifest,
    actions: &mut Vec<PlanAction>,
    notes: &mut Vec<String>,
) {
    let roots: BTreeSet<&String> = prev
        .repo_overlays
        .keys()
        .chain(prev.repo_bridges.keys())
        .collect();
    for root in roots {
        match root_presence(root) {
            RootPresence::Present => {}
            RootPresence::Gone => actions.push(PlanAction::ForgetRepo {
                repo_root: root.clone(),
            }),
            RootPresence::GoneWithParent => notes.push(format!(
                "kept the records of repo {root}: it is missing, but so is the directory that held it (an unmounted volume?)"
            )),
            RootPresence::Unknown(e) => notes.push(format!(
                "kept the records of repo {root}: couldn't check whether it still exists ({e})"
            )),
        }
    }
}

/// Whether a recorded repo root is still there: the one rule apply forgets by
/// and status reports by.
enum RootPresence {
    Present,
    /// Gone (`NotFound`) while the directory that held it exists: the repo
    /// was removed, so apply forgets its records.
    Gone,
    /// Gone, and so is its parent: maybe a volume that isn't mounted now,
    /// whose repos come back with it, so apply keeps its records.
    GoneWithParent,
    /// Couldn't be checked (an error other than `NotFound`); kept.
    Unknown(std::io::Error),
}

fn root_presence(root: &str) -> RootPresence {
    match fs::symlink_metadata(root) {
        Ok(_) => RootPresence::Present,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            match Path::new(root).parent().map(fs::symlink_metadata) {
                Some(Ok(meta)) if meta.is_dir() => RootPresence::Gone,
                _ => RootPresence::GoneWithParent,
            }
        }
        Err(e) => RootPresence::Unknown(e),
    }
}

/// Executes a [`plan_apply`] result on disk and writes `<data_dir>/practice/applied.json`.
/// Refuses to mutate anything if the plan contains any `Blocked` entries.
pub fn execute_apply(
    active: &ActivePractice,
    data_dir: impl AsRef<Path>,
    opts: &ApplyOptions,
) -> Result<ApplyPlan> {
    let data_dir = data_dir.as_ref();
    let _lock = PracticeLock::acquire(data_dir)?;
    let mut plan = plan_apply(active, data_dir, opts)?;
    if plan.has_blocked() {
        let blocked: Vec<String> = plan
            .actions
            .iter()
            .filter_map(|a| match a {
                PlanAction::Blocked { path, reason } => Some(format!("  - {path}: {reason}")),
                _ => None,
            })
            .collect();
        bail!(
            "practice apply blocked by {} path(s):\n{}",
            blocked.len(),
            blocked.join("\n")
        );
    }

    let mut manifest = load_applied_manifest_checked(data_dir)?.unwrap_or_default();
    if opts.applies_global() {
        manifest.store_id = active.meta.store_id.clone();
        manifest.practice_ver = active.meta.practice_ver;
        manifest.content_sha256 = active.meta.content_sha256.clone();
        manifest.applied_at = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        for h in &plan.harnesses {
            manifest
                .harnesses
                .insert(h.clone(), active.meta.practice_ver);
        }
    }

    let mut backup_root: Option<PathBuf> = None;
    let mut ensure_backup_root = || -> Result<PathBuf> {
        if let Some(ref root) = backup_root {
            return Ok(root.clone());
        }
        let stamp = Utc::now().format("%Y%m%dT%H%M%SZ");
        let root = backups_dir(data_dir).join(format!("{stamp}-{}", std::process::id()));
        fs::create_dir_all(&root).with_context(|| format!("creating {}", root.display()))?;
        let _ = fs::set_permissions(&root, fs::Permissions::from_mode(0o700));
        backup_root = Some(root.clone());
        Ok(root)
    };

    for action in &plan.actions {
        match action {
            PlanAction::WriteFile {
                path,
                content,
                repo_root,
                backup_existing,
                ..
            } => {
                let dst = Path::new(path);
                if *backup_existing && fs::symlink_metadata(dst).is_ok() {
                    let bdir = ensure_backup_root()?;
                    let backed = backup_path(dst, &bdir)?;
                    plan.backups.push(BackupRecord {
                        original: path.clone(),
                        backup: backed.display().to_string(),
                    });
                }
                write_file_atomic(dst, content, 0o600)?;
                if let Some(repo) = repo_root {
                    manifest
                        .repo_overlays
                        .entry(repo.clone())
                        .or_default()
                        .insert(path.clone());
                } else {
                    manifest.managed_files.insert(path.clone());
                }
            }
            PlanAction::CreateSymlink {
                target,
                link,
                repo_root,
                is_overlay,
                backup_existing,
                ..
            } => {
                let link_path = Path::new(link);
                if let Some(parent) = link_path.parent() {
                    fs::create_dir_all(parent)
                        .with_context(|| format!("creating {}", parent.display()))?;
                }
                if let Ok(meta) = fs::symlink_metadata(link_path) {
                    if *backup_existing {
                        let bdir = ensure_backup_root()?;
                        let backed = backup_path(link_path, &bdir)?;
                        plan.backups.push(BackupRecord {
                            original: link.clone(),
                            backup: backed.display().to_string(),
                        });
                    }
                    if meta.file_type().is_dir() {
                        fs::remove_dir_all(link_path).with_context(|| {
                            format!("removing adopted directory {}", link_path.display())
                        })?;
                    } else {
                        fs::remove_file(link_path).with_context(|| {
                            format!("removing old path {}", link_path.display())
                        })?;
                    }
                }
                symlink(target, link_path).with_context(|| {
                    format!("creating symlink {} -> {target}", link_path.display())
                })?;
                if let Some(repo) = repo_root {
                    if *is_overlay {
                        manifest
                            .repo_overlays
                            .entry(repo.clone())
                            .or_default()
                            .insert(link.clone());
                    } else {
                        manifest
                            .repo_bridges
                            .entry(repo.clone())
                            .or_default()
                            .insert(link.clone());
                    }
                } else {
                    manifest.managed_symlinks.insert(link.clone());
                }
            }
            PlanAction::AddGitExclude {
                exclude_file,
                pattern,
            } => {
                append_git_exclude(Path::new(exclude_file), pattern)?;
            }
            PlanAction::PruneFile { path, repo_root } => {
                let _ = fs::remove_file(path);
                if let Some(repo) = repo_root {
                    if let Some(set) = manifest.repo_overlays.get_mut(repo) {
                        set.remove(path);
                        if set.is_empty() {
                            manifest.repo_overlays.remove(repo);
                        }
                    }
                } else {
                    manifest.managed_files.remove(path);
                }
            }
            PlanAction::PruneSymlink { path, repo_root } => {
                let _ = fs::remove_file(path);
                if let Some(repo) = repo_root {
                    if let Some(set) = manifest.repo_overlays.get_mut(repo) {
                        set.remove(path);
                        if set.is_empty() {
                            manifest.repo_overlays.remove(repo);
                        }
                    }
                } else {
                    manifest.managed_symlinks.remove(path);
                }
            }
            PlanAction::RemoveDir {
                path,
                backup_existing,
                ..
            } => {
                let dir = Path::new(path);
                if let Ok(meta) = fs::symlink_metadata(dir) {
                    if *backup_existing {
                        let bdir = ensure_backup_root()?;
                        let backed = backup_path(dir, &bdir)?;
                        plan.backups.push(BackupRecord {
                            original: path.clone(),
                            backup: backed.display().to_string(),
                        });
                    }
                    if meta.file_type().is_dir() {
                        fs::remove_dir_all(dir)
                            .with_context(|| format!("removing legacy dir {}", dir.display()))?;
                    } else {
                        fs::remove_file(dir)
                            .with_context(|| format!("removing legacy path {}", dir.display()))?;
                    }
                }
            }
            PlanAction::Unchanged {
                path,
                repo_root,
                is_overlay,
                ..
            } => {
                if let Some(repo) = repo_root {
                    if *is_overlay {
                        manifest
                            .repo_overlays
                            .entry(repo.clone())
                            .or_default()
                            .insert(path.clone());
                    } else {
                        manifest
                            .repo_bridges
                            .entry(repo.clone())
                            .or_default()
                            .insert(path.clone());
                    }
                } else if fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) {
                    manifest.managed_symlinks.insert(path.clone());
                } else {
                    manifest.managed_files.insert(path.clone());
                }
            }
            PlanAction::ForgetRepo { repo_root } => {
                manifest.forget_repo(repo_root);
            }
            PlanAction::Blocked { .. } => unreachable!(),
        }
    }

    // Every repo root this plan materialized an overlay for is now at the
    // active version, but only when every harness was applied: a
    // `--harness` filtered apply leaves the other harnesses' overlays where
    // they were, so the root keeps its recorded version. A root whose overlay
    // set emptied loses its version.
    let all_harnesses = opts.harnesses.is_empty();
    for action in plan.actions.iter().filter(|_| all_harnesses) {
        let root = match action {
            PlanAction::WriteFile {
                repo_root: Some(root),
                ..
            }
            | PlanAction::CreateSymlink {
                repo_root: Some(root),
                is_overlay: true,
                ..
            }
            | PlanAction::Unchanged {
                repo_root: Some(root),
                is_overlay: true,
                ..
            } => root,
            _ => continue,
        };
        if manifest.repo_overlays.contains_key(root) {
            manifest
                .repo_overlay_vers
                .insert(root.clone(), active.meta.practice_ver);
        }
    }
    let AppliedManifest {
        repo_overlays,
        repo_overlay_vers,
        ..
    } = &mut manifest;
    repo_overlay_vers.retain(|root, _| repo_overlays.contains_key(root));

    if opts.applies_global() || !plan.actions.is_empty() {
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        write_file_atomic(&applied_manifest_path(data_dir), &bytes, 0o600)?;
    }
    Ok(plan)
}

fn resolve_harnesses(opts: &ApplyOptions) -> Vec<String> {
    if !opts.harnesses.is_empty() {
        return opts.harnesses.clone();
    }
    let mut found = Vec::new();
    let claude_dir = claude_dir_for(opts);
    if claude_dir.is_dir() || has_executable("claude") {
        found.push("claude".to_string());
    }
    let gemini_dir = opts.home.join(".gemini");
    if gemini_dir.join("config").is_dir()
        || gemini_dir.join("antigravity-cli").is_dir()
        || has_executable("agy")
    {
        found.push("agy".to_string());
    }
    if has_executable("aider") {
        found.push("aider".to_string());
    }
    found
}

fn claude_dir_for(opts: &ApplyOptions) -> PathBuf {
    opts.claude_config_dir
        .clone()
        .unwrap_or_else(|| opts.home.join(".claude"))
}

fn plan_claude(
    active: &ActivePractice,
    opts: &ApplyOptions,
    prev: &AppliedManifest,
    desired_files: &mut BTreeSet<String>,
    desired_symlinks: &mut BTreeSet<String>,
    actions: &mut Vec<PlanAction>,
) -> Result<()> {
    let claude_dir = claude_dir_for(opts);
    let rendered = render_always_on(&active.store, &opts.host, "claude", Some(&active.meta));
    plan_managed_file(
        &claude_dir.join("CLAUDE.md"),
        rendered.markdown.into_bytes(),
        "claude",
        prev,
        opts,
        desired_files,
        actions,
    );

    // Globally/host-scoped store skills -> symlink `<claude_dir>/skills/<name>`.
    // Repo- and place-scoped skills are materialized via `apply --repo`; if an
    // unmanaged global copy with the same name exists in `<claude_dir>/skills/`,
    // flag it (or back up and remove on `--adopt-existing`) so stale global
    // copies never shadow or contradict repo-scoped skills.
    for skill in &active.store.skills {
        if !is_safe_ident(&skill.dir_name) || skill.dir_name.eq_ignore_ascii_case("agent") {
            bail!(
                "refusing unsafe or reserved skill name {:?}",
                skill.dir_name
            );
        }
        let dst = claude_dir.join("skills").join(&skill.dir_name);
        if !skill.matches_host(&opts.host) {
            let dst_str = dst.to_string_lossy().into_owned();
            if !prev.managed_symlinks.contains(&dst_str) && fs::symlink_metadata(&dst).is_ok() {
                if opts.adopt_existing || opts.force {
                    actions.push(PlanAction::RemoveDir {
                        path: dst_str,
                        harness: "claude".into(),
                        backup_existing: true,
                    });
                } else {
                    actions.push(PlanAction::Blocked {
                        path: dst_str,
                        reason: format!(
                            "unmanaged global skill {:?} shadows repo/place-scoped store skill (pass --adopt-existing to back up and remove it)",
                            skill.dir_name
                        ),
                    });
                }
            }
            continue;
        }
        let src = active
            .snapshot_dir
            .join(&active.store.manifest.defaults.skills_dir)
            .join(&skill.dir_name);
        plan_managed_symlink(
            &src,
            &dst,
            "claude",
            None,
            false,
            prev,
            opts,
            Some(desired_symlinks),
            actions,
        );
    }

    // Canonical `agent` skill from rmuxai binary itself (if provided).
    if let Some(ref agent_skill) = opts.agent_skill_markdown {
        plan_managed_file(
            &claude_dir.join("skills").join("agent").join("SKILL.md"),
            agent_skill.as_bytes().to_vec(),
            "claude",
            prev,
            opts,
            desired_files,
            actions,
        );
    }

    // Reusable roles -> `<claude_dir>/agents/<name>.md`.
    for role in &active.store.roles {
        if !is_safe_ident(&role.name) {
            bail!("refusing unsafe role name {:?}", role.name);
        }
        let src = active.snapshot_dir.join(&role.rel_path);
        let dst = claude_dir.join("agents").join(format!("{}.md", role.name));
        plan_managed_symlink(
            &src,
            &dst,
            "claude",
            None,
            false,
            prev,
            opts,
            Some(desired_symlinks),
            actions,
        );
    }
    Ok(())
}

fn plan_agy(
    active: &ActivePractice,
    opts: &ApplyOptions,
    prev: &AppliedManifest,
    desired_files: &mut BTreeSet<String>,
    desired_symlinks: &mut BTreeSet<String>,
    actions: &mut Vec<PlanAction>,
) -> Result<()> {
    let plugin_dir = agy_plugin_dir(&active.store, &opts.home);

    let plugin_json = render_agy_plugin_json(&active.store, Some(&active.meta));
    let mut plugin_bytes = serde_json::to_vec_pretty(&plugin_json).unwrap_or_default();
    plugin_bytes.push(b'\n');
    plan_managed_file(
        &plugin_dir.join("plugin.json"),
        plugin_bytes,
        "agy",
        prev,
        opts,
        desired_files,
        actions,
    );

    let rendered = render_always_on(&active.store, &opts.host, "agy", Some(&active.meta));
    plan_managed_file(
        &plugin_dir.join("rules").join("AGENTS.md"),
        rendered.markdown.into_bytes(),
        "agy",
        prev,
        opts,
        desired_files,
        actions,
    );

    let hooks_json = render_agy_hooks_json(&opts.agent_binary);
    let mut hooks_bytes = serde_json::to_vec_pretty(&hooks_json).unwrap_or_default();
    hooks_bytes.push(b'\n');
    plan_managed_file(
        &plugin_dir.join("hooks.json"),
        hooks_bytes,
        "agy",
        prev,
        opts,
        desired_files,
        actions,
    );

    for skill in &active.store.skills {
        if !skill.matches_host(&opts.host) {
            continue;
        }
        if !is_safe_ident(&skill.dir_name) || skill.dir_name.eq_ignore_ascii_case("agent") {
            bail!(
                "refusing unsafe or reserved skill name {:?}",
                skill.dir_name
            );
        }
        let src = active
            .snapshot_dir
            .join(&active.store.manifest.defaults.skills_dir)
            .join(&skill.dir_name);
        let dst = plugin_dir.join("skills").join(&skill.dir_name);
        plan_managed_symlink(
            &src,
            &dst,
            "agy",
            None,
            false,
            prev,
            opts,
            Some(desired_symlinks),
            actions,
        );
    }

    if let Some(ref agent_skill) = opts.agent_skill_markdown {
        let skills_target = opts.home.join(".gemini/config/skills/agent/SKILL.md");
        plan_managed_file(
            &skills_target,
            agent_skill.as_bytes().to_vec(),
            "agy",
            prev,
            opts,
            desired_files,
            actions,
        );
    }

    // Back up and remove legacy unmanaged agy plugins explicitly superseded by
    // this store (declared in `[harnesses.agy].replaces_plugins`) so agy never
    // loads duplicate rule sets simultaneously.
    if let Some(agy_cfg) = active.store.manifest.harnesses.get("agy") {
        let managed_name = agy_plugin_name(&active.store);
        let plugins_root = opts.home.join(".gemini").join("config").join("plugins");
        for legacy in &agy_cfg.replaces_plugins {
            if !is_safe_ident(legacy) || legacy.eq_ignore_ascii_case(managed_name) {
                continue;
            }
            let legacy_dir = plugins_root.join(legacy);
            if fs::symlink_metadata(&legacy_dir).is_ok() {
                let path = legacy_dir.to_string_lossy().into_owned();
                if opts.adopt_existing || opts.force {
                    actions.push(PlanAction::RemoveDir {
                        path,
                        harness: "agy".into(),
                        backup_existing: true,
                    });
                } else {
                    actions.push(PlanAction::Blocked {
                        path,
                        reason: format!(
                            "superseded legacy agy plugin {legacy:?} would duplicate rules alongside {managed_name:?} (pass --adopt-existing to back up and remove it)"
                        ),
                    });
                }
            }
        }
    }
    Ok(())
}

fn plan_aider(
    active: &ActivePractice,
    data_dir: &Path,
    opts: &ApplyOptions,
    prev: &AppliedManifest,
    desired_files: &mut BTreeSet<String>,
    actions: &mut Vec<PlanAction>,
) {
    let rendered = render_always_on(&active.store, &opts.host, "aider", Some(&active.meta));
    let dst = rendered_dir(data_dir).join("aider-conventions.md");
    plan_managed_file(
        &dst,
        rendered.markdown.into_bytes(),
        "aider",
        prev,
        opts,
        desired_files,
        actions,
    );
}

fn plan_managed_file(
    dst: &Path,
    content: Vec<u8>,
    harness: &str,
    prev: &AppliedManifest,
    opts: &ApplyOptions,
    desired_files: &mut BTreeSet<String>,
    actions: &mut Vec<PlanAction>,
) {
    plan_managed_file_in(
        dst,
        content,
        harness,
        None,
        prev,
        opts,
        desired_files,
        actions,
    );
}

#[allow(clippy::too_many_arguments)]
fn plan_managed_file_in(
    dst: &Path,
    content: Vec<u8>,
    harness: &str,
    repo_root: Option<&str>,
    prev: &AppliedManifest,
    opts: &ApplyOptions,
    desired_files: &mut BTreeSet<String>,
    actions: &mut Vec<PlanAction>,
) {
    let path_str = dst.to_string_lossy().into_owned();
    desired_files.insert(path_str.clone());
    let repo_root_owned = repo_root.map(ToOwned::to_owned);
    let is_overlay = repo_root.is_some();

    match fs::symlink_metadata(dst) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            actions.push(PlanAction::WriteFile {
                path: path_str,
                harness: harness.into(),
                bytes: content.len(),
                content,
                create: true,
                repo_root: repo_root_owned,
                backup_existing: false,
            });
        }
        Err(e) => {
            actions.push(PlanAction::Blocked {
                path: path_str,
                reason: format!("cannot inspect path: {e}"),
            });
        }
        Ok(meta) if meta.file_type().is_symlink() => {
            if !opts.force
                && !prev.managed_symlinks.contains(&path_str)
                && !prev.is_repo_overlay(&path_str)
            {
                actions.push(PlanAction::Blocked {
                    path: path_str,
                    reason: "existing unmanaged symlink (pass --force to replace)".into(),
                });
                return;
            }
            actions.push(PlanAction::WriteFile {
                path: path_str,
                harness: harness.into(),
                bytes: content.len(),
                content,
                create: false,
                repo_root: repo_root_owned,
                backup_existing: false,
            });
        }
        Ok(meta) if meta.is_dir() => {
            actions.push(PlanAction::Blocked {
                path: path_str,
                reason:
                    "target is a directory where a regular file is expected; move it aside manually"
                        .into(),
            });
        }
        Ok(_) => {
            let mut backup_existing = false;
            if let Ok(existing) = fs::read(dst) {
                if existing == content {
                    actions.push(PlanAction::Unchanged {
                        path: path_str,
                        harness: harness.into(),
                        repo_root: repo_root_owned,
                        is_overlay,
                    });
                    return;
                }
                let already_managed = prev.managed_files.contains(&path_str)
                    || prev.is_repo_overlay(&path_str)
                    || existing.starts_with(MANAGED_MARKER.as_bytes());
                if !already_managed {
                    if !opts.adopt_existing && !opts.force {
                        actions.push(PlanAction::Blocked {
                            path: path_str,
                            reason: "existing unmanaged file (pass --adopt-existing to back up and manage)".into(),
                        });
                        return;
                    }
                    backup_existing = true;
                }
            }
            actions.push(PlanAction::WriteFile {
                path: path_str,
                harness: harness.into(),
                bytes: content.len(),
                content,
                create: false,
                repo_root: repo_root_owned,
                backup_existing,
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_managed_symlink(
    src: &Path,
    dst: &Path,
    harness: &str,
    repo_root: Option<&str>,
    is_overlay: bool,
    prev: &AppliedManifest,
    opts: &ApplyOptions,
    desired_symlinks: Option<&mut BTreeSet<String>>,
    actions: &mut Vec<PlanAction>,
) {
    let dst_str = dst.to_string_lossy().into_owned();
    let src_str = src.to_string_lossy().into_owned();
    if let Some(set) = desired_symlinks {
        set.insert(dst_str.clone());
    }
    let repo_root_owned = repo_root.map(ToOwned::to_owned);

    match fs::symlink_metadata(dst) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            actions.push(PlanAction::CreateSymlink {
                target: src_str,
                link: dst_str,
                harness: harness.into(),
                repo_root: repo_root_owned,
                is_overlay,
                backup_existing: false,
            });
        }
        Err(e) => {
            actions.push(PlanAction::Blocked {
                path: dst_str,
                reason: format!("cannot inspect path: {e}"),
            });
        }
        Ok(meta) if meta.file_type().is_symlink() => {
            let cur_target = fs::read_link(dst).ok();
            let same = cur_target.as_deref() == Some(src)
                || (fs::canonicalize(dst).ok().is_some()
                    && fs::canonicalize(dst).ok() == fs::canonicalize(src).ok());
            if same {
                actions.push(PlanAction::Unchanged {
                    path: dst_str,
                    harness: harness.into(),
                    repo_root: repo_root_owned,
                    is_overlay,
                });
            } else if prev.managed_symlinks.contains(&dst_str)
                || prev.is_repo_bridge(&dst_str)
                || prev.is_repo_overlay(&dst_str)
                || opts.force
            {
                actions.push(PlanAction::CreateSymlink {
                    target: src_str,
                    link: dst_str,
                    harness: harness.into(),
                    repo_root: repo_root_owned,
                    is_overlay,
                    backup_existing: false,
                });
            } else {
                actions.push(PlanAction::Blocked {
                    path: dst_str,
                    reason: format!(
                        "symlink points elsewhere ({:?}); pass --force to replace",
                        cur_target
                    ),
                });
            }
        }
        Ok(_) => {
            if opts.adopt_existing || opts.force {
                actions.push(PlanAction::CreateSymlink {
                    target: src_str,
                    link: dst_str,
                    harness: harness.into(),
                    repo_root: repo_root_owned,
                    is_overlay,
                    backup_existing: true,
                });
            } else {
                actions.push(PlanAction::Blocked {
                    path: dst_str,
                    reason: "existing unmanaged file or directory (pass --adopt-existing to back up and adopt)".into(),
                });
            }
        }
    }
}

/// Materializes repo- and place-scoped rules and skills into git-excluded
/// harness paths inside `repo_dir`:
/// - Claude Code: `<repo>/.claude/rules/99-rmuxai-practice.md` and
///   `<repo>/.claude/skills/<name>`
/// - `agy`: `<repo>/.agents/plugins/rmuxai-practice-repo/{plugin.json,rules/AGENTS.md,skills/<name>}`
fn plan_repo_overlays(
    active: &ActivePractice,
    repo_dir: &Path,
    harnesses: &[String],
    opts: &ApplyOptions,
    prev: &AppliedManifest,
    actions: &mut Vec<PlanAction>,
) -> Result<()> {
    let Some(repo_id) = resolve_repo_identity(repo_dir) else {
        return Ok(());
    };
    let canon_repo = &repo_id.repo_root;
    let canon_repo_str = canon_repo.to_string_lossy().into_owned();
    let exclude_file = repo_id.exclude_file();
    let mut desired_overlays = BTreeSet::new();
    let mut exclude_patterns = BTreeSet::new();

    let repo_skills: Vec<_> = active
        .store
        .skills
        .iter()
        .filter(|sk| {
            !sk.matches_host(&opts.host) && sk.matches_repo(&repo_id, &active.store.manifest)
        })
        .collect();

    if harnesses.iter().any(|h| h == "claude") {
        let overlay = render_repo_overlay_for_identity(
            &active.store,
            &opts.host,
            "claude",
            &repo_id,
            Some(&active.meta),
        );
        if !overlay.rule_ids.is_empty() {
            let dst = canon_repo.join(CLAUDE_REPO_OVERLAY_REL);
            plan_managed_file_in(
                &dst,
                overlay.markdown.into_bytes(),
                "claude",
                Some(&canon_repo_str),
                prev,
                opts,
                &mut desired_overlays,
                actions,
            );
            exclude_patterns.insert(format!("/{CLAUDE_REPO_OVERLAY_REL}"));
        }
        for skill in &repo_skills {
            if !is_safe_ident(&skill.dir_name) || skill.dir_name.eq_ignore_ascii_case("agent") {
                bail!(
                    "refusing unsafe or reserved skill name {:?}",
                    skill.dir_name
                );
            }
            let src = active
                .snapshot_dir
                .join(&active.store.manifest.defaults.skills_dir)
                .join(&skill.dir_name);
            let dst = canon_repo
                .join(".claude")
                .join("skills")
                .join(&skill.dir_name);
            plan_managed_symlink(
                &src,
                &dst,
                "claude",
                Some(&canon_repo_str),
                true,
                prev,
                opts,
                Some(&mut desired_overlays),
                actions,
            );
            exclude_patterns.insert(format!("/.claude/skills/{}", skill.dir_name));
        }
    }

    if harnesses.iter().any(|h| h == "agy") {
        let overlay = render_repo_overlay_for_identity(
            &active.store,
            &opts.host,
            "agy",
            &repo_id,
            Some(&active.meta),
        );
        if !overlay.rule_ids.is_empty() || !repo_skills.is_empty() {
            let plugin_root = canon_repo.join(AGY_REPO_PLUGIN_REL);
            let pjson = render_agy_repo_plugin_json(
                &active.store,
                &repo_id.canonical_name,
                Some(&active.meta),
            );
            let mut pbytes = serde_json::to_vec_pretty(&pjson).unwrap_or_default();
            pbytes.push(b'\n');
            plan_managed_file_in(
                &plugin_root.join("plugin.json"),
                pbytes,
                "agy",
                Some(&canon_repo_str),
                prev,
                opts,
                &mut desired_overlays,
                actions,
            );
            if !overlay.rule_ids.is_empty() {
                plan_managed_file_in(
                    &plugin_root.join("rules").join("AGENTS.md"),
                    overlay.markdown.into_bytes(),
                    "agy",
                    Some(&canon_repo_str),
                    prev,
                    opts,
                    &mut desired_overlays,
                    actions,
                );
            }
            for skill in &repo_skills {
                if !is_safe_ident(&skill.dir_name) || skill.dir_name.eq_ignore_ascii_case("agent") {
                    bail!(
                        "refusing unsafe or reserved skill name {:?}",
                        skill.dir_name
                    );
                }
                let src = active
                    .snapshot_dir
                    .join(&active.store.manifest.defaults.skills_dir)
                    .join(&skill.dir_name);
                let dst = plugin_root.join("skills").join(&skill.dir_name);
                plan_managed_symlink(
                    &src,
                    &dst,
                    "agy",
                    Some(&canon_repo_str),
                    true,
                    prev,
                    opts,
                    Some(&mut desired_overlays),
                    actions,
                );
            }
            exclude_patterns.insert(format!("/{AGY_REPO_PLUGIN_REL}/"));
        }
    }

    if let Some(ref excl) = exclude_file {
        for pattern in exclude_patterns {
            if !git_exclude_has(excl, &pattern) {
                actions.push(PlanAction::AddGitExclude {
                    exclude_file: excl.to_string_lossy().into_owned(),
                    pattern,
                });
            }
        }
    }

    // Prune stale repo overlays for this repo when running unfiltered harnesses.
    if opts.harnesses.is_empty()
        && let Some(prev_set) = prev.repo_overlays.get(&canon_repo_str)
    {
        for old in prev_set {
            if desired_overlays.contains(old) {
                continue;
            }
            if let Ok(meta) = fs::symlink_metadata(old) {
                if meta.file_type().is_symlink() {
                    actions.push(PlanAction::PruneSymlink {
                        path: old.clone(),
                        repo_root: Some(canon_repo_str.clone()),
                    });
                } else if meta.is_file() {
                    actions.push(PlanAction::PruneFile {
                        path: old.clone(),
                        repo_root: Some(canon_repo_str.clone()),
                    });
                }
            }
        }
    }

    Ok(())
}

/// Bridges `.agents/skills/<name>` <-> `.claude/skills/<name>` inside `repo_dir`
/// via symlinks and records each link in `.git/info/exclude` and
/// `AppliedManifest.repo_bridges`.
fn plan_repo_skill_bridges(
    repo_dir: &Path,
    opts: &ApplyOptions,
    prev: &AppliedManifest,
    actions: &mut Vec<PlanAction>,
) -> Result<()> {
    let canon_repo = resolve_repo_identity(repo_dir)
        .map(|id| id.repo_root)
        .unwrap_or_else(|| fs::canonicalize(repo_dir).unwrap_or_else(|_| repo_dir.to_path_buf()));
    let canon_repo_str = canon_repo.to_string_lossy().into_owned();
    let agy_dir = canon_repo.join(".agents/skills");
    let claude_dir = canon_repo.join(".claude/skills");

    let mut exclude_root: Option<Option<(PathBuf, PathBuf)>> = None;
    let pairs = [
        (&agy_dir, &claude_dir, "claude"),
        (&claude_dir, &agy_dir, "agy"),
    ];
    for (src_root, dst_root, harness) in pairs {
        let Ok(rd) = fs::read_dir(src_root) else {
            continue;
        };
        let mut entries: Vec<_> = rd.filter_map(|e| e.ok()).collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let src = entry.path();
            if !src.join("SKILL.md").is_file() {
                continue;
            }
            let src_str = src.to_string_lossy();
            if prev.is_repo_overlay(&src_str) {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(ToOwned::to_owned) else {
                continue;
            };
            let dst = dst_root.join(&name);
            if fs::symlink_metadata(&dst).is_ok() {
                continue;
            }
            let abs_src = fs::canonicalize(&src).unwrap_or(src);
            plan_managed_symlink(
                &abs_src,
                &dst,
                harness,
                Some(&canon_repo_str),
                false,
                prev,
                opts,
                None,
                actions,
            );
            let resolved = match &exclude_root {
                Some(cached) => cached.as_ref(),
                None => {
                    exclude_root = Some(resolve_git_exclude_root(&canon_repo)?);
                    exclude_root.as_ref().and_then(Option::as_ref)
                }
            };
            if let Some((toplevel, exclude_file)) = resolved
                && let Some(pattern) =
                    format_git_exclude_pattern(&canon_repo, &canon_repo, toplevel, &dst)
                && !git_exclude_has(exclude_file, &pattern)
            {
                actions.push(PlanAction::AddGitExclude {
                    exclude_file: exclude_file.to_string_lossy().into_owned(),
                    pattern,
                });
            }
        }
    }
    Ok(())
}

/// Computes `(<git_dir>/info/exclude, "/<repo-relative-path>")` for `target`
/// inside a git repository or worktree (symlink-safe).
///
/// Returns `Ok(None)` when `repo_dir` is not inside a git work tree or
/// `target` lies outside (or equals) the repository top-level directory;
/// returns `Err` when git metadata is present but reading it fails or times
/// out.
pub fn git_exclude_for_target(repo_dir: &Path, target: &Path) -> Result<Option<(PathBuf, String)>> {
    let canon_repo = fs::canonicalize(repo_dir).unwrap_or_else(|_| repo_dir.to_path_buf());
    let Some((toplevel, exclude_file)) = resolve_git_exclude_root(&canon_repo)? else {
        return Ok(None);
    };
    let Some(pattern) = format_git_exclude_pattern(repo_dir, &canon_repo, &toplevel, target) else {
        return Ok(None);
    };
    Ok(Some((exclude_file, pattern)))
}

fn resolve_git_exclude_root(canon_repo: &Path) -> Result<Option<(PathBuf, PathBuf)>> {
    let Some(src) = agent_source::GitSource::open_if_present(canon_repo)
        .with_context(|| format!("inspecting git repository at {}", canon_repo.display()))?
    else {
        return Ok(None);
    };
    let toplevel = fs::canonicalize(src.root()).unwrap_or_else(|_| src.root().to_path_buf());
    let exclude_file = src
        .git_path("info/exclude")
        .with_context(|| format!("resolving git exclude path for {}", canon_repo.display()))?;
    Ok(Some((toplevel, exclude_file)))
}

fn format_git_exclude_pattern(
    repo_dir: &Path,
    canon_repo: &Path,
    toplevel: &Path,
    target: &Path,
) -> Option<String> {
    let abs_target = if target.is_absolute() {
        if let Ok(rel_to_input) = target.strip_prefix(repo_dir) {
            canon_repo.join(rel_to_input)
        } else {
            target.to_path_buf()
        }
    } else {
        canon_repo.join(target)
    };
    let rel = abs_target.strip_prefix(toplevel).ok()?;
    let rel_str = rel.to_string_lossy().replace('\\', "/");
    if rel_str.is_empty() {
        return None;
    }
    Some(format!("/{rel_str}"))
}

fn git_exclude_has(exclude_file: &Path, pattern: &str) -> bool {
    let Ok(text) = fs::read_to_string(exclude_file) else {
        return false;
    };
    text.lines().any(|l| l.trim() == pattern)
}

fn append_git_exclude(exclude_file: &Path, pattern: &str) -> Result<()> {
    if git_exclude_has(exclude_file, pattern) {
        return Ok(());
    }
    // Preserve symlinked exclude files by writing to the symlink's resolved target.
    let target_file = match fs::symlink_metadata(exclude_file) {
        Ok(m) if m.file_type().is_symlink() => {
            fs::canonicalize(exclude_file).unwrap_or_else(|_| exclude_file.to_path_buf())
        }
        _ => exclude_file.to_path_buf(),
    };
    if let Some(parent) = target_file.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut existing = match fs::read_to_string(&target_file) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(e).with_context(|| format!("reading {}", target_file.display())),
    };
    if !existing.is_empty() && !existing.ends_with('\n') {
        existing.push('\n');
    }
    existing.push_str(pattern);
    existing.push('\n');
    write_file_atomic(&target_file, existing.as_bytes(), 0o644)
}

fn backup_path(src: &Path, backup_root: &Path) -> Result<PathBuf> {
    let rel = src.strip_prefix("/").unwrap_or(src);
    let dst = backup_root.join(rel);
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    copy_path_recursive(src, &dst)?;
    Ok(dst)
}

fn copy_path_recursive(src: &Path, dst: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(src).with_context(|| format!("stat {}", src.display()))?;
    if meta.file_type().is_symlink() {
        let target = fs::read_link(src).with_context(|| format!("readlink {}", src.display()))?;
        symlink(target, dst).with_context(|| format!("backing up symlink {}", dst.display()))?;
        return Ok(());
    }
    if meta.is_dir() {
        fs::create_dir_all(dst).with_context(|| format!("creating {}", dst.display()))?;
        for entry in fs::read_dir(src).with_context(|| format!("reading {}", src.display()))? {
            let entry = entry?;
            copy_path_recursive(&entry.path(), &dst.join(entry.file_name()))?;
        }
        return Ok(());
    }
    fs::copy(src, dst)
        .with_context(|| format!("backing up {} -> {}", src.display(), dst.display()))?;
    Ok(())
}

fn has_executable(name: &str) -> bool {
    let Some(path_env) = std::env::var_os("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_env) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        let cand = dir.join(name);
        if fs::metadata(&cand).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0)) {
            return true;
        }
    }
    false
}
