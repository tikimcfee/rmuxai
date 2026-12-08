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
//!   `git rev-parse --show-prefix` + `--git-path info/exclude`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use serde::{Deserialize, Serialize};

use crate::render::{render_agy_hooks_json, render_agy_plugin_json, render_always_on};
use crate::snapshot::{ActivePractice, write_file_atomic};
use crate::{applied_manifest_path, expand_home, rendered_dir};

/// Marker embedded in managed generated Markdown files.
pub const MANAGED_MARKER: &str = "<!-- rmuxai-practice:managed ";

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
    /// Absolute paths of symlinks managed by `agent practice`.
    #[serde(default)]
    pub managed_symlinks: BTreeSet<String>,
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
    /// Optional git repository to bridge `.agents/skills` <-> `.claude/skills`.
    pub repo_dir: Option<PathBuf>,
    /// Allow replacing existing unmanaged files (e.g. initial migration of `~/.claude/CLAUDE.md`).
    pub adopt_existing: bool,
    /// Allow replacing conflicting foreign symlinks as well.
    pub force: bool,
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
    },
    CreateSymlink {
        target: String,
        link: String,
        harness: String,
    },
    AddGitExclude {
        exclude_file: String,
        pattern: String,
    },
    PruneFile {
        path: String,
    },
    PruneSymlink {
        path: String,
    },
    Unchanged {
        path: String,
        harness: String,
    },
    Blocked {
        path: String,
        reason: String,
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
                )
            })
            .count()
    }
}

/// Loads `<data_dir>/practice/applied.json`, returning `None` if never applied.
pub fn load_applied_manifest(data_dir: impl AsRef<Path>) -> Option<AppliedManifest> {
    let bytes = fs::read(applied_manifest_path(data_dir)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Reports whether `harness` currently has materialized global rules matching
/// `practice_ver` and `content_sha256` on this host (used by `spawn` to avoid
/// duplicating global rules inline when already loaded globally).
pub fn is_harness_applied_at(
    data_dir: impl AsRef<Path>,
    harness: &str,
    practice_ver: u64,
    content_sha256: &str,
) -> bool {
    let Some(m) = load_applied_manifest(data_dir) else {
        return false;
    };
    m.practice_ver == practice_ver
        && m.content_sha256 == content_sha256
        && m.harnesses.get(harness).copied() == Some(practice_ver)
}

/// Computes the full materialization plan without mutating disk.
pub fn plan_apply(
    active: &ActivePractice,
    data_dir: impl AsRef<Path>,
    opts: &ApplyOptions,
) -> Result<ApplyPlan> {
    let data_dir = data_dir.as_ref();
    let prev = load_applied_manifest(data_dir).unwrap_or_default();

    let harnesses = resolve_harnesses(opts);
    let mut actions = Vec::new();
    let mut desired_files = BTreeSet::new();
    let mut desired_symlinks = BTreeSet::new();

    for harness in &harnesses {
        match harness.as_str() {
            "claude" => plan_claude(
                active,
                opts,
                &prev,
                &mut desired_files,
                &mut desired_symlinks,
                &mut actions,
            ),
            "agy" => plan_agy(
                active,
                opts,
                &prev,
                &mut desired_files,
                &mut desired_symlinks,
                &mut actions,
            ),
            "aider" => plan_aider(
                active,
                data_dir,
                opts,
                &prev,
                &mut desired_files,
                &mut actions,
            ),
            other => {
                bail!("unsupported practice apply harness {other:?} (use claude, agy, or aider)")
            }
        }
    }

    if let Some(ref repo_dir) = opts.repo_dir {
        plan_repo_skill_bridges(repo_dir, opts, &prev, &mut desired_symlinks, &mut actions)?;
    }

    // Only prune stale items when doing a full (unfiltered) apply so `--harness claude`
    // does not prune agy's managed files.
    if opts.harnesses.is_empty() && opts.repo_dir.is_none() {
        for old_file in &prev.managed_files {
            if !desired_files.contains(old_file) && Path::new(old_file).is_file() {
                actions.push(PlanAction::PruneFile {
                    path: old_file.clone(),
                });
            }
        }
        for old_link in &prev.managed_symlinks {
            if !desired_symlinks.contains(old_link)
                && fs::symlink_metadata(old_link).is_ok_and(|m| m.file_type().is_symlink())
            {
                actions.push(PlanAction::PruneSymlink {
                    path: old_link.clone(),
                });
            }
        }
    }

    Ok(ApplyPlan {
        store_id: active.meta.store_id.clone(),
        practice_ver: active.meta.practice_ver,
        content_sha256: active.meta.content_sha256.clone(),
        harnesses,
        actions,
    })
}

/// Executes a [`plan_apply`] result on disk and writes `<data_dir>/practice/applied.json`.
/// Refuses to mutate anything if the plan contains any `Blocked` entries.
pub fn execute_apply(
    active: &ActivePractice,
    data_dir: impl AsRef<Path>,
    opts: &ApplyOptions,
) -> Result<ApplyPlan> {
    let data_dir = data_dir.as_ref();
    let plan = plan_apply(active, data_dir, opts)?;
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
            "practice apply blocked by {} existing unmanaged path(s) (pass --adopt-existing to adopt unmanaged files or --force to replace foreign symlinks):\n{}",
            blocked.len(),
            blocked.join("\n")
        );
    }

    let mut manifest = load_applied_manifest(data_dir).unwrap_or_default();
    manifest.store_id = active.meta.store_id.clone();
    manifest.practice_ver = active.meta.practice_ver;
    manifest.content_sha256 = active.meta.content_sha256.clone();
    manifest.applied_at = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    for h in &plan.harnesses {
        manifest
            .harnesses
            .insert(h.clone(), active.meta.practice_ver);
    }

    for action in &plan.actions {
        match action {
            PlanAction::WriteFile { path, content, .. } => {
                write_file_atomic(Path::new(path), content, 0o600)?;
                manifest.managed_files.insert(path.clone());
            }
            PlanAction::CreateSymlink { target, link, .. } => {
                let link_path = Path::new(link);
                if let Some(parent) = link_path.parent() {
                    fs::create_dir_all(parent)
                        .with_context(|| format!("creating {}", parent.display()))?;
                }
                if fs::symlink_metadata(link_path).is_ok() {
                    fs::remove_file(link_path)
                        .with_context(|| format!("removing old link {}", link_path.display()))?;
                }
                symlink(target, link_path).with_context(|| {
                    format!("creating symlink {} -> {target}", link_path.display())
                })?;
                manifest.managed_symlinks.insert(link.clone());
            }
            PlanAction::AddGitExclude {
                exclude_file,
                pattern,
            } => {
                append_git_exclude(Path::new(exclude_file), pattern)?;
            }
            PlanAction::PruneFile { path } => {
                let _ = fs::remove_file(path);
                manifest.managed_files.remove(path);
            }
            PlanAction::PruneSymlink { path } => {
                let _ = fs::remove_file(path);
                manifest.managed_symlinks.remove(path);
            }
            PlanAction::Unchanged { path, .. } => {
                if fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) {
                    manifest.managed_symlinks.insert(path.clone());
                } else {
                    manifest.managed_files.insert(path.clone());
                }
            }
            PlanAction::Blocked { .. } => unreachable!(),
        }
    }

    let bytes = serde_json::to_vec_pretty(&manifest)?;
    write_file_atomic(&applied_manifest_path(data_dir), &bytes, 0o600)?;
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
) {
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

    // Store skills -> symlink `<claude_dir>/skills/<name>` -> `<snapshot_dir>/skills/<name>`.
    for skill in &active.store.skills {
        let src = active
            .snapshot_dir
            .join(&active.store.manifest.defaults.skills_dir)
            .join(&skill.dir_name);
        let dst = claude_dir.join("skills").join(&skill.dir_name);
        plan_managed_symlink(&src, &dst, "claude", prev, opts, desired_symlinks, actions);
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
        let src = active.snapshot_dir.join(&role.rel_path);
        let dst = claude_dir.join("agents").join(format!("{}.md", role.name));
        plan_managed_symlink(&src, &dst, "claude", prev, opts, desired_symlinks, actions);
    }
}

fn plan_agy(
    active: &ActivePractice,
    opts: &ApplyOptions,
    prev: &AppliedManifest,
    desired_files: &mut BTreeSet<String>,
    desired_symlinks: &mut BTreeSet<String>,
    actions: &mut Vec<PlanAction>,
) {
    let plugin_dir = active
        .store
        .manifest
        .harnesses
        .get("agy")
        .map(|h| h.plugin_dir.as_str())
        .filter(|s| !s.is_empty())
        .map(|p| expand_home(p, &opts.home))
        .unwrap_or_else(|| opts.home.join(".gemini/config/plugins/rmuxai-practice"));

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
        let src = active
            .snapshot_dir
            .join(&active.store.manifest.defaults.skills_dir)
            .join(&skill.dir_name);
        let dst = plugin_dir.join("skills").join(&skill.dir_name);
        plan_managed_symlink(&src, &dst, "agy", prev, opts, desired_symlinks, actions);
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
    let path_str = dst.to_string_lossy().into_owned();
    desired_files.insert(path_str.clone());

    match fs::symlink_metadata(dst) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            actions.push(PlanAction::WriteFile {
                path: path_str,
                harness: harness.into(),
                bytes: content.len(),
                content,
                create: true,
            });
        }
        Err(e) => {
            actions.push(PlanAction::Blocked {
                path: path_str,
                reason: format!("cannot inspect path: {e}"),
            });
        }
        Ok(meta) if meta.file_type().is_symlink() => {
            if !opts.force && !prev.managed_symlinks.contains(&path_str) {
                actions.push(PlanAction::Blocked {
                    path: path_str,
                    reason: "existing unmanaged symlink".into(),
                });
                return;
            }
            actions.push(PlanAction::WriteFile {
                path: path_str,
                harness: harness.into(),
                bytes: content.len(),
                content,
                create: false,
            });
        }
        Ok(meta) if meta.is_dir() => {
            actions.push(PlanAction::Blocked {
                path: path_str,
                reason: "target is a directory".into(),
            });
        }
        Ok(_) => {
            if let Ok(existing) = fs::read(dst) {
                if existing == content {
                    actions.push(PlanAction::Unchanged {
                        path: path_str,
                        harness: harness.into(),
                    });
                    return;
                }
                let already_managed = prev.managed_files.contains(&path_str)
                    || existing.starts_with(MANAGED_MARKER.as_bytes());
                if !already_managed && !opts.adopt_existing && !opts.force {
                    actions.push(PlanAction::Blocked {
                        path: path_str,
                        reason: "existing unmanaged file (use --adopt-existing to manage)".into(),
                    });
                    return;
                }
            }
            actions.push(PlanAction::WriteFile {
                path: path_str,
                harness: harness.into(),
                bytes: content.len(),
                content,
                create: false,
            });
        }
    }
}

fn plan_managed_symlink(
    src: &Path,
    dst: &Path,
    harness: &str,
    prev: &AppliedManifest,
    opts: &ApplyOptions,
    desired_symlinks: &mut BTreeSet<String>,
    actions: &mut Vec<PlanAction>,
) {
    let dst_str = dst.to_string_lossy().into_owned();
    let src_str = src.to_string_lossy().into_owned();
    desired_symlinks.insert(dst_str.clone());

    match fs::symlink_metadata(dst) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            actions.push(PlanAction::CreateSymlink {
                target: src_str,
                link: dst_str,
                harness: harness.into(),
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
                });
            } else if prev.managed_symlinks.contains(&dst_str) || opts.force {
                actions.push(PlanAction::CreateSymlink {
                    target: src_str,
                    link: dst_str,
                    harness: harness.into(),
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
            actions.push(PlanAction::Blocked {
                path: dst_str,
                reason: "target exists as a regular file or directory".into(),
            });
        }
    }
}

/// Bridges `.agents/skills/<name>` <-> `.claude/skills/<name>` inside `repo_dir`
/// via symlinks and records each link in `.git/info/exclude`.
fn plan_repo_skill_bridges(
    repo_dir: &Path,
    opts: &ApplyOptions,
    prev: &AppliedManifest,
    desired_symlinks: &mut BTreeSet<String>,
    actions: &mut Vec<PlanAction>,
) -> Result<()> {
    let agy_dir = repo_dir.join(".agents/skills");
    let claude_dir = repo_dir.join(".claude/skills");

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
                prev,
                opts,
                desired_symlinks,
                actions,
            );
            if let Some((exclude_file, pattern)) = git_exclude_for_target(repo_dir, &dst)
                && !git_exclude_has(&exclude_file, &pattern)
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
/// inside a git repository or worktree.
pub fn git_exclude_for_target(repo_dir: &Path, target: &Path) -> Option<(PathBuf, String)> {
    let top_out = Command::new("git")
        .args([
            "-C",
            &repo_dir.to_string_lossy(),
            "rev-parse",
            "--show-toplevel",
        ])
        .output()
        .ok()?;
    if !top_out.status.success() {
        return None;
    }
    let toplevel = PathBuf::from(String::from_utf8_lossy(&top_out.stdout).trim());
    let abs_target = if target.is_absolute() {
        target.to_path_buf()
    } else {
        repo_dir.join(target)
    };
    let rel = abs_target.strip_prefix(&toplevel).ok()?;
    let rel_str = rel.to_string_lossy().replace('\\', "/");
    if rel_str.is_empty() {
        return None;
    }

    let excl_out = Command::new("git")
        .args([
            "-C",
            &repo_dir.to_string_lossy(),
            "rev-parse",
            "--git-path",
            "info/exclude",
        ])
        .output()
        .ok()?;
    if !excl_out.status.success() {
        return None;
    }
    let raw_excl = PathBuf::from(String::from_utf8_lossy(&excl_out.stdout).trim());
    let exclude_file = if raw_excl.is_absolute() {
        raw_excl
    } else {
        repo_dir.join(raw_excl)
    };
    Some((exclude_file, format!("/{rel_str}")))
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
    if let Some(parent) = exclude_file.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut existing = match fs::read_to_string(exclude_file) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(e).with_context(|| format!("reading {}", exclude_file.display())),
    };
    if !existing.is_empty() && !existing.ends_with('\n') {
        existing.push('\n');
    }
    existing.push_str(pattern);
    existing.push('\n');
    write_file_atomic(exclude_file, existing.as_bytes(), 0o644)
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
