//! Thin harness adapters (`agent practice apply`) that unpack the active
//! practice snapshot into each installed CLI's discovery directory (`~/.claude`,
//! `~/.gemini/config/plugins/rmuxai-practice`, etc.).
//!
//! Ownership is derived directly from disk (never a shadow file list):
//! - Generated markdown files carry [`MANAGED_MARKER`] on line 1 (or live inside
//!   a directory wholly owned by `rmuxai-practice`, such as its `agy` plugin).
//! - Managed symlinks in shared directories (`~/.claude/skills/`,
//!   `~/.claude/agents/`) point inside `<data_dir>/practice/`, so stale links
//!   are pruned without touching user-installed skills or agents.
//! - `<data_dir>/practice/applied.json` holds only the applied version stamp
//!   for `agent practice status` and `agent fleet`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::render::{agy_plugin_name, render_agy_plugin_json, render_always_on};
use crate::snapshot::{ActivePractice, PracticeLock, SnapshotMeta, write_file_atomic};
use crate::store::PracticeStore;
use crate::{applied_manifest_path, backups_dir, is_safe_ident, practice_dir};

/// Marker embedded on line 1 of managed generated Markdown files.
pub const MANAGED_MARKER: &str = "<!-- rmuxai-practice:managed ";

/// Version stamp recorded in `<data_dir>/practice/applied.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedManifest {
    pub store_id: String,
    pub practice_ver: u64,
    pub content_sha256: String,
    pub applied_at: String,
    /// Applied revision per detected harness (`"claude" -> 19`, `"agy" -> 19`).
    #[serde(default)]
    pub harnesses: BTreeMap<String, u64>,
}

/// Options controlling [`apply`].
#[derive(Debug, Clone, Default)]
pub struct ApplyOptions {
    pub host: String,
    pub home: PathBuf,
    pub claude_config_dir: Option<PathBuf>,
    /// Rendered `agent` CLI `SKILL.md` from `rmuxai` itself (optional).
    pub agent_skill_markdown: Option<String>,
    /// Back up and replace conflicting unmanaged files or directories.
    pub force: bool,
    /// Compute changes without touching disk.
    pub dry_run: bool,
}

/// One action taken (or planned under `--dry-run`) by [`apply`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ApplyChange {
    Write {
        path: String,
        harness: String,
        bytes: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        backup: Option<String>,
    },
    Link {
        link: String,
        target: String,
        harness: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        backup: Option<String>,
    },
    Remove {
        path: String,
        harness: String,
    },
    Unchanged {
        path: String,
        harness: String,
    },
}

/// Result of [`apply`] (both real runs and `--dry-run`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ApplyOutcome {
    pub store_id: String,
    pub practice_ver: u64,
    pub content_sha256: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    pub harnesses: Vec<String>,
    pub changes: Vec<ApplyChange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<String>,
}

impl ApplyOutcome {
    pub fn mutation_count(&self) -> usize {
        self.changes
            .iter()
            .filter(|c| !matches!(c, ApplyChange::Unchanged { .. }))
            .count()
    }
}

/// Loads `<data_dir>/practice/applied.json`, returning `None` if absent or unreadable.
pub fn load_applied_manifest(data_dir: impl AsRef<Path>) -> Option<AppliedManifest> {
    let bytes = fs::read(applied_manifest_path(data_dir)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Reports whether an `applied.json` stamp matches `active` (same version,
/// matching non-empty `store_id` and `content_sha256`, and every recorded
/// harness at `active.practice_ver`).
pub fn applied_matches_meta(applied: &AppliedManifest, active: &SnapshotMeta) -> bool {
    if active.practice_ver == 0 || applied.practice_ver != active.practice_ver {
        return false;
    }
    if !applied.store_id.is_empty() && applied.store_id != active.store_id {
        return false;
    }
    if !applied.content_sha256.is_empty() && applied.content_sha256 != active.content_sha256 {
        return false;
    }
    applied
        .harnesses
        .values()
        .all(|&v| v == active.practice_ver)
}

/// Inspects every detected harness (`claude`, `agy`) on disk under `home`
/// against `active`, returning `harness -> on-disk practice_ver` (`0` when
/// missing, unmanaged, or from another store).
pub fn inspect_detected_harnesses(
    active: &ActivePractice,
    home: &Path,
    claude_config_dir: Option<&Path>,
) -> BTreeMap<String, u64> {
    let opts = ApplyOptions {
        home: home.to_path_buf(),
        claude_config_dir: claude_config_dir.map(PathBuf::from),
        ..Default::default()
    };
    let mut out = BTreeMap::new();
    for harness in detect_harnesses(&opts) {
        let ver = match inspect_harness_applied(&harness, active, home, claude_config_dir) {
            HarnessAppliedState::MatchesActive => active.meta.practice_ver,
            HarnessAppliedState::ManagedOlder { practice_ver, .. } => practice_ver,
            HarnessAppliedState::NotApplied => 0,
        };
        out.insert(harness, ver);
    }
    out
}

/// On-disk applied state of one harness's global rules file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessAppliedState {
    /// Rules file exists on disk with a managed header matching `active`.
    MatchesActive,
    /// Rules file exists on disk with a managed header for an older revision.
    ManagedOlder {
        practice_ver: u64,
        short_sha: String,
    },
    /// Harness rules file is missing, unreadable, unmanaged, or from another store.
    NotApplied,
}

/// Computes the fixed, traversal-safe `agy` plugin directory under `home`.
pub fn agy_plugin_dir(store: &PracticeStore, home: &Path) -> PathBuf {
    home.join(".gemini")
        .join("config")
        .join("plugins")
        .join(agy_plugin_name(store))
}

/// Inspects the actual materialized global rules file on disk for `harness`
/// (`claude` or `agy`) against `active`.
pub fn inspect_harness_applied(
    harness: &str,
    active: &ActivePractice,
    home: &Path,
    claude_config_dir: Option<&Path>,
) -> HarnessAppliedState {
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
    let Ok(text) = fs::read_to_string(&rules_path) else {
        return HarnessAppliedState::NotApplied;
    };
    let Some(first_line) = text.lines().next() else {
        return HarnessAppliedState::NotApplied;
    };
    let Some((disk_store, disk_ver, disk_sha)) = parse_managed_header(first_line) else {
        return HarnessAppliedState::NotApplied;
    };
    if disk_store != active.meta.store_id || disk_ver == 0 {
        return HarnessAppliedState::NotApplied;
    }
    if disk_ver == active.meta.practice_ver && disk_sha == active.meta.short_sha() {
        HarnessAppliedState::MatchesActive
    } else {
        HarnessAppliedState::ManagedOlder {
            practice_ver: disk_ver,
            short_sha: disk_sha,
        }
    }
}

/// Reports whether `harness` currently has disk-verified global rules matching `active`.
pub fn is_harness_applied_at(
    harness: &str,
    active: &ActivePractice,
    home: &Path,
    claude_config_dir: Option<&Path>,
) -> bool {
    matches!(
        inspect_harness_applied(harness, active, home, claude_config_dir),
        HarnessAppliedState::MatchesActive
    )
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

/// Unpacks `active` into every detected harness on this host (or previews
/// changes when `opts.dry_run` is true), then stamps `applied.json` (even when
/// zero harnesses are detected, so hosts without a local CLI do not remain
/// permanently unapplied).
pub fn apply(
    active: &ActivePractice,
    data_dir: impl AsRef<Path>,
    opts: &ApplyOptions,
) -> Result<ApplyOutcome> {
    let harnesses = detect_harnesses(opts);
    apply_for_harnesses(active, data_dir.as_ref(), opts, harnesses)
}

fn apply_for_harnesses(
    active: &ActivePractice,
    data_dir: &Path,
    opts: &ApplyOptions,
    harnesses: Vec<String>,
) -> Result<ApplyOutcome> {
    let _lock = if opts.dry_run {
        None
    } else {
        Some(PracticeLock::acquire(data_dir)?)
    };

    let p_root = practice_dir(data_dir);
    let canon_p_root = fs::canonicalize(&p_root).ok();
    let ownership = PracticeOwnership {
        root: &p_root,
        canon_root: canon_p_root.as_deref(),
    };

    let mut ops = Vec::new();
    let mut conflicts = Vec::new();

    for harness in &harnesses {
        match harness.as_str() {
            "claude" => claude_adapter(active, opts, &ownership, &mut ops, &mut conflicts)?,
            "agy" => agy_adapter(active, opts, &ownership, &mut ops, &mut conflicts)?,
            _ => {}
        }
    }

    if !conflicts.is_empty() && !opts.dry_run {
        bail!(
            "practice apply refused due to {} conflicting path(s):\n  - {}",
            conflicts.len(),
            conflicts.join("\n  - ")
        );
    }

    let mut changes = Vec::with_capacity(ops.len());
    if opts.dry_run {
        for op in ops {
            changes.push(op.into_dry_change());
        }
        return Ok(ApplyOutcome {
            store_id: active.meta.store_id.clone(),
            practice_ver: active.meta.practice_ver,
            content_sha256: active.meta.content_sha256.clone(),
            dry_run: true,
            harnesses,
            changes,
            conflicts,
        });
    }

    let mut backup_root: Option<PathBuf> = None;
    for op in ops {
        changes.push(op.execute(data_dir, &mut backup_root)?);
    }

    // Always stamp `applied.json` on a successful non-dry-run apply, including
    // on hosts with zero detected harnesses, so `practice_applied_ver` catches
    // up to `practice_ver` and clears `UnappliedPractice` drift.
    let manifest = AppliedManifest {
        store_id: active.meta.store_id.clone(),
        practice_ver: active.meta.practice_ver,
        content_sha256: active.meta.content_sha256.clone(),
        applied_at: Timestamp::now().strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
        harnesses: harnesses
            .iter()
            .map(|h| (h.clone(), active.meta.practice_ver))
            .collect(),
    };
    let bytes = serde_json::to_vec_pretty(&manifest)?;
    write_file_atomic(&applied_manifest_path(data_dir), &bytes, 0o600)?;

    Ok(ApplyOutcome {
        store_id: active.meta.store_id.clone(),
        practice_ver: active.meta.practice_ver,
        content_sha256: active.meta.content_sha256.clone(),
        dry_run: false,
        harnesses,
        changes,
        conflicts,
    })
}

// ---------------------------------------------------------------------------
// Harness detection & adapters
// ---------------------------------------------------------------------------

fn detect_harnesses(opts: &ApplyOptions) -> Vec<String> {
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
    found
}

fn claude_dir_for(opts: &ApplyOptions) -> PathBuf {
    opts.claude_config_dir
        .clone()
        .unwrap_or_else(|| opts.home.join(".claude"))
}

fn claude_adapter(
    active: &ActivePractice,
    opts: &ApplyOptions,
    own: &PracticeOwnership<'_>,
    ops: &mut Vec<Op>,
    conflicts: &mut Vec<String>,
) -> Result<()> {
    let claude_dir = claude_dir_for(opts);
    let rendered = render_always_on(&active.store, &opts.host, "claude", Some(&active.meta));
    plan_file(
        &claude_dir.join("CLAUDE.md"),
        rendered.markdown.into_bytes(),
        "claude",
        FileOwner::Marker,
        opts.force,
        own,
        ops,
        conflicts,
    );

    if let Some(ref agent_skill) = opts.agent_skill_markdown {
        plan_file(
            &claude_dir.join("skills").join("agent").join("SKILL.md"),
            agent_skill.as_bytes().to_vec(),
            "claude",
            FileOwner::AgentSkill,
            opts.force,
            own,
            ops,
            conflicts,
        );
    }

    let skills_dir = claude_dir.join("skills");
    let mut keep_skills = BTreeSet::new();
    for skill in &active.store.skills {
        if !skill.matches_host(&opts.host) {
            continue;
        }
        validate_skill_name(&skill.dir_name)?;
        keep_skills.insert(skill.dir_name.clone());
        let src = active
            .snapshot_dir
            .join(&active.store.manifest.defaults.skills_dir)
            .join(&skill.dir_name);
        plan_symlink(
            &src,
            &skills_dir.join(&skill.dir_name),
            "claude",
            false,
            opts.force,
            own,
            ops,
            conflicts,
        );
    }
    plan_prune_owned_symlinks(&skills_dir, &keep_skills, "claude", own, ops)?;

    let agents_dir = claude_dir.join("agents");
    let mut keep_roles = BTreeSet::new();
    for role in &active.store.roles {
        if !is_safe_ident(&role.name) {
            bail!("refusing unsafe role name {:?}", role.name);
        }
        let file_name = format!("{}.md", role.name);
        keep_roles.insert(file_name.clone());
        let src = active.snapshot_dir.join(&role.rel_path);
        plan_symlink(
            &src,
            &agents_dir.join(&file_name),
            "claude",
            false,
            opts.force,
            own,
            ops,
            conflicts,
        );
    }
    plan_prune_owned_symlinks(&agents_dir, &keep_roles, "claude", own, ops)?;
    Ok(())
}

fn agy_adapter(
    active: &ActivePractice,
    opts: &ApplyOptions,
    own: &PracticeOwnership<'_>,
    ops: &mut Vec<Op>,
    conflicts: &mut Vec<String>,
) -> Result<()> {
    let plugin_dir = agy_plugin_dir(&active.store, &opts.home);

    let plugin_json = render_agy_plugin_json(&active.store, Some(&active.meta));
    let mut plugin_bytes = serde_json::to_vec_pretty(&plugin_json).unwrap_or_default();
    plugin_bytes.push(b'\n');
    plan_file(
        &plugin_dir.join("plugin.json"),
        plugin_bytes,
        "agy",
        FileOwner::PluginOwned,
        opts.force,
        own,
        ops,
        conflicts,
    );

    let rendered = render_always_on(&active.store, &opts.host, "agy", Some(&active.meta));
    plan_file(
        &plugin_dir.join("rules").join("AGENTS.md"),
        rendered.markdown.into_bytes(),
        "agy",
        FileOwner::PluginOwned,
        opts.force,
        own,
        ops,
        conflicts,
    );

    let skills_dir = plugin_dir.join("skills");
    let mut keep_skills = BTreeSet::new();
    for skill in &active.store.skills {
        if !skill.matches_host(&opts.host) {
            continue;
        }
        validate_skill_name(&skill.dir_name)?;
        keep_skills.insert(skill.dir_name.clone());
        let src = active
            .snapshot_dir
            .join(&active.store.manifest.defaults.skills_dir)
            .join(&skill.dir_name);
        plan_symlink(
            &src,
            &skills_dir.join(&skill.dir_name),
            "agy",
            true,
            opts.force,
            own,
            ops,
            conflicts,
        );
    }

    // Plugin directory is 100% owned by rmuxai-practice: prune any stale entries
    // (e.g. removed skills or leftover hooks.json).
    plan_prune_dir_except(
        &plugin_dir,
        &BTreeSet::from(["plugin.json".into(), "rules".into(), "skills".into()]),
        "agy",
        ops,
    )?;
    plan_prune_dir_except(
        &plugin_dir.join("rules"),
        &BTreeSet::from(["AGENTS.md".into()]),
        "agy",
        ops,
    )?;
    plan_prune_dir_except(&skills_dir, &keep_skills, "agy", ops)?;

    if let Some(ref agent_skill) = opts.agent_skill_markdown {
        plan_file(
            &opts.home.join(".gemini/config/skills/agent/SKILL.md"),
            agent_skill.as_bytes().to_vec(),
            "agy",
            FileOwner::AgentSkill,
            opts.force,
            own,
            ops,
            conflicts,
        );
    }
    Ok(())
}

fn validate_skill_name(name: &str) -> Result<()> {
    if !is_safe_ident(name) || name.eq_ignore_ascii_case("agent") {
        bail!("refusing unsafe or reserved skill name {name:?}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// File/symlink planning & execution primitives
// ---------------------------------------------------------------------------

struct PracticeOwnership<'a> {
    root: &'a Path,
    canon_root: Option<&'a Path>,
}

impl PracticeOwnership<'_> {
    fn owns_symlink_target(&self, target: &Path) -> bool {
        target.starts_with(self.root) || self.canon_root.is_some_and(|c| target.starts_with(c))
    }
}

#[derive(Clone, Copy)]
enum FileOwner {
    /// Inside a directory wholly owned by `rmuxai-practice`.
    PluginOwned,
    /// Shared location; owned if line 1 starts with [`MANAGED_MARKER`].
    Marker,
    /// Generated `agent` CLI `SKILL.md`; owned if it carries [`MANAGED_MARKER`]
    /// or `agent` skill YAML frontmatter.
    AgentSkill,
}

impl FileOwner {
    fn is_managed(self, existing: &[u8]) -> bool {
        match self {
            Self::PluginOwned => true,
            Self::Marker => existing.starts_with(MANAGED_MARKER.as_bytes()),
            Self::AgentSkill => {
                existing.starts_with(MANAGED_MARKER.as_bytes())
                    || existing.starts_with(b"---\nname: agent\n")
            }
        }
    }
}

enum Op {
    Write {
        path: PathBuf,
        harness: String,
        content: Vec<u8>,
        backup: bool,
    },
    Link {
        link: PathBuf,
        target: PathBuf,
        harness: String,
        backup: bool,
    },
    Remove {
        path: PathBuf,
        harness: String,
    },
    Unchanged {
        path: PathBuf,
        harness: String,
    },
}

impl Op {
    fn into_dry_change(self) -> ApplyChange {
        match self {
            Self::Write {
                path,
                harness,
                content,
                ..
            } => ApplyChange::Write {
                path: path.display().to_string(),
                harness,
                bytes: content.len(),
                backup: None,
            },
            Self::Link {
                link,
                target,
                harness,
                ..
            } => ApplyChange::Link {
                link: link.display().to_string(),
                target: target.display().to_string(),
                harness,
                backup: None,
            },
            Self::Remove { path, harness } => ApplyChange::Remove {
                path: path.display().to_string(),
                harness,
            },
            Self::Unchanged { path, harness } => ApplyChange::Unchanged {
                path: path.display().to_string(),
                harness,
            },
        }
    }

    fn execute(self, data_dir: &Path, backup_root: &mut Option<PathBuf>) -> Result<ApplyChange> {
        match self {
            Self::Write {
                path,
                harness,
                content,
                backup,
            } => {
                let backed = if backup && fs::symlink_metadata(&path).is_ok() {
                    let root = ensure_backup_root(data_dir, backup_root)?;
                    Some(backup_path(&path, &root)?.display().to_string())
                } else {
                    None
                };
                let bytes = content.len();
                // `write_file_atomic` uses rename(2), which atomically replaces
                // an existing file or symlink without leaving a gap on failure.
                write_file_atomic(&path, &content, 0o600)?;
                Ok(ApplyChange::Write {
                    path: path.display().to_string(),
                    harness,
                    bytes,
                    backup: backed,
                })
            }
            Self::Link {
                link,
                target,
                harness,
                backup,
            } => {
                if let Some(parent) = link.parent() {
                    fs::create_dir_all(parent)
                        .with_context(|| format!("creating {}", parent.display()))?;
                }
                let mut backed = None;
                if let Ok(meta) = fs::symlink_metadata(&link) {
                    if backup {
                        let root = ensure_backup_root(data_dir, backup_root)?;
                        backed = Some(backup_path(&link, &root)?.display().to_string());
                    }
                    remove_entry(&link, &meta)?;
                }
                symlink(&target, &link).with_context(|| {
                    format!(
                        "creating symlink {} -> {}",
                        link.display(),
                        target.display()
                    )
                })?;
                Ok(ApplyChange::Link {
                    link: link.display().to_string(),
                    target: target.display().to_string(),
                    harness,
                    backup: backed,
                })
            }
            Self::Remove { path, harness } => {
                match fs::symlink_metadata(&path) {
                    Ok(meta) => remove_entry(&path, &meta)?,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        return Err(e).with_context(|| format!("inspecting {}", path.display()));
                    }
                }
                Ok(ApplyChange::Remove {
                    path: path.display().to_string(),
                    harness,
                })
            }
            Self::Unchanged { path, harness } => Ok(ApplyChange::Unchanged {
                path: path.display().to_string(),
                harness,
            }),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_file(
    dst: &Path,
    content: Vec<u8>,
    harness: &str,
    owner: FileOwner,
    force: bool,
    own: &PracticeOwnership<'_>,
    ops: &mut Vec<Op>,
    conflicts: &mut Vec<String>,
) {
    match fs::symlink_metadata(dst) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            ops.push(Op::Write {
                path: dst.to_path_buf(),
                harness: harness.into(),
                content,
                backup: false,
            });
        }
        Err(e) => conflicts.push(format!("{}: cannot inspect ({e})", dst.display())),
        Ok(meta) if meta.file_type().is_symlink() => {
            let owned = matches!(owner, FileOwner::PluginOwned)
                || fs::read_link(dst).is_ok_and(|t| own.owns_symlink_target(&t));
            if owned || force {
                ops.push(Op::Write {
                    path: dst.to_path_buf(),
                    harness: harness.into(),
                    content,
                    backup: !owned,
                });
            } else {
                conflicts.push(format!(
                    "{}: existing unmanaged symlink (pass --force to replace)",
                    dst.display()
                ));
            }
        }
        Ok(meta) if meta.is_dir() => {
            conflicts.push(format!(
                "{}: target is a directory where a file is expected",
                dst.display()
            ));
        }
        Ok(_) => match fs::read(dst) {
            Ok(existing) if existing == content => {
                ops.push(Op::Unchanged {
                    path: dst.to_path_buf(),
                    harness: harness.into(),
                });
            }
            Ok(existing) => {
                let managed = owner.is_managed(&existing);
                if managed || force {
                    ops.push(Op::Write {
                        path: dst.to_path_buf(),
                        harness: harness.into(),
                        content,
                        backup: !managed,
                    });
                } else {
                    conflicts.push(format!(
                        "{}: existing unmanaged file (pass --force to back up and replace)",
                        dst.display()
                    ));
                }
            }
            Err(e) => conflicts.push(format!(
                "{}: cannot read existing file ({e})",
                dst.display()
            )),
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_symlink(
    src: &Path,
    dst: &Path,
    harness: &str,
    plugin_owned: bool,
    force: bool,
    own: &PracticeOwnership<'_>,
    ops: &mut Vec<Op>,
    conflicts: &mut Vec<String>,
) {
    match fs::symlink_metadata(dst) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            ops.push(Op::Link {
                link: dst.to_path_buf(),
                target: src.to_path_buf(),
                harness: harness.into(),
                backup: false,
            });
        }
        Err(e) => conflicts.push(format!("{}: cannot inspect ({e})", dst.display())),
        Ok(meta) if meta.file_type().is_symlink() => {
            let cur = fs::read_link(dst).ok();
            let same = cur.as_deref() == Some(src)
                || (fs::canonicalize(dst).ok().is_some()
                    && fs::canonicalize(dst).ok() == fs::canonicalize(src).ok());
            if same {
                ops.push(Op::Unchanged {
                    path: dst.to_path_buf(),
                    harness: harness.into(),
                });
                return;
            }
            let owned = plugin_owned || cur.as_deref().is_some_and(|t| own.owns_symlink_target(t));
            if owned || force {
                ops.push(Op::Link {
                    link: dst.to_path_buf(),
                    target: src.to_path_buf(),
                    harness: harness.into(),
                    backup: !owned,
                });
            } else {
                conflicts.push(format!(
                    "{}: existing foreign symlink (pass --force to replace)",
                    dst.display()
                ));
            }
        }
        Ok(_) => {
            if plugin_owned || force {
                ops.push(Op::Link {
                    link: dst.to_path_buf(),
                    target: src.to_path_buf(),
                    harness: harness.into(),
                    backup: !plugin_owned,
                });
            } else {
                conflicts.push(format!(
                    "{}: existing unmanaged path (pass --force to back up and replace)",
                    dst.display()
                ));
            }
        }
    }
}

fn plan_prune_owned_symlinks(
    dir: &Path,
    keep_names: &BTreeSet<String>,
    harness: &str,
    own: &PracticeOwnership<'_>,
    ops: &mut Vec<Op>,
) -> Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", dir.display())),
    };
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry.with_context(|| format!("reading entry in {}", dir.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if keep_names.contains(&name) {
            continue;
        }
        let path = entry.path();
        if fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_symlink())
            && fs::read_link(&path).is_ok_and(|t| own.owns_symlink_target(&t))
        {
            paths.push(path);
        }
    }
    paths.sort();
    for path in paths {
        ops.push(Op::Remove {
            path,
            harness: harness.into(),
        });
    }
    Ok(())
}

fn plan_prune_dir_except(
    dir: &Path,
    keep_names: &BTreeSet<String>,
    harness: &str,
    ops: &mut Vec<Op>,
) -> Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", dir.display())),
    };
    let mut paths = Vec::new();
    for entry in entries {
        let entry = entry.with_context(|| format!("reading entry in {}", dir.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !keep_names.contains(&name) {
            paths.push(entry.path());
        }
    }
    paths.sort();
    for path in paths {
        ops.push(Op::Remove {
            path,
            harness: harness.into(),
        });
    }
    Ok(())
}

fn remove_entry(path: &Path, meta: &fs::Metadata) -> Result<()> {
    if meta.file_type().is_dir() {
        fs::remove_dir_all(path).with_context(|| format!("removing {}", path.display()))
    } else {
        fs::remove_file(path).with_context(|| format!("removing {}", path.display()))
    }
}

fn ensure_backup_root(data_dir: &Path, slot: &mut Option<PathBuf>) -> Result<PathBuf> {
    if let Some(root) = slot.as_ref() {
        return Ok(root.clone());
    }
    let stamp = jiff::Timestamp::now().strftime("%Y%m%dT%H%M%SZ");
    let root =
        backups_dir(data_dir).join(format!("{stamp}-{}", crate::snapshot::next_tmp_suffix()));
    fs::create_dir_all(&root).with_context(|| format!("creating {}", root.display()))?;
    let _ = fs::set_permissions(&root, fs::Permissions::from_mode(0o700));
    *slot = Some(root.clone());
    Ok(root)
}

fn backup_path(src: &Path, backup_root: &Path) -> Result<PathBuf> {
    let rel = src.strip_prefix("/").unwrap_or(src);
    let dst = backup_root.join(rel);
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    copy_recursive(src, &dst)?;
    Ok(dst)
}

fn copy_recursive(src: &Path, dst: &Path) -> Result<()> {
    let meta =
        fs::symlink_metadata(src).with_context(|| format!("inspecting {}", src.display()))?;
    if meta.file_type().is_symlink() {
        let target =
            fs::read_link(src).with_context(|| format!("reading link {}", src.display()))?;
        symlink(&target, dst).with_context(|| format!("copying symlink {}", dst.display()))?;
    } else if meta.is_dir() {
        fs::create_dir_all(dst).with_context(|| format!("creating {}", dst.display()))?;
        for entry in fs::read_dir(src).with_context(|| format!("reading {}", src.display()))? {
            let entry = entry?;
            copy_recursive(&entry.path(), &dst.join(entry.file_name()))?;
        }
    } else {
        fs::copy(src, dst)
            .with_context(|| format!("backing up {} -> {}", src.display(), dst.display()))?;
    }
    Ok(())
}

fn has_executable(name: &str) -> bool {
    crate::cli_ver::find_on_path(name).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{load_active, publish};

    #[test]
    fn apply_with_zero_harnesses_writes_applied_manifest() {
        let tmp = tempfile::TempDir::new().unwrap();
        let src = tmp.path().join("store");
        let data = tmp.path().join("data");
        let home = tmp.path().join("empty-home");
        fs::create_dir_all(src.join("rules")).unwrap();
        fs::create_dir_all(&home).unwrap();
        fs::write(
            src.join("practice.toml"),
            "schema_version = 1\nstore_id = \"headless\"\n",
        )
        .unwrap();
        fs::write(
            src.join("rules/10-core.md"),
            "---\nid: 10-core\nscope: global\ntrigger: always\nharnesses: [claude, agy]\npriority: 10\n---\n\n# Core\nKeep concise.\n",
        )
        .unwrap();

        publish(&src, &data, false).unwrap();
        let active = load_active(&data).unwrap().unwrap();
        let opts = ApplyOptions {
            host: "headless-node".into(),
            home,
            ..Default::default()
        };

        // Dry-run does not stamp applied.json.
        let dry = apply_for_harnesses(
            &active,
            &data,
            &ApplyOptions {
                dry_run: true,
                ..opts.clone()
            },
            Vec::new(),
        )
        .unwrap();
        assert!(dry.harnesses.is_empty());
        assert!(load_applied_manifest(&data).is_none());

        // Real apply with 0 detected harnesses still records applied.json at practice_ver.
        let out = apply_for_harnesses(&active, &data, &opts, Vec::new()).unwrap();
        assert!(out.harnesses.is_empty());
        assert!(out.changes.is_empty());
        let manifest = load_applied_manifest(&data).expect("applied.json must be stamped");
        assert_eq!(manifest.practice_ver, active.meta.practice_ver);
        assert!(manifest.harnesses.is_empty());
        assert!(applied_matches_meta(&manifest, &active.meta));
    }
}
