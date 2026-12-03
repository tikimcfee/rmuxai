//! Deterministic current-state survey data model, pure parsers, and digest
//! renderer (`## current state`).
//!
//! All I/O (git, `du`, `--version`, `systemctl`) lives in the CLI
//! (`dream_state.rs`); this module holds only plain data types, pure parsing
//! helpers, ordering/capping rules, and rendering so they can be tested
//! without touching the host.

use std::fmt::Write as _;
use std::path::Path;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Cap on tracked dirty porcelain lines stored/shown per repo.
pub const MAX_DIRTY_LINES: usize = 8;
/// Cap on sample untracked paths stored/shown per repo.
pub const MAX_UNTRACKED_SAMPLE: usize = 5;
/// Cap on stashes shown per repo.
pub const MAX_STASHES_SHOWN: usize = 5;
/// Cap on unpushed/ahead branches shown per repo.
pub const MAX_BRANCHES_SHOWN: usize = 8;
/// Cap on worktrees shown per repo.
pub const MAX_WORKTREES_SHOWN: usize = 8;
/// Cap on actionable repos expanded in the digest.
pub const MAX_REPOS_SHOWN: usize = 20;
/// Cap on clean repos named in the collapsed summary line.
pub const MAX_CLEAN_REPOS_SHOWN: usize = 12;
/// Cap on `/var/tmp` scratch entries shown.
pub const MAX_SCRATCH_SHOWN: usize = 15;
/// Cap on installed binaries shown.
pub const MAX_INSTALLED_SHOWN: usize = 15;
/// Cap on unit names listed per subsection (failed, enabled).
pub const MAX_UNITS_SHOWN: usize = 20;
/// Cap on survey notes shown.
pub const MAX_NOTES_SHOWN: usize = 10;

/// A snapshot of this host's current state: scoped git repos, `/var/tmp`
/// scratch owned by this user, installed binaries vs their repo, and systemd
/// user units. `notes` records anything that could not be surveyed and why.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrentState {
    pub repos: Vec<RepoState>,
    pub scratch: Vec<ScratchEntry>,
    pub installed: Vec<Installed>,
    pub units: Units,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// Current working-tree, stash, branch, worktree, and fetch state of one git
/// repository.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoState {
    pub dir: String,
    pub branch: String,
    pub head: String,
    /// Uncommitted tracked changes, as `git status --porcelain=v1` lines (capped).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dirty: Vec<String>,
    /// Total uncommitted tracked changes before capping (0 means `dirty.len()`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dirty_total: usize,
    /// Total untracked entries reported by porcelain status.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub untracked_count: usize,
    /// First few untracked paths.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub untracked: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stashes: Vec<Stash>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub branches: Vec<BranchState>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worktrees: Vec<WorktreeState>,
    /// Modification time of `.git/FETCH_HEAD`, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fetch: Option<DateTime<Utc>>,
}

impl RepoState {
    /// Total tracked dirty entries, honoring `dirty_total` when larger than the
    /// capped `dirty` sample.
    pub fn dirty_count(&self) -> usize {
        self.dirty_total.max(self.dirty.len())
    }

    /// Total untracked entries, honoring `untracked_count` when larger than the
    /// capped `untracked` sample.
    pub fn untracked_total(&self) -> usize {
        self.untracked_count.max(self.untracked.len())
    }

    /// Whether any listed worktree is missing on disk or marked prunable.
    pub fn has_stray_worktree(&self) -> bool {
        self.worktrees.iter().any(|w| !w.exists || w.prunable)
    }

    /// Non-main or broken worktrees worth reporting.
    pub fn notable_worktrees(&self) -> Vec<&WorktreeState> {
        let mut out: Vec<&WorktreeState> = self
            .worktrees
            .iter()
            .filter(|w| !w.main || !w.exists || w.prunable)
            .collect();
        out.sort_by(|a, b| {
            let a_bad = !a.exists || a.prunable;
            let b_bad = !b.exists || b.prunable;
            b_bad.cmp(&a_bad).then_with(|| a.path.cmp(&b.path))
        });
        out
    }

    /// Whether the repo has no dirty files, untracked files, stashes, unpushed
    /// branches, or linked/broken worktrees.
    pub fn is_clean(&self) -> bool {
        self.dirty_count() == 0
            && self.untracked_total() == 0
            && self.stashes.is_empty()
            && self.branches.is_empty()
            && self.notable_worktrees().is_empty()
    }

    /// Priority rank for sorting actionable repos (smaller comes first):
    /// dirty -> unpushed -> stray/prunable worktree -> stash -> linked worktree.
    fn priority(&self) -> (u8, usize, &str) {
        let tier = if self.dirty_count() > 0 || self.untracked_total() > 0 {
            0
        } else if !self.branches.is_empty() {
            1
        } else if self.has_stray_worktree() {
            2
        } else if !self.stashes.is_empty() {
            3
        } else {
            4
        };
        let weight = self.dirty_count()
            + self.untracked_total()
            + self.branches.iter().map(|b| b.ahead).sum::<usize>();
        (tier, usize::MAX - weight, self.dir.as_str())
    }
}

/// One `git stash list` entry.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stash {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_secs: Option<u64>,
    pub subject: String,
}

/// A local branch ahead of its upstream, or holding commits on no remote.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchState {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream: Option<String>,
    pub ahead: usize,
    pub behind: usize,
    /// True when the branch has commits not reachable from any remote ref.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_remote: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_secs: Option<u64>,
}

/// One entry from `git worktree list --porcelain`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeState {
    pub path: String,
    pub branch: String,
    pub exists: bool,
    pub prunable: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub main: bool,
}

/// One top-level `/var/tmp` entry owned by the current user.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScratchEntry {
    pub path: String,
    /// Size in bytes, or `None` when `du` ran out of time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    /// Age of the entry itself from its mtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_secs: Option<u64>,
    /// Scoped project whose folder name this entry starts with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Agent name (live or departed) contained in this entry's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    /// For a git linked worktree, the main repo its `.git` file points to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_repo: Option<String>,
    /// True when this entry is a git linked worktree its repo no longer lists.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stray_worktree: bool,
}

/// One installed binary checked against scoped repos.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Installed {
    pub path: String,
    pub version_line: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dirty: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub behind: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ahead: Option<usize>,
}

impl Installed {
    /// Priority rank: behind -> dirty -> unmatched/unknown -> ahead -> up to date.
    fn priority(&self) -> (u8, usize, &str) {
        let behind = self.behind.unwrap_or(0);
        if behind > 0 {
            (0, usize::MAX - behind, self.path.as_str())
        } else if self.dirty {
            (1, 0, self.path.as_str())
        } else if self.repo.is_none() {
            (2, 0, self.path.as_str())
        } else if self.ahead.unwrap_or(0) > 0 {
            (3, usize::MAX - self.ahead.unwrap_or(0), self.path.as_str())
        } else {
            (4, 0, self.path.as_str())
        }
    }
}

/// Systemd user units on this host.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Units {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enabled: Vec<String>,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

// Pure helpers shared with the CLI survey.

/// Compact human-readable age ("45s", "12m", "5h", "3d").
pub fn format_age(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m", secs / 60)
    } else if secs < 86_400 {
        format!("{}h", secs / 3600)
    } else {
        format!("{}d", secs / 86_400)
    }
}

/// Human-readable byte size (binary units: B, KB, MB, GB, TB).
pub fn human_bytes(n: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    const TB: f64 = GB * 1024.0;
    let f = n as f64;
    if f >= TB {
        format!("{:.1} TB", f / TB)
    } else if f >= GB {
        format!("{:.1} GB", f / GB)
    } else if f >= MB {
        format!("{:.1} MB", f / MB)
    } else if f >= KB {
        format!("{:.1} KB", f / KB)
    } else {
        format!("{n} B")
    }
}

/// Extracts `(commit_hash, dirty)` from a `--version` line such as
/// `agent 0.2.0 fbdfb2f 2026-12-02T05:44:52Z rustc 1.98.1 linux/amd64` or
/// `agent 0.2.0 c7253f9-dirty ...`. Returns `None` for `(no VCS info)` or
/// lines without a git-like hex hash.
pub fn parse_version_commit(line: &str) -> Option<(String, bool)> {
    for raw in line.split_whitespace().skip(1) {
        let tok = raw.trim_matches(|c: char| matches!(c, '(' | ')' | ',' | ';'));
        let (core, dirty) = if let Some(s) = tok.strip_suffix("-dirty") {
            (s, true)
        } else if let Some(s) = tok.strip_suffix("+dirty") {
            (s, true)
        } else {
            (tok, false)
        };
        if !(7..=40).contains(&core.len()) {
            continue;
        }
        if !core.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        // Avoid mistaking a plain YYYYMMDD date stamp for an 8-char hash.
        if core.len() == 8
            && (core.starts_with("19") || core.starts_with("20"))
            && core.bytes().all(|b| b.is_ascii_digit())
        {
            continue;
        }
        return Some((core.to_ascii_lowercase(), dirty));
    }
    None
}

/// Parses `git status --porcelain=v1` output without stripping meaningful
/// leading spaces. Returns `(dirty_sample, dirty_total, untracked_sample, untracked_total)`.
pub fn parse_porcelain_status(
    out: &str,
    max_dirty: usize,
    max_untracked: usize,
) -> (Vec<String>, usize, Vec<String>, usize) {
    let mut dirty = Vec::new();
    let mut dirty_total = 0;
    let mut untracked = Vec::new();
    let mut untracked_total = 0;
    for raw in out.lines() {
        let line = raw.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        if let Some(path) = line.strip_prefix("?? ") {
            untracked_total += 1;
            if untracked.len() < max_untracked {
                untracked.push(path.to_string());
            }
        } else {
            dirty_total += 1;
            if dirty.len() < max_dirty {
                dirty.push(line.to_string());
            }
        }
    }
    (dirty, dirty_total, untracked, untracked_total)
}

/// Parses `%(upstream:track,nobracket)` from `git for-each-ref` into
/// `(ahead, behind, gone)`.
pub fn parse_track_counts(track: &str) -> (usize, usize, bool) {
    let t = track.trim();
    if t == "gone" {
        return (0, 0, true);
    }
    let mut ahead = 0;
    let mut behind = 0;
    for part in t.split(',') {
        let p = part.trim();
        if let Some(n) = p.strip_prefix("ahead ") {
            ahead = n.trim().parse().unwrap_or(0);
        } else if let Some(n) = p.strip_prefix("behind ") {
            behind = n.trim().parse().unwrap_or(0);
        }
    }
    (ahead, behind, false)
}

/// Parses `git worktree list --porcelain` into `(path, branch, prunable, main)`
/// tuples (the caller checks `Path::exists` for each path).
pub fn parse_worktree_porcelain(out: &str) -> Vec<(String, String, bool, bool)> {
    let mut result = Vec::new();
    let mut path = String::new();
    let mut branch = String::new();
    let mut prunable = false;
    let mut first = true;

    let flush = |result: &mut Vec<(String, String, bool, bool)>,
                 path: &mut String,
                 branch: &mut String,
                 prunable: &mut bool,
                 first: &mut bool| {
        if !path.is_empty() {
            result.push((
                std::mem::take(path),
                std::mem::take(branch),
                *prunable,
                *first,
            ));
            *prunable = false;
            *first = false;
        }
    };

    for raw in out.lines() {
        let line = raw.trim_end_matches('\r');
        if line.is_empty() {
            flush(
                &mut result,
                &mut path,
                &mut branch,
                &mut prunable,
                &mut first,
            );
            continue;
        }
        if let Some(p) = line.strip_prefix("worktree ") {
            flush(
                &mut result,
                &mut path,
                &mut branch,
                &mut prunable,
                &mut first,
            );
            path = p.to_string();
        } else if let Some(b) = line.strip_prefix("branch ") {
            branch = b.strip_prefix("refs/heads/").unwrap_or(b).to_string();
        } else if line == "detached" {
            branch = "(detached)".to_string();
        } else if line == "bare" {
            branch = "(bare)".to_string();
        } else if line == "prunable" || line.starts_with("prunable ") {
            prunable = true;
        }
    }
    flush(
        &mut result,
        &mut path,
        &mut branch,
        &mut prunable,
        &mut first,
    );
    result
}

/// Extracts the main repo path from a linked worktree's `.git` file `gitdir:`
/// path, e.g. `/home/user/dev/app/.git/worktrees/app-wt` -> `/home/user/dev/app`.
pub fn repo_from_gitdir(gitdir: &str) -> Option<String> {
    let p = Path::new(gitdir.trim());
    let worktrees_dir = p.parent()?;
    if worktrees_dir.file_name()?.to_str()? != "worktrees" {
        return None;
    }
    let dot_git = worktrees_dir.parent()?;
    if dot_git.file_name()?.to_str()? != ".git" {
        return None;
    }
    let repo = dot_git.parent()?;
    Some(repo.to_string_lossy().into_owned())
}

/// Finds the longest scoped project whose folder name `entry_name` equals or
/// starts with (`<name>-`, `<name>_`, `<name>.`).
pub fn match_project_hint(entry_name: &str, projects: &[String]) -> Option<String> {
    projects
        .iter()
        .filter_map(|p| {
            let name = Path::new(p).file_name()?.to_str()?;
            if name.is_empty() {
                return None;
            }
            let fits = entry_name == name
                || entry_name
                    .strip_prefix(name)
                    .is_some_and(|rest| rest.starts_with(['-', '_', '.']));
            fits.then_some((name.len(), p.clone()))
        })
        .max_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)))
        .map(|(_, p)| p)
}

/// Finds the longest agent name (length >= 2) appearing inside `entry_name` on
/// non-alphanumeric boundaries.
pub fn match_agent_hint(entry_name: &str, agents: &[String]) -> Option<String> {
    let is_sep = |b: u8| !b.is_ascii_alphanumeric();
    let bytes = entry_name.as_bytes();
    agents
        .iter()
        .filter(|a| a.len() >= 2)
        .filter(|a| {
            let needle = a.as_bytes();
            let mut start = 0;
            while let Some(rel) = entry_name[start..].find(a.as_str()) {
                let idx = start + rel;
                let end = idx + needle.len();
                let left_ok = idx == 0 || is_sep(bytes[idx - 1]);
                let right_ok = end == bytes.len() || is_sep(bytes[end]);
                if left_ok && right_ok {
                    return true;
                }
                start = idx + 1;
            }
            false
        })
        .max_by(|a, b| a.len().cmp(&b.len()).then_with(|| b.cmp(a)))
        .cloned()
}

// Digest rendering.

/// Renders `## current state`, starting with `\n## current state\n\n`.
///
/// One line per signal, actionable items first (dirty, unpushed, stray, failed,
/// behind), clean repos collapsed into one line, every list capped with a count
/// of omitted items.
pub fn format(s: &CurrentState) -> String {
    let mut b = String::from("\n## current state\n\n");
    b.push_str(
        "Live state of this host at survey time (report-only leads; check with the commands named).\n",
    );

    format_repos(&mut b, &s.repos);
    format_scratch(&mut b, &s.scratch);
    format_installed(&mut b, &s.installed);
    format_units(&mut b, &s.units);
    if !s.notes.is_empty() {
        format_notes(&mut b, &s.notes);
    }
    b
}

fn format_repos(b: &mut String, repos: &[RepoState]) {
    b.push_str("\n### repos\n\n");
    if repos.is_empty() {
        b.push_str("- none\n");
        return;
    }
    let mut actionable: Vec<&RepoState> = repos.iter().filter(|r| !r.is_clean()).collect();
    let mut clean: Vec<&RepoState> = repos.iter().filter(|r| r.is_clean()).collect();
    actionable.sort_by_key(|r| r.priority());
    clean.sort_by(|a, b| a.dir.cmp(&b.dir));

    for r in actionable.iter().take(MAX_REPOS_SHOWN) {
        let head = if r.head.is_empty() {
            "unborn"
        } else {
            r.head.as_str()
        };
        let branch = if r.branch.is_empty() {
            "(detached)"
        } else {
            r.branch.as_str()
        };
        let fetch = match r.last_fetch {
            Some(t) => format!("last fetch {}", t.format("%Y-%m-%d %H:%M UTC")),
            None => "never fetched".to_string(),
        };
        let _ = writeln!(b, "- `{}` ({branch} @ {head}; {fetch}):", r.dir);

        // 1. Dirty tracked changes.
        let dirty_n = r.dirty_count();
        if dirty_n > 0 {
            let shown: Vec<String> = r
                .dirty
                .iter()
                .take(MAX_DIRTY_LINES)
                .map(|l| format!("`{}`", l.trim()))
                .collect();
            let extra = dirty_n.saturating_sub(shown.len());
            let mut sample = shown.join(", ");
            if extra > 0 {
                if !sample.is_empty() {
                    sample.push_str(", ");
                }
                let _ = write!(sample, "+{extra} more");
            }
            let _ = writeln!(
                b,
                "  - dirty: {dirty_n} tracked change{} ({sample}) — `git -C {} status -sb`",
                plural(dirty_n),
                r.dir
            );
        }

        // 2. Untracked files.
        let untracked_n = r.untracked_total();
        if untracked_n > 0 {
            let shown: Vec<String> = r
                .untracked
                .iter()
                .take(MAX_UNTRACKED_SAMPLE)
                .map(|p| format!("`{p}`"))
                .collect();
            let extra = untracked_n.saturating_sub(shown.len());
            let mut sample = shown.join(", ");
            if extra > 0 {
                if !sample.is_empty() {
                    sample.push_str(", ");
                }
                let _ = write!(sample, "+{extra} more");
            }
            let _ = writeln!(
                b,
                "  - untracked: {untracked_n} file{} ({sample}) — `git -C {} status -u`",
                plural(untracked_n),
                r.dir
            );
        }

        // 3. Unpushed / ahead branches.
        let mut branches: Vec<&BranchState> = r.branches.iter().collect();
        branches.sort_by(|a, b| {
            b.no_remote
                .cmp(&a.no_remote)
                .then_with(|| b.ahead.cmp(&a.ahead))
                .then_with(|| a.name.cmp(&b.name))
        });
        for br in branches.iter().take(MAX_BRANCHES_SHOWN) {
            let age = br
                .age_secs
                .map(|s| format!(", last commit {} ago", format_age(s)))
                .unwrap_or_default();
            if br.no_remote {
                let _ = writeln!(
                    b,
                    "  - unpushed branch `{}`: {} commit{} on no remote{age} — `git -C {} log {} --not --remotes --oneline`",
                    br.name,
                    br.ahead,
                    plural(br.ahead),
                    r.dir,
                    br.name
                );
            } else if let Some(u) = &br.upstream {
                let behind = if br.behind > 0 {
                    format!(", {} behind", br.behind)
                } else {
                    String::new()
                };
                let _ = writeln!(
                    b,
                    "  - unpushed branch `{}`: {} ahead{behind} `{u}`{age} — `git -C {} log {u}..{} --oneline`",
                    br.name, br.ahead, r.dir, br.name
                );
            } else {
                let _ = writeln!(
                    b,
                    "  - unpushed branch `{}`: {} ahead{age} — `git -C {} log {} --not --remotes --oneline`",
                    br.name, br.ahead, r.dir, br.name
                );
            }
        }
        if branches.len() > MAX_BRANCHES_SHOWN {
            let _ = writeln!(
                b,
                "  - ({} more unpushed branches — `git -C {} branch -vv`)",
                branches.len() - MAX_BRANCHES_SHOWN,
                r.dir
            );
        }

        // 4. Worktrees (stray/missing/prunable first, then intact linked).
        let wts = r.notable_worktrees();
        for w in wts.iter().take(MAX_WORKTREES_SHOWN) {
            let state = match (w.exists, w.prunable) {
                (false, true) => "stray: missing, prunable",
                (false, false) => "stray: path missing",
                (true, true) => "stray: prunable",
                (true, false) => "linked",
            };
            let wbranch = if w.branch.is_empty() {
                "(detached)"
            } else {
                w.branch.as_str()
            };
            let _ = writeln!(
                b,
                "  - worktree `{}` ({wbranch}, {state}) — `git -C {} worktree list`",
                w.path, r.dir
            );
        }
        if wts.len() > MAX_WORKTREES_SHOWN {
            let _ = writeln!(
                b,
                "  - ({} more worktrees — `git -C {} worktree list`)",
                wts.len() - MAX_WORKTREES_SHOWN,
                r.dir
            );
        }

        // 5. Stashes.
        for st in r.stashes.iter().take(MAX_STASHES_SHOWN) {
            let age = st
                .age_secs
                .map(|s| format!(" ({} ago)", format_age(s)))
                .unwrap_or_default();
            let _ = writeln!(
                b,
                "  - stash `{}`{age}: {} — `git -C {} stash list`",
                st.name, st.subject, r.dir
            );
        }
        if r.stashes.len() > MAX_STASHES_SHOWN {
            let _ = writeln!(
                b,
                "  - ({} more stashes — `git -C {} stash list`)",
                r.stashes.len() - MAX_STASHES_SHOWN,
                r.dir
            );
        }
    }
    if actionable.len() > MAX_REPOS_SHOWN {
        let _ = writeln!(
            b,
            "- ({} more repos with changes or branches)",
            actionable.len() - MAX_REPOS_SHOWN
        );
    }

    if !clean.is_empty() {
        let shown: Vec<String> = clean
            .iter()
            .take(MAX_CLEAN_REPOS_SHOWN)
            .map(|r| format!("`{}`", r.dir))
            .collect();
        let extra = clean.len().saturating_sub(shown.len());
        let suffix = if extra > 0 {
            format!(" (+{extra} more)")
        } else {
            String::new()
        };
        let _ = writeln!(
            b,
            "- Clean repos ({}): {}{suffix}",
            clean.len(),
            shown.join(", ")
        );
    }
}

fn format_scratch(b: &mut String, scratch: &[ScratchEntry]) {
    b.push_str("\n### scratch (/var/tmp)\n\n");
    if scratch.is_empty() {
        b.push_str("- none\n");
        return;
    }
    let mut entries: Vec<&ScratchEntry> = scratch.iter().collect();
    entries.sort_by(|a, b| {
        b.stray_worktree
            .cmp(&a.stray_worktree)
            .then_with(|| b.size_bytes.cmp(&a.size_bytes))
            .then_with(|| a.path.cmp(&b.path))
    });

    for e in entries.iter().take(MAX_SCRATCH_SHOWN) {
        let size = match e.size_bytes {
            Some(n) => human_bytes(n),
            None => "size timed out".to_string(),
        };
        let age = match e.age_secs {
            Some(s) => format!("age {}", format_age(s)),
            None => "age unknown".to_string(),
        };
        let mut hints = Vec::new();
        if e.stray_worktree {
            match &e.worktree_repo {
                Some(r) => hints.push(format!("stray worktree of `{r}`")),
                None => hints.push("stray worktree".to_string()),
            }
        } else if let Some(r) = &e.worktree_repo {
            hints.push(format!("worktree of `{r}`"));
        }
        if let Some(p) = &e.project {
            hints.push(format!("project `{p}`"));
        }
        if let Some(a) = &e.agent {
            hints.push(format!("agent `{a}`"));
        }
        let hint_str = if hints.is_empty() {
            String::new()
        } else {
            format!(" [{}]", hints.join("; "))
        };
        let cmd = match (e.stray_worktree, &e.worktree_repo) {
            (true, Some(r)) => format!("git -C {r} worktree list"),
            _ => format!("ls -la {}", e.path),
        };
        let _ = writeln!(b, "- `{}`: {size}, {age}{hint_str} — `{cmd}`", e.path);
    }
    if entries.len() > MAX_SCRATCH_SHOWN {
        let _ = writeln!(
            b,
            "- ({} more scratch entries — `ls -la /var/tmp`)",
            entries.len() - MAX_SCRATCH_SHOWN
        );
    }
}

fn format_installed(b: &mut String, installed: &[Installed]) {
    b.push_str("\n### installed\n\n");
    if installed.is_empty() {
        b.push_str("- none\n");
        return;
    }
    let mut items: Vec<&Installed> = installed.iter().collect();
    items.sort_by_key(|i| i.priority());

    for i in items.iter().take(MAX_INSTALLED_SHOWN) {
        let dirty = if i.dirty { "-dirty" } else { "" };
        match (&i.commit, &i.repo, &i.default_branch, &i.default_head) {
            (Some(c), Some(r), Some(br), Some(head)) => {
                let behind = i.behind.unwrap_or(0);
                let ahead = i.ahead.unwrap_or(0);
                if behind > 0 && ahead > 0 {
                    let _ = writeln!(
                        b,
                        "- `{}`: `{c}{dirty}` is {behind} behind, {ahead} ahead of `{br}` (`{head}`) in `{r}` — `git -C {r} log --oneline {c}..{br}`",
                        i.path
                    );
                } else if behind > 0 {
                    let _ = writeln!(
                        b,
                        "- `{}`: `{c}{dirty}` is {behind} behind `{br}` (`{head}`) in `{r}` — `git -C {r} log --oneline {c}..{br}`",
                        i.path
                    );
                } else if ahead > 0 {
                    let _ = writeln!(
                        b,
                        "- `{}`: `{c}{dirty}` is {ahead} ahead of `{br}` (`{head}`) in `{r}` — `git -C {r} log --oneline {br}..{c}`",
                        i.path
                    );
                } else {
                    let _ = writeln!(
                        b,
                        "- `{}`: `{c}{dirty}` matches `{br}` (`{head}`) in `{r}` — `{} --version`",
                        i.path, i.path
                    );
                }
            }
            (Some(c), Some(r), _, _) => {
                let _ = writeln!(
                    b,
                    "- `{}`: `{c}{dirty}` in `{r}` (no default branch found) — `git -C {r} status -sb`",
                    i.path
                );
            }
            (Some(c), None, _, _) => {
                let _ = writeln!(
                    b,
                    "- `{}`: `{c}{dirty}` (commit not in any scoped repo; {}) — `{} --version`",
                    i.path, i.version_line, i.path
                );
            }
            (None, _, _, _) => {
                let _ = writeln!(
                    b,
                    "- `{}`: {} — `{} --version`",
                    i.path, i.version_line, i.path
                );
            }
        }
    }
    if items.len() > MAX_INSTALLED_SHOWN {
        let _ = writeln!(
            b,
            "- ({} more installed binaries)",
            items.len() - MAX_INSTALLED_SHOWN
        );
    }
}

fn format_units(b: &mut String, units: &Units) {
    b.push_str("\n### units\n\n");
    if units.failed.is_empty() && units.enabled.is_empty() {
        b.push_str("- none\n");
        return;
    }
    if !units.failed.is_empty() {
        let shown: Vec<String> = units
            .failed
            .iter()
            .take(MAX_UNITS_SHOWN)
            .map(|u| format!("`{u}`"))
            .collect();
        let extra = units.failed.len().saturating_sub(shown.len());
        let suffix = if extra > 0 {
            format!(" (+{extra} more)")
        } else {
            String::new()
        };
        let _ = writeln!(
            b,
            "- failed ({}): {}{suffix} — `systemctl --user --failed`",
            units.failed.len(),
            shown.join(", ")
        );
    } else {
        b.push_str("- failed: none — `systemctl --user --failed`\n");
    }

    if !units.enabled.is_empty() {
        let shown: Vec<String> = units
            .enabled
            .iter()
            .take(MAX_UNITS_SHOWN)
            .map(|u| format!("`{u}`"))
            .collect();
        let extra = units.enabled.len().saturating_sub(shown.len());
        let suffix = if extra > 0 {
            format!(" (+{extra} more)")
        } else {
            String::new()
        };
        let _ = writeln!(
            b,
            "- enabled ({}): {}{suffix} — `systemctl --user list-unit-files --state=enabled`",
            units.enabled.len(),
            shown.join(", ")
        );
    }
}

fn format_notes(b: &mut String, notes: &[String]) {
    b.push_str("\n### notes\n\n");
    for n in notes.iter().take(MAX_NOTES_SHOWN) {
        let _ = writeln!(b, "- {n}");
    }
    if notes.len() > MAX_NOTES_SHOWN {
        let _ = writeln!(b, "- ({} more notes)", notes.len() - MAX_NOTES_SHOWN);
    }
}

fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

#[cfg(test)]
#[path = "state_test.rs"]
mod tests;
