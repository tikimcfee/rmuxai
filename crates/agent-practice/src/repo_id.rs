//! Worktree-safe repository identity resolution for repo- and place-scoped
//! practice rules and skills.
//!
//! Resolves a checkout or linked git worktree (e.g. `repo-wt-1` or
//! `project-branch`) back to its canonical repository name using `.git`
//! metadata directly on the filesystem (zero subprocesses):
//! 1. `[remote "origin"]` URL slug from `<git-common-dir>/config` (if present),
//! 2. parent directory name of `<git-common-dir>` (the main worktree folder,
//!    shared by every sibling/temp worktree),
//! 3. fallback to the directory's own basename when outside any git repository.

use std::fs;
use std::path::{Path, PathBuf};

use crate::store::PracticeManifest;

/// Canonical identity of a directory or git worktree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepoIdentity {
    /// Root of the active working tree (or input directory if not in git).
    pub repo_root: PathBuf,
    /// Shared git common directory (`<main>/.git`), when inside a git repo.
    pub git_common_dir: Option<PathBuf>,
    /// Extracted repository slug from `[remote "origin"]`, when configured.
    pub origin_slug: Option<String>,
    /// Primary canonical repo name (`origin_slug` if present, else main worktree name).
    pub canonical_name: String,
    /// Ordered, deduplicated names used for matching `repo:<name>` / `[places.*]`.
    pub candidates: Vec<String>,
}

impl RepoIdentity {
    /// Returns `<git-common-dir>/info/exclude` when inside a git repository.
    pub fn exclude_file(&self) -> Option<PathBuf> {
        self.git_common_dir
            .as_ref()
            .map(|d| d.join("info").join("exclude"))
    }

    /// Returns true iff this repository matches `target_repo` directly or via
    /// `[repos.<target_repo>].aliases` in `manifest`.
    pub fn matches_repo_name(&self, target_repo: &str, manifest: &PracticeManifest) -> bool {
        if target_repo.is_empty() {
            return false;
        }
        if self
            .candidates
            .iter()
            .any(|c| c.eq_ignore_ascii_case(target_repo))
        {
            return true;
        }
        if let Some(cfg) = manifest.repos.get(target_repo) {
            for alias in &cfg.aliases {
                let alias = alias.trim();
                if alias.is_empty() {
                    continue;
                }
                if self
                    .candidates
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(alias))
                {
                    return true;
                }
            }
        }
        false
    }

    /// Returns true iff this repository belongs to `[places.<place_name>]`.
    pub fn matches_place(&self, place_name: &str, manifest: &PracticeManifest) -> bool {
        let Some(place) = manifest.places.get(place_name) else {
            return false;
        };
        place
            .repos
            .iter()
            .any(|r| self.matches_repo_name(r, manifest))
    }
}

/// Resolves the canonical [`RepoIdentity`] for `dir` (a repository root,
/// subdirectory inside a repository, or linked git worktree).
pub fn resolve_repo_identity(dir: &Path) -> Option<RepoIdentity> {
    if dir.as_os_str().is_empty() {
        return None;
    }
    let start = if dir.is_file() { dir.parent()? } else { dir };
    if !start.exists() {
        let name = start.file_name()?.to_str()?.to_string();
        if name.is_empty() {
            return None;
        }
        return Some(RepoIdentity {
            repo_root: start.to_path_buf(),
            git_common_dir: None,
            origin_slug: None,
            canonical_name: name.clone(),
            candidates: vec![name],
        });
    }
    let canon_start = fs::canonicalize(start).unwrap_or_else(|_| start.to_path_buf());

    if let Some((repo_root, common_dir)) = find_git_root_and_common_dir(&canon_start) {
        let origin_slug = read_origin_slug(&common_dir);
        let main_name = main_repo_name_from_common_dir(&common_dir);
        let mut candidates = Vec::new();
        if let Some(ref slug) = origin_slug {
            push_unique_ci(&mut candidates, slug);
        }
        if let Some(ref name) = main_name {
            push_unique_ci(&mut candidates, name);
        }
        if candidates.is_empty()
            && let Some(name) = repo_root.file_name().and_then(|s| s.to_str())
        {
            push_unique_ci(&mut candidates, name);
        }
        let canonical_name = candidates.first()?.clone();
        return Some(RepoIdentity {
            repo_root,
            git_common_dir: Some(common_dir),
            origin_slug,
            canonical_name,
            candidates,
        });
    }

    // Fallback outside git: use the directory's own basename so non-git tests
    // and explicit `--repo <dir>` paths still resolve predictably.
    let name = canon_start.file_name()?.to_str()?.to_string();
    if name.is_empty() {
        return None;
    }
    Some(RepoIdentity {
        repo_root: canon_start,
        git_common_dir: None,
        origin_slug: None,
        canonical_name: name.clone(),
        candidates: vec![name],
    })
}

fn push_unique_ci(out: &mut Vec<String>, val: &str) {
    let val = val.trim();
    if val.is_empty() {
        return;
    }
    if !out
        .iter()
        .any(|existing| existing.eq_ignore_ascii_case(val))
    {
        out.push(val.to_string());
    }
}

fn find_git_root_and_common_dir(start: &Path) -> Option<(PathBuf, PathBuf)> {
    let mut cur = Some(start);
    while let Some(dir) = cur {
        let dot_git = dir.join(".git");
        let Ok(meta) = fs::metadata(&dot_git) else {
            cur = dir.parent();
            continue;
        };
        if meta.is_dir() {
            let common = fs::canonicalize(&dot_git).unwrap_or(dot_git);
            return Some((dir.to_path_buf(), common));
        }
        if meta.is_file() {
            let raw = fs::read_to_string(&dot_git).ok()?;
            let gitdir_line = raw
                .lines()
                .find_map(|l| l.trim().strip_prefix("gitdir:"))?
                .trim();
            let gitdir_raw = PathBuf::from(gitdir_line);
            let gitdir = if gitdir_raw.is_absolute() {
                gitdir_raw
            } else {
                dir.join(gitdir_raw)
            };
            let gitdir = fs::canonicalize(&gitdir).unwrap_or(gitdir);
            let common_dir = match fs::read_to_string(gitdir.join("commondir")) {
                Ok(rel) if !rel.trim().is_empty() => {
                    let p = PathBuf::from(rel.trim());
                    let joined = if p.is_absolute() { p } else { gitdir.join(p) };
                    fs::canonicalize(&joined).unwrap_or(joined)
                }
                _ => gitdir,
            };
            return Some((dir.to_path_buf(), common_dir));
        }
        cur = dir.parent();
    }
    None
}

fn main_repo_name_from_common_dir(common_dir: &Path) -> Option<String> {
    let fname = common_dir.file_name()?.to_str()?;
    if fname == ".git" {
        return common_dir
            .parent()?
            .file_name()?
            .to_str()
            .map(ToOwned::to_owned);
    }
    // Bare repo (`foo.git`) or submodule gitdir.
    let trimmed = fname.strip_suffix(".git").unwrap_or(fname);
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn read_origin_slug(common_dir: &Path) -> Option<String> {
    let cfg = fs::read_to_string(common_dir.join("config")).ok()?;
    parse_origin_url_slug(&cfg)
}

/// Parses `[remote "origin"]`'s `url = ...` from a `.git/config` file and
/// returns its final path segment without `.git`.
pub fn parse_origin_url_slug(git_config: &str) -> Option<String> {
    let mut in_origin = false;
    for raw_line in git_config.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let section = line[1..line.len() - 1].trim();
            in_origin = section.eq_ignore_ascii_case(r#"remote "origin""#);
            continue;
        }
        if in_origin
            && let Some((k, v)) = line.split_once('=')
            && k.trim().eq_ignore_ascii_case("url")
        {
            return slug_from_remote_url(clean_git_config_value(v));
        }
    }
    None
}

fn clean_git_config_value(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix('"')
        && let Some(end) = rest.find('"')
    {
        return &rest[..end];
    }
    let without_comment = trimmed.split(['#', ';']).next().unwrap_or(trimmed).trim();
    without_comment.trim_matches('"')
}

/// Extracts the repository slug from an SSH, HTTPS, or local git remote URL.
pub fn slug_from_remote_url(url: &str) -> Option<String> {
    let cleaned = url.trim().trim_end_matches('/');
    let without_git = cleaned
        .strip_suffix("/.git")
        .or_else(|| cleaned.strip_suffix(".git"))
        .unwrap_or(cleaned)
        .trim_end_matches('/');
    let last = without_git.rsplit(['/', ':']).next()?.trim();
    (!last.is_empty()).then(|| last.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    use tempfile::TempDir;

    #[test]
    fn parses_ssh_https_and_local_remote_urls() {
        assert_eq!(
            slug_from_remote_url("host.invalid:org/sample-repo.git").as_deref(),
            Some("sample-repo")
        );
        assert_eq!(
            slug_from_remote_url("https://example.invalid/org/sample-repo/").as_deref(),
            Some("sample-repo")
        );
        assert_eq!(
            slug_from_remote_url("/srv/git/sample-repo.git").as_deref(),
            Some("sample-repo")
        );
    }

    #[test]
    fn resolves_linked_git_worktree_to_main_repo_and_origin() {
        let tmp = TempDir::new().unwrap();
        let main_repo = tmp.path().join("alpha-core");
        fs::create_dir_all(&main_repo).unwrap();
        assert!(
            Command::new("git")
                .args(["init", "-q"])
                .current_dir(&main_repo)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["config", "user.email", "test"])
                .current_dir(&main_repo)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["config", "user.name", "Test"])
                .current_dir(&main_repo)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args([
                    "remote",
                    "add",
                    "origin",
                    "https://example.invalid/team/alpha-core.git"
                ])
                .current_dir(&main_repo)
                .status()
                .unwrap()
                .success()
        );
        fs::write(main_repo.join("README.md"), "hello\n").unwrap();
        assert!(
            Command::new("git")
                .args(["add", "README.md"])
                .current_dir(&main_repo)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new("git")
                .args(["commit", "-q", "-m", "init"])
                .current_dir(&main_repo)
                .status()
                .unwrap()
                .success()
        );

        let wt_dir = tmp.path().join("unrelated-wt-999");
        assert!(
            Command::new("git")
                .args([
                    "worktree",
                    "add",
                    "-q",
                    "-b",
                    "feat-x",
                    &wt_dir.to_string_lossy()
                ])
                .current_dir(&main_repo)
                .status()
                .unwrap()
                .success()
        );
        let nested = wt_dir.join("crates/sub");
        fs::create_dir_all(&nested).unwrap();

        let id = resolve_repo_identity(&nested).unwrap();
        assert_eq!(id.canonical_name, "alpha-core");
        assert_eq!(id.origin_slug.as_deref(), Some("alpha-core"));
        assert_eq!(id.repo_root, fs::canonicalize(&wt_dir).unwrap());
        assert_eq!(
            id.git_common_dir.unwrap(),
            fs::canonicalize(main_repo.join(".git")).unwrap()
        );
    }
}
