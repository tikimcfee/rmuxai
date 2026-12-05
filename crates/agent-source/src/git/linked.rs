//! Linked work trees, told apart without trusting the directory: a
//! directory's `.git` file only claims a repo (anyone who can write the
//! directory can write that file), so the claim is read as text, never by
//! running git there, and holds only once the claimed repo, which the
//! caller trusts, lists the directory as one of its work trees.

use std::io::Read as _;
use std::path::{Component, Path, PathBuf};

use anyhow::Result;

use super::GitSource;

/// The main checkout `dir`'s `.git` file claims, read as a file (at most
/// 4 KiB, no git run in `dir`): `gitdir: <main>/.git/worktrees/<name>` gives
/// `<main>`. None when `dir/.git` isn't such a file. A claim only: confirm
/// it with [`GitSource::lists_worktree`] on the repo, once the caller
/// trusts that repo.
pub fn claimed_main_checkout(dir: &Path) -> Option<PathBuf> {
    let dot_git = dir.join(".git");
    let meta = std::fs::symlink_metadata(&dot_git).ok()?;
    if !meta.is_file() {
        return None;
    }
    let mut buf = Vec::new();
    std::fs::File::open(&dot_git)
        .ok()?
        .take(4096)
        .read_to_end(&mut buf)
        .ok()?;
    let text = String::from_utf8_lossy(&buf);
    // As git reads it: `gitdir:` at the start of the first line.
    let target = text.lines().next()?.strip_prefix("gitdir:")?.trim();
    if target.is_empty() {
        return None;
    }
    let full = if Path::new(target).is_absolute() {
        PathBuf::from(target)
    } else {
        // Relative to where the directory really is (git resolves it from
        // there, not through a symlink's name), and absolute, so `..` is
        // never lost off the front.
        std::fs::canonicalize(dir).ok()?.join(target)
    };
    let gitdir = normalize(&full);
    let worktrees = gitdir.parent()?;
    if worktrees.file_name()? != "worktrees" {
        return None;
    }
    let dot_git = worktrees.parent()?;
    if dot_git.file_name()? != ".git" {
        return None;
    }
    dot_git.parent().map(Path::to_path_buf)
}

/// Absolute `p` with `.` and `..` resolved by name (no file system access;
/// `..` at the root stays at the root).
fn normalize(p: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

impl GitSource {
    /// Whether this repository's `git worktree list` names `dir` as one of
    /// its linked work trees (by where both lead). The main checkout, which
    /// git always lists first whichever work tree asks, is not one.
    pub fn lists_worktree(&self, dir: &Path) -> Result<bool> {
        let want = std::fs::canonicalize(dir)?;
        let listed = self.list_worktrees_porcelain()?;
        Ok(listed
            .lines()
            .filter_map(|l| l.strip_prefix("worktree "))
            .skip(1)
            .filter_map(|p| std::fs::canonicalize(p).ok())
            .any(|p| p == want))
    }
}
