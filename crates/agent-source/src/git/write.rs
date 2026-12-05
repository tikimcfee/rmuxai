//! Local writes to a git work tree: what an act run does in its own
//! worktree and its repo (stage, commit, rebase, make and remove a linked
//! work tree, make, move and delete a local line). Reached only through
//! [`GitSource::writer`], so every write is visible where it is made.
//!
//! The boundary is the reads' (every `GIT_*` variable removed, no pager, no
//! prompt, `--end-of-options` before what a caller names, line names checked
//! with `check-ref-format`), with two differences:
//! - No network: nothing here fetches or pushes.
//! - The repo's own configured programs run, as they would for a person's
//!   `git commit`: hooks (`pre-commit`, `commit-msg`, `post-checkout`,
//!   `post-rewrite`, ...) and commit signing (`commit.gpgSign`). A write
//!   that skipped them would land what the repo's owner set up to refuse.
//!   No editor runs (`GIT_EDITOR=true`), and a write may take up to
//!   [`WRITE_OP_TIMEOUT`], since a hook may run a build.

use std::path::Path;
use std::process::Command;
use std::time::Duration;

use anyhow::{Result, bail};

use super::{GitSource, base_git_cmd, check_revision_id, is_timeout_err, run_output_with_stdin};
use crate::Source as _;

/// The longest one write may take: a commit's hooks may run a build.
pub const WRITE_OP_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// Writes to one git work tree and its repository. Made by
/// [`GitSource::writer`].
#[derive(Debug, Clone, Copy)]
pub struct GitWriter<'a> {
    src: &'a GitSource,
}

impl GitSource {
    /// This source's writes (see [`GitWriter`]).
    pub fn writer(&self) -> GitWriter<'_> {
        GitWriter { src: self }
    }
}

fn write_cmd(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = base_git_cmd(dir);
    cmd.env("GIT_EDITOR", "true")
        .args(["-c", "core.quotePath=false", "-c", "core.fsmonitor=false"])
        .args(args);
    cmd
}

/// One revision a caller names (a line, `HEAD`, an id): never an option.
fn one_revision(rev: &str, what: &str) -> Result<String> {
    let rev = rev.trim();
    if rev.is_empty() || rev.starts_with('-') {
        bail!("invalid {what} {rev:?}");
    }
    Ok(rev.to_string())
}

/// A path a caller names: absolute, so it is never taken for an option.
fn absolute_path(path: &Path) -> Result<String> {
    if !path.is_absolute() {
        bail!("{} isn't an absolute path", path.display());
    }
    path.to_str()
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("{} isn't valid UTF-8", path.display()))
}

impl GitWriter<'_> {
    fn run(&self, args: &[&str], stdin: Option<Vec<u8>>) -> Result<String> {
        let root = self.src.root();
        let label = format!("git {}", args.join(" "));
        let out = run_output_with_stdin(write_cmd(root, args), stdin, WRITE_OP_TIMEOUT, &label)?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            let msg = if err.trim().is_empty() {
                String::from_utf8_lossy(&out.stdout).into_owned()
            } else {
                err.into_owned()
            };
            bail!("{label} in {}: {}", root.display(), msg.trim());
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    /// Stages everything in the work tree (`add -A`): new, changed and
    /// deleted files; what git ignores stays out.
    pub fn stage_all(&self) -> Result<()> {
        self.run(&["add", "-A"], None).map(drop)
    }

    /// Commits what is staged with `message` (given on stdin, so any text
    /// goes), and returns the new revision's id. Nothing staged is refused.
    pub fn commit_staged(&self, message: &str) -> Result<String> {
        if message.trim().is_empty() {
            bail!("a commit needs a message");
        }
        if !self.src.has_staged_changes()? {
            bail!("nothing staged to commit in {}", self.src.root().display());
        }
        self.run(
            &["commit", "-q", "-F", "-"],
            Some(message.as_bytes().to_vec()),
        )?;
        self.src
            .head()?
            .ok_or_else(|| anyhow::anyhow!("no HEAD after committing"))
    }

    /// Makes local line `line` at `start` (`branch <line> <start>`); an
    /// existing line is refused.
    pub fn create_line(&self, line: &str, start: &str) -> Result<()> {
        self.src.validate_line(line)?;
        let start = one_revision(start, "start revision")?;
        self.run(&["branch", "--end-of-options", line, &start], None)
            .map(drop)
    }

    /// Moves local line `line` from revision `old` to `new` (both full ids),
    /// only if it is still at `old` (`update-ref`'s compare and swap).
    pub fn move_line(&self, line: &str, new: &str, old: &str) -> Result<()> {
        self.src.validate_line(line)?;
        let new = check_revision_id(new, "new revision")?;
        let old = check_revision_id(old, "old revision")?;
        let full = format!("refs/heads/{line}");
        self.run(&["update-ref", "--end-of-options", &full, &new, &old], None)
            .map(drop)
    }

    /// Deletes local line `line` if it is merged into its upstream or `HEAD`
    /// (`branch -d`, never `-D`).
    pub fn delete_merged_line(&self, line: &str) -> Result<()> {
        self.src.validate_line(line)?;
        self.run(&["branch", "-d", "--end-of-options", line], None)
            .map(drop)
    }

    /// Makes a linked work tree at `path` on a new line `line` started at
    /// `start` (`worktree add -b`).
    pub fn add_worktree(&self, path: &Path, line: &str, start: &str) -> Result<()> {
        self.src.validate_line(line)?;
        let path = absolute_path(path)?;
        let start = one_revision(start, "start revision")?;
        self.run(
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                line,
                "--end-of-options",
                &path,
                &start,
            ],
            None,
        )
        .map(drop)
    }

    /// Removes the linked work tree at `path` (`worktree remove`, never
    /// forced: one with changes is refused by git).
    pub fn remove_worktree(&self, path: &Path) -> Result<()> {
        let path = absolute_path(path)?;
        self.run(&["worktree", "remove", "--end-of-options", &path], None)
            .map(drop)
    }

    /// Rebases the work tree's line onto `onto`. A rebase that stops (a
    /// conflict, a hook refusing, a timeout) is aborted, leaving the work
    /// tree as it was, and the error says why it stopped.
    pub fn rebase_onto(&self, onto: &str) -> Result<()> {
        let onto = one_revision(onto, "revision to rebase onto")?;
        match self.run(&["rebase", "-q", "--end-of-options", &onto], None) {
            Ok(_) => Ok(()),
            Err(e) => {
                // A rebase that never began (no such revision) has nothing
                // to abort.
                if !self.rebase_in_progress()? {
                    return Err(e);
                }
                let aborted = self.run(&["rebase", "--abort"], None);
                if is_timeout_err(&e) {
                    bail!("rebasing onto {onto} ran out of time, so it was aborted: {e:#}");
                }
                match aborted {
                    Ok(_) => Err(e),
                    Err(a) => bail!("{e:#}; and aborting the rebase failed too: {a:#}"),
                }
            }
        }
    }

    /// Whether a rebase is stopped in this work tree (its state directory,
    /// either kind, is there).
    fn rebase_in_progress(&self) -> Result<bool> {
        for dir in ["rebase-merge", "rebase-apply"] {
            let p = self.src.git_path(dir)?;
            if p.exists() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
