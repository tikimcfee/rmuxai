//! Local writes to a git work tree: what an act run does in its own
//! worktree and its repo (stage, commit, rebase, make and remove a linked
//! work tree, make, move and delete a local line). Reached only through
//! [`GitSource::writer`], so every write is visible where it is made.
//!
//! The boundary is the reads' (every `GIT_*` variable removed, no pager, no
//! prompt, `--end-of-options` before what a caller names, line names checked
//! with `check-ref-format`), with these differences:
//! - No network: nothing here fetches or pushes, and a partial clone doesn't
//!   fetch a missing object on demand (`GIT_NO_LAZY_FETCH=1`).
//! - The repo's own hooks run, as they would for a person's `git commit`
//!   (`pre-commit`, `commit-msg`, `post-checkout`, `post-rewrite`, ...): a
//!   write that skipped them would land what the repo's owner set up to
//!   refuse. So do the repo's configured filters and merge drivers. Hooks
//!   kept as tracked files (`.husky/`, `lefthook.yml`, ...) are the work
//!   tree's to change, so whoever edits the tree chooses what they run.
//! - Commits are never signed (`commit.gpgSign=false`): a signature is a
//!   person's word on what they read, and an unattended signer can stall on
//!   a pinentry or a key touch.
//! - No editor runs (`GIT_EDITOR=true`); a write may take up to
//!   [`WRITE_OP_TIMEOUT`], since a hook may run a build, and keeps at most
//!   [`super::LISTING_CAP`] of what git prints.

use std::path::Path;
use std::process::Command;
use std::time::Duration;

use anyhow::{Result, bail};

use super::{
    GitSource, LISTING_CAP, base_git_cmd, check_revision_id, is_timeout_err, run_output_capped,
};
use crate::Source as _;

/// The longest one write may take: a commit's hooks may run a build.
pub const WRITE_OP_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// Writes to one git work tree and its repository. Made by
/// [`GitSource::writer`].
#[derive(Debug, Clone, Copy)]
pub struct GitWriter<'a> {
    src: &'a GitSource,
    timeout: Duration,
}

impl GitSource {
    /// This source's writes (see [`GitWriter`]), each bounded by
    /// [`WRITE_OP_TIMEOUT`].
    pub fn writer(&self) -> GitWriter<'_> {
        GitWriter {
            src: self,
            timeout: WRITE_OP_TIMEOUT,
        }
    }
}

fn write_cmd(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = base_git_cmd(dir);
    cmd.env("GIT_EDITOR", "true")
        .env("GIT_NO_LAZY_FETCH", "1")
        .args([
            "-c",
            "core.quotePath=false",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "commit.gpgSign=false",
        ])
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

/// Validates a repository-relative path before passing it after `--`.
fn validate_rel_path(rel: &str) -> Result<()> {
    if rel.is_empty()
        || rel.starts_with('/')
        || rel.starts_with('-')
        || rel.contains('\\')
        || rel.contains('\0')
    {
        bail!("invalid relative path {rel:?}");
    }
    for comp in Path::new(rel).components() {
        match comp {
            std::path::Component::Normal(_) => {}
            _ => bail!("invalid relative path {rel:?}: traversal forbidden"),
        }
    }
    Ok(())
}

impl GitWriter<'_> {
    /// The same writes, each bounded by `timeout` instead.
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self { timeout, ..self }
    }

    fn run(&self, args: &[&str], stdin: Option<Vec<u8>>) -> Result<String> {
        self.run_with(args, stdin, false)
    }

    /// [`Self::run`]; with `c_locale`, git speaks its own (C) messages, for a
    /// caller that must tell one refusal from another by its words.
    fn run_with(&self, args: &[&str], stdin: Option<Vec<u8>>, c_locale: bool) -> Result<String> {
        let root = self.src.root();
        let label = format!("git {}", args.join(" "));
        let mut cmd = write_cmd(root, args);
        if c_locale {
            // Messages only: hooks keep the caller's character set.
            cmd.env_remove("LC_ALL").env("LC_MESSAGES", "C");
        }
        let out = run_output_capped(cmd, stdin, self.timeout, &label, LISTING_CAP)?;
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

    /// Validates `rel_paths` are safe repository-relative paths and stages
    /// only those paths (`git add -- <paths...>`).
    pub fn stage_paths(&self, rel_paths: &[&str]) -> Result<()> {
        if rel_paths.is_empty() {
            bail!("stage_paths requires at least one relative path");
        }
        for p in rel_paths {
            validate_rel_path(p)?;
        }
        let mut args: Vec<&str> = vec!["add", "--"];
        args.extend_from_slice(rel_paths);
        self.run(&args, None).map(drop)
    }

    /// Commits ONLY `rel_paths` (`git commit --only -q -F - -- <paths...>`)
    /// with optional author/committer attribution, leaving any unrelated staged
    /// index entries untouched. Returns the new HEAD revision id.
    pub fn commit_paths_with_author(
        &self,
        rel_paths: &[&str],
        message: &str,
        author_name: &str,
        author_email: &str,
    ) -> Result<String> {
        if rel_paths.is_empty() {
            bail!("commit_paths_with_author requires at least one path");
        }
        for p in rel_paths {
            validate_rel_path(p)?;
        }
        if message.trim().is_empty() {
            bail!("a commit needs a message");
        }
        let root = self.src.root();
        let mut args: Vec<&str> = vec!["commit", "-q", "-F", "-", "--only", "--"];
        args.extend_from_slice(rel_paths);
        let label = format!("git {}", args.join(" "));
        let mut cmd = write_cmd(root, &args);
        if !author_name.trim().is_empty() {
            cmd.env("GIT_AUTHOR_NAME", author_name.trim());
            cmd.env("GIT_COMMITTER_NAME", author_name.trim());
        }
        if !author_email.trim().is_empty() {
            cmd.env("GIT_AUTHOR_EMAIL", author_email.trim());
            cmd.env("GIT_COMMITTER_EMAIL", author_email.trim());
        }
        let out = run_output_capped(
            cmd,
            Some(message.as_bytes().to_vec()),
            self.timeout,
            &label,
            LISTING_CAP,
        )?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            let msg = if err.trim().is_empty() {
                String::from_utf8_lossy(&out.stdout).into_owned()
            } else {
                err.into_owned()
            };
            bail!("{label} in {}: {}", root.display(), msg.trim());
        }
        self.src
            .head()?
            .ok_or_else(|| anyhow::anyhow!("no HEAD after committing"))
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

    /// Rebases the work tree's line onto `onto`. A rebase already stopped
    /// there (someone's) is refused, never touched. One that this call
    /// starts and that stops (a conflict, a hook refusing, a timeout) is
    /// aborted, leaving the work tree as it was; the error says why it
    /// stopped, and whether the abort failed and left it open.
    pub fn rebase_onto(&self, onto: &str) -> Result<()> {
        let onto = one_revision(onto, "revision to rebase onto")?;
        if self.rebase_in_progress()? {
            bail!(
                "a rebase is already stopped in {}: someone's, so it is left as it is",
                self.src.root().display()
            );
        }
        let Err(e) = self.run_with(&["rebase", "-q", "--end-of-options", &onto], None, true) else {
            return Ok(());
        };
        // Someone began one between the check above and this call: git
        // refused to start, and theirs is left as it is.
        // git's own fatal line, not a commit subject that says the same.
        if format!("{e:#}").contains("fatal: It seems that there is already a rebase-") {
            return Err(e.context(format!(
                "a rebase began in {} meanwhile: someone's, so it is left as it is",
                self.src.root().display()
            )));
        }
        // One that never began (no such revision, a pre-rebase hook) has
        // nothing to abort.
        let stopped = match self.rebase_in_progress() {
            Ok(s) => s,
            Err(c) => {
                return Err(e.context(format!(
                    "rebasing onto {onto} failed, and whether it left a rebase open can't be told ({c:#})"
                )));
            }
        };
        if !stopped {
            return Err(e);
        }
        let why = if is_timeout_err(&e) {
            "ran out of time"
        } else {
            "stopped"
        };
        match self.run(&["rebase", "--abort"], None) {
            Ok(_) => Err(e.context(format!("rebasing onto {onto} {why}, so it was aborted"))),
            Err(a) => Err(e.context(format!(
                "rebasing onto {onto} {why}, and aborting it failed, so it is still open in {} (the abort: {a:#})",
                self.src.root().display()
            ))),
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
