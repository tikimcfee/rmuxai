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
//! - Working-tree commit/rebase helpers run the repo's own hooks, as they would
//!   for a person's `git commit` (`pre-commit`, `commit-msg`, `post-checkout`,
//!   `post-rewrite`, ...): a write that skipped them would land what the repo's
//!   owner set up to refuse. So do the repo's configured filters and merge
//!   drivers. Hooks kept as tracked files (`.husky/`, `lefthook.yml`, ...) are
//!   the work tree's to change, so whoever edits the tree chooses what they run.
//!   By contrast, pure-plumbing CAS commits ([`GitWriter::commit_files_cas`])
//!   deliberately skip git hooks (and filters) so they never touch the live
//!   checkout before `update-ref`; they validate the candidate tree explicitly
//!   via their `validate_export` callback instead (for repositories without git
//!   hooks such as the practice store).
//! - Commits are never signed (`commit.gpgSign=false`): a signature is a
//!   person's word on what they read, and an unattended signer can stall on
//!   a pinentry or a key touch.
//! - No editor runs (`GIT_EDITOR=true`); a write may take up to
//!   [`WRITE_OP_TIMEOUT`], since a hook may run a build, and keeps at most
//!   [`super::LISTING_CAP`] of what git prints.

use std::collections::HashSet;
use std::io::Write as _;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use anyhow::{Context as _, Result, bail};

use super::{
    GitSource, LISTING_CAP, base_git_cmd, check_revision_id, is_timeout_err, run_output_capped,
    z_split,
};
use crate::Source as _;

/// One file update passed to [`GitWriter::commit_files_cas`].
#[derive(Debug, Clone, Copy)]
pub struct PlumbingFileUpdate<'a> {
    /// Repository-relative path using forward slashes.
    pub rel_path: &'a str,
    /// Full replacement bytes for this file.
    pub content: &'a [u8],
    /// Optional expected blob OID at `parent_head` (`Some("")` requires the
    /// path not to exist at `parent_head`; `None` skips the per-file check).
    pub expected_old_blob: Option<&'a str>,
}

/// Outcome of [`GitWriter::commit_files_cas`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlumbingCommitOutcome {
    /// New commit revision ID on the target branch.
    pub commit: String,
    /// Relative paths whose live working-tree / index refresh was skipped
    /// because the checkout moved off the branch, contained a symlink
    /// component, or had concurrent edits/staged changes.
    pub skipped_worktree_paths: Vec<String>,
}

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

/// Returns `true` if `root/rel` or any existing path component under `root`
/// leading to it is a symbolic link.
fn has_symlink_component(root: &Path, rel: &str) -> bool {
    let mut cur = root.to_path_buf();
    for comp in Path::new(rel).components() {
        cur.push(comp);
        if let Ok(meta) = std::fs::symlink_metadata(&cur)
            && meta.file_type().is_symlink()
        {
            return true;
        }
    }
    false
}

/// Parses `git ls-files -s -z -- <rel>` for one path, returning `(mode, oid)`.
fn parse_single_index_entry(raw: &str, want_rel: &str) -> Option<(String, String)> {
    for rec in z_split(raw) {
        let Some((meta, rel)) = rec.split_once('\t') else {
            continue;
        };
        if rel != want_rel {
            continue;
        }
        let mut parts = meta.split(' ');
        let mode = parts.next()?.to_string();
        let oid = parts.next()?.to_string();
        return Some((mode, oid));
    }
    None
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

    /// Runs a plumbing write command with optional extra environment variables
    /// (such as `GIT_INDEX_FILE` or author overrides).
    fn run_env(
        &self,
        args: &[&str],
        stdin: Option<Vec<u8>>,
        envs: &[(&str, &str)],
        c_locale: bool,
    ) -> Result<String> {
        let root = self.src.root();
        let label = format!("git {}", args.join(" "));
        let mut cmd = write_cmd(root, args);
        if c_locale {
            cmd.env_remove("LC_ALL").env("LC_MESSAGES", "C");
        }
        for (k, v) in envs {
            cmd.env(k, v);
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

    /// Commits `updates` onto `refs/heads/<branch>` using pure git plumbing
    /// (`hash-object -w`, a temporary `GIT_INDEX_FILE`, `write-tree`,
    /// `checkout-index` into a temporary export directory for `validate_export`,
    /// `commit-tree`, and compare-and-swap `update-ref`), never mutating the
    /// live checkout before the ref advances.
    ///
    /// **Hooks note:** because this uses plumbing rather than `git commit`, it
    /// does not run git hooks (`pre-commit`, `commit-msg`, etc.). It is meant
    /// for repositories without git hooks (such as the practice store), where
    /// `validate_export` runs the store's own validator on the exact new tree
    /// before `refs/heads/<branch>` moves.
    ///
    /// After `update-ref` succeeds, each updated path is refreshed in the live
    /// index and working tree **only** when the checkout is still on `branch`,
    /// no path component is a symlink, and both the live index and working tree
    /// still hold the pre-commit blob. Any concurrently modified/staged path is
    /// left untouched and reported in
    /// [`PlumbingCommitOutcome::skipped_worktree_paths`].
    #[allow(clippy::too_many_arguments)]
    pub fn commit_files_cas<F>(
        &self,
        branch: &str,
        parent_head: &str,
        updates: &[PlumbingFileUpdate<'_>],
        message: &str,
        author_name: &str,
        author_email: &str,
        validate_export: F,
    ) -> Result<PlumbingCommitOutcome>
    where
        F: FnOnce(&Path) -> Result<()>,
    {
        self.src.validate_line(branch)?;
        let parent_head = check_revision_id(parent_head, "parent HEAD")?;
        if updates.is_empty() {
            bail!("commit_files_cas requires at least one file update");
        }
        if message.trim().is_empty() {
            bail!("a commit needs a message");
        }

        let mut seen = HashSet::new();
        for u in updates {
            validate_rel_path(u.rel_path)?;
            if !seen.insert(u.rel_path) {
                bail!("duplicate update path {:?}", u.rel_path);
            }
        }

        let entries = self.src.blob_entries_at(&parent_head)?;
        let mut old_blobs: Vec<Option<String>> = Vec::with_capacity(updates.len());
        for u in updates {
            // Refuse if any ancestor component in the git tree is a blob/symlink.
            let mut prefix = String::new();
            let parts: Vec<&str> = u.rel_path.split('/').collect();
            for comp in &parts[..parts.len().saturating_sub(1)] {
                if !prefix.is_empty() {
                    prefix.push('/');
                }
                prefix.push_str(comp);
                if let Some(anc) = entries.get(&prefix) {
                    bail!(
                        "symlink: ancestor path {} has git mode {} (not a directory)",
                        prefix,
                        anc.mode
                    );
                }
            }

            if let Some(existing) = entries.get(u.rel_path) {
                if existing.mode != "100644" {
                    bail!(
                        "symlink: {} has git mode {} (expected regular file 100644)",
                        u.rel_path,
                        existing.mode
                    );
                }
                if let Some(want) = u.expected_old_blob
                    && existing.oid != want
                {
                    bail!(
                        "conflict: {} changed since view (base_blob {} != HEAD {})",
                        u.rel_path,
                        want,
                        existing.oid
                    );
                }
                old_blobs.push(Some(existing.oid.clone()));
            } else {
                if let Some(want) = u.expected_old_blob
                    && !want.is_empty()
                {
                    bail!(
                        "conflict: {} does not exist at HEAD {} (base_blob {})",
                        u.rel_path,
                        parent_head,
                        want
                    );
                }
                old_blobs.push(None);
            }
        }

        // 1. Write replacement blobs into the object store.
        let mut new_blobs: Vec<String> = Vec::with_capacity(updates.len());
        for u in updates {
            let raw = self.run(&["hash-object", "-w", "--stdin"], Some(u.content.to_vec()))?;
            let oid = check_revision_id(&raw, "hashed blob id")?;
            new_blobs.push(oid);
        }

        // 2. Build the new tree in a temporary index file.
        let tmp_idx_dir = tempfile::TempDir::new().context("creating temporary git index dir")?;
        let tmp_idx = tmp_idx_dir.path().join("index");
        let tmp_idx_str = tmp_idx
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("temporary index path is not valid UTF-8"))?;
        let idx_env = [("GIT_INDEX_FILE", tmp_idx_str)];

        self.run_env(
            &["read-tree", "--end-of-options", &parent_head],
            None,
            &idx_env,
            false,
        )?;
        for (u, new_blob) in updates.iter().zip(&new_blobs) {
            let cacheinfo = format!("100644,{new_blob},{}", u.rel_path);
            self.run_env(
                &["update-index", "--add", "--cacheinfo", &cacheinfo],
                None,
                &idx_env,
                false,
            )?;
        }
        let raw_tree = self.run_env(&["write-tree"], None, &idx_env, false)?;
        let new_tree = check_revision_id(&raw_tree, "written tree id")?;

        // 3. Export the candidate tree into a temp directory and validate BEFORE moving the ref.
        let export_dir = tempfile::TempDir::new().context("creating temporary tree export dir")?;
        let mut prefix = export_dir
            .path()
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("temporary export path is not valid UTF-8"))?
            .to_string();
        if !prefix.ends_with('/') {
            prefix.push('/');
        }
        let prefix_arg = format!("--prefix={prefix}");
        self.run_env(
            &[
                "-c",
                "core.symlinks=false",
                "checkout-index",
                "--all",
                &prefix_arg,
            ],
            None,
            &idx_env,
            false,
        )?;
        validate_export(export_dir.path())?;
        drop(export_dir);
        drop(tmp_idx_dir);

        // 4. Create the commit object referencing parent_head.
        let mut commit_envs: Vec<(&str, &str)> = Vec::new();
        let name_trimmed = author_name.trim();
        let email_trimmed = author_email.trim();
        if !name_trimmed.is_empty() {
            commit_envs.push(("GIT_AUTHOR_NAME", name_trimmed));
            commit_envs.push(("GIT_COMMITTER_NAME", name_trimmed));
        }
        if !email_trimmed.is_empty() {
            commit_envs.push(("GIT_AUTHOR_EMAIL", email_trimmed));
            commit_envs.push(("GIT_COMMITTER_EMAIL", email_trimmed));
        }
        let raw_commit = self.run_env(
            &["commit-tree", &new_tree, "-p", &parent_head],
            Some(message.as_bytes().to_vec()),
            &commit_envs,
            false,
        )?;
        let new_commit = check_revision_id(&raw_commit, "new commit id")?;

        // 5. Compare-and-swap refs/heads/<branch> from parent_head -> new_commit.
        let full_ref = format!("refs/heads/{branch}");
        if let Err(err) = self.run_env(
            &[
                "update-ref",
                "--end-of-options",
                &full_ref,
                &new_commit,
                &parent_head,
            ],
            None,
            &[],
            true,
        ) {
            let msg = format!("{err:#}");
            if msg.contains("but expected")
                || msg.contains("cannot lock ref")
                || self.src.resolve_commit(&full_ref).ok().flatten().as_deref()
                    != Some(parent_head.as_str())
            {
                bail!("conflict: {full_ref} moved concurrently ({msg})");
            }
            return Err(err);
        }

        // 6. Best-effort refresh of touched paths in the live index + working tree,
        //    ONLY where both still hold the old blob and no symlink component exists.
        let mut skipped = Vec::new();
        let on_branch = self.src.current_line().ok().flatten().as_deref() == Some(branch);
        if !on_branch {
            skipped.extend(updates.iter().map(|u| u.rel_path.to_string()));
            return Ok(PlumbingCommitOutcome {
                commit: new_commit,
                skipped_worktree_paths: skipped,
            });
        }

        let root = self.src.root();
        for ((u, old_blob), new_blob) in updates.iter().zip(&old_blobs).zip(&new_blobs) {
            if has_symlink_component(root, u.rel_path) {
                skipped.push(u.rel_path.to_string());
                continue;
            }
            let target_abs = root.join(u.rel_path);
            let idx_raw = self
                .src
                .readonly(&["ls-files", "-s", "-z", "--", u.rel_path])
                .unwrap_or_default();
            let idx_entry = parse_single_index_entry(&idx_raw, u.rel_path);
            let index_matches = match (old_blob.as_deref(), idx_entry.as_ref()) {
                (Some(old), Some((mode, oid))) => mode == "100644" && oid == old,
                (None, None) => true,
                _ => false,
            };
            if !index_matches {
                skipped.push(u.rel_path.to_string());
                continue;
            }
            let wt_matches = match old_blob.as_deref() {
                Some(old) => {
                    std::fs::symlink_metadata(&target_abs)
                        .map(|m| m.is_file())
                        .unwrap_or(false)
                        && self
                            .src
                            .hash_paths_no_filters(&[u.rel_path.to_string()])
                            .ok()
                            .and_then(|mut v| v.pop())
                            .as_deref()
                            == Some(old)
                }
                None => std::fs::symlink_metadata(&target_abs).is_err(),
            };
            if !wt_matches {
                skipped.push(u.rel_path.to_string());
                continue;
            }

            let refresh_res: Result<()> = (|| {
                let parent = target_abs
                    .parent()
                    .ok_or_else(|| anyhow::anyhow!("missing parent dir for {}", u.rel_path))?;
                std::fs::create_dir_all(parent)?;
                #[cfg(unix)]
                let target_perms = {
                    use std::os::unix::fs::PermissionsExt as _;
                    std::fs::symlink_metadata(&target_abs)
                        .ok()
                        .map(|m| m.permissions())
                        .unwrap_or_else(|| std::fs::Permissions::from_mode(0o644))
                };
                let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
                tmp.write_all(u.content)?;
                tmp.flush()?;
                #[cfg(unix)]
                tmp.as_file().set_permissions(target_perms)?;
                // Re-check right before rename so a symlink swapped in cannot be followed.
                if has_symlink_component(root, u.rel_path) {
                    bail!("symlink appeared before refresh");
                }
                tmp.persist(&target_abs)
                    .map_err(|e| anyhow::anyhow!("persisting {}: {}", u.rel_path, e.error))?;
                let cacheinfo = format!("100644,{new_blob},{}", u.rel_path);
                self.run(&["update-index", "--add", "--cacheinfo", &cacheinfo], None)?;
                let _ = self.run(&["update-index", "-q", "--refresh", "--", u.rel_path], None);
                Ok(())
            })();
            if refresh_res.is_err() {
                skipped.push(u.rel_path.to_string());
            }
        }

        Ok(PlumbingCommitOutcome {
            commit: new_commit,
            skipped_worktree_paths: skipped,
        })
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
