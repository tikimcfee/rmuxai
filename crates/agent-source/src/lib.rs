//! One UI-free version-control / source abstraction for `rmuxai` (with git as
//! its current backend).
//!
//! Callers in the task layer, index, and dream tooling speak in backend-neutral
//! terms — **revision**, **line**, **published**, **source**, and **local
//! changes** — rather than invoking `git` directly.
//!
//! # Safety Boundary (Enforced in One Place)
//! Every backend subprocess invocation goes through one shared command builder:
//! - Removes every `GIT_*` environment variable inherited from the caller
//!   (`GIT_DIR`, `GIT_WORK_TREE`, `GIT_INDEX_FILE`, `GIT_CONFIG_*`, etc.).
//! - Sets `GIT_OPTIONAL_LOCKS=0`, `GIT_TERMINAL_PROMPT=0`, `--no-pager`, and
//!   null stdin (except piped-stdin plumbing calls).
//! - Passes `-c core.fsmonitor=false`, `-c core.quotePath=false`,
//!   `-c log.showSignature=false`, and `-c diff.external=` on read-only calls,
//!   plus `--no-ext-diff` / `--no-textconv` on `diff` and `--no-textconv` on
//!   `grep`.
//! - Passes `--end-of-options` before every user-supplied revision.
//! - Validates line names with `check-ref-format --branch` (refusing option-like
//!   names and rev expressions like `main~5`).
//! - Restricts normal operations to read-only local plumbing with zero implicit
//!   network traffic, bounded by named wall-clock deadlines
//!   ([`LOCAL_OP_TIMEOUT`] / [`REFRESH_TIMEOUT`]) enforced without polling via
//!   a waiter thread + `recv_timeout` and process-group `SIGKILL` on timeout.
//! - Network refresh ([`Source::refresh`]) requires a [`PersonOnly`] capability
//!   constructed from an explicit interactive person check, so agent paths
//!   cannot invoke network fetch helpers by accident.
//! - Local writes (stage, commit, rebase, work trees, local lines) are reached
//!   only through [`GitSource::writer`] ([`GitWriter`]), never fetch or push,
//!   and are bounded by [`WRITE_OP_TIMEOUT`]. They run the repo's own hooks,
//!   as a person's `git commit` would (see below), and never sign.
//! - Nothing but [`Source::refresh`] reaches the network: reads and writes
//!   never fetch a partial clone's missing object (`GIT_NO_LAZY_FETCH=1`);
//!   one they need is an error. On a partial clone, rename detection finds
//!   exact renames only (`-M100%`, matched by object id), so an edited
//!   rename reads as a delete plus an add, and history reads list names
//!   without rename detection. git before 2.45.0
//!   ([`MIN_GIT_NO_LAZY_FETCH`], from its release notes) ignores the
//!   variable, so a partial clone isn't opened with one.
//! - A linked work tree is told by its `.git` file only as a claim
//!   ([`claimed_main_checkout`], read as text, no git run there), confirmed
//!   by the claimed repo's own list ([`GitSource::lists_worktree`]).
//!
//! ## Swept Configured-Program Hooks (Git Backend)
//! - `gpg.program` / `gpg.<format>.program` (via `log` / `show` / `stash list`):
//!   neutralised by `-c log.showSignature=false` in `readonly_cmd` (and no `%G*`
//!   format placeholders are ever emitted).
//! - `diff.external`: neutralised by `-c diff.external=` in `readonly_cmd` and
//!   `--no-ext-diff` on `diff` calls.
//! - `diff.<driver>.textconv`: neutralised by `--no-textconv` on `diff` and
//!   `grep` calls.
//! - `core.pager` / `pager.*`: neutralised by `--no-pager` on every invocation
//!   (in addition to piped non-TTY stdout).
//! - `core.fsmonitor`: neutralised by `-c core.fsmonitor=false` on every call.
//! - `core.hooksPath` / `.git/hooks/*`: no read runs a client-side hook. The
//!   writes do, on purpose: a commit's `pre-commit` and `commit-msg`, a
//!   rebase's and a new work tree's hooks, the repo owner's own checks,
//!   which a commit made around them would skip (and the repo's filters and
//!   merge drivers). `commit.gpgSign` is off for writes
//!   (`-c commit.gpgSign=false`): an unread commit carries no person's
//!   signature, and nothing waits on a pinentry. No editor runs
//!   (`GIT_EDITOR=true`).
//! - `core.sshCommand` / `credential.helper`: can only run on network fetches,
//!   which are restricted exclusively to [`Source::refresh`] behind
//!   [`PersonOnly`]. A refresh honours a repo's configured `core.sshCommand`
//!   (a configured program, run on purpose: only a person can ask for a
//!   refresh); without one, ssh runs in batch mode, so it can't stall on a
//!   prompt.
//! - Locally configured clean filters (`filter.<name>.clean` in local
//!   `.git/config`, not tracked repo content) can still run on explicitly
//!   documented filter-capable calls: [`Source::worktree_state`],
//!   [`GitSource::status_porcelain`], and [`GitSource::hash_file_with_filters`].

mod git;
pub mod policy;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Result, bail};

pub use git::{
    BlobEntry, CommitDetail, GitSource, GitWriter, LISTING_CAP, LOCAL_OP_TIMEOUT,
    MIN_GIT_NO_LAZY_FETCH, PlumbingCommitOutcome, PlumbingFileUpdate, REFRESH_TIMEOUT, Upstream,
    WRITE_OP_TIMEOUT, check_revision_id, claimed_main_checkout, is_missing_object_err,
    is_timeout_err, normalize_remote,
};

/// Capability proving an interactive person authorized a network refresh
/// (fetch). Private field prevents callers from forging one without calling
/// [`PersonOnly::from_person_check`].
#[derive(Debug, Clone, Copy)]
pub struct PersonOnly {
    _private: (),
}

impl PersonOnly {
    /// Constructs a [`PersonOnly`] capability from an explicit caller check.
    ///
    /// Returns an error if `is_person` is `false` so agent paths cannot reach
    /// [`Source::refresh`] by accident.
    pub fn from_person_check(is_person: bool) -> Result<Self> {
        if !is_person {
            bail!(
                "source refresh (fetch) requires an interactive person at a terminal (refused for agents and non-interactive callers): run in a terminal or fetch by hand"
            );
        }
        Ok(Self { _private: () })
    }
}

/// Which version-control backend backs a [`LocalSource`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    Git,
}

impl BackendKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            BackendKind::Git => "git",
        }
    }
}

/// A resolved revision with its canonical identifier and one-line subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRevision {
    /// Canonical revision identifier (40-hex lowercase SHA for git).
    pub id: String,
    /// First line of the revision message.
    pub subject: String,
}

/// The published default line resolved from local tracking state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedLine {
    /// Short published line name (e.g. `origin/main`).
    pub name: String,
    /// Canonical revision identifier at the tip of the published default line.
    pub tip: String,
}

/// Snapshot of a work tree's current revision and whether local changes exist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeState {
    /// Canonical revision identifier currently checked out in the work tree.
    pub revision: String,
    /// `true` when tracked files are modified/staged, untracked non-ignored
    /// files exist, or hidden index flags (`skip-worktree`, `assume-unchanged`)
    /// mask local edits.
    pub has_local_changes: bool,
}

/// One file listed in a work tree (used by index crawls).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceFile {
    pub rel: String,
    pub mode: String,
    /// Index object/blob key (`""` for untracked files).
    pub key: String,
    pub untracked: bool,
    /// Working-tree bytes differ from the index (or file is untracked).
    pub modified: bool,
    /// Differs from current revision in the index or working tree.
    pub dirty: bool,
}

/// Summary of one historical revision (used by dream digests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevisionSummary {
    pub id: String,
    pub subject: String,
}

/// Non-merge revisions in a range (`exclude..include`), bounded by a caller-supplied cap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeCommits {
    /// Non-merge revisions in `exclude..include` (newest first, up to `limit`).
    pub commits: Vec<RevisionSummary>,
    /// `true` when `exclude..include` had more than `limit` non-merge revisions.
    pub exceeded_cap: bool,
    /// `true` when `exclude..include` contains at least one merge commit.
    pub has_merges: bool,
}

/// One commit's message, split the way the backend's trailer parser reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitMessage {
    pub id: String,
    pub subject: String,
    /// The message after the subject, without its trailer block, trimmed.
    pub body: String,
    /// Trailers (`Key: value`), unfolded, in order; keys as written.
    pub trailers: Vec<(String, String)>,
}

/// Commit messages in a range, bounded by a caller-supplied cap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitMessages {
    /// Newest first, up to the cap; merges included.
    pub commits: Vec<CommitMessage>,
    /// `true` when the range held more commits than the cap.
    pub exceeded_cap: bool,
}

/// Backend-agnostic source interface for the task layer, index, and dreamers.
pub trait Source {
    /// Backend kind implementing this source.
    fn backend(&self) -> BackendKind;

    /// Top-level work-tree directory of this source.
    fn root(&self) -> &Path;

    /// Top-level directory of the repository's primary checkout: [`root`]
    /// itself, or for a secondary checkout (git: a linked work tree) the one
    /// it was made from. `Ok(None)` when the repository has no primary
    /// checkout (git: a bare repository's work tree, a submodule); `Err`
    /// when the backend timed out or failed.
    ///
    /// [`root`]: Source::root
    fn primary_root(&self) -> Result<Option<PathBuf>>;

    /// Normalized remote address: `None` when no remote is configured, `Err`
    /// when the backend timed out or failed (never read as "no remote").
    fn remote_url(&self) -> Result<Option<String>>;

    /// Current checked-out line name (`Ok(None)` when detached; `Err` when
    /// reading the line failed or timed out).
    fn current_line(&self) -> Result<Option<String>>;

    /// Committer timestamp of `HEAD` as Unix seconds (`Ok(None)` when unborn;
    /// `Err` when reading `HEAD` or its timestamp failed, timed out, or could
    /// not be parsed).
    fn head_timestamp(&self) -> Result<Option<i64>>;

    /// Committer timestamp (Unix seconds) of the latest commit reachable from
    /// `HEAD` touching `rel_path` (relative to [`root`]), or `Ok(None)` when
    /// unborn or no commit has touched `rel_path`. Empty / `.` delegates to
    /// [`head_timestamp`]. Any failure, timeout, invalid path, corrupt `HEAD`,
    /// or unparsable timestamp is `Err`.
    ///
    /// [`root`]: Source::root
    /// [`head_timestamp`]: Source::head_timestamp
    fn head_timestamp_for_path(&self, rel_path: &Path) -> Result<Option<i64>>;

    /// Resolves a user-supplied revision specification to its canonical ID and
    /// one-line subject.
    fn resolve_revision(&self, rev: &str) -> Result<ResolvedRevision>;

    /// Validates a user-supplied line name (refusing option-like names and
    /// revision expressions such as `main~5`).
    fn validate_line(&self, line: &str) -> Result<()>;

    /// Whether canonical `revision` is contained on `line` (local or published
    /// tracking ref). Validates `line` and fails loudly if `line` does not exist.
    fn revision_on_line(&self, revision: &str, line: &str) -> Result<bool>;

    /// Whether canonical `revision` is reachable from any published tracking
    /// ref (no network access).
    fn is_published(&self, revision: &str) -> Result<bool>;

    /// Resolves the published default line and its tip revision from local
    /// tracking state (no network access).
    fn published_default_line(&self) -> Result<PublishedLine>;

    /// Whether `ancestor` is an ancestor of (contained in) `descendant`.
    fn contains(&self, ancestor: &str, descendant: &str) -> Result<bool>;

    /// Common ancestor (merge-base) of `a` and `b`: `Ok(Some(id))` when one
    /// exists, `Ok(None)` when histories are disjoint, `Err` on failure or
    /// timeout.
    fn merge_base(&self, a: &str, b: &str) -> Result<Option<String>>;

    /// Non-merge revisions in `exclude..include` (up to `limit`, newest first)
    /// along with whether the range exceeded `limit` or contains any merge
    /// commits. Any backend failure or timeout is `Err`, never empty.
    fn range_commits(&self, exclude: &str, include: &str, limit: usize) -> Result<RangeCommits>;

    /// First-parent revisions in `exclude..include` (oldest first, up to
    /// `limit`). Any backend failure or timeout is `Err`, never empty.
    fn first_parent_range(&self, exclude: &str, include: &str, limit: usize)
    -> Result<Vec<String>>;

    /// Commit messages in `exclude..include` (all of `include`'s history when
    /// `exclude` is `None`), only commits newer than `since` (Unix seconds)
    /// when given, newest first, up to `limit`, merges included. Trailers come
    /// from the backend's own trailer parser. Any backend failure or timeout
    /// is `Err`, never empty.
    fn commit_messages(
        &self,
        exclude: Option<&str>,
        include: &str,
        since: Option<i64>,
        limit: usize,
    ) -> Result<CommitMessages>;

    /// Stable patch-ids (`git patch-id --stable`) for each canonical revision
    /// in `revisions` (`Some(patch_id)` for non-empty patches, `None` for
    /// empty commits). Any backend failure or timeout is `Err`, never empty.
    fn patch_ids_for_revisions(
        &self,
        revisions: &[String],
    ) -> Result<HashMap<String, Option<String>>>;

    /// Stable patch-id (`git patch-id --stable`) for the cumulative net diff
    /// `base..tip`: `Ok(Some(patch_id))` when non-empty, `Ok(None)` when the
    /// diff is empty, `Err` on failure or timeout.
    fn cumulative_patch_id(&self, base: &str, tip: &str) -> Result<Option<String>>;

    /// Samples the work tree's current revision and whether any local changes
    /// exist (including `skip-worktree` and `assume-unchanged` index entries).
    ///
    /// **Filter note (git backend):** invokes `git status --porcelain`, which
    /// can execute locally configured clean filters (`filter.<name>.clean` in
    /// local `.git/config`, not tracked repo content). Never runs network
    /// operations.
    fn worktree_state(&self) -> Result<WorktreeState>;

    /// Explicit person-only network refresh of remote-tracking refs (e.g.
    /// `git fetch origin`). Requires a [`PersonOnly`] capability so agent code
    /// paths cannot call it accidentally.
    fn refresh(&self, person: &PersonOnly) -> Result<()>;

    /// Whether `rev` names an existing revision in this source: `Ok(false)`
    /// only when the backend says it names none, `Err` when it timed out or
    /// failed.
    fn has_revision(&self, rev: &str) -> Result<bool>;

    /// Whether `path` is ignored by this source's ignore rules; `Err` when
    /// the backend timed out or failed.
    fn is_ignored(&self, path: &Path) -> Result<bool>;
}

/// Concrete local source handle dispatching to the detected backend (currently
/// git only).
#[derive(Debug, Clone)]
pub enum LocalSource {
    Git(GitSource),
}

impl LocalSource {
    /// Opens the source containing `dir`, verifying `dir` exists and sits
    /// inside a supported work tree.
    pub fn open(dir: &Path) -> Result<Self> {
        Ok(Self::Git(GitSource::open(dir)?))
    }

    /// Opens the source containing `dir` when one is present, returning
    /// `Ok(None)` when `dir` is not inside a repository and `Err` on any
    /// repository or backend failure.
    pub fn open_if_present(dir: &Path) -> Result<Option<Self>> {
        Ok(GitSource::open_if_present(dir)?.map(Self::Git))
    }

    /// Configures a per-command wall-clock timeout on subsequent calls.
    pub fn with_timeout(self, timeout: Duration) -> Self {
        match self {
            Self::Git(g) => Self::Git(g.with_timeout(timeout)),
        }
    }

    /// Returns the underlying git backend handle, if git.
    pub fn as_git(&self) -> Option<&GitSource> {
        match self {
            Self::Git(g) => Some(g),
        }
    }
}

/// Opens the source containing `dir` (convenience wrapper for [`LocalSource::open`]).
pub fn open(dir: &Path) -> Result<LocalSource> {
    LocalSource::open(dir)
}

/// Opens the source containing `dir` when inside a repository, or returns
/// `Ok(None)` for a plain non-repository directory (convenience wrapper for
/// [`LocalSource::open_if_present`]).
pub fn open_if_present(dir: &Path) -> Result<Option<LocalSource>> {
    LocalSource::open_if_present(dir)
}

/// Whether `dir` is itself the top-level directory of a source work tree (not a
/// subdirectory of another); `Err` when the backend timed out or failed.
pub fn is_toplevel(dir: &Path) -> Result<bool> {
    GitSource::is_toplevel(dir)
}

/// When `dir` is a linked work tree, returns the main work tree's directory;
/// `Err` when the backend timed out or failed.
pub fn worktree_of(dir: &Path) -> Result<Option<PathBuf>> {
    GitSource::worktree_of(dir)
}

impl Source for LocalSource {
    fn backend(&self) -> BackendKind {
        match self {
            Self::Git(g) => g.backend(),
        }
    }

    fn root(&self) -> &Path {
        match self {
            Self::Git(g) => g.root(),
        }
    }

    fn primary_root(&self) -> Result<Option<PathBuf>> {
        match self {
            Self::Git(g) => Source::primary_root(g),
        }
    }

    fn remote_url(&self) -> Result<Option<String>> {
        match self {
            Self::Git(g) => g.remote_url(),
        }
    }

    fn current_line(&self) -> Result<Option<String>> {
        match self {
            Self::Git(g) => g.current_line(),
        }
    }

    fn head_timestamp(&self) -> Result<Option<i64>> {
        match self {
            Self::Git(g) => g.head_timestamp(),
        }
    }

    fn head_timestamp_for_path(&self, rel_path: &Path) -> Result<Option<i64>> {
        match self {
            Self::Git(g) => g.head_timestamp_for_path(rel_path),
        }
    }

    fn resolve_revision(&self, rev: &str) -> Result<ResolvedRevision> {
        match self {
            Self::Git(g) => g.resolve_revision(rev),
        }
    }

    fn validate_line(&self, line: &str) -> Result<()> {
        match self {
            Self::Git(g) => g.validate_line(line),
        }
    }

    fn revision_on_line(&self, revision: &str, line: &str) -> Result<bool> {
        match self {
            Self::Git(g) => g.revision_on_line(revision, line),
        }
    }

    fn is_published(&self, revision: &str) -> Result<bool> {
        match self {
            Self::Git(g) => g.is_published(revision),
        }
    }

    fn published_default_line(&self) -> Result<PublishedLine> {
        match self {
            Self::Git(g) => g.published_default_line(),
        }
    }

    fn contains(&self, ancestor: &str, descendant: &str) -> Result<bool> {
        match self {
            Self::Git(g) => g.contains(ancestor, descendant),
        }
    }

    fn merge_base(&self, a: &str, b: &str) -> Result<Option<String>> {
        match self {
            Self::Git(g) => g.merge_base(a, b),
        }
    }

    fn range_commits(&self, exclude: &str, include: &str, limit: usize) -> Result<RangeCommits> {
        match self {
            Self::Git(g) => g.range_commits(exclude, include, limit),
        }
    }

    fn first_parent_range(
        &self,
        exclude: &str,
        include: &str,
        limit: usize,
    ) -> Result<Vec<String>> {
        match self {
            Self::Git(g) => g.first_parent_range(exclude, include, limit),
        }
    }

    fn commit_messages(
        &self,
        exclude: Option<&str>,
        include: &str,
        since: Option<i64>,
        limit: usize,
    ) -> Result<CommitMessages> {
        match self {
            Self::Git(g) => g.commit_messages(exclude, include, since, limit),
        }
    }

    fn patch_ids_for_revisions(
        &self,
        revisions: &[String],
    ) -> Result<HashMap<String, Option<String>>> {
        match self {
            Self::Git(g) => g.patch_ids_for_revisions(revisions),
        }
    }

    fn cumulative_patch_id(&self, base: &str, tip: &str) -> Result<Option<String>> {
        match self {
            Self::Git(g) => g.cumulative_patch_id(base, tip),
        }
    }

    fn worktree_state(&self) -> Result<WorktreeState> {
        match self {
            Self::Git(g) => g.worktree_state(),
        }
    }

    fn refresh(&self, person: &PersonOnly) -> Result<()> {
        match self {
            Self::Git(g) => g.refresh(person),
        }
    }

    fn has_revision(&self, rev: &str) -> Result<bool> {
        match self {
            Self::Git(g) => g.has_revision(rev),
        }
    }

    fn is_ignored(&self, path: &Path) -> Result<bool> {
        match self {
            Self::Git(g) => g.is_ignored(path),
        }
    }
}
