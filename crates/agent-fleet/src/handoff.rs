//! Handoff documents: finding an agent's handoff doc, checking whether it is
//! older than its git repository's latest commit, and building the revive
//! re-brief (`docs/FLEET.md` sections `"`agent fleet`"`, `"Revive"`).

use std::fs;
use std::path::{Path, PathBuf};

use agent_base::gostd::filepath;
use agent_bus::FleetHandoff;
use agent_source::Source as _;
use agent_store::Time;
use anyhow::{Context as _, Result, anyhow};
use jiff::Timestamp;

/// State key under which an agent's explicit handoff document path is stored.
pub const STATE_KEY_HANDOFF: &str = "handoff";

/// Timestamps proving a handoff document is older than the latest commit in its
/// git repository.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stale {
    /// Modification time of the handoff document on disk (UTC).
    pub doc_at: Time,
    /// Committer timestamp of `HEAD` in the repository containing the doc (UTC).
    pub commit_at: Time,
}

impl Stale {
    /// Converts this staleness record into a wire [`FleetHandoff`] entry.
    pub fn into_fleet_handoff(
        self,
        agent: impl Into<String>,
        path: impl AsRef<Path>,
    ) -> FleetHandoff {
        FleetHandoff {
            agent: agent.into(),
            path: path.as_ref().to_string_lossy().into_owned(),
            doc_at: agent_bus::Time::from_timestamp_offset(
                self.doc_at.timestamp(),
                self.doc_at.offset(),
            ),
            commit_at: agent_bus::Time::from_timestamp_offset(
                self.commit_at.timestamp(),
                self.commit_at.offset(),
            ),
            error: String::new(),
        }
    }
}

/// Builds a wire [`FleetHandoff`] entry when staleness could not be checked.
pub fn unknown_fleet_handoff(
    agent: impl Into<String>,
    path: impl AsRef<Path>,
    reason: impl Into<String>,
) -> FleetHandoff {
    FleetHandoff {
        agent: agent.into(),
        path: path.as_ref().to_string_lossy().into_owned(),
        error: reason.into(),
        ..Default::default()
    }
}

/// Why a path can't be a handoff document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotADoc {
    /// It has a line break, which would let it add lines to the re-brief.
    LineBreak,
    /// It is relative, and there is no directory to take it from.
    NoBase,
    /// It can't be resolved: stat's error for the path (made absolute).
    Stat { path: String, err: String },
    /// It is a directory.
    Dir,
    /// It is something else that isn't a regular file (a FIFO, a device, a
    /// socket), which an agent reading it would hang on or get nothing from.
    NotRegular(&'static str),
}

impl std::fmt::Display for NotADoc {
    /// Words that follow the path: "--handoff x.md is a directory, not a
    /// file", "--handoff x.md: stat /w/x.md: no such file or directory".
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NotADoc::LineBreak => f.write_str(" has a line break in it"),
            NotADoc::NoBase => f.write_str(
                " is relative, and the agent has no directory on record to take it from",
            ),
            NotADoc::Stat { path, err } => write!(f, ": stat {path}: {err}"),
            NotADoc::Dir => f.write_str(" is a directory, not a file"),
            NotADoc::NotRegular(kind) => write!(f, " isn't a regular file (it is a {kind})"),
        }
    }
}

/// Resolves path (taken from base when relative) with the filesystem, as
/// opening it would: symlinks followed and `..` taken after them, never
/// collapsed lexically (`sym/../doc.md` is the doc beside sym's target), and
/// checks that what it names is a regular file. Returns its absolute,
/// resolved path.
pub fn regular_file(base: &Path, path: &str) -> Result<PathBuf, NotADoc> {
    if path.contains(['\n', '\r']) {
        return Err(NotADoc::LineBreak);
    }
    let p = Path::new(path);
    let abs = if p.is_absolute() {
        p.to_path_buf()
    } else if base.as_os_str().is_empty() {
        return Err(NotADoc::NoBase);
    } else {
        base.join(p)
    };
    let stat_err = |e: &std::io::Error| NotADoc::Stat {
        // Cleaned for reading only: the path that failed is the one joined.
        path: filepath::clean(&abs.to_string_lossy()),
        err: agent_base::gostd::os::errno_text(e),
    };
    let resolved = fs::canonicalize(&abs).map_err(|e| stat_err(&e))?;
    let meta = fs::metadata(&resolved).map_err(|e| stat_err(&e))?;
    let ft = meta.file_type();
    if ft.is_file() {
        return Ok(resolved);
    }
    if ft.is_dir() {
        return Err(NotADoc::Dir);
    }
    use std::os::unix::fs::FileTypeExt;
    Err(NotADoc::NotRegular(if ft.is_fifo() {
        "FIFO"
    } else if ft.is_char_device() {
        "character device"
    } else if ft.is_block_device() {
        "block device"
    } else if ft.is_socket() {
        "socket"
    } else {
        "special file"
    }))
}

/// Resolves an agent's handoff document:
/// 1. If `state_handoff` is set (non-empty), that path (relative ones taken
///    from `agent_cwd`), resolved with the filesystem and required to be a
///    regular file (regular_file): an error says why it isn't, rather than
///    falling through to the default, which the agent's state doesn't name.
/// 2. Otherwise `<agent_cwd>/docs/lanes/<agent_name>.md`, resolved, when that
///    regular file exists; None when it doesn't.
pub fn resolve(
    agent_cwd: impl AsRef<Path>,
    agent_name: &str,
    state_handoff: Option<&str>,
) -> Result<Option<PathBuf>, NotADoc> {
    let cwd = agent_cwd.as_ref();
    if let Some(raw) = state_handoff
        && !raw.is_empty()
    {
        return regular_file(cwd, raw).map(Some);
    }
    if cwd.as_os_str().is_empty() || agent_name.is_empty() {
        return Ok(None);
    }
    let default_doc = cwd
        .join("docs")
        .join("lanes")
        .join(format!("{agent_name}.md"));
    Ok(regular_file(cwd, &default_doc.to_string_lossy()).ok())
}

/// Finds an agent's handoff document as resolve does, None when there is
/// none or the one its state names isn't a regular file (agent fleet, which
/// only reports on the docs there are).
pub fn find(
    agent_cwd: impl AsRef<Path>,
    agent_name: &str,
    state_handoff: Option<&str>,
) -> Option<PathBuf> {
    resolve(agent_cwd, agent_name, state_handoff).ok().flatten()
}

/// Checks whether the handoff document at `path` is older than relevant git
/// history for `agent_cwd`, via [`agent_source`].
///
/// Returns `Ok(None)` when `path` does not exist, is not a regular file, sits
/// outside any git repository, sits in an unborn repository (with no relevant
/// revisions), or has a modification time at or after the reference commit
/// timestamp. Returns `Err` when reading metadata, opening a repository, or
/// reading a commit timestamp fails or times out (never hiding a failure as
/// "not stale").
///
/// How the reference commit timestamp is chosen:
/// - When `agent_cwd` sits inside the **same** git repository as `path`:
///   - If `agent_cwd` is a strict subdirectory of the repository root and
///     contains `path`'s directory (e.g. a monorepo crate or shared-notes
///     subdirectory), checks the latest commit touching `agent_cwd`.
///   - Otherwise (the standard code-repo layout, e.g. `cwd = <repo>` and
///     `path = <repo>/docs/lanes/<agent>.md`), checks the repository's `HEAD`.
/// - When `agent_cwd` is absent, outside git, or sits in a **different** git
///   repository than `path` (e.g. a handoff stored in a shared notes
///   repository `<notes>/<lead>/handoff.md` while `cwd` is a workspace root or
///   a separate code repo):
///   - Scopes the check in `path`'s repository to `path`'s own directory so
///     commits under unrelated directories do not mark this handoff stale.
///   - If `agent_cwd` itself sits in a git repository, also checks that code
///     repository's `HEAD` and uses the newer of the two timestamps.
pub fn stale(path: impl AsRef<Path>, agent_cwd: Option<&Path>) -> Result<Option<Stale>> {
    let path = path.as_ref();
    let meta = match fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(anyhow::Error::new(e)).with_context(|| format!("stat {}", path.display()));
        }
    };
    if !meta.is_file() {
        return Ok(None);
    }
    let modified = meta
        .modified()
        .with_context(|| format!("reading mtime of {}", path.display()))?;
    let doc_ts = Timestamp::try_from(modified)
        .with_context(|| format!("converting mtime of {}", path.display()))?;
    let doc_at = Time::from_utc(doc_ts);

    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let abs_doc_dir = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    if !has_git_ancestor(&abs_doc_dir)? {
        return Ok(None);
    }
    let doc_src = agent_source::open(&abs_doc_dir)?;
    let doc_root =
        fs::canonicalize(doc_src.root()).unwrap_or_else(|_| doc_src.root().to_path_buf());
    let cwd_repo = resolve_cwd_repo(agent_cwd)?;

    let commit_at = match cwd_repo {
        Some((abs_cwd, cwd_root, _)) if cwd_root == doc_root => {
            if abs_cwd != doc_root && abs_doc_dir.starts_with(&abs_cwd) {
                let rel_dir = abs_cwd.strip_prefix(&doc_root).unwrap_or(Path::new(""));
                latest_revision_at_path(&doc_src, rel_dir)?
            } else {
                latest_revision_at(&doc_src)?
            }
        }
        other_cwd => {
            let rel_dir = abs_doc_dir.strip_prefix(&doc_root).unwrap_or(Path::new(""));
            let doc_commit = latest_revision_at_path(&doc_src, rel_dir)?;
            let cwd_commit = match other_cwd {
                Some((_, _, cwd_src)) => latest_revision_at(&cwd_src)?,
                None => None,
            };
            newer_time(doc_commit, cwd_commit)
        }
    };

    let Some(commit_at) = commit_at else {
        return Ok(None);
    };
    if doc_at.before(&commit_at) {
        Ok(Some(Stale { doc_at, commit_at }))
    } else {
        Ok(None)
    }
}

/// Resolves `agent_cwd`'s canonical directory, canonical repo root, and opened
/// [`agent_source::LocalSource`] when `agent_cwd` is a non-empty existing
/// directory inside a git repository. Missing or non-directory `agent_cwd`
/// returns `Ok(None)`; non-NotFound filesystem or repository errors fail closed.
fn resolve_cwd_repo(
    agent_cwd: Option<&Path>,
) -> Result<Option<(PathBuf, PathBuf, agent_source::LocalSource)>> {
    let Some(cwd) = agent_cwd.filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(None);
    };
    let abs_cwd = match fs::canonicalize(cwd) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(anyhow::Error::new(e))
                .with_context(|| format!("canonicalizing {}", cwd.display()));
        }
    };
    let meta = match fs::metadata(&abs_cwd) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(anyhow::Error::new(e))
                .with_context(|| format!("stat {}", abs_cwd.display()));
        }
    };
    if !meta.is_dir() || !has_git_ancestor(&abs_cwd)? {
        return Ok(None);
    }
    let src = agent_source::open(&abs_cwd)?;
    let root = fs::canonicalize(src.root()).unwrap_or_else(|_| src.root().to_path_buf());
    Ok(Some((abs_cwd, root, src)))
}

fn newer_time(a: Option<Time>, b: Option<Time>) -> Option<Time> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x.before(&y) { y } else { x }),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

/// Returns whether `dir` or any ancestor contains a `.git` entry. Any non-NotFound
/// filesystem error is returned as `Err` (never silently treated as "not a repo").
fn has_git_ancestor(dir: &Path) -> Result<bool> {
    let mut cur = Some(dir);
    while let Some(p) = cur {
        let dot_git = p.join(".git");
        match fs::symlink_metadata(&dot_git) {
            Ok(_) => return Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(anyhow::Error::new(e))
                    .with_context(|| format!("checking {}", dot_git.display()));
            }
        }
        cur = p.parent();
    }
    Ok(false)
}

fn latest_revision_at(src: &agent_source::LocalSource) -> Result<Option<Time>> {
    let Some(secs) = src.head_timestamp()? else {
        return Ok(None);
    };
    let ts = Timestamp::from_second(secs).map_err(|_| {
        anyhow!(
            "HEAD timestamp {secs} out of range in {}",
            src.root().display()
        )
    })?;
    Ok(Some(Time::from_utc(ts)))
}

fn latest_revision_at_path(
    src: &agent_source::LocalSource,
    rel_dir: &Path,
) -> Result<Option<Time>> {
    let Some(secs) = src.head_timestamp_for_path(rel_dir)? else {
        return Ok(None);
    };
    let ts = Timestamp::from_second(secs).map_err(|_| {
        anyhow!(
            "HEAD timestamp {secs} out of range in {} for {}",
            src.root().display(),
            rel_dir.display()
        )
    })?;
    Ok(Some(Time::from_utc(ts)))
}

/// Tells revived agents not to send a noisy "back and ready" reply (which
/// otherwise floods the requester during bulk fleet restarts) unless they
/// were mid-task or have something substantive to report.
const REBRIEF_QUIET_NOTE: &str = "No reply needed — do not message or announce yourself unless you were mid-task or have something to report.";

/// Builds the plain re-brief message sent to a revived agent.
///
/// With a handoff document, tells the agent it was revived on its own
/// conversation, names the handoff doc, and asks it to read it and carry on;
/// without a doc, tells it that it was revived on its own conversation. Always
/// reminds it that no reply is needed unless mid-task or reporting.
pub fn rebrief(name: &str, handoff: Option<&Path>) -> String {
    let who = if name.is_empty() {
        "You were revived on your own conversation.".to_string()
    } else {
        format!("You ({name}) were revived on your own conversation.")
    };
    match handoff {
        Some(path) => format!(
            "{who} Your handoff doc is {}: read it and carry on. {REBRIEF_QUIET_NOTE}",
            path.display()
        ),
        None => format!("{who} {REBRIEF_QUIET_NOTE}"),
    }
}
