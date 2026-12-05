//! Source-checked revision refs, work-tree sampling, and `green -> landed`
//! containment checks for `agent task update` and `agent run --task`
//! (`docs/TASKS.md` sections 7 and 8).
//!
//! All version-control operations go through the backend-neutral
//! [`agent_source`] crate — never invoking `git` directly here.

use std::path::{Path, PathBuf};

use agent_base::gostd::strconv::quote;
use agent_bus::{TaskLandCheck, TaskRefInput};
use agent_source::{LocalSource, PersonOnly, Source as _, WorktreeState, check_revision_id};
use anyhow::{Context as _, Result, bail};

/// Opens the local source work tree containing `cwd_flag` (or the current
/// working directory when empty).
pub(crate) fn open_source(cwd_flag: &str) -> Result<LocalSource> {
    let candidate = if !cwd_flag.trim().is_empty() {
        PathBuf::from(cwd_flag.trim())
    } else {
        std::env::current_dir().context("reading current directory for source verification")?
    };
    if !candidate.exists() {
        bail!(
            "source directory {} does not exist (pass --cwd DIR for a local source checkout)",
            quote(&candidate.display().to_string())
        );
    }
    agent_source::open(&candidate).with_context(|| {
        format!(
            "{} is not inside a source checkout (pass --cwd DIR for a checkout of the source; a host without a checkout cannot attach or verify revisions)",
            quote(&candidate.display().to_string())
        )
    })
}

/// Returns the normalized remote source URL for `dir` (empty when unset).
/// A checkout that can't be opened or read is an error, never "no URL".
pub(crate) fn source_url(dir: &Path) -> Result<String> {
    let src = agent_source::open(dir).with_context(|| {
        format!(
            "opening source checkout {}",
            quote(&dir.display().to_string())
        )
    })?;
    Ok(src
        .remote_url()
        .with_context(|| {
            format!(
                "reading the source URL of {}",
                quote(&dir.display().to_string())
            )
        })?
        .unwrap_or_default())
}

/// Secondary (linked) checkout directory and optional non-default line, for
/// `agent spawn --task-id` cleanup-artifact registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckoutInfo {
    pub checkout_dir: String,
    pub line: Option<String>,
    /// Set when reading the checkout's current line failed; the `Line` artifact
    /// is skipped and the reason is shown in spawn output without failing spawn.
    pub line_error: Option<String>,
}

/// Returns whether `dir` or any ancestor contains a `.git` entry (file or dir).
fn has_git_ancestor(dir: &Path) -> bool {
    let mut cur = Some(dir);
    while let Some(p) = cur {
        if std::fs::symlink_metadata(p.join(".git")).is_ok() {
            return true;
        }
        cur = p.parent();
    }
    false
}

/// Probes `dir` for a secondary (linked) checkout and its current line, for
/// cleanup-artifact registration (`agent spawn --task-id`).
///
/// - Returns `Ok(None)` when `dir` is not inside a source checkout or sits
///   inside the main checkout (never registers the main checkout or its line).
/// - Returns `Err` when opening a checkout or checking `worktree_of` fails or
///   times out (never silently treating a failure as "not a secondary checkout").
/// - Leaves `line` as `None` when detached or checked out on the source's
///   default published line (never registers the default published line).
/// - When reading the current line (or verifying the default line against a
///   configured remote) returns `Err`, leaves `line` as `None` and records the
///   reason in `line_error` so spawn output reports why the line was not
///   registered.
pub(crate) fn probe_secondary_checkout(dir: &Path) -> Result<Option<CheckoutInfo>> {
    let src = match agent_source::open(dir) {
        Ok(src) => src,
        Err(err) => {
            if !agent_source::is_timeout_err(&err) && !has_git_ancestor(dir) {
                return Ok(None);
            }
            return Err(err);
        }
    };
    let root = src.root();
    if agent_source::worktree_of(root)?.is_none() {
        return Ok(None);
    }
    let canon = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let checkout_dir = canon.to_string_lossy().into_owned();
    let (line, line_error) = match src.current_line() {
        Ok(Some(line)) => match src.remote_url() {
            Ok(Some(_)) => match src.published_default_line() {
                Ok(pl) => {
                    let def = pl
                        .name
                        .split_once('/')
                        .map(|(_, rest)| rest)
                        .unwrap_or(pl.name.as_str());
                    if line == def {
                        (None, None)
                    } else {
                        (Some(line), None)
                    }
                }
                Err(err) => (
                    None,
                    Some(format!(
                        "could not determine default published line: {err:#}"
                    )),
                ),
            },
            Ok(None) => {
                if matches!(line.as_str(), "main" | "master") {
                    (None, None)
                } else {
                    (Some(line), None)
                }
            }
            Err(err) => (None, Some(format!("could not read source remote: {err:#}"))),
        },
        Ok(None) => (None, None),
        Err(err) => (None, Some(format!("could not read current line: {err:#}"))),
    };
    Ok(Some(CheckoutInfo {
        checkout_dir,
        line,
        line_error,
    }))
}

/// Samples the work tree's current canonical revision and whether any local
/// changes exist (including hidden index flags such as `skip-worktree` and
/// `assume-unchanged`).
pub(crate) fn sample_worktree(dir: &Path) -> Result<WorktreeState> {
    let src = agent_source::open(dir).with_context(|| {
        format!(
            "opening source checkout {}",
            quote(&dir.display().to_string())
        )
    })?;
    src.worktree_state()
        .with_context(|| format!("sampling work tree {}", quote(&dir.display().to_string())))
}

/// Verifies a revision reference locally against the source in `src`
/// (`docs/TASKS.md` section 7.1):
/// - optionally refreshes remote-tracking state when `refresh` carries a
///   [`PersonOnly`] capability;
/// - resolves `revision_input` to its canonical revision ID and subject;
/// - when `line_flag` is non-empty, validates the line name and verifies the
///   revision is contained on that line;
/// - checks whether the revision is published (no implicit network traffic);
/// - records the normalized remote source URL.
pub(crate) fn verify_revision_ref(
    src: &LocalSource,
    source_flag: &str,
    line_flag: &str,
    revision_input: &str,
    refresh: Option<&PersonOnly>,
) -> Result<TaskRefInput> {
    let rev_raw = revision_input.trim();
    if rev_raw.is_empty() {
        bail!("--revision cannot be empty");
    }
    if rev_raw.starts_with('-') {
        bail!(
            "invalid --revision {}: revision cannot start with '-'",
            quote(rev_raw)
        );
    }
    if let Some(person) = refresh {
        src.refresh(person).context("refreshing remote source")?;
    }

    let resolved = src.resolve_revision(rev_raw).with_context(|| {
        format!(
            "resolving revision {} in source checkout {}",
            quote(rev_raw),
            quote(&src.root().display().to_string())
        )
    })?;

    let line = line_flag.trim().to_string();
    if !line.is_empty() {
        src.validate_line(&line)
            .with_context(|| format!("validating line {}", quote(&line)))?;
        if !src.revision_on_line(&resolved.id, &line).with_context(|| {
            format!(
                "checking whether revision {} is on line {}",
                &resolved.id[..resolved.id.len().min(12)],
                quote(&line)
            )
        })? {
            bail!(
                "revision {} is not contained on line {} in checkout {}",
                &resolved.id[..resolved.id.len().min(12)],
                quote(&line),
                quote(&src.root().display().to_string())
            );
        }
    }

    let published = src.is_published(&resolved.id).with_context(|| {
        format!(
            "checking whether revision {} is published",
            &resolved.id[..resolved.id.len().min(12)]
        )
    })?;
    let source_url = src
        .remote_url()
        .context("reading the source URL")?
        .unwrap_or_default();

    let source = if !source_flag.trim().is_empty() {
        source_flag.trim().to_string()
    } else {
        src.root()
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default()
    };
    if source.is_empty() {
        bail!("--source is required (could not infer source name from checkout directory)");
    }

    Ok(TaskRefInput {
        source,
        line,
        revision: resolved.id,
        subject: resolved.subject,
        published,
        source_url,
    })
}

/// Verifies `green -> landed` containment locally against the published default
/// line (`docs/TASKS.md` section 7.2):
/// - re-validates that `revision` (even when read from the store) is a
///   canonical revision ID;
/// - optionally refreshes remote-tracking state when `refresh` carries a
///   [`PersonOnly`] capability;
/// - resolves the published default line and verifies `revision` is contained
///   in its tip, failing loudly with the line name and tip revision otherwise.
pub(crate) fn verify_landed(
    src: &LocalSource,
    revision: &str,
    refresh: Option<&PersonOnly>,
) -> Result<TaskLandCheck> {
    let revision = check_revision_id(revision, "head revision")?;
    if let Some(person) = refresh {
        src.refresh(person).context("refreshing remote source")?;
    }

    let published_line = src.published_default_line().with_context(|| {
        format!(
            "resolving published default line in source checkout {}",
            quote(&src.root().display().to_string())
        )
    })?;
    if !src
        .contains(&revision, &published_line.tip)
        .with_context(|| {
            format!(
                "checking whether revision {} is contained in published default line {}",
                revision, published_line.name
            )
        })?
    {
        bail!(
            "revision {} is not contained in published default line {} (tip {}); publish or merge to {} before marking landed",
            revision,
            published_line.name,
            published_line.tip,
            published_line.name
        );
    }

    Ok(TaskLandCheck {
        published_line: published_line.name,
        published_tip: published_line.tip,
    })
}
