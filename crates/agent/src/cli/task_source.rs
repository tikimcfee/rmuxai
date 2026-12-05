//! Source-checked revision refs, work-tree sampling, and `green -> landed`
//! containment checks for `agent task update` and `agent run --task`
//! (`docs/TASKS.md` sections 7 and 8).
//!
//! All version-control operations go through the backend-neutral
//! [`agent_source`] crate — never invoking `git` directly here.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use agent_base::gostd::strconv::quote;
use agent_bus::{TaskAction, TaskLandCheck, TaskRefInput, TaskReply};
use agent_source::{
    LocalSource, PersonOnly, PublishedLine, Source as _, WorktreeState, check_revision_id,
};
use anyhow::{Context as _, Result, bail};

use super::root::Ctx;
use super::task_route::{call_task_op, local_verified_host};

/// Opens the local source work tree containing `cwd_flag` (or the current
/// working directory when empty), naming `--cwd DIR` in errors.
pub(crate) fn open_source(cwd_flag: &str) -> Result<LocalSource> {
    open_source_with_flag(cwd_flag, "--cwd")
}

/// Opens the local source work tree containing `dir_flag` (or the current
/// working directory when empty), naming `--dir DIR` in errors.
pub(crate) fn open_source_dir(dir_flag: &str) -> Result<LocalSource> {
    open_source_with_flag(dir_flag, "--dir")
}

fn open_source_with_flag(dir_flag: &str, flag_name: &str) -> Result<LocalSource> {
    let candidate = if !dir_flag.trim().is_empty() {
        PathBuf::from(dir_flag.trim())
    } else {
        std::env::current_dir().context("reading current directory for source verification")?
    };
    if !candidate.exists() {
        bail!(
            "source directory {} does not exist (pass {flag_name} DIR for a local source checkout)",
            quote(&candidate.display().to_string())
        );
    }
    agent_source::open(&candidate).with_context(|| {
        format!(
            "{} is not inside a source checkout (pass {flag_name} DIR for a checkout of the source; a host without a checkout cannot attach or verify revisions)",
            quote(&candidate.display().to_string())
        )
    })
}

/// The caller's working directory: `ctx.run_cwd` in tests, else the
/// process's.
pub(crate) fn caller_cwd(ctx: &Ctx) -> Result<PathBuf> {
    match &ctx.run_cwd {
        Some(dir) => Ok(PathBuf::from(dir)),
        None => {
            std::env::current_dir().context("reading current directory for source verification")
        }
    }
}

/// Opens the checkout of `source` that a task command works in (friction
/// #90): `dir_flag` (named `flag_name` in errors) when given, else the one
/// containing `cwd`, else, when `cwd` is in no checkout at all, the store
/// host's registered checkout of `source` (`agent task config sources`), if
/// this host is the store host. It says on stderr which registered checkout
/// it used. A directory git can't read (a timeout, or a `.git` above it) is
/// an error, never swapped for another checkout.
pub(crate) fn open_task_source(
    ctx: &Ctx,
    store_flag: &str,
    source: &str,
    dir_flag: &str,
    flag_name: &str,
    cwd: &Path,
) -> Result<LocalSource> {
    if !dir_flag.trim().is_empty() {
        return open_source_with_flag(dir_flag, flag_name);
    }
    Ok(open_cwd_or_registered(ctx, store_flag, source, flag_name, cwd)?.0)
}

/// open_task_source without a directory flag: the checkout containing `cwd`,
/// or `source`'s registered checkout, which it also returns.
pub(crate) fn open_cwd_or_registered(
    ctx: &Ctx,
    store_flag: &str,
    source: &str,
    flag_name: &str,
    cwd: &Path,
) -> Result<(LocalSource, Option<String>)> {
    let shown = quote(&cwd.display().to_string());
    let err = match agent_source::open(cwd) {
        Ok(src) => return Ok((src, None)),
        Err(err) => err,
    };
    if agent_source::is_timeout_err(&err) || has_git_ancestor(cwd) {
        return Err(err.context(format!(
            "{shown} is inside a source checkout that could not be read (pass {flag_name} DIR for another checkout of the source)"
        )));
    }
    let source = source.trim();
    let why = if source.is_empty() {
        "no source was named to look up a registered checkout for".to_string()
    } else {
        match registered_checkout(ctx, store_flag, source) {
            Ok(Registered::Here(dir)) => {
                let src = agent_source::open(Path::new(&dir)).with_context(|| {
                    format!(
                        "opening source {}'s registered checkout {} (agent task config sources show)",
                        quote(source),
                        quote(&dir)
                    )
                })?;
                writeln!(
                    ctx.err(),
                    "{shown} is not inside a source checkout: using source {}'s registered checkout {}",
                    quote(source),
                    quote(&dir)
                )?;
                return Ok((src, Some(dir)));
            }
            Ok(Registered::Elsewhere { host, dir }) => format!(
                "source {}'s registered checkout {} is on the store host {}, not this one",
                quote(source),
                quote(&dir),
                quote(&host)
            ),
            Ok(Registered::None) => format!(
                "the task store registers no checkout for source {}",
                quote(source)
            ),
            Err(e) => format!("the task store's registered checkouts could not be read ({e:#})"),
        }
    };
    let register = if source.is_empty() {
        "<source>"
    } else {
        source
    };
    Err(err.context(format!(
        "{shown} is not inside a source checkout, and {why}: pass {flag_name} DIR for a checkout of the source, or register one on the store host with `agent task config sources set {register} DIR`"
    )))
}

/// Where the task store registers a checkout of a source.
enum Registered {
    Here(String),
    Elsewhere { host: String, dir: String },
    None,
}

/// The task store's registered checkout of `source` (`task_meta.sources`,
/// matched case-insensitively as task sources are); a directory on the store
/// host, so usable only there.
fn registered_checkout(ctx: &Ctx, store_flag: &str, source: &str) -> Result<Registered> {
    let reply = call_task_op(ctx, store_flag, None, TaskAction::ConfigShow, None)?;
    let TaskReply::Config(cfg) = reply else {
        bail!("unexpected task config reply: {reply:?}");
    };
    let Some(dir) = cfg
        .sources
        .iter()
        .find(|(s, _)| s.eq_ignore_ascii_case(source))
        .map(|(_, d)| d.clone())
    else {
        return Ok(Registered::None);
    };
    if cfg
        .store_host
        .eq_ignore_ascii_case(&local_verified_host(ctx))
    {
        Ok(Registered::Here(dir))
    } else {
        Ok(Registered::Elsewhere {
            host: cfg.store_host,
            dir,
        })
    }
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
        infer_source_name(src, &source_url)?
    };
    if source.is_empty() {
        bail!(
            "--source is required (could not infer a source name from the primary checkout's folder or the source URL)"
        );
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

/// The source name `--source` defaults to: the folder name of the
/// repository's primary checkout (so a secondary checkout such as
/// `~/dev/proj-wt-fix` still names `proj`), else the last path part of the
/// normalized source URL; empty when neither gives one.
pub(crate) fn infer_source_name(src: &LocalSource, source_url: &str) -> Result<String> {
    let primary = src.primary_root().with_context(|| {
        format!(
            "finding the primary checkout of {}",
            quote(&src.root().display().to_string())
        )
    })?;
    if let Some(name) = primary
        .as_deref()
        .and_then(Path::file_name)
        .map(|n| n.to_string_lossy().into_owned())
        .filter(|n| !n.is_empty())
    {
        return Ok(name);
    }
    Ok(url_source_name(source_url))
}

/// The last path part of a normalized source URL (`host/org/proj`), without
/// `.git`; empty when the URL has no path.
pub(crate) fn url_source_name(url: &str) -> String {
    url.trim()
        .trim_end_matches('/')
        .rsplit_once('/')
        .map(|(_, name)| name.trim_end_matches(".git").to_string())
        .unwrap_or_default()
}

/// Resolves the published default line (optionally refreshing first when
/// `refresh` carries a [`PersonOnly`] capability).
pub(crate) fn published_default_line(
    src: &LocalSource,
    refresh: Option<&PersonOnly>,
) -> Result<PublishedLine> {
    if let Some(person) = refresh {
        src.refresh(person).context("refreshing remote source")?;
    }
    src.published_default_line().with_context(|| {
        format!(
            "resolving published default line in source checkout {}",
            quote(&src.root().display().to_string())
        )
    })
}

/// Checks whether `ancestor_rev` is contained in `descendant_rev` inside `src`,
/// validating both canonical revision IDs first.
pub(crate) fn check_contained(
    src: &LocalSource,
    ancestor_rev: &str,
    descendant_rev: &str,
) -> Result<bool> {
    let anc = check_revision_id(ancestor_rev, "revision")?;
    let desc = check_revision_id(descendant_rev, "target revision")?;
    src.contains(&anc, &desc).with_context(|| {
        format!(
            "checking whether revision {} is contained in {} in source checkout {}",
            &anc[..anc.len().min(12)],
            &desc[..desc.len().min(12)],
            quote(&src.root().display().to_string())
        )
    })
}

/// Returns the normalized remote source URL for `src`, refusing when no remote
/// URL is configured or when reading the remote fails.
pub(crate) fn required_remote_url(src: &LocalSource) -> Result<String> {
    let url = src
        .remote_url()
        .with_context(|| {
            format!(
                "reading the source URL of {}",
                quote(&src.root().display().to_string())
            )
        })?
        .unwrap_or_default();
    let trimmed = url.trim().to_string();
    if trimmed.is_empty() {
        bail!(
            "checkout {} has no configured remote URL (cannot verify it belongs to the task's source)",
            quote(&src.root().display().to_string())
        );
    }
    Ok(trimmed)
}

/// Verifies locally that `build_rev_input` resolves in `src` and contains
/// `task_rev` (the task's `green_revision`), and that `src`'s remote URL
/// matches `expected_source_url` (refusing when either URL is empty). Returns
/// the canonical 40-hex build revision ID.
pub(crate) fn verify_install_containment(
    src: &LocalSource,
    task_rev: &str,
    expected_source_url: &str,
    build_rev_input: &str,
) -> Result<String> {
    let raw = build_rev_input.trim();
    if raw.is_empty() {
        bail!("--revision cannot be empty");
    }
    if raw.starts_with('-') {
        bail!(
            "invalid --revision {}: revision cannot start with '-'",
            quote(raw)
        );
    }
    if raw.ends_with("-dirty") {
        bail!("a build with local changes ({raw}) never satisfies installed");
    }
    let expected_url = expected_source_url.trim();
    if expected_url.is_empty() {
        bail!(
            "task head revision ref has no source_url (re-attach the revision from a checkout with a configured remote)"
        );
    }
    let checkout_url = required_remote_url(src)?;
    if !checkout_url.eq_ignore_ascii_case(expected_url) {
        bail!(
            "checkout {} has source URL {} which does not match task head ref source URL {} (pass --dir DIR for a checkout of the task's source)",
            quote(&src.root().display().to_string()),
            quote(&checkout_url),
            quote(expected_url),
        );
    }
    let task_rev = check_revision_id(task_rev, "green_revision")?;
    let resolved = src.resolve_revision(raw).with_context(|| {
        format!(
            "resolving build revision {} in source checkout {}",
            quote(raw),
            quote(&src.root().display().to_string())
        )
    })?;
    if !src.contains(&task_rev, &resolved.id).with_context(|| {
        format!(
            "checking whether build revision {} contains task revision {} in source checkout {}",
            &resolved.id[..resolved.id.len().min(12)],
            &task_rev[..task_rev.len().min(12)],
            quote(&src.root().display().to_string())
        )
    })? {
        bail!(
            "build revision {} does not contain task revision {} in checkout {}",
            &resolved.id[..resolved.id.len().min(12)],
            &task_rev[..task_rev.len().min(12)],
            quote(&src.root().display().to_string())
        );
    }
    Ok(resolved.id)
}

/// Verifies `green -> landed` containment locally against the published default
/// line (`docs/TASKS.md` section 7.2):
/// - verifies `src`'s normalized remote URL is present and matches
///   `expected_source_url` (refusing when either is empty or mismatched);
/// - re-validates that `revision` (even when read from the store) is a
///   canonical revision ID;
/// - optionally refreshes remote-tracking state when `refresh` carries a
///   [`PersonOnly`] capability;
/// - resolves the published default line and verifies `revision` is contained
///   in its tip, failing loudly with the line name and tip revision otherwise.
pub(crate) fn verify_landed(
    src: &LocalSource,
    revision: &str,
    expected_source_url: &str,
    refresh: Option<&PersonOnly>,
) -> Result<TaskLandCheck> {
    let revision = check_revision_id(revision, "head revision")?;
    let expected_url = expected_source_url.trim();
    if expected_url.is_empty() {
        bail!(
            "task head revision ref has no source_url (re-attach the revision from a checkout with a configured remote before landing)"
        );
    }
    let checkout_url = required_remote_url(src)?;
    if !checkout_url.eq_ignore_ascii_case(expected_url) {
        bail!(
            "checkout {} has source URL {} which does not match task head ref source URL {} (pass --cwd DIR for a checkout of the task's source)",
            quote(&src.root().display().to_string()),
            quote(&checkout_url),
            quote(expected_url),
        );
    }
    let published_line = published_default_line(src, refresh)?;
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
        source_url: checkout_url,
    })
}
