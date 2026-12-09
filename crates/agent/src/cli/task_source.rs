//! Source-checked revision refs, work-tree sampling, and `green -> landed`
//! containment checks for `agent task update` and `agent run --task`
//! (`docs/TASKS.md` sections 7 and 8).
//!
//! All version-control operations go through the backend-neutral
//! [`agent_source`] crate — never invoking `git` directly here.

use std::collections::{HashMap, VecDeque};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use agent_base::gostd::strconv::quote;
use agent_bus::{
    LAND_MATCH_CONTAINED, LAND_MATCH_EXPLICIT, LAND_MATCH_PATCH_ID, LAND_MATCH_SQUASH_PATCH_ID,
    TaskAction, TaskLandCheck, TaskRefInput, TaskReply,
};
use agent_source::{
    LocalSource, PersonOnly, PublishedLine, RevisionSummary, Source as _, WorktreeState,
    check_revision_id,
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
/// an error, never swapped for another checkout. For commands that read and
/// verify only: `agent run --task` builds in its checkout, and agents must
/// not write to the registered one, so it keeps to `--dir` or the cwd.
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
    let shown = quote(&cwd.display().to_string());
    let err = match agent_source::open(cwd) {
        Ok(src) => return Ok(src),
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
                return Ok(src);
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

/// Maximum non-merge commits scanned on `green_revision..published_tip` when
/// matching cherry-picked/rebased/squashed landings by `git patch-id --stable`.
pub(crate) const MAX_LAND_SCAN_COMMITS: usize = 500;

/// Maximum non-merge commits scanned on `published_tip..green_revision` (the
/// task's own branch commits).
pub(crate) const MAX_LAND_TASK_COMMITS: usize = 200;

/// Maximum unmatched task commits listed verbatim in a partial-landing reason.
const MAX_PARTIAL_UNMATCHED_SHOWN: usize = 3;

/// Per-run cache of `commit -> Option<patch_id>` so a multi-task `land-check`
/// hashes each commit on the published default line at most once.
#[derive(Default)]
pub(crate) struct PatchIdCache {
    by_commit: HashMap<String, Option<String>>,
}

impl PatchIdCache {
    /// Fetches `git patch-id --stable` for any commits in `commits` not yet
    /// present in the cache. Any backend failure or deadline is `Err`.
    pub(crate) fn ensure(&mut self, src: &LocalSource, commits: &[String]) -> Result<()> {
        let missing: Vec<String> = commits
            .iter()
            .filter(|c| !self.by_commit.contains_key(c.as_str()))
            .cloned()
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let fetched = src.patch_ids_for_revisions(&missing)?;
        for (rev, pid) in fetched {
            self.by_commit.insert(rev, pid);
        }
        Ok(())
    }

    pub(crate) fn get(&self, commit: &str) -> Option<&str> {
        self.by_commit.get(commit).and_then(|o| o.as_deref())
    }
}

/// Outcome of probing whether a task's `green_revision` has landed on a
/// published default line (direct containment, per-commit patch-id, or
/// cumulative squash patch-id).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LandProbeOutcome {
    Matched {
        match_kind: &'static str,
        /// Canonical revision on the published default line that proved the
        /// landing (empty when `match_kind == LAND_MATCH_CONTAINED`).
        landed_revision: String,
    },
    NotMatched {
        reason: String,
    },
}

fn short_rev(rev: &str) -> &str {
    &rev[..rev.len().min(12)]
}

fn sanitize_subject(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    const MAX_CHARS: usize = 72;
    let mut out: String = trimmed.chars().take(MAX_CHARS).collect();
    if trimmed.chars().count() > MAX_CHARS {
        out.push_str("...");
    }
    out
}

/// Picks the single revision on `published_line` that contains every matched
/// published commit: the newest matched commit when linearly ordered, else the
/// earliest first-parent commit in `task_rev..published_tip` that contains all
/// matched commits (falling back to `published_tip`).
fn resolve_landed_anchor(
    src: &LocalSource,
    task_rev: &str,
    published_tip: &str,
    matched_pub_commits: &[String],
) -> Result<String> {
    let mut unique: Vec<&str> = Vec::with_capacity(matched_pub_commits.len());
    for sha in matched_pub_commits {
        if !unique.iter().any(|u| u.eq_ignore_ascii_case(sha)) {
            unique.push(sha.as_str());
        }
    }
    if unique.is_empty() {
        return Ok(published_tip.to_string());
    }
    if unique.len() == 1 {
        return Ok(unique[0].to_string());
    }
    // `matched_pub_commits` comes from `pub_range.commits` (newest first), so
    // `unique[0]` is the descendant-most candidate on linear history.
    let newest = unique[0];
    let mut newest_contains_all = true;
    for &other in &unique[1..] {
        if !src.contains(other, newest)? {
            newest_contains_all = false;
            break;
        }
    }
    if newest_contains_all {
        return Ok(newest.to_string());
    }
    // Matched commits sit on parallel branches merged into `published_tip`:
    // pick the earliest first-parent commit containing every matched commit.
    let fp = src.first_parent_range(task_rev, published_tip, MAX_LAND_SCAN_COMMITS + 1)?;
    for candidate in fp {
        let mut all_in = true;
        for &m in &unique {
            if !src.contains(m, &candidate)? {
                all_in = false;
                break;
            }
        }
        if all_in {
            return Ok(candidate);
        }
    }
    Ok(published_tip.to_string())
}

/// Probes whether `revision` (the task's `green_revision`) has landed on
/// `published_line` in order:
/// 1. direct ancestry containment (`Source::contains`),
/// 2. per-commit `git patch-id --stable` (`tip..rev` vs `rev..tip`, skipped
///    when `tip..rev` contains merge commits),
/// 3. cumulative squash `git patch-id --stable` (`diff(base, rev)` vs
///    `rev..tip`).
///
/// Any backend failure or timeout returns `Err` (never treated as non-match or
/// match).
pub(crate) fn probe_landed_on_line(
    src: &LocalSource,
    revision: &str,
    published_line: &PublishedLine,
    cache: &mut PatchIdCache,
) -> Result<LandProbeOutcome> {
    let rev = check_revision_id(revision, "green_revision")?;
    let tip = check_revision_id(&published_line.tip, "published default tip")?;

    if !src.has_revision(&rev).with_context(|| {
        format!(
            "checking whether revision {} exists in checkout {}",
            short_rev(&rev),
            quote(&src.root().display().to_string())
        )
    })? {
        return Ok(LandProbeOutcome::NotMatched {
            reason: format!(
                "revision {} not found in checkout (run from a checkout that has it, or use --landed-via <rev>)",
                short_rev(&rev),
            ),
        });
    }

    // Step 1: direct containment (fast-forward or true `--no-ff` merge).
    if src.contains(&rev, &tip).with_context(|| {
        format!(
            "checking whether revision {} is contained in {} in checkout {}",
            short_rev(&rev),
            published_line.name,
            quote(&src.root().display().to_string())
        )
    })? {
        return Ok(LandProbeOutcome::Matched {
            match_kind: LAND_MATCH_CONTAINED,
            landed_revision: String::new(),
        });
    }

    // Step 2 & 3: bounded by the task's merge-base with the published tip.
    let Some(base) = src.merge_base(&rev, &tip).with_context(|| {
        format!(
            "finding merge-base of {} and {} in checkout {}",
            short_rev(&rev),
            published_line.name,
            quote(&src.root().display().to_string())
        )
    })?
    else {
        return Ok(LandProbeOutcome::NotMatched {
            reason: format!(
                "revision {} has no common ancestor with {} (tip {}); use --landed-via <rev> if landed via rewritten history",
                short_rev(&rev),
                published_line.name,
                short_rev(&tip),
            ),
        });
    };

    let pub_range = src
        .range_commits(&rev, &tip, MAX_LAND_SCAN_COMMITS)
        .with_context(|| {
            format!(
                "listing commits on {} since base {} in checkout {}",
                published_line.name,
                short_rev(&base),
                quote(&src.root().display().to_string())
            )
        })?;
    if pub_range.exceeded_cap {
        return Ok(LandProbeOutcome::NotMatched {
            reason: format!(
                "base {} is >{} commits behind {} tip {} (skipped patch-id scan; use --landed-via <rev>)",
                short_rev(&base),
                MAX_LAND_SCAN_COMMITS,
                published_line.name,
                short_rev(&tip),
            ),
        });
    }

    let task_range = src
        .range_commits(&tip, &rev, MAX_LAND_TASK_COMMITS)
        .with_context(|| {
            format!(
                "listing task commits for {} ahead of {} in checkout {}",
                short_rev(&rev),
                published_line.name,
                quote(&src.root().display().to_string())
            )
        })?;
    if task_range.exceeded_cap {
        return Ok(LandProbeOutcome::NotMatched {
            reason: format!(
                "task revision {} has >{} commits ahead of {} (skipped patch-id scan; use --landed-via <rev>)",
                short_rev(&rev),
                MAX_LAND_TASK_COMMITS,
                published_line.name,
            ),
        });
    }

    let pub_ids: Vec<String> = pub_range.commits.iter().map(|c| c.id.clone()).collect();
    cache.ensure(src, &pub_ids).with_context(|| {
        format!(
            "computing patch-ids for {} in checkout {}",
            published_line.name,
            quote(&src.root().display().to_string())
        )
    })?;

    // Map patch-id -> matching published commit SHAs (newest first, preserving
    // `pub_range.commits` order).
    let mut pub_by_pid: HashMap<String, Vec<String>> = HashMap::new();
    for id in &pub_ids {
        if let Some(pid) = cache.get(id) {
            pub_by_pid
                .entry(pid.to_string())
                .or_default()
                .push(id.clone());
        }
    }

    if pub_by_pid.is_empty() {
        return Ok(LandProbeOutcome::NotMatched {
            reason: format!(
                "revision {} is not contained in {} (tip {}) and no patch-id match across {} commit(s) since base {}",
                short_rev(&rev),
                published_line.name,
                short_rev(&tip),
                pub_range.commits.len(),
                short_rev(&base),
            ),
        });
    }

    // Step 2: per-commit patch-id match (skipped when `T..G` has merge commits).
    let mut matched_count = 0usize;
    let mut total_non_empty = 0usize;
    let mut unmatched: Vec<&RevisionSummary> = Vec::new();

    if !task_range.has_merges && !task_range.commits.is_empty() {
        let task_ids: Vec<String> = task_range.commits.iter().map(|c| c.id.clone()).collect();
        cache.ensure(src, &task_ids).with_context(|| {
            format!(
                "computing patch-ids for task revision {} in checkout {}",
                short_rev(&rev),
                quote(&src.root().display().to_string())
            )
        })?;

        // Track remaining published commits per patch-id (multiset matching) so
        // `k` task commits with the same patch-id require at least `k` distinct
        // published commits with that patch-id.
        let mut remaining_by_pid: HashMap<&str, VecDeque<&str>> = pub_by_pid
            .iter()
            .map(|(pid, commits)| {
                (
                    pid.as_str(),
                    commits.iter().map(String::as_str).collect::<VecDeque<_>>(),
                )
            })
            .collect();

        let mut matched_pub_set: Vec<String> = Vec::new();
        for commit in &task_range.commits {
            let Some(pid) = cache.get(&commit.id) else {
                continue;
            };
            total_non_empty += 1;
            if let Some(matched_sha) = remaining_by_pid.get_mut(pid).and_then(VecDeque::pop_front) {
                matched_count += 1;
                matched_pub_set.push(matched_sha.to_string());
            } else {
                unmatched.push(commit);
            }
        }
        if total_non_empty > 0 && unmatched.is_empty() {
            // Order matched published commits in `pub_range` (newest-first) order
            // before picking the anchor commit.
            let ordered_matches: Vec<String> = pub_ids
                .iter()
                .filter(|id| matched_pub_set.iter().any(|m| m.eq_ignore_ascii_case(id)))
                .cloned()
                .collect();
            let landed_revision = resolve_landed_anchor(src, &rev, &tip, &ordered_matches)?;
            return Ok(LandProbeOutcome::Matched {
                match_kind: LAND_MATCH_PATCH_ID,
                landed_revision,
            });
        }
    }

    // Step 3: cumulative squash patch-id (`diff(base, rev)` vs `G..T`).
    if let Some(cum_pid) = src.cumulative_patch_id(&base, &rev).with_context(|| {
        format!(
            "computing cumulative patch-id {}..{} in checkout {}",
            short_rev(&base),
            short_rev(&rev),
            quote(&src.root().display().to_string())
        )
    })? && let Some(matches) = pub_by_pid.get(cum_pid.as_str())
    {
        return Ok(LandProbeOutcome::Matched {
            match_kind: LAND_MATCH_SQUASH_PATCH_ID,
            landed_revision: matches[0].to_string(),
        });
    }

    // Never auto-land partial matches; surface actionable diagnostics.
    if !task_range.has_merges && matched_count > 0 && !unmatched.is_empty() {
        let shown: Vec<String> = unmatched
            .iter()
            .rev()
            .take(MAX_PARTIAL_UNMATCHED_SHOWN)
            .map(|c| format!("{} \"{}\"", short_rev(&c.id), sanitize_subject(&c.subject)))
            .collect();
        let extra = if unmatched.len() > MAX_PARTIAL_UNMATCHED_SHOWN {
            format!(" (+{} more)", unmatched.len() - MAX_PARTIAL_UNMATCHED_SHOWN)
        } else {
            String::new()
        };
        return Ok(LandProbeOutcome::NotMatched {
            reason: format!(
                "partially landed on {} ({matched_count}/{total_non_empty} commits matched by patch-id; unmatched: {}{extra}) — verify and use --landed-via <rev> if resolved by conflict",
                published_line.name,
                shown.join(", "),
            ),
        });
    }

    if task_range.has_merges {
        return Ok(LandProbeOutcome::NotMatched {
            reason: format!(
                "revision {} is not contained in {} (tip {}), contains merge commit(s) ahead of {}, and cumulative patch-id did not match across {} commit(s) since base {} (use --landed-via <rev>)",
                short_rev(&rev),
                published_line.name,
                short_rev(&tip),
                published_line.name,
                pub_range.commits.len(),
                short_rev(&base),
            ),
        });
    }

    Ok(LandProbeOutcome::NotMatched {
        reason: format!(
            "revision {} is not contained in {} (tip {}) and no patch-id match across {} commit(s) since base {}",
            short_rev(&rev),
            published_line.name,
            short_rev(&tip),
            pub_range.commits.len(),
            short_rev(&base),
        ),
    })
}

/// Verifies `green -> landed` locally against the published default line
/// (`docs/TASKS.md` section 7.2) via direct containment, per-commit patch-id,
/// or cumulative squash patch-id.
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
    let mut cache = PatchIdCache::default();
    match probe_landed_on_line(src, &revision, &published_line, &mut cache)? {
        LandProbeOutcome::Matched {
            match_kind,
            landed_revision,
        } => Ok(TaskLandCheck {
            published_line: published_line.name,
            published_tip: published_line.tip,
            source_url: checkout_url,
            match_kind: match_kind.to_string(),
            landed_revision,
            check_job_id: None,
            batch_parent: String::new(),
        }),
        LandProbeOutcome::NotMatched { reason } => {
            bail!(
                "{reason}; revision {} is not contained in published default line {} (publish or merge to {}, or pass --landed-via <rev> --note \"...\", before marking landed)",
                short_rev(&revision),
                published_line.name,
                published_line.name
            );
        }
    }
}

/// Verifies `green -> landed --landed-via <rev>` locally:
/// - verifies `src`'s remote URL matches `expected_source_url`,
/// - resolves `landed_via_input` to canonical revision `L`,
/// - resolves the published default line and verifies `L` is contained in its tip.
pub(crate) fn verify_landed_via(
    src: &LocalSource,
    landed_via_input: &str,
    expected_source_url: &str,
    refresh: Option<&PersonOnly>,
    check_job_id: Option<i64>,
) -> Result<TaskLandCheck> {
    let raw = landed_via_input.trim();
    if raw.is_empty() {
        bail!("--landed-via cannot be empty");
    }
    if raw.starts_with('-') {
        bail!(
            "invalid --landed-via {}: revision cannot start with '-'",
            quote(raw)
        );
    }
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
    // Refresh remote tracking state (when person passed `--refresh`) BEFORE
    // resolving `--landed-via <rev>` so newly pushed revisions are fetched first.
    let published_line = published_default_line(src, refresh)?;
    let resolved = src.resolve_revision(raw).with_context(|| {
        format!(
            "resolving --landed-via revision {} in source checkout {}",
            quote(raw),
            quote(&src.root().display().to_string())
        )
    })?;
    if !src
        .contains(&resolved.id, &published_line.tip)
        .with_context(|| {
            format!(
                "checking whether --landed-via revision {} is contained in published default line {}",
                short_rev(&resolved.id),
                published_line.name
            )
        })?
    {
        bail!(
            "--landed-via revision {} is not contained in published default line {} (tip {}); publish to {} before marking landed",
            short_rev(&resolved.id),
            published_line.name,
            short_rev(&published_line.tip),
            published_line.name
        );
    }
    Ok(TaskLandCheck {
        published_line: published_line.name,
        published_tip: published_line.tip,
        source_url: checkout_url,
        match_kind: LAND_MATCH_EXPLICIT.to_string(),
        landed_revision: resolved.id,
        check_job_id,
        batch_parent: String::new(),
    })
}
