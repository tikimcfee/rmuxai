//! Git-checked commit refs and `green -> landed` ancestry checks for
//! `agent task update` (`docs/TASKS.md` section 7).
//!
//! All git verification runs locally on the caller's host where the checkout
//! lives — never trusting an unverified hash string.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use agent_base::gostd::strconv::quote;
use agent_bus::{TaskLandCheck, TaskRefInput};
use anyhow::{Context as _, Result, bail};

/// Resolves the git checkout directory from `--cwd` (or the process's current
/// directory when empty) and confirms it sits inside a git work tree.
pub(crate) fn resolve_checkout(cwd_flag: &str) -> Result<PathBuf> {
    let candidate = if !cwd_flag.trim().is_empty() {
        PathBuf::from(cwd_flag.trim())
    } else {
        std::env::current_dir().context("reading current directory for git verification")?
    };
    if !candidate.exists() {
        bail!(
            "git checkout {} does not exist (pass --cwd DIR for a local checkout)",
            quote(&candidate.display().to_string())
        );
    }
    let top = agent_index::git::run(&candidate, &["rev-parse", "--show-toplevel"]).map_err(|_| {
        anyhow::anyhow!(
            "{} is not inside a git checkout (pass --cwd DIR for a checkout of the repo; a host without a checkout cannot attach or verify commits)",
            quote(&candidate.display().to_string())
        )
    })?;
    Ok(PathBuf::from(top.trim()))
}

/// Runs `git merge-base --is-ancestor <ancestor> <descendant>` in `dir`.
/// Returns `Ok(true)` on exit 0, `Ok(false)` on exit 1, and `Err` on other errors.
fn is_ancestor(dir: &Path, ancestor: &str, descendant: &str) -> Result<bool> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .env("GIT_OPTIONAL_LOCKS", "0")
        .stdin(Stdio::null())
        .output()
        .context("running git merge-base --is-ancestor")?;
    match out.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => bail!(
            "git merge-base --is-ancestor {ancestor} {descendant} in {}: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        ),
    }
}

/// Returns `true` if `ref_name` resolves in `dir`.
fn ref_exists(dir: &Path, ref_name: &str) -> bool {
    agent_index::git::run(dir, &["rev-parse", "--verify", "-q", ref_name]).is_ok()
}

/// Verifies a commit reference locally against the git checkout in `dir`
/// (`docs/TASKS.md` section 7.1):
/// - resolves `commit_input^{commit}` to a canonical 40-hex SHA;
/// - reads the commit subject (`git log -1 --format=%s`);
/// - when `branch` is non-empty, verifies the commit is an ancestor of
///   `refs/heads/<branch>` or `refs/remotes/origin/<branch>`;
/// - determines `pushed_origin` from `git branch -r --contains` on `origin/*`
///   with zero implicit network traffic (unless `fetch` is explicitly true);
/// - records the normalized `origin` remote URL.
pub(crate) fn verify_commit_ref(
    dir: &Path,
    repo_flag: &str,
    branch_flag: &str,
    commit_input: &str,
    fetch: bool,
) -> Result<TaskRefInput> {
    let commit_raw = commit_input.trim();
    if commit_raw.is_empty() {
        bail!("--commit cannot be empty");
    }
    if fetch {
        agent_index::git::run(dir, &["fetch", "origin"]).context("fetching origin")?;
    }

    let spec = format!("{commit_raw}^{{commit}}");
    let full_sha = agent_index::git::run(dir, &["rev-parse", "--verify", &spec])
        .map_err(|e| {
            anyhow::anyhow!(
                "commit {} not found in checkout {}: {e}",
                quote(commit_raw),
                quote(&dir.display().to_string())
            )
        })?
        .trim()
        .to_ascii_lowercase();

    if full_sha.len() != 40 || !full_sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!(
            "git rev-parse returned unexpected SHA {} for {}",
            quote(&full_sha),
            quote(commit_raw)
        );
    }

    let subject = agent_index::git::run(dir, &["log", "-1", "--format=%s", &full_sha])
        .context("reading commit subject")?
        .trim()
        .to_string();

    let branch = branch_flag.trim().to_string();
    if !branch.is_empty() {
        let local_ref = format!("refs/heads/{branch}");
        let remote_ref = format!("refs/remotes/origin/{branch}");
        let has_local = ref_exists(dir, &local_ref);
        let has_remote = ref_exists(dir, &remote_ref);
        if !has_local && !has_remote {
            bail!(
                "branch {} not found in checkout {} (neither {} nor {} exists)",
                quote(&branch),
                quote(&dir.display().to_string()),
                local_ref,
                remote_ref
            );
        }
        let on_local = has_local && is_ancestor(dir, &full_sha, &local_ref)?;
        let on_remote = !on_local && has_remote && is_ancestor(dir, &full_sha, &remote_ref)?;
        if !on_local && !on_remote {
            bail!(
                "commit {} is not contained in branch {} in checkout {}",
                &full_sha[..12],
                quote(&branch),
                quote(&dir.display().to_string())
            );
        }
    }

    // No network traffic: inspect local remote-tracking branches under origin/*.
    let rbranches = agent_index::git::run(
        dir,
        &[
            "branch",
            "-r",
            "--contains",
            &full_sha,
            "--format=%(refname:short)",
        ],
    )
    .unwrap_or_default();
    let pushed_origin = rbranches.lines().any(|line| {
        let l = line.trim();
        l.starts_with("origin/") && l != "origin/HEAD"
    });

    let origin_url = agent_index::git::remote(dir);

    let repo = if !repo_flag.trim().is_empty() {
        repo_flag.trim().to_string()
    } else {
        dir.file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default()
    };
    if repo.is_empty() {
        bail!("--repo is required (could not infer repo name from checkout directory)");
    }

    Ok(TaskRefInput {
        repo,
        branch,
        commit_sha: full_sha,
        subject,
        pushed_origin,
        origin_url,
    })
}

/// Verifies `green -> landed` ancestry locally against `origin`'s default branch
/// (`docs/TASKS.md` section 7.2):
/// - resolves `refs/remotes/origin/HEAD`, falling back to
///   `refs/remotes/origin/main`, then `refs/remotes/origin/master`;
/// - verifies `git merge-base --is-ancestor <commit_sha> <default_ref>`,
///   failing loudly with the remote branch and tip SHA when not an ancestor.
pub(crate) fn verify_landed(dir: &Path, commit_sha: &str, fetch: bool) -> Result<TaskLandCheck> {
    if fetch {
        agent_index::git::run(dir, &["fetch", "origin"]).context("fetching origin")?;
    }

    let full_ref = if let Ok(sym) =
        agent_index::git::run(dir, &["symbolic-ref", "refs/remotes/origin/HEAD"])
    {
        let trimmed = sym.trim();
        if !trimmed.is_empty() && ref_exists(dir, trimmed) {
            trimmed.to_string()
        } else {
            fallback_origin_default(dir)?
        }
    } else {
        fallback_origin_default(dir)?
    };

    let tip_spec = format!("{full_ref}^{{commit}}");
    let default_tip_sha = agent_index::git::run(dir, &["rev-parse", "--verify", &tip_spec])
        .with_context(|| format!("resolving tip of {full_ref}"))?
        .trim()
        .to_ascii_lowercase();

    let short_ref = full_ref
        .strip_prefix("refs/remotes/")
        .unwrap_or(&full_ref)
        .to_string();

    if !is_ancestor(dir, commit_sha, &full_ref)? {
        bail!(
            "commit {} is not an ancestor of {} (tip {}); push or merge to {} before marking landed",
            commit_sha,
            short_ref,
            default_tip_sha,
            short_ref
        );
    }

    Ok(TaskLandCheck {
        default_ref: short_ref,
        default_tip_sha,
    })
}

fn fallback_origin_default(dir: &Path) -> Result<String> {
    for candidate in ["refs/remotes/origin/main", "refs/remotes/origin/master"] {
        if ref_exists(dir, candidate) {
            return Ok(candidate.to_string());
        }
    }
    bail!(
        "cannot resolve origin default branch in {} (checked refs/remotes/origin/HEAD, refs/remotes/origin/main, refs/remotes/origin/master)",
        quote(&dir.display().to_string())
    )
}
