//! Git-checked commit refs and `green -> landed` ancestry checks for
//! `agent task update` (`docs/TASKS.md` section 7).
//!
//! All git verification runs locally on the caller's host where the checkout
//! lives — never trusting an unverified hash string.
//!
//! Security boundary for pre-allowed `agent task update` and `agent run --task`:
//! Every git invocation in this module strips all `GIT_*` environment variables
//! from the caller's environment before running (`GIT_DIR`, `GIT_WORK_TREE`,
//! `GIT_INDEX_FILE`, `GIT_CONFIG_*`, etc.) and sets `GIT_OPTIONAL_LOCKS=0`,
//! `-c core.fsmonitor=false`, and `-c core.quotePath=false`.
//! - The `agent task update` plumbing calls (`rev-parse`, `log --format=%s`,
//!   `merge-base --is-ancestor`, `branch -r`, `symbolic-ref`, `config --get`,
//!   `check-ref-format`) and `ls-files -v` do not run network operations or
//!   repo-configured programs (`uploadpack`, `core.sshCommand`, credential
//!   helpers, hooks, or external diff/textconv drivers).
//! - `sample_worktree` (used by `agent run --task`, never by `task update`) also
//!   calls `git status --porcelain`, which CAN execute a locally configured clean
//!   filter (`filter.<name>.clean` in `.git/config`). That is acceptable here
//!   because the check script itself runs in `DIR` anyway, the filter command
//!   comes from local git config rather than tracked repo content, and no
//!   `git fetch` is ever run.
//! - The explicit `--fetch` path (refused for agents in `task::run_update`) is
//!   the only network call in this module. Keep it that way.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use agent_base::gostd::strconv::quote;
use agent_bus::{TaskLandCheck, TaskRefInput};
use anyhow::{Context as _, Result, bail};

/// Builds a `git -C <dir>` command with every `GIT_*` environment variable
/// removed so caller env cannot redirect repository discovery, index, or config,
/// then sets `GIT_OPTIONAL_LOCKS=0` and null stdin.
fn git_cmd(dir: &Path) -> Command {
    let mut cmd = Command::new("git");
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(k);
        }
    }
    cmd.arg("-C")
        .arg(dir)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .stdin(Stdio::null());
    cmd
}

/// Runs local read-only git in `dir` with `GIT_*` stripped,
/// `core.fsmonitor=false`, `core.quotePath=false`, and `GIT_OPTIONAL_LOCKS=0`.
/// Never used for network/fetch operations.
fn git_readonly(dir: &Path, args: &[&str]) -> Result<String> {
    let out = git_cmd(dir)
        .args(["-c", "core.quotePath=false", "-c", "core.fsmonitor=false"])
        .args(args)
        .output()
        .with_context(|| format!("running git {}", args.join(" ")))?;
    if !out.status.success() {
        bail!(
            "git {} in {}: {}",
            args.join(" "),
            dir.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Explicit person-only `git fetch origin` with `GIT_*` env scrubbed.
fn git_fetch_origin(dir: &Path) -> Result<()> {
    let out = git_cmd(dir)
        .args(["-c", "core.quotePath=false", "fetch", "origin"])
        .output()
        .context("running git fetch origin")?;
    if !out.status.success() {
        bail!(
            "git fetch origin in {}: {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

/// Validates that `s` is a canonical 40-hex commit SHA.
fn check_40_hex(s: &str, label: &str) -> Result<String> {
    let trimmed = s.trim();
    if trimmed.len() != 40 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!(
            "invalid {label} {}: expected canonical 40-hex commit SHA",
            quote(trimmed)
        );
    }
    Ok(trimmed.to_ascii_lowercase())
}

/// Validates a user-supplied `--branch` name with `git check-ref-format --branch`
/// so revision expressions like `main~5` or option-like names like `-foo` are refused.
fn validate_branch_name(dir: &Path, branch: &str) -> Result<()> {
    if branch.is_empty() || branch.starts_with('-') {
        bail!("invalid branch name {}", quote(branch));
    }
    let out = git_cmd(dir)
        .args([
            "-c",
            "core.fsmonitor=false",
            "check-ref-format",
            "--branch",
            branch,
        ])
        .output()
        .context("running git check-ref-format --branch")?;
    if !out.status.success() {
        bail!(
            "invalid branch name {}: {}",
            quote(branch),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

/// Returns the normalized `origin` remote URL for `dir` (empty when unset).
pub(crate) fn origin_url(dir: &Path) -> String {
    git_readonly(dir, &["config", "--get", "remote.origin.url"])
        .ok()
        .map(|u| agent_index::git::normalize_remote(&u))
        .unwrap_or_default()
}

/// Snapshot of a git checkout's `HEAD` commit and working-tree cleanliness
/// sampled before and after `agent run --task`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WorktreeSample {
    /// Canonical 40-hex `HEAD` commit SHA.
    pub head_commit: String,
    /// True when tracked files are modified/staged OR untracked non-ignored
    /// files are present (`git status --porcelain --untracked-files=normal`).
    pub is_dirty: bool,
}

/// Samples `git rev-parse HEAD` (40 hex), `git status --porcelain`, and
/// `git ls-files -v -z` in `dir` (with `GIT_*` env scrubbed; no fetch).
///
/// Counts as dirty when tracked files are modified/staged, untracked
/// non-ignored files exist, or any index entry has `skip-worktree` (`S`) or
/// `assume-unchanged` (lowercase tag in `ls-files -v`). `.gitignore`d files
/// and `.git/info/exclude` entries are not reported by `status --porcelain`.
/// Note: `git status` can invoke locally configured clean filters
/// (`filter.<name>.clean` in `.git/config`); that is acceptable here because
/// the check script runs in `dir` anyway and the filter comes from local config.
pub(crate) fn sample_worktree(dir: &Path) -> Result<WorktreeSample> {
    let raw_sha =
        git_readonly(dir, &["rev-parse", "--verify", "HEAD^{commit}"]).with_context(|| {
            format!(
                "reading HEAD commit in {}",
                quote(&dir.display().to_string())
            )
        })?;
    let head_commit = check_40_hex(&raw_sha, "HEAD commit SHA")?;
    let status = git_readonly(dir, &["status", "--porcelain", "--untracked-files=normal"])
        .with_context(|| {
            format!(
                "checking git status in {}",
                quote(&dir.display().to_string())
            )
        })?;
    let mut is_dirty = status.lines().any(|l| !l.is_empty());
    if !is_dirty {
        let ls = git_readonly(dir, &["ls-files", "-v", "-z"]).with_context(|| {
            format!(
                "checking git index flags in {}",
                quote(&dir.display().to_string())
            )
        })?;
        is_dirty = ls.split('\0').any(|entry| {
            entry
                .as_bytes()
                .first()
                .is_some_and(|&b| b == b'S' || b.is_ascii_lowercase())
        });
    }
    Ok(WorktreeSample {
        head_commit,
        is_dirty,
    })
}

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
    let top = git_readonly(&candidate, &["rev-parse", "--show-toplevel"]).map_err(|_| {
        anyhow::anyhow!(
            "{} is not inside a git checkout (pass --cwd DIR for a checkout of the repo; a host without a checkout cannot attach or verify commits)",
            quote(&candidate.display().to_string())
        )
    })?;
    Ok(PathBuf::from(top.trim()))
}

/// Runs `git merge-base --is-ancestor --end-of-options <ancestor> <descendant>`
/// in `dir`. Returns `Ok(true)` on exit 0, `Ok(false)` on exit 1, and `Err` on
/// other errors.
fn is_ancestor(dir: &Path, ancestor: &str, descendant: &str) -> Result<bool> {
    let out = git_cmd(dir)
        .args([
            "-c",
            "core.quotePath=false",
            "-c",
            "core.fsmonitor=false",
            "merge-base",
            "--is-ancestor",
            "--end-of-options",
            ancestor,
            descendant,
        ])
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
    git_readonly(
        dir,
        &["rev-parse", "--verify", "-q", "--end-of-options", ref_name],
    )
    .is_ok()
}

/// Verifies a commit reference locally against the git checkout in `dir`
/// (`docs/TASKS.md` section 7.1):
/// - resolves `commit_input^{commit}` (after `--end-of-options`) to a canonical
///   40-hex SHA;
/// - reads the commit subject (`git log -1 --format=%s`);
/// - when `branch` is non-empty, validates it with `git check-ref-format --branch`
///   and verifies the commit is an ancestor of `refs/heads/<branch>` or
///   `refs/remotes/origin/<branch>`;
/// - determines `pushed_origin` from `git branch -r --contains` on `origin/*`
///   with zero implicit network traffic (unless `fetch` is explicitly true;
///   callers must refuse `--fetch` for agents);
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
    if commit_raw.starts_with('-') {
        bail!(
            "invalid --commit {}: commit ref cannot start with '-'",
            quote(commit_raw)
        );
    }
    if fetch {
        git_fetch_origin(dir).context("fetching origin")?;
    }

    let spec = format!("{commit_raw}^{{commit}}");
    let raw_sha = git_readonly(dir, &["rev-parse", "--verify", "--end-of-options", &spec])
        .map_err(|e| {
            anyhow::anyhow!(
                "commit {} not found in checkout {}: {e}",
                quote(commit_raw),
                quote(&dir.display().to_string())
            )
        })?;
    let full_sha = check_40_hex(&raw_sha, "commit SHA")?;

    let subject = git_readonly(
        dir,
        &[
            "log",
            "-1",
            "--format=%s",
            "--end-of-options",
            &full_sha,
            "--",
        ],
    )
    .context("reading commit subject")?
    .trim()
    .to_string();

    let branch = branch_flag.trim().to_string();
    if !branch.is_empty() {
        validate_branch_name(dir, &branch)?;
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
    let rbranches = git_readonly(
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

    let origin_url = origin_url(dir);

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
/// - re-validates that `commit_sha` (even when read from the store) is 40 hex;
/// - resolves `refs/remotes/origin/HEAD`, falling back to
///   `refs/remotes/origin/main`, then `refs/remotes/origin/master`;
/// - verifies `git merge-base --is-ancestor --end-of-options <commit_sha> <default_ref>`,
///   failing loudly with the remote branch and tip SHA when not an ancestor.
pub(crate) fn verify_landed(dir: &Path, commit_sha: &str, fetch: bool) -> Result<TaskLandCheck> {
    let commit_sha = check_40_hex(commit_sha, "head commit SHA")?;
    if fetch {
        git_fetch_origin(dir).context("fetching origin")?;
    }

    let full_ref = if let Ok(sym) = git_readonly(dir, &["symbolic-ref", "refs/remotes/origin/HEAD"])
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
    let raw_tip = git_readonly(
        dir,
        &["rev-parse", "--verify", "--end-of-options", &tip_spec],
    )
    .with_context(|| format!("resolving tip of {full_ref}"))?;
    let default_tip_sha = check_40_hex(&raw_tip, "origin default tip SHA")?;

    let short_ref = full_ref
        .strip_prefix("refs/remotes/")
        .unwrap_or(&full_ref)
        .to_string();

    if !is_ancestor(dir, &commit_sha, &full_ref)? {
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
