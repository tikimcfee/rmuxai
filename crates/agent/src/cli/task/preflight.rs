//! `agent task preflight` — pre-land and post-land deterministic landing gate.
//!
//! Pre-land (`agent task preflight <id> --dir <DIR> [--json]`):
//!   1. Clean working tree
//!   2. Rebased cleanly on `origin/main` (0 commits behind, 0 merge commits, >= 1 outgoing commit)
//!   3. Every outgoing commit carries a bottom `Task: t<N>` / `Resolves: t<N>` trailer
//!      (rejecting host-prefixed `<host>-t<N>` IDs in public repo trailers)
//!   4. Task head revision ref matches checkout `HEAD`
//!   5. Passing check badge (`check_rev`) exists at `HEAD`
//!
//! Post-land (`agent task preflight [<id>] --dir <DIR> --post-land [--json]`):
//!   1. Standing checkouts are clean and ff-only synced with `origin/main`
//!   2. `agent config check` is clean (config.json exists with zero warnings)
//!   3. Zero uncleaned landed artifacts remain
//!   4. (When `<id>` is provided) task is marked `done` with `landed_rev`
//!
//! Always emits an explicit reminder that standalone `push-scan` remains its own
//! separate tool call before pushing.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use agent_bus::{
    TaskAction, TaskArtifact, TaskArtifactsRequest, TaskDetail, TaskItem, TaskReply, TaskState,
};
use agent_source::{CommitMessage, GitSource, Source as _};
use serde::{Deserialize, Serialize};

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::exit::ExitError;
use crate::cli::root::Ctx;
use crate::cli::task_route::{call_task_artifacts, call_task_op, clean_line};
use crate::cli::task_source;

use super::short_sha;

/// Maximum outgoing commits inspected in one preflight check.
const PREFLIGHT_COMMIT_CAP: usize = 500;

/// Standing reminder surfaced in both JSON and text output.
pub const PUSH_SCAN_REMINDER: &str = "Reminder: standalone `push-scan` is NOT run by `agent task preflight`; run `push-scan` as its own separate tool call before pushing.";

pub const PREFLIGHT: Doc = Doc {
    use_line: "preflight [id] --dir <DIR>",
    short: "Verify pre-land or post-land readiness (clean tree, rebase, trailers, head ref, check badge)",
    long: r#"Preflight runs deterministic pre-land or post-land checks and returns a
typed PreflightReport (`--json`), exiting 0 only when every check passes.

Pre-land (default, requires `<id>`):
  - Clean working tree in `--dir`
  - Rebased cleanly on `origin/main` (0 commits behind, no merge commits, >=1 outgoing commit)
  - Every outgoing commit carries a bottom `Task: t<N>` or `Resolves: t<N>` trailer
    using short IDs only (rejects `<host>-t<N>` in public repo trailers)
  - Task's head revision ref matches checkout `HEAD`
  - Task carries a passing check badge at `HEAD`

Post-land (`--post-land`, `<id>` optional):
  - Standing checkout(s) are clean and ff-only synced with `origin/main`
  - `agent config check` passes with zero warnings
  - Zero uncleaned landed artifacts remain
  - When `<id>` is given, verifies the task is done and landed

Note: standalone `push-scan` remains its own separate tool call and is NOT
invoked by preflight."#,
    example: r#"  agent task preflight t650 --dir /path/to/worktree
  agent task preflight t650 --dir /path/to/worktree --json
  agent task preflight t650 --dir /path/to/repo --post-land --json
  agent task preflight --post-land --json"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct PreflightArgs {
    #[arg(
        long = "dir",
        alias = "cwd",
        value_name = "string",
        default_value = "",
        help = "Checkout directory to verify (default: current directory)"
    )]
    pub dir: String,
    #[arg(
        long = "post-land",
        help = "Run post-land checks (clean standing checkouts ff-only vs origin/main, config check, zero uncleaned landed artifacts)"
    )]
    pub post_land: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or resolved by ID)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print PreflightReport as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn preflight_def() -> Def {
    leaf!(PREFLIGHT, PreflightArgs, run_preflight)
}

/// Which checklist [`PreflightReport`] evaluated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PreflightMode {
    PreLand,
    PostLand,
}

impl PreflightMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            PreflightMode::PreLand => "pre_land",
            PreflightMode::PostLand => "post_land",
        }
    }
}

/// Status of one check in [`PreflightReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckStatus {
    Pass,
    Fail,
    Warn,
}

impl CheckStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            CheckStatus::Pass => "pass",
            CheckStatus::Fail => "fail",
            CheckStatus::Warn => "warn",
        }
    }
}

/// One deterministic preflight check verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightCheck {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remediation: Option<String>,
}

impl PreflightCheck {
    fn pass(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: CheckStatus::Pass,
            detail: detail.into(),
            remediation: None,
        }
    }

    fn fail(
        name: impl Into<String>,
        detail: impl Into<String>,
        remediation: Option<String>,
    ) -> Self {
        Self {
            name: name.into(),
            status: CheckStatus::Fail,
            detail: detail.into(),
            remediation,
        }
    }
}

/// Typed pre-land / post-land preflight report (`Serialize + Deserialize`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreflightReport {
    pub mode: PreflightMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_line: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_tip: Option<String>,
    pub ok: bool,
    pub checks: Vec<PreflightCheck>,
    pub push_scan_reminder: String,
}

impl PreflightReport {
    pub fn failed_count(&self) -> usize {
        self.checks
            .iter()
            .filter(|c| c.status == CheckStatus::Fail)
            .count()
    }
}

// ---------------------------------------------------------------------------
// Pure validators
// ---------------------------------------------------------------------------

/// Extracts canonical short task ID (`t<N>`) from either `"t650"` or `"<host>-t650"`.
pub fn extract_short_task_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if is_short_task_id(trimmed) {
        return Some(trimmed.to_string());
    }
    if let Some((_, num)) = trimmed.rsplit_once("-t") {
        let candidate = format!("t{num}");
        if is_short_task_id(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_short_task_id(tok: &str) -> bool {
    tok.strip_prefix('t').is_some_and(|digits| {
        !digits.is_empty()
            && !digits.starts_with('0')
            && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

/// Validates a single token inside a commit's `Task:` or `Resolves:` trailer.
///
/// Accepts strictly short IDs (`t<N>`) and explicitly rejects host-prefixed IDs
/// (`<host>-t<N>`) so private hostnames never leak into public repo history.
pub fn validate_trailer_token(tok: &str) -> Result<String, String> {
    let tok = tok.trim();
    if is_short_task_id(tok) {
        return Ok(tok.to_string());
    }
    if let Some((host, num)) = tok.rsplit_once("-t")
        && !host.is_empty()
        && !num.is_empty()
        && !num.starts_with('0')
        && num.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!(
            "host-prefixed task id {tok:?} is forbidden in public repo trailers; use short id \"t{num}\""
        ));
    }
    Err(format!(
        "invalid task trailer token {tok:?} (expected short id like \"t650\")"
    ))
}

/// Verifies that every outgoing commit carries a bottom `Task: t<N>` / `Resolves: t<N>`
/// trailer with short IDs only (zero `<host>-t<N>` prefixes), and that when
/// `expected_short_id` is given, at least one outgoing commit references it.
pub fn check_outgoing_commit_trailers(
    commits: &[CommitMessage],
    expected_short_id: Option<&str>,
) -> PreflightCheck {
    const NAME: &str = "commit_trailers";
    if commits.is_empty() {
        return PreflightCheck::fail(
            NAME,
            "no outgoing commits ahead of origin/main to inspect",
            Some("commit your changes with a bottom `Task: t<N>` trailer".to_string()),
        );
    }

    let mut problems = Vec::new();
    let mut matched_expected = expected_short_id.is_none();

    for c in commits {
        let sha = short_sha(&c.id, 10);
        let mut commit_ids = Vec::new();
        let mut saw_task_trailer = false;

        for (key, value) in &c.trailers {
            if !key.eq_ignore_ascii_case("task") && !key.eq_ignore_ascii_case("resolves") {
                continue;
            }
            saw_task_trailer = true;
            let tokens: Vec<&str> = value
                .split(|ch: char| ch == ',' || ch.is_whitespace())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            if tokens.is_empty() {
                problems.push(format!("{sha}: empty `{key}:` trailer"));
                continue;
            }
            for tok in tokens {
                match validate_trailer_token(tok) {
                    Ok(short) => commit_ids.push(short),
                    Err(reason) => problems.push(format!("{sha}: {reason}")),
                }
            }
        }

        if !saw_task_trailer {
            problems.push(format!(
                "{sha} ({}): missing bottom `Task: t<N>` or `Resolves: t<N>` trailer",
                clean_line(&c.subject)
            ));
        }
        if let Some(want) = expected_short_id
            && commit_ids.iter().any(|id| id.eq_ignore_ascii_case(want))
        {
            matched_expected = true;
        }
    }

    if let Some(want) = expected_short_id
        && !matched_expected
    {
        problems.push(format!(
            "no outgoing commit references {want} in a bottom `Task:` / `Resolves:` trailer"
        ));
    }

    if problems.is_empty() {
        PreflightCheck::pass(
            NAME,
            format!(
                "all {} outgoing commit(s) carry valid bottom Task:/Resolves: short-id trailers",
                commits.len()
            ),
        )
    } else {
        PreflightCheck::fail(
            NAME,
            problems.join("; "),
            Some("amend/rebase commits so every commit ends with `Task: t<N>` (short id only, no host prefix)".to_string()),
        )
    }
}

/// Verifies that the task's head revision ref matches checkout `HEAD`.
pub fn check_head_ref_matches(detail: &TaskDetail, head_sha: &str) -> PreflightCheck {
    const NAME: &str = "task_head_ref";
    let item_source = detail.item.source.trim();
    let head_ref = detail
        .refs
        .iter()
        .find(|r| {
            r.is_head
                && (item_source.is_empty() || r.source.eq_ignore_ascii_case(item_source))
        })
        .or_else(|| detail.refs.iter().find(|r| r.is_head));

    match head_ref {
        None => PreflightCheck::fail(
            NAME,
            format!(
                "task {} has no head revision ref attached",
                detail.item.id
            ),
            Some(format!(
                "run `agent task update {} --source <source> --revision {}`",
                detail.item.id,
                short_sha(head_sha, 12)
            )),
        ),
        Some(r) if r.revision.eq_ignore_ascii_case(head_sha) => PreflightCheck::pass(
            NAME,
            format!(
                "task head ref matches HEAD ({})",
                short_sha(&r.revision, 12)
            ),
        ),
        Some(r) => PreflightCheck::fail(
            NAME,
            format!(
                "task head ref {} does not match checkout HEAD {}",
                short_sha(&r.revision, 12),
                short_sha(head_sha, 12)
            ),
            Some(format!(
                "run `agent task update {} --source {} --revision {}`",
                detail.item.id,
                if r.source.is_empty() {
                    "<source>"
                } else {
                    r.source.as_str()
                },
                short_sha(head_sha, 12)
            )),
        ),
    }
}

/// Verifies that a passing check badge (`check_rev`) exists at `HEAD`.
pub fn check_badge_at_head(item: &TaskItem, head_sha: &str) -> PreflightCheck {
    const NAME: &str = "check_badge";
    let check_rev = item.check_rev.trim();
    if check_rev.is_empty() {
        return PreflightCheck::fail(
            NAME,
            format!("task {} has no passing check badge", item.id),
            Some(format!(
                "run `agent run --task {} --dir <DIR> <check-script>`",
                item.id
            )),
        );
    }
    if check_rev.eq_ignore_ascii_case(head_sha) {
        PreflightCheck::pass(
            NAME,
            format!("passing check badge verified at HEAD ({})", short_sha(check_rev, 12)),
        )
    } else {
        PreflightCheck::fail(
            NAME,
            format!(
                "check badge is stale: passed at {}, but HEAD is {}",
                short_sha(check_rev, 12),
                short_sha(head_sha, 12)
            ),
            Some(format!(
                "re-run `agent run --task {} --dir <DIR> <check-script>` at HEAD",
                item.id
            )),
        )
    }
}

/// Evaluates whether one standing checkout is clean and ff-only synced with `origin/main`.
pub fn evaluate_standing_checkout(
    label: &str,
    dirty_count: usize,
    ahead: usize,
    behind: usize,
    error: Option<&str>,
) -> PreflightCheck {
    let name = format!("standing_checkout:{label}");
    if let Some(err) = error {
        return PreflightCheck::fail(name, format!("could not inspect checkout: {err}"), None);
    }
    let mut issues = Vec::new();
    if dirty_count > 0 {
        issues.push(format!("{dirty_count} dirty file(s)"));
    }
    if ahead > 0 {
        issues.push(format!(
            "{ahead} unpushed/diverged commit(s) ahead of origin/main (not ff-only)"
        ));
    }
    if behind > 0 {
        issues.push(format!("{behind} commit(s) behind origin/main"));
    }
    if issues.is_empty() {
        PreflightCheck::pass(name, "clean and ff-only synced with origin/main")
    } else {
        PreflightCheck::fail(
            name,
            issues.join("; "),
            Some("ensure the standing checkout is clean and run `git pull --ff-only`".to_string()),
        )
    }
}

/// Evaluates `agent config check` health for `--post-land`.
pub fn evaluate_config_check(path: &str, exists: bool, warnings: &[String]) -> PreflightCheck {
    const NAME: &str = "config_check";
    if !exists {
        return PreflightCheck::fail(
            NAME,
            format!("config.json not found at {path}"),
            Some("run `agent config check` to diagnose host configuration".to_string()),
        );
    }
    if !warnings.is_empty() {
        return PreflightCheck::fail(
            NAME,
            format!(
                "config.json at {path} has {} warning(s): {}",
                warnings.len(),
                warnings.join("; ")
            ),
            Some("fix config warnings and re-run `agent config check`".to_string()),
        );
    }
    PreflightCheck::pass(NAME, format!("config.json clean ({path})"))
}

/// Evaluates that zero uncleaned landed artifacts remain for `--post-land`.
pub fn evaluate_uncleaned_artifacts(artifacts: &[TaskArtifact]) -> PreflightCheck {
    const NAME: &str = "uncleaned_landed_artifacts";
    if artifacts.is_empty() {
        return PreflightCheck::pass(NAME, "0 uncleaned landed artifacts");
    }
    let sample: Vec<String> = artifacts
        .iter()
        .take(5)
        .map(|a| format!("#{} {} {} ({})", a.id, a.kind.as_str(), a.ref_value, a.item_id))
        .collect();
    let more = if artifacts.len() > 5 {
        format!(" (+{} more)", artifacts.len() - 5)
    } else {
        String::new()
    };
    PreflightCheck::fail(
        NAME,
        format!(
            "{} uncleaned landed artifact(s): {}{more}",
            artifacts.len(),
            sample.join(", ")
        ),
        Some(
            "clean each artifact and run `agent task artifacts --mark-cleaned <ID>`".to_string(),
        ),
    )
}

/// Formats a [`PreflightReport`] into readable plain text.
pub fn format_preflight_text(r: &PreflightReport) -> String {
    let mut out = String::new();
    let verdict = if r.ok { "PASS" } else { "FAIL" };
    let task = r.task_id.as_deref().unwrap_or("-");
    let _ = writeln!(
        out,
        "Preflight [{}] ({}, task {task})",
        verdict,
        r.mode.as_str()
    );
    if let Some(ref dir) = r.dir {
        let head = r
            .head_sha
            .as_deref()
            .map(|s| short_sha(s, 12))
            .unwrap_or_else(|| "-".to_string());
        let pub_line = r.published_line.as_deref().unwrap_or("-");
        let pub_tip = r
            .published_tip
            .as_deref()
            .map(|s| short_sha(s, 12))
            .unwrap_or_else(|| "-".to_string());
        let _ = writeln!(
            out,
            "Checkout: {dir} (HEAD {head} vs {pub_line} {pub_tip})"
        );
    }
    for c in &r.checks {
        let _ = writeln!(out, "  [{:<4}] {:<28} {}", c.status.as_str(), c.name, c.detail);
        if let Some(ref rem) = c.remediation {
            let _ = writeln!(out, "         fix: {rem}");
        }
    }
    let _ = writeln!(out, "\n{}", r.push_scan_reminder);
    out
}

// ---------------------------------------------------------------------------
// CLI execution
// ---------------------------------------------------------------------------

pub fn run_preflight(ctx: &Ctx, args: &PreflightArgs) -> anyhow::Result<()> {
    let report = if args.post_land {
        run_post_land(ctx, args)?
    } else {
        run_pre_land(ctx, args)?
    };

    if args.json {
        ctx.print_json(&report)?;
    } else {
        ctx.write_out(&format_preflight_text(&report))?;
    }

    if !report.ok {
        return Err(anyhow::Error::new(ExitError::silent(
            1,
            anyhow::anyhow!("preflight failed ({} check(s))", report.failed_count()),
        )));
    }
    Ok(())
}

fn fetch_task_detail(ctx: &Ctx, store: &str, id: &str) -> anyhow::Result<TaskDetail> {
    match call_task_op(
        ctx,
        store,
        Some(id),
        TaskAction::Show { id: id.to_string() },
        None,
    )? {
        TaskReply::Detail(d) => Ok(d),
        other => anyhow::bail!("unexpected task show reply: {other:?}"),
    }
}

fn run_pre_land(ctx: &Ctx, args: &PreflightArgs) -> anyhow::Result<PreflightReport> {
    let id = args
        .args
        .first()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "<id> is required for pre-land preflight: agent task preflight <id> --dir <DIR>"
            )
        })?;

    let dir_arg = if !args.dir.trim().is_empty() {
        args.dir.trim().to_string()
    } else {
        task_source::caller_cwd(ctx)?.display().to_string()
    };
    let src = task_source::open_source_dir(&dir_arg)?;
    let root_display = src.root().display().to_string();
    let wt = src.worktree_state()?;
    let head_sha = wt.revision.clone();
    let published = src.published_default_line()?;
    let git = src.as_git().ok_or_else(|| anyhow::anyhow!("expected git source"))?;

    let mut checks = Vec::new();

    // 1. Clean working tree
    if !wt.has_local_changes {
        checks.push(PreflightCheck::pass("clean_tree", "working tree is clean"));
    } else {
        let dirty_count = git
            .status_porcelain()
            .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count())
            .unwrap_or(1);
        checks.push(PreflightCheck::fail(
            "clean_tree",
            format!("working tree has {dirty_count} dirty or untracked entry/entries"),
            Some("commit, stash, or discard local changes before landing".to_string()),
        ));
    }

    // 2. Rebased cleanly on origin/main
    let is_based_on_published = src.contains(&published.tip, &head_sha)?;
    let ahead = git.count_between(&published.tip, &head_sha)?;
    let behind = git.count_between(&head_sha, &published.tip)?;
    let range = src.range_commits(&published.tip, &head_sha, PREFLIGHT_COMMIT_CAP)?;
    if !is_based_on_published || behind > 0 {
        checks.push(PreflightCheck::fail(
            "rebased_on_origin_main",
            format!(
                "branch is behind {} ({}) by {behind} commit(s) ({ahead} ahead)",
                published.name,
                short_sha(&published.tip, 12)
            ),
            Some(format!("rebase onto {}", published.name)),
        ));
    } else if range.has_merges {
        checks.push(PreflightCheck::fail(
            "rebased_on_origin_main",
            format!(
                "{}..HEAD contains merge commit(s); expected linear rebased history",
                published.name
            ),
            Some(format!("rebase linearly onto {}", published.name)),
        ));
    } else if ahead == 0 {
        checks.push(PreflightCheck::fail(
            "rebased_on_origin_main",
            format!(
                "HEAD is at {} with 0 outgoing commits",
                published.name
            ),
            Some("commit your changes before running preflight".to_string()),
        ));
    } else {
        checks.push(PreflightCheck::pass(
            "rebased_on_origin_main",
            format!(
                "cleanly rebased on {} ({ahead} outgoing commit(s), 0 behind, 0 merges)",
                published.name
            ),
        ));
    }

    // 3. Outgoing commit trailers
    let commit_msgs = src.commit_messages(
        Some(&published.tip),
        &head_sha,
        None,
        PREFLIGHT_COMMIT_CAP,
    )?;
    let expected_short = extract_short_task_id(id);
    checks.push(check_outgoing_commit_trailers(
        &commit_msgs.commits,
        expected_short.as_deref(),
    ));

    // 4 & 5. Task head-ref matches HEAD + passing check badge at HEAD
    match fetch_task_detail(ctx, &args.store, id) {
        Ok(detail) => {
            checks.push(check_head_ref_matches(&detail, &head_sha));
            checks.push(check_badge_at_head(&detail.item, &head_sha));
        }
        Err(e) => {
            checks.push(PreflightCheck::fail(
                "task_store_lookup",
                format!("could not read task {id}: {e:#}"),
                Some("verify task id and task-store connectivity".to_string()),
            ));
        }
    }

    let ok = checks.iter().all(|c| c.status != CheckStatus::Fail);
    Ok(PreflightReport {
        mode: PreflightMode::PreLand,
        task_id: Some(id.to_string()),
        dir: Some(root_display),
        head_sha: Some(head_sha),
        published_line: Some(published.name),
        published_tip: Some(published.tip),
        ok,
        checks,
        push_scan_reminder: PUSH_SCAN_REMINDER.to_string(),
    })
}

fn run_post_land(ctx: &Ctx, args: &PreflightArgs) -> anyhow::Result<PreflightReport> {
    let task_id = args
        .args
        .first()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let mut checks = Vec::new();
    let mut task_source_name: Option<String> = None;

    if let Some(ref id) = task_id {
        match fetch_task_detail(ctx, &args.store, id) {
            Ok(detail) => {
                if !detail.item.source.trim().is_empty() {
                    task_source_name = Some(detail.item.source.trim().to_string());
                }
                if detail.item.state == TaskState::Done && !detail.item.landed_rev.is_empty() {
                    checks.push(PreflightCheck::pass(
                        "task_landed",
                        format!(
                            "task {} is done (landed at {})",
                            detail.item.id,
                            short_sha(&detail.item.landed_rev, 12)
                        ),
                    ));
                } else {
                    checks.push(PreflightCheck::fail(
                        "task_landed",
                        format!(
                            "task {} is {} (landed_rev={:?})",
                            detail.item.id,
                            detail.item.state.as_str(),
                            detail.item.landed_rev
                        ),
                        Some("run `agent task land-check` after landing".to_string()),
                    ));
                }
            }
            Err(e) => {
                checks.push(PreflightCheck::fail(
                    "task_landed",
                    format!("could not read task {id}: {e:#}"),
                    None,
                ));
            }
        }
    }

    // 1. Standing checkouts: --dir (if given) + registered source checkouts (scoped to task source if known).
    let mut checkout_dirs: Vec<PathBuf> = Vec::new();
    if !args.dir.trim().is_empty() {
        let p = PathBuf::from(args.dir.trim());
        checkout_dirs.push(p.clone());
        if let Ok(Some(primary)) = agent_source::worktree_of(&p) {
            checkout_dirs.push(primary);
        }
    }
    if let Ok(TaskReply::Config(cfg)) =
        call_task_op(ctx, &args.store, None, TaskAction::ConfigShow, None)
    {
        for (src_name, dir) in cfg.sources {
            if let Some(ref want) = task_source_name
                && !src_name.eq_ignore_ascii_case(want)
            {
                continue;
            }
            checkout_dirs.push(PathBuf::from(dir));
        }
    }
    if checkout_dirs.is_empty()
        && let Ok(cwd) = task_source::caller_cwd(ctx)
        && let Ok(Some(src)) = agent_source::open_if_present(&cwd)
    {
        checkout_dirs.push(src.root().to_path_buf());
    }

    let mut seen = BTreeSet::new();
    let mut first_dir: Option<String> = None;
    let mut first_head: Option<String> = None;
    let mut first_pub_line: Option<String> = None;
    let mut first_pub_tip: Option<String> = None;

    for dir in checkout_dirs {
        let canon = std::fs::canonicalize(&dir).unwrap_or(dir);
        if !seen.insert(canon.clone()) {
            continue;
        }
        let label = canon
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| canon.display().to_string());
        let (check, head, pub_line, pub_tip) = inspect_standing_checkout(&canon, &label);
        if first_dir.is_none() {
            first_dir = Some(canon.display().to_string());
            first_head = head;
            first_pub_line = pub_line;
            first_pub_tip = pub_tip;
        }
        checks.push(check);
    }

    if seen.is_empty() {
        checks.push(PreflightCheck::fail(
            "standing_checkouts",
            "no standing checkout found (pass --dir <DIR> or register source checkouts)",
            Some("pass `--dir <DIR>` pointing to the standing checkout".to_string()),
        ));
    }

    // 2. `agent config check`
    let (cfg_path, cfg_exists, cfg_warnings) = crate::cli::config::config_health(ctx);
    checks.push(evaluate_config_check(&cfg_path, cfg_exists, &cfg_warnings));

    // 3. Zero uncleaned landed artifacts
    let art_req = TaskArtifactsRequest {
        item_id: task_id.clone().unwrap_or_default(),
        landed: true,
        uncleaned: true,
        ..Default::default()
    };
    match call_task_artifacts(ctx, &args.store, art_req) {
        Ok(arts) => checks.push(evaluate_uncleaned_artifacts(&arts)),
        Err(e) => checks.push(PreflightCheck::fail(
            "uncleaned_landed_artifacts",
            format!("could not query landed artifacts: {e:#}"),
            None,
        )),
    }

    let ok = checks.iter().all(|c| c.status != CheckStatus::Fail);
    Ok(PreflightReport {
        mode: PreflightMode::PostLand,
        task_id,
        dir: first_dir,
        head_sha: first_head,
        published_line: first_pub_line,
        published_tip: first_pub_tip,
        ok,
        checks,
        push_scan_reminder: PUSH_SCAN_REMINDER.to_string(),
    })
}

fn inspect_standing_checkout(
    dir: &Path,
    label: &str,
) -> (PreflightCheck, Option<String>, Option<String>, Option<String>) {
    let git = match GitSource::open(dir) {
        Ok(g) => g,
        Err(e) => {
            return (
                evaluate_standing_checkout(label, 0, 0, 0, Some(&format!("{e:#}"))),
                None,
                None,
                None,
            );
        }
    };
    let head = match git.head() {
        Ok(Some(h)) => h,
        Ok(None) => {
            return (
                evaluate_standing_checkout(label, 0, 0, 0, Some("unborn HEAD")),
                None,
                None,
                None,
            );
        }
        Err(e) => {
            return (
                evaluate_standing_checkout(label, 0, 0, 0, Some(&format!("{e:#}"))),
                None,
                None,
                None,
            );
        }
    };
    let published = match git.published_default_line() {
        Ok(pl) => pl,
        Err(e) => {
            return (
                evaluate_standing_checkout(label, 0, 0, 0, Some(&format!("{e:#}"))),
                Some(head),
                None,
                None,
            );
        }
    };
    let dirty_count = git
        .status_porcelain()
        .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count())
        .unwrap_or(0);
    let ahead = git.count_between(&published.tip, &head).unwrap_or(0);
    let behind = git.count_between(&head, &published.tip).unwrap_or(0);

    let check = evaluate_standing_checkout(label, dirty_count, ahead, behind, None);
    (check, Some(head), Some(published.name), Some(published.tip))
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_bus::{TaskArtifactKind, TaskCreateRequest, TaskRecordCheckRequest, TaskRefInput, TaskUpdateRequest};
    use crate::cli::testenv::TestEnv;

    fn run_git(dir: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_AUTHOR_NAME", "tester")
            .env("GIT_AUTHOR_EMAIL", "noreply@example.invalid")
            .env("GIT_COMMITTER_NAME", "tester")
            .env("GIT_COMMITTER_EMAIL", "noreply@example.invalid")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    #[test]
    fn trailer_validator_accepts_short_ids_and_rejects_host_prefixes() {
        assert_eq!(validate_trailer_token("t650"), Ok("t650".to_string()));
        assert_eq!(validate_trailer_token("t1"), Ok("t1".to_string()));
        let err = validate_trailer_token("workbox-t650").unwrap_err();
        assert!(
            err.contains("host-prefixed") && err.contains("t650"),
            "unexpected error: {err}"
        );
        assert!(validate_trailer_token("t0").is_err());
        assert!(validate_trailer_token("not-an-id").is_err());
    }

    #[test]
    fn outgoing_trailer_check_rejects_missing_or_host_prefixed_trailers() {
        let good = CommitMessage {
            id: "1111111111111111111111111111111111111111".into(),
            subject: "feat: add preflight".into(),
            body: String::new(),
            trailers: vec![("Task".into(), "t650".into())],
        };
        assert_eq!(
            check_outgoing_commit_trailers(std::slice::from_ref(&good), Some("t650")).status,
            CheckStatus::Pass
        );

        let host_prefixed = CommitMessage {
            id: "2222222222222222222222222222222222222222".into(),
            subject: "feat: leak host".into(),
            body: String::new(),
            trailers: vec![("Task".into(), "hub-t650".into())],
        };
        let res = check_outgoing_commit_trailers(&[host_prefixed], Some("t650"));
        assert_eq!(res.status, CheckStatus::Fail);
        assert!(res.detail.contains("host-prefixed"), "{}", res.detail);

        let missing = CommitMessage {
            id: "3333333333333333333333333333333333333333".into(),
            subject: "fix: forgot trailer".into(),
            body: "Task: t650\nmore prose after so not a bottom trailer".into(),
            trailers: Vec::new(),
        };
        assert_eq!(
            check_outgoing_commit_trailers(&[good, missing], Some("t650")).status,
            CheckStatus::Fail
        );
    }

    fn store_env() -> TestEnv {
        let mut env = TestEnv::new();
        env.change_cfg(|c| c.host = "hub".into());
        env.ctx.set_termd(std::sync::Arc::new(crate::cli::testenv::NoTerm));
        env.ctx.set_caller_chain(|| Ok(Vec::new()));
        env.no_bus();
        std::fs::create_dir_all(env.ctx.cfg().bus_dir()).unwrap();
        crate::cli::bus_identity::save_bus_settings(
            &env.ctx,
            &crate::cli::bus_identity::BusSettings {
                listen: "127.0.0.1:7422".into(),
                remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
                task_store: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
        env
    }

    #[test]
    fn pre_land_preflight_passes_green_task_and_fails_on_dirty_or_stale_check() {
        let mut env = store_env();
        env.change_cfg(|c| {
            c.tasks.checks.insert(
                "demo".into(),
                agent_base::config::TaskCheckConfig::by_name("demo-check"),
            );
        });

        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&bare).unwrap();
        run_git(&bare, &["init", "--bare", "-b", "main"]);
        std::fs::create_dir_all(&work).unwrap();
        run_git(&work, &["init", "-b", "main"]);
        run_git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
        std::fs::write(work.join("a.txt"), "base\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "base"]);
        run_git(&work, &["push", "-u", "origin", "main"]);
        run_git(&work, &["remote", "set-head", "origin", "main"]);

        // Create task on local store host.
        let TaskReply::Item(created) = call_task_op(
            &env.ctx,
            "",
            None,
            TaskAction::Create(TaskCreateRequest {
                title: "Preflight test task".into(),
                source: "demo".into(),
                ..Default::default()
            }),
            None,
        )
        .unwrap() else {
            panic!("expected Item reply");
        };
        let short_id = extract_short_task_id(&created.id).unwrap();

        // Outgoing commit on feature branch with proper bottom trailer.
        run_git(&work, &["checkout", "-b", "feat"]);
        std::fs::write(work.join("b.txt"), "feature\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(
            &work,
            &["commit", "-m", &format!("feat: work\n\nTask: {short_id}")],
        );
        let head = run_git(&work, &["rev-parse", "HEAD"]);

        // Attach head ref to task.
        let _ = call_task_op(
            &env.ctx,
            "",
            Some(&created.id),
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "demo".into(),
                    line: "feat".into(),
                    revision: head.clone(),
                    subject: "feat: work".into(),
                    published: false,
                    source_url: agent_source::normalize_remote(bare.to_str().unwrap()),
                }),
                ..Default::default()
            })),
            None,
        )
        .unwrap();

        // Stamp passing check badge at HEAD.
        let TaskReply::CheckRecorded(check_rep) = call_task_op(
            &env.ctx,
            "",
            Some(&created.id),
            TaskAction::RecordCheck(TaskRecordCheckRequest {
                item_id: created.id.clone(),
                job_id: 1,
                script: "demo-check".into(),
                promoted_script: "demo-check".into(),
                sha256: "ab".repeat(32),
                cwd: work.display().to_string(),
                source_dir: work.display().to_string(),
                source: "demo".into(),
                revision: head.clone(),
                local_changes: 0,
                exit_code: Some(0),
                not_run: false,
                batch_children: Vec::new(),
                expected_version: None,
            }),
            None,
        )
        .unwrap() else {
            panic!("expected CheckRecorded reply");
        };
        assert!(check_rep.passed, "check did not pass: {}", check_rep.reason);

        let args = PreflightArgs {
            dir: work.display().to_string(),
            post_land: false,
            store: String::new(),
            json: true,
            args: vec![created.id.clone()],
        };
        let report = run_pre_land(&env.ctx, &args).unwrap();
        assert!(report.ok, "expected green preflight: {report:#?}");
        assert!(report.push_scan_reminder.contains("push-scan"));

        let json = serde_json::to_string(&report).unwrap();
        let back: PreflightReport = serde_json::from_str(&json).unwrap();
        assert_eq!(report, back);

        // Dirty tree must fail clean_tree check.
        std::fs::write(work.join("untracked.tmp"), "dirty").unwrap();
        let dirty_report = run_pre_land(&env.ctx, &args).unwrap();
        assert!(!dirty_report.ok);
        assert!(
            dirty_report
                .checks
                .iter()
                .any(|c| c.name == "clean_tree" && c.status == CheckStatus::Fail)
        );
        std::fs::remove_file(work.join("untracked.tmp")).unwrap();

        // Committing a new commit with a host-prefixed trailer fails BOTH commit_trailers
        // and check_badge (stale check) + task_head_ref (HEAD moved).
        std::fs::write(work.join("c.txt"), "more\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(
            &work,
            &["commit", "-m", &format!("fix: leak\n\nTask: hub-{short_id}")],
        );
        let stale_report = run_pre_land(&env.ctx, &args).unwrap();
        assert!(!stale_report.ok);
        assert!(stale_report.checks.iter().any(|c| {
            c.name == "commit_trailers"
                && c.status == CheckStatus::Fail
                && c.detail.contains("host-prefixed")
        }));
        assert!(
            stale_report
                .checks
                .iter()
                .any(|c| c.name == "task_head_ref" && c.status == CheckStatus::Fail)
        );
        assert!(
            stale_report
                .checks
                .iter()
                .any(|c| c.name == "check_badge" && c.status == CheckStatus::Fail)
        );
    }

    #[test]
    fn post_land_evaluators_pin_standing_checkout_config_and_artifacts() {
        assert_eq!(
            evaluate_standing_checkout("demo", 0, 0, 0, None).status,
            CheckStatus::Pass
        );
        assert_eq!(
            evaluate_standing_checkout("demo", 0, 0, 2, None).status,
            CheckStatus::Fail
        );
        assert_eq!(
            evaluate_standing_checkout("demo", 1, 0, 0, None).status,
            CheckStatus::Fail
        );
        assert_eq!(
            evaluate_config_check("/cfg/config.json", true, &[]).status,
            CheckStatus::Pass
        );
        assert_eq!(
            evaluate_config_check("/cfg/config.json", false, &[]).status,
            CheckStatus::Fail
        );
        assert_eq!(
            evaluate_uncleaned_artifacts(&[]).status,
            CheckStatus::Pass
        );
        let uncleaned = vec![TaskArtifact {
            id: 7,
            item_id: "hub-t1".into(),
            kind: TaskArtifactKind::Checkout,
            host: "hub".into(),
            ref_value: "/tmp/wt".into(),
            ..Default::default()
        }];
        assert_eq!(
            evaluate_uncleaned_artifacts(&uncleaned).status,
            CheckStatus::Fail
        );
    }

    #[test]
    fn post_land_preflight_end_to_end_checks_checkout_config_and_artifacts() {
        let mut env = store_env();

        // Write a clean config.json matching TestEnv's data dir so config check passes.
        let cfg_path = agent_base::config::data_dir_config_path(&env.ctx.data_dir());
        std::fs::write(&cfg_path, "{}\n").unwrap();
        env.ctx.config_meta.exists = true;
        env.ctx.config_meta.path = cfg_path;
        env.ctx.config_meta.unknown_keys.clear();

        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("origin.git");
        let work = tmp.path().join("standing");
        std::fs::create_dir_all(&bare).unwrap();
        run_git(&bare, &["init", "--bare", "-b", "main"]);
        std::fs::create_dir_all(&work).unwrap();
        run_git(&work, &["init", "-b", "main"]);
        run_git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
        std::fs::write(work.join("README.md"), "synced\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "initial"]);
        run_git(&work, &["push", "-u", "origin", "main"]);
        run_git(&work, &["remote", "set-head", "origin", "main"]);

        let args = PreflightArgs {
            dir: work.display().to_string(),
            post_land: true,
            store: String::new(),
            json: true,
            args: Vec::new(),
        };
        let clean = run_post_land(&env.ctx, &args).unwrap();
        assert!(clean.ok, "expected clean post-land preflight: {clean:#?}");

        // Create a local unpushed commit on the standing checkout -> fails ff-only check.
        std::fs::write(work.join("local.txt"), "ahead\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "unpushed"]);
        let ahead = run_post_land(&env.ctx, &args).unwrap();
        assert!(!ahead.ok);
        assert!(ahead.checks.iter().any(|c| {
            c.name.starts_with("standing_checkout:")
                && c.status == CheckStatus::Fail
                && c.detail.contains("ff-only")
        }));
    }
}
