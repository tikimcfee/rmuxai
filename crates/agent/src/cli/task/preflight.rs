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

fn is_short_task_id_ci(tok: &str) -> bool {
    tok.strip_prefix(['t', 'T']).is_some_and(|digits| {
        !digits.is_empty()
            && digits.len() <= 7
            && !digits.starts_with('0')
            && digits.bytes().all(|b| b.is_ascii_digit())
    })
}

/// English and technical prefixes that legitimately precede `-t<N>` in prose
/// (e.g. `post-t650 cleanup`, `pre-t650 state`, `non-t12 path`, `flan-t5`, `x86-t1`).
/// Rejected anyway inside trailer lines (`Task:`/`Resolves:`/`Fixes:`/`Closes:`/`Refs:`),
/// `task=` assignments, or whenever a prefix matches a runtime-configured hostname.
const ALLOWED_NON_HOST_PREFIXES: &[&str] = &[
    "pre", "post", "non", "sub", "un", "re", "mid", "co", "anti", "ex", "pro", "de", "x86", "arm",
    "flan", "gpt", "utf", "sha", "md", "crc", "iso", "rfc", "http", "tls", "ssh", "api", "sdk",
    "cli", "v0", "v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8", "v9",
];

const STRICT_TRAILER_KEYS: &[&str] = &["task", "resolves", "fixes", "closes", "refs"];

/// Validates a single token inside a commit's `Task:` or `Resolves:` trailer.
///
/// Accepts strictly short IDs (`t<N>`) and explicitly rejects host-prefixed IDs
/// (`<host>-t<N>`, case-insensitive) so private hostnames never leak into public
/// repo history.
pub fn validate_trailer_token(tok: &str) -> Result<String, String> {
    let tok = tok.trim();
    if is_short_task_id(tok) {
        return Ok(tok.to_string());
    }
    let lower = tok.to_ascii_lowercase();
    if let Some((host, num)) = lower.rsplit_once("-t")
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

/// Splits `s` into maximal runs of `[A-Za-z0-9_-]`.
fn split_ident_runs(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len()
            && !(bytes[i].is_ascii_alphanumeric() || bytes[i] == b'-' || bytes[i] == b'_')
        {
            i += 1;
        }
        let start = i;
        while i < bytes.len()
            && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'-' || bytes[i] == b'_')
        {
            i += 1;
        }
        if start < i {
            out.push(&s[start..i]);
        }
    }
    out
}

fn scan_candidate_token(
    tok: &str,
    known_hosts: &[String],
    strict_context: bool,
    found: &mut Vec<String>,
) {
    let tok = tok.trim_matches('-');
    if tok.is_empty() {
        return;
    }
    let segs: Vec<&str> = tok.split('-').collect();
    if segs.len() < 2 {
        return;
    }
    for i in 1..segs.len() {
        if !is_short_task_id_ci(segs[i]) {
            continue;
        }
        let prefix = segs[..i].join("-");
        if prefix.is_empty()
            || is_short_task_id_ci(&prefix)
            || !prefix
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphanumeric())
            || !prefix.bytes().any(|b| b.is_ascii_alphabetic())
        {
            continue;
        }
        let prefix_low = prefix.to_ascii_lowercase();
        let is_known_host = known_hosts
            .iter()
            .any(|h| !h.is_empty() && h.eq_ignore_ascii_case(&prefix));
        let is_allowlisted = ALLOWED_NON_HOST_PREFIXES.contains(&prefix_low.as_str());
        if strict_context || is_known_host || !is_allowlisted {
            let hit = format!("{prefix}-{}", segs[i]);
            if !found.iter().any(|x| x.eq_ignore_ascii_case(&hit)) {
                found.push(hit);
            }
            break;
        }
    }
}

/// Scans `text` for host-prefixed task IDs (`<host>-t<N>`) outside URLs, file
/// paths, emails, CLI flags, and short-ID ranges (`t10-t12`), honoring both
/// runtime-known hostnames and strict trailer / `task=` assignment context while
/// permitting honest English/technical prefixes (`post-t650`, `pre-t650`,
/// `non-t12`, `flan-t5`, `x86-t1`) in prose.
pub fn find_host_prefixed_ids_in_text_with_hosts(
    text: &str,
    known_hosts: &[String],
    strict_trailer_context: bool,
) -> Vec<String> {
    let mut found = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim_start();
        let (line_strict, scan_part) = if strict_trailer_context {
            (true, trimmed)
        } else if let Some((head, rest)) = trimmed.split_once(':') {
            let key = head.trim().to_ascii_lowercase();
            if STRICT_TRAILER_KEYS.contains(&key.as_str()) {
                (true, rest)
            } else {
                (false, trimmed)
            }
        } else {
            (false, trimmed)
        };

        for raw in scan_part.split_whitespace() {
            if raw.contains("://") || raw.contains('/') || raw.contains('@') {
                continue;
            }
            // Skip CLI flags such as `--foo-t1` or `-t1` (even when backticked/quoted).
            let stripped_delim =
                raw.trim_matches(|c: char| matches!(c, '`' | '"' | '\'' | '(' | '[' | '{'));
            if stripped_delim.starts_with("--") {
                continue;
            }

            // Detect `task=<rhs>` assignment context (case-insensitive) inside this word.
            let lower_raw = raw.to_ascii_lowercase();
            if let Some(pos) = lower_raw.find("task=") {
                let rhs = &raw[pos + 5..];
                for tok in split_ident_runs(rhs) {
                    if !tok.starts_with("--") {
                        scan_candidate_token(tok, known_hosts, true, &mut found);
                    }
                }
                continue;
            }

            // Strip possessive `'s` / `'S` via non-ident boundary splitting (so `hub-t9's` -> `hub-t9`).
            for tok in split_ident_runs(raw) {
                if tok.starts_with("--") {
                    continue;
                }
                scan_candidate_token(tok, known_hosts, line_strict, &mut found);
            }
        }
    }
    found
}

/// Convenience wrapper over [`find_host_prefixed_ids_in_text_with_hosts`] with no
/// runtime hostname list and default (non-trailer) context.
#[cfg(test)]
pub fn find_host_prefixed_ids_in_text(text: &str) -> Vec<String> {
    find_host_prefixed_ids_in_text_with_hosts(text, &[], false)
}

/// Verifies that every outgoing commit carries a bottom `Task: t<N>` / `Resolves: t<N>`
/// trailer with short IDs only, that no commit subject, body, or other trailer leaks
/// a host-prefixed `<host>-t<N>` ID, that the commit listing was not truncated by
/// the inspection cap, and that when `expected_short_id` is given, at least one
/// outgoing commit references it.
#[cfg(test)]
pub fn check_outgoing_commit_trailers(
    commits: &[CommitMessage],
    expected_short_id: Option<&str>,
    exceeded_cap: bool,
) -> PreflightCheck {
    check_outgoing_commit_trailers_with_hosts(commits, expected_short_id, exceeded_cap, &[])
}

/// Like [`check_outgoing_commit_trailers`], also matching `known_hosts` (runtime
/// local + configured trusted peer hostnames) even if a hostname collides with an
/// allowlisted prefix.
pub fn check_outgoing_commit_trailers_with_hosts(
    commits: &[CommitMessage],
    expected_short_id: Option<&str>,
    exceeded_cap: bool,
    known_hosts: &[String],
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

    if exceeded_cap {
        problems.push(format!(
            "outgoing commit inspection hit cap ({} commits inspected); remaining commits were not verified",
            commits.len()
        ));
    }

    for c in commits {
        let sha = short_sha(&c.id, 10);
        let mut commit_ids = Vec::new();
        let mut saw_task_trailer = false;

        for hit in find_host_prefixed_ids_in_text_with_hosts(&c.subject, known_hosts, false) {
            problems.push(format!(
                "{sha}: host-prefixed task id {hit:?} in commit subject is forbidden in public repo history"
            ));
        }
        for hit in find_host_prefixed_ids_in_text_with_hosts(&c.body, known_hosts, false) {
            problems.push(format!(
                "{sha}: host-prefixed task id {hit:?} in commit body is forbidden in public repo history"
            ));
        }

        for (key, value) in &c.trailers {
            if !key.eq_ignore_ascii_case("task") && !key.eq_ignore_ascii_case("resolves") {
                for hit in find_host_prefixed_ids_in_text_with_hosts(value, known_hosts, true) {
                    problems.push(format!(
                        "{sha}: host-prefixed task id {hit:?} in `{key}:` trailer is forbidden in public repo history"
                    ));
                }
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
            Some("amend/rebase commits so every commit ends with `Task: t<N>` and contains no host-prefixed task IDs".to_string()),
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

/// Observed local git state of one standing checkout for [`evaluate_standing_checkout`].
#[derive(Debug, Clone, Copy, Default)]
pub struct StandingCheckoutStatus<'a> {
    pub label: &'a str,
    pub dirty_count: usize,
    pub ahead: usize,
    pub behind: usize,
    pub published_line: &'a str,
    pub published_tip: Option<&'a str>,
    pub published_age: Option<&'a str>,
    pub error: Option<&'a str>,
}

/// Formats a commit age relative to `now_unix_secs` for local ref transparency.
fn format_ref_age(commit_unix_secs: i64, now_unix_secs: i64) -> String {
    let delta = now_unix_secs.saturating_sub(commit_unix_secs);
    if delta < 60 {
        format!("{delta}s old")
    } else if delta < 3600 {
        format!("{}m old", delta / 60)
    } else if delta < 86_400 {
        format!("{}h old", delta / 3600)
    } else {
        format!("{}d old", delta / 86_400)
    }
}

/// Evaluates whether one standing checkout is clean and ff-only synced with its
/// local remote-tracking ref (`origin/main`).
///
/// Explicitly states that comparison is against the local tracking ref (read-only,
/// no network fetch) along with the tip SHA and commit age when available.
pub fn evaluate_standing_checkout(s: StandingCheckoutStatus<'_>) -> PreflightCheck {
    let name = format!("standing_checkout:{}", s.label);
    if let Some(err) = s.error {
        return PreflightCheck::fail(name, format!("could not inspect checkout: {err}"), None);
    }
    let line = if s.published_line.is_empty() {
        "origin/main"
    } else {
        s.published_line
    };
    let ref_ctx = match (s.published_tip.map(|t| short_sha(t, 12)), s.published_age) {
        (Some(tip), Some(age)) => format!("local {line} ({tip}, ref age {age}; read-only, no fetch)"),
        (Some(tip), None) => format!("local {line} ({tip}; read-only, no fetch)"),
        (None, _) => format!("local {line} (read-only, no fetch)"),
    };
    let mut issues = Vec::new();
    if s.dirty_count > 0 {
        issues.push(format!("{} dirty file(s)", s.dirty_count));
    }
    if s.ahead > 0 {
        issues.push(format!(
            "{} unpushed/diverged commit(s) ahead of {ref_ctx} (not ff-only)",
            s.ahead
        ));
    }
    if s.behind > 0 {
        issues.push(format!("{} commit(s) behind {ref_ctx}", s.behind));
    }
    if issues.is_empty() {
        PreflightCheck::pass(name, format!("clean and ff-only synced with {ref_ctx}"))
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
    let published = match src.published_default_line() {
        Ok(pl) => pl,
        Err(e) => {
            return Ok(PreflightReport {
                mode: PreflightMode::PreLand,
                task_id: Some(id.to_string()),
                dir: Some(root_display),
                head_sha: Some(head_sha),
                published_line: None,
                published_tip: None,
                ok: false,
                checks: vec![PreflightCheck::fail(
                    "published_line",
                    format!("could not resolve published default line (origin/main): {e:#}"),
                    Some("ensure `origin` remote and `origin/main` exist locally (`git fetch origin`)".to_string()),
                )],
                push_scan_reminder: PUSH_SCAN_REMINDER.to_string(),
            });
        }
    };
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
    } else if range.exceeded_cap {
        checks.push(PreflightCheck::fail(
            "rebased_on_origin_main",
            format!(
                "{}..HEAD exceeds the {PREFLIGHT_COMMIT_CAP}-commit inspection cap ({ahead} outgoing commits); merge-commit check incomplete",
                published.name
            ),
            Some("squash or inspect commits manually before landing".to_string()),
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
    let mut known_hosts = crate::cli::remote::trusted_hosts(ctx);
    let local_host = ctx.cfg().host.trim();
    if !local_host.is_empty() {
        known_hosts.push(local_host.to_string());
    }
    checks.push(check_outgoing_commit_trailers_with_hosts(
        &commit_msgs.commits,
        expected_short.as_deref(),
        commit_msgs.exceeded_cap || range.exceeded_cap,
        &known_hosts,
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
    let mut task_landed_rev: Option<String> = None;

    if let Some(ref id) = task_id {
        match fetch_task_detail(ctx, &args.store, id) {
            Ok(detail) => {
                if !detail.item.source.trim().is_empty() {
                    task_source_name = Some(detail.item.source.trim().to_string());
                } else if let Some(ref_src) = detail
                    .refs
                    .iter()
                    .find(|r| r.is_head && !r.source.trim().is_empty())
                    .or_else(|| detail.refs.iter().find(|r| !r.source.trim().is_empty()))
                {
                    task_source_name = Some(ref_src.source.trim().to_string());
                }
                if detail.item.state == TaskState::Done && !detail.item.landed_rev.is_empty() {
                    task_landed_rev = Some(detail.item.landed_rev.clone());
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
    let mut checkout_dirs: Vec<(PathBuf, bool)> = Vec::new();
    let check_landed = task_landed_rev.is_some();
    let explicit_dir = !args.dir.trim().is_empty();
    if explicit_dir {
        let p = PathBuf::from(args.dir.trim());
        checkout_dirs.push((p.clone(), check_landed));
        if let Ok(Some(primary)) = agent_source::worktree_of(&p) {
            checkout_dirs.push((primary, check_landed));
        }
    }
    if let Ok(TaskReply::Config(cfg)) =
        call_task_op(ctx, &args.store, None, TaskAction::ConfigShow, None)
    {
        let matching_sources: Vec<(String, String)> = cfg
            .sources
            .into_iter()
            .filter(|(src_name, _)| {
                task_source_name
                    .as_deref()
                    .is_none_or(|want| src_name.eq_ignore_ascii_case(want))
            })
            .collect();
        let single_registered_target =
            !explicit_dir && task_source_name.is_none() && matching_sources.len() == 1;
        for (_, dir) in matching_sources {
            let verify_here =
                check_landed && (task_source_name.is_some() || single_registered_target);
            checkout_dirs.push((PathBuf::from(dir), verify_here));
        }
    }
    if checkout_dirs.is_empty()
        && let Ok(cwd) = task_source::caller_cwd(ctx)
        && let Ok(Some(src)) = agent_source::open_if_present(&cwd)
    {
        checkout_dirs.push((src.root().to_path_buf(), check_landed));
    }

    let mut seen = BTreeSet::new();
    let mut first_dir: Option<String> = None;
    let mut first_head: Option<String> = None;
    let mut first_pub_line: Option<String> = None;
    let mut first_pub_tip: Option<String> = None;
    let mut any_verified_landed_rev = false;
    let mut inspected_for_landed: Vec<(PathBuf, String, Option<String>, Option<String>)> =
        Vec::new();

    for (dir, verify_landed) in checkout_dirs {
        let canon = std::fs::canonicalize(&dir).unwrap_or(dir);
        if !seen.insert(canon.clone()) {
            continue;
        }
        let label = canon
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| canon.display().to_string());
        let expected_rev = if verify_landed {
            any_verified_landed_rev = true;
            task_landed_rev.as_deref()
        } else {
            None
        };
        let (check, head, pub_line, pub_tip) =
            inspect_standing_checkout(&canon, &label, expected_rev);
        if first_dir.is_none() {
            first_dir = Some(canon.display().to_string());
            first_head = head;
            first_pub_line = pub_line.clone();
            first_pub_tip = pub_tip.clone();
        }
        inspected_for_landed.push((canon, label, pub_line, pub_tip));
        checks.push(check);
    }

    // When `<id>` has a `landed_rev` and `task.source` is unset across multiple
    // registered checkouts (and `--dir` wasn't passed), verify that at least one
    // inspected checkout's local published line contains `landed_rev`.
    if let Some(ref landed) = task_landed_rev
        && !any_verified_landed_rev
        && !inspected_for_landed.is_empty()
    {
        let mut contained_in: Option<(String, String)> = None;
        let mut check_errors: Vec<String> = Vec::new();
        for (canon, label, pub_line, pub_tip) in &inspected_for_landed {
            let Some(tip) = pub_tip.as_deref() else {
                continue;
            };
            match GitSource::open(canon).and_then(|g| g.contains(landed, tip)) {
                Ok(true) => {
                    contained_in = Some((
                        label.clone(),
                        pub_line
                            .clone()
                            .unwrap_or_else(|| "origin/main".to_string()),
                    ));
                    break;
                }
                Ok(false) => {}
                Err(e) => check_errors.push(format!("{label}: {e:#}")),
            }
        }
        if let Some((label, pub_line)) = contained_in {
            checks.push(PreflightCheck::pass(
                "landed_rev_containment",
                format!(
                    "landed_rev {} is contained in standing checkout {label} ({pub_line})",
                    short_sha(landed, 12)
                ),
            ));
        } else {
            let err_suffix = if check_errors.is_empty() {
                String::new()
            } else {
                format!(" (errors: {})", check_errors.join("; "))
            };
            checks.push(PreflightCheck::fail(
                "landed_rev_containment",
                format!(
                    "landed_rev {} is not contained in any inspected standing checkout's local published line{err_suffix}",
                    short_sha(landed, 12)
                ),
                Some("pass `--dir <DIR>` or run `git fetch origin && git pull --ff-only` in the target repo".to_string()),
            ));
        }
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

fn rev_commit_age(dir: &Path, git: &GitSource, head: &str, rev: &str) -> Option<String> {
    let ts = if rev.eq_ignore_ascii_case(head) {
        git.head_timestamp().ok().flatten()?
    } else {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["log", "-1", "--format=%ct", "--end-of-options", rev, "--"])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        String::from_utf8_lossy(&out.stdout)
            .trim()
            .parse::<i64>()
            .ok()?
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs() as i64;
    Some(format_ref_age(ts, now))
}

fn inspect_standing_checkout(
    dir: &Path,
    label: &str,
    expected_landed_rev: Option<&str>,
) -> (PreflightCheck, Option<String>, Option<String>, Option<String>) {
    let git = match GitSource::open(dir) {
        Ok(g) => g,
        Err(e) => {
            let msg = format!("{e:#}");
            return (
                evaluate_standing_checkout(StandingCheckoutStatus {
                    label,
                    error: Some(&msg),
                    ..Default::default()
                }),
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
                evaluate_standing_checkout(StandingCheckoutStatus {
                    label,
                    error: Some("unborn HEAD"),
                    ..Default::default()
                }),
                None,
                None,
                None,
            );
        }
        Err(e) => {
            let msg = format!("{e:#}");
            return (
                evaluate_standing_checkout(StandingCheckoutStatus {
                    label,
                    error: Some(&msg),
                    ..Default::default()
                }),
                None,
                None,
                None,
            );
        }
    };
    let published = match git.published_default_line() {
        Ok(pl) => pl,
        Err(e) => {
            let msg = format!("{e:#}");
            return (
                evaluate_standing_checkout(StandingCheckoutStatus {
                    label,
                    error: Some(&msg),
                    ..Default::default()
                }),
                Some(head),
                None,
                None,
            );
        }
    };
    let age = rev_commit_age(dir, &git, &head, &published.tip);
    let dirty_count = match git.status_porcelain() {
        Ok(s) => s.lines().filter(|l| !l.trim().is_empty()).count(),
        Err(e) => {
            let msg = format!("git status failed: {e:#}");
            return (
                evaluate_standing_checkout(StandingCheckoutStatus {
                    label,
                    published_line: &published.name,
                    published_tip: Some(&published.tip),
                    published_age: age.as_deref(),
                    error: Some(&msg),
                    ..Default::default()
                }),
                Some(head),
                Some(published.name),
                Some(published.tip),
            );
        }
    };
    let ahead = match git.count_between(&published.tip, &head) {
        Ok(n) => n,
        Err(e) => {
            let msg = format!("git rev-list ahead count failed: {e:#}");
            return (
                evaluate_standing_checkout(StandingCheckoutStatus {
                    label,
                    dirty_count,
                    published_line: &published.name,
                    published_tip: Some(&published.tip),
                    published_age: age.as_deref(),
                    error: Some(&msg),
                    ..Default::default()
                }),
                Some(head),
                Some(published.name),
                Some(published.tip),
            );
        }
    };
    let behind = match git.count_between(&head, &published.tip) {
        Ok(n) => n,
        Err(e) => {
            let msg = format!("git rev-list behind count failed: {e:#}");
            return (
                evaluate_standing_checkout(StandingCheckoutStatus {
                    label,
                    dirty_count,
                    ahead,
                    published_line: &published.name,
                    published_tip: Some(&published.tip),
                    published_age: age.as_deref(),
                    error: Some(&msg),
                    ..Default::default()
                }),
                Some(head),
                Some(published.name),
                Some(published.tip),
            );
        }
    };

    if let Some(landed) = expected_landed_rev {
        match git.contains(landed, &published.tip) {
            Ok(true) => {}
            Ok(false) => {
                return (
                    PreflightCheck::fail(
                        format!("standing_checkout:{label}"),
                        format!(
                            "landed_rev {} is not contained in local {} ({})",
                            short_sha(landed, 12),
                            published.name,
                            short_sha(&published.tip, 12)
                        ),
                        Some("run `git fetch origin` and `git pull --ff-only`".to_string()),
                    ),
                    Some(head),
                    Some(published.name),
                    Some(published.tip),
                );
            }
            Err(e) => {
                let msg = format!(
                    "failed to verify landed_rev {} in local {}: {e:#}",
                    short_sha(landed, 12),
                    published.name
                );
                return (
                    evaluate_standing_checkout(StandingCheckoutStatus {
                        label,
                        dirty_count,
                        ahead,
                        behind,
                        published_line: &published.name,
                        published_tip: Some(&published.tip),
                        published_age: age.as_deref(),
                        error: Some(&msg),
                    }),
                    Some(head),
                    Some(published.name),
                    Some(published.tip),
                );
            }
        }
    }

    let check = evaluate_standing_checkout(StandingCheckoutStatus {
        label,
        dirty_count,
        ahead,
        behind,
        published_line: &published.name,
        published_tip: Some(&published.tip),
        published_age: age.as_deref(),
        error: None,
    });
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
    fn outgoing_trailer_check_rejects_missing_host_prefixed_body_refs_and_exceeded_cap() {
        let good = CommitMessage {
            id: "1111111111111111111111111111111111111111".into(),
            subject: "feat: add preflight covering t650-t651".into(),
            body: "See https://example.invalid/foo-t1 and crates/bar-t2/lib.rs --opt-t3.".into(),
            trailers: vec![("Task".into(), "t650".into())],
        };
        assert_eq!(
            check_outgoing_commit_trailers(std::slice::from_ref(&good), Some("t650"), false).status,
            CheckStatus::Pass
        );

        // Exceeded cap must fail loudly even when inspected commits look valid.
        let capped =
            check_outgoing_commit_trailers(std::slice::from_ref(&good), Some("t650"), true);
        assert_eq!(capped.status, CheckStatus::Fail);
        assert!(capped.detail.contains("cap"), "{}", capped.detail);

        let host_prefixed = CommitMessage {
            id: "2222222222222222222222222222222222222222".into(),
            subject: "feat: leak host".into(),
            body: String::new(),
            trailers: vec![("Task".into(), "hub-t650".into())],
        };
        let res = check_outgoing_commit_trailers(&[host_prefixed], Some("t650"), false);
        assert_eq!(res.status, CheckStatus::Fail);
        assert!(res.detail.contains("host-prefixed"), "{}", res.detail);

        // Host-prefixed ID in subject, body, or non-Task `Refs:` trailer must also fail.
        let in_refs = CommitMessage {
            id: "4444444444444444444444444444444444444444".into(),
            subject: "feat: clean subject".into(),
            body: String::new(),
            trailers: vec![
                ("Refs".into(), "hub-t9".into()),
                ("Task".into(), "t650".into()),
            ],
        };
        let refs_res = check_outgoing_commit_trailers(&[in_refs], Some("t650"), false);
        assert_eq!(refs_res.status, CheckStatus::Fail);
        assert!(refs_res.detail.contains("hub-t9"), "{}", refs_res.detail);

        let in_subject = CommitMessage {
            id: "5555555555555555555555555555555555555555".into(),
            subject: "fix hub-t1 crash".into(),
            body: String::new(),
            trailers: vec![("Task".into(), "t650".into())],
        };
        assert_eq!(
            check_outgoing_commit_trailers(&[in_subject], Some("t650"), false).status,
            CheckStatus::Fail
        );

        let in_body = CommitMessage {
            id: "6666666666666666666666666666666666666666".into(),
            subject: "fix: clean".into(),
            body: "Follow-up to workbox-t650.".into(),
            trailers: vec![("Task".into(), "t650".into())],
        };
        assert_eq!(
            check_outgoing_commit_trailers(&[in_body], Some("t650"), false).status,
            CheckStatus::Fail
        );

        let missing = CommitMessage {
            id: "3333333333333333333333333333333333333333".into(),
            subject: "fix: forgot trailer".into(),
            body: "Task: t650\nmore prose after so not a bottom trailer".into(),
            trailers: Vec::new(),
        };
        assert_eq!(
            check_outgoing_commit_trailers(&[good, missing], Some("t650"), false).status,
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
        let ok_ck = evaluate_standing_checkout(StandingCheckoutStatus {
            label: "demo",
            published_line: "origin/main",
            published_tip: Some("111111111111"),
            published_age: Some("3m old"),
            ..Default::default()
        });
        assert_eq!(ok_ck.status, CheckStatus::Pass);
        assert!(
            ok_ck.detail.contains("local origin/main") && ok_ck.detail.contains("ref age 3m old"),
            "{}",
            ok_ck.detail
        );
        assert_eq!(
            evaluate_standing_checkout(StandingCheckoutStatus {
                label: "demo",
                behind: 2,
                published_line: "origin/main",
                ..Default::default()
            })
            .status,
            CheckStatus::Fail
        );
        assert_eq!(
            evaluate_standing_checkout(StandingCheckoutStatus {
                label: "demo",
                dirty_count: 1,
                published_line: "origin/main",
                ..Default::default()
            })
            .status,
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
        assert!(clean.checks.iter().any(|c| {
            c.name.starts_with("standing_checkout:")
                && c.detail.contains("local origin/main")
                && c.detail.contains("read-only, no fetch")
        }));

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

        // Reset back to synced, then corrupt `.git/index` -> MUST fail closed (never "clean").
        run_git(&work, &["reset", "--hard", "origin/main"]);
        std::fs::write(work.join(".git/index"), b"CORRUPT_INDEX_BYTES").unwrap();
        let corrupt = run_post_land(&env.ctx, &args).unwrap();
        assert!(!corrupt.ok, "corrupt .git/index must fail closed");
        assert!(corrupt.checks.iter().any(|c| {
            c.name.starts_with("standing_checkout:")
                && c.status == CheckStatus::Fail
                && c.detail.contains("git status failed")
        }));
    }

    #[test]
    fn pre_land_rejects_behind_origin_main_and_merge_commits() {
        let env = store_env();
        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&bare).unwrap();
        run_git(&bare, &["init", "--bare", "-b", "main"]);
        std::fs::create_dir_all(&work).unwrap();
        run_git(&work, &["init", "-b", "main"]);
        run_git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
        std::fs::write(work.join("base.txt"), "base\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "base"]);
        run_git(&work, &["push", "-u", "origin", "main"]);
        run_git(&work, &["remote", "set-head", "origin", "main"]);

        // Branch feat off base.
        run_git(&work, &["checkout", "-b", "feat"]);
        std::fs::write(work.join("feat.txt"), "feat\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "feat: work\n\nTask: t1"]);

        // Advance main and push origin/main -> feat is now behind origin/main.
        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("main2.txt"), "upstream\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "upstream advance"]);
        run_git(&work, &["push", "origin", "main"]);

        run_git(&work, &["checkout", "feat"]);
        let args = PreflightArgs {
            dir: work.display().to_string(),
            post_land: false,
            store: String::new(),
            json: true,
            args: vec!["hub-t1".into()],
        };
        let behind = run_pre_land(&env.ctx, &args).unwrap();
        assert!(!behind.ok);
        assert!(behind.checks.iter().any(|c| {
            c.name == "rebased_on_origin_main"
                && c.status == CheckStatus::Fail
                && c.detail.contains("behind")
        }));

        // Merging origin/main instead of rebasing -> must fail merge-commit check!
        run_git(&work, &["merge", "--no-edit", "origin/main"]);
        let merged = run_pre_land(&env.ctx, &args).unwrap();
        assert!(!merged.ok);
        assert!(merged.checks.iter().any(|c| {
            c.name == "rebased_on_origin_main"
                && c.status == CheckStatus::Fail
                && c.detail.contains("merge commit")
        }));
    }

    #[test]
    fn post_land_fails_on_open_task_uncleaned_landed_artifact_and_missing_landed_rev() {
        let mut env = store_env();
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
        std::fs::write(work.join("a.txt"), "base\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "base"]);
        run_git(&work, &["push", "-u", "origin", "main"]);
        run_git(&work, &["remote", "set-head", "origin", "main"]);

        // Create an OPEN task -> post-land with `<id>` must fail `task_landed`.
        let TaskReply::Item(created) = call_task_op(
            &env.ctx,
            "",
            None,
            TaskAction::Create(TaskCreateRequest {
                title: "Post-land gate test".into(),
                source: "demo".into(),
                ..Default::default()
            }),
            None,
        )
        .unwrap() else {
            panic!("expected Item");
        };

        let open_args = PreflightArgs {
            dir: work.display().to_string(),
            post_land: true,
            store: String::new(),
            json: true,
            args: vec![created.id.clone()],
        };
        let open_rep = run_post_land(&env.ctx, &open_args).unwrap();
        assert!(!open_rep.ok);
        assert!(open_rep.checks.iter().any(|c| {
            c.name == "task_landed" && c.status == CheckStatus::Fail
        }));

        // Register a head ref + checkout artifact and mark task done with a landed_rev NOT in
        // local origin/main -> both uncleaned_landed_artifacts AND standing_checkout landed_rev
        // containment check must fail.
        let base_head = run_git(&work, &["rev-parse", "HEAD"]);
        let src_url = agent_source::normalize_remote(bare.to_str().unwrap());
        let _ = call_task_op(
            &env.ctx,
            "",
            Some(&created.id),
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                source_ref: Some(TaskRefInput {
                    source: "demo".into(),
                    line: "feat".into(),
                    revision: base_head,
                    subject: "base".into(),
                    published: false,
                    source_url: src_url.clone(),
                }),
                add_artifacts: vec![agent_bus::TaskArtifactInput {
                    kind: TaskArtifactKind::Checkout,
                    host: "hub".into(),
                    ref_value: "/tmp/wt-leftover".into(),
                    created_by: String::new(),
                }],
                ..Default::default()
            })),
            None,
        )
        .unwrap();
        let _ = call_task_op(
            &env.ctx,
            "",
            Some(&created.id),
            TaskAction::Update(Box::new(TaskUpdateRequest {
                id: created.id.clone(),
                state: Some(TaskState::Done),
                resolution: Some("landed".into()),
                land_check: Some(agent_bus::TaskLandCheck {
                    published_line: "origin/main".into(),
                    published_tip: "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef".into(),
                    source_url: src_url,
                    match_kind: agent_bus::LAND_MATCH_EXPLICIT.into(),
                    landed_revision: "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef".into(),
                    ..Default::default()
                }),
                note: "explicit landing for test".into(),
                ..Default::default()
            })),
            None,
        )
        .unwrap();

        let landed_rep = run_post_land(&env.ctx, &open_args).unwrap();
        assert!(!landed_rep.ok);
        assert!(landed_rep.checks.iter().any(|c| {
            c.name == "task_landed" && c.status == CheckStatus::Pass
        }));
        assert!(landed_rep.checks.iter().any(|c| {
            c.name == "uncleaned_landed_artifacts" && c.status == CheckStatus::Fail
        }));
        assert!(landed_rep.checks.iter().any(|c| {
            c.name.starts_with("standing_checkout:")
                && c.status == CheckStatus::Fail
                && c.detail.contains("landed_rev")
        }));
    }

    #[test]
    fn host_prefix_detector_catches_all_leak_forms_and_permits_honest_english_and_tech_prefixes() {
        // Negative cases: honest English/technical prefixes, short-ID ranges, URLs, paths, emails, flags.
        for clean in [
            "post-t650 cleanup",
            "pre-t650 state",
            "non-t12 path",
            "flan-t5 model benchmark",
            "x86-t1 target",
            "range t10-t12 covered",
            "see https://example.invalid/org/hub-t9 for context",
            "path docs/hub-t9/notes.md",
            "ping hub-t9@node",
            "run with --flag-t9 enabled",
        ] {
            let hits = find_host_prefixed_ids_in_text(clean);
            assert!(
                hits.is_empty(),
                "honest text {clean:?} must NOT be flagged: {hits:?}"
            );
        }

        // Positive cases: all delimiter/case/suffix/trailer/assignment leak forms.
        for (dirty, expected_ci) in [
            ("Refs:hub-t9", "hub-t9"),
            ("task=hub-t9", "hub-t9"),
            ("fixes #hub-t9", "hub-t9"),
            ("see **hub-t9** now", "hub-t9"),
            ("hub-t9's follow-up", "hub-t9"),
            ("branch hub-t9-followup", "hub-t9"),
            ("closes HUB-T9", "HUB-T9"),
            ("Refs: post-t650", "post-t650"),
            ("task=pre-t12", "pre-t12"),
        ] {
            let hits = find_host_prefixed_ids_in_text(dirty);
            assert!(
                hits.iter().any(|h| h.eq_ignore_ascii_case(expected_ci)),
                "leak {dirty:?} must flag {expected_ci:?}, got {hits:?}"
            );
        }

        // Runtime-configured hostname overrides allowlist even outside trailers.
        let runtime_hosts = vec!["pre".to_string()];
        let hits = find_host_prefixed_ids_in_text_with_hosts(
            "check pre-t650 status",
            &runtime_hosts,
            false,
        );
        assert_eq!(hits, vec!["pre-t650".to_string()]);

        // Case-insensitive host-prefixed trailer token rejection.
        assert!(validate_trailer_token("HUB-T9").is_err());
        assert!(validate_trailer_token("hub-t9").is_err());
        assert_eq!(validate_trailer_token("t650").unwrap(), "t650");
    }

    #[test]
    fn post_land_fails_closed_on_ahead_count_git_error() {
        let mut env = store_env();
        let cfg_path = agent_base::config::data_dir_config_path(&env.ctx.data_dir());
        std::fs::write(&cfg_path, "{}\n").unwrap();
        env.ctx.config_meta.exists = true;
        env.ctx.config_meta.path = cfg_path;
        env.ctx.config_meta.unknown_keys.clear();

        let tmp = tempfile::tempdir().unwrap();
        let bare = tmp.path().join("origin.git");
        let work = tmp.path().join("standing");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        run_git(&bare, &["init", "--bare", "-b", "main"]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
        std::fs::write(work.join("c1.txt"), "c1\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "c1"]);
        run_git(&work, &["push", "-u", "origin", "main"]);
        run_git(&work, &["remote", "set-head", "origin", "main"]);

        // Add c2 -> c3 locally, then remove intermediate object c2 so `head()`,
        // `published_default_line()`, and `status_porcelain()` all succeed while
        // `count_between(origin/main, HEAD)` fails!
        std::fs::write(work.join("c2.txt"), "c2\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "c2"]);
        let mid_sha = run_git(&work, &["rev-parse", "HEAD"]);
        std::fs::write(work.join("c3.txt"), "c3\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "c3"]);

        let mid_obj = work
            .join(".git/objects")
            .join(&mid_sha[..2])
            .join(&mid_sha[2..]);
        let _ = std::fs::set_permissions(
            &mid_obj,
            std::os::unix::fs::PermissionsExt::from_mode(0o644),
        );
        std::fs::remove_file(&mid_obj).unwrap();

        let args = PreflightArgs {
            dir: work.display().to_string(),
            post_land: true,
            store: String::new(),
            json: true,
            args: Vec::new(),
        };
        let rep = run_post_land(&env.ctx, &args).unwrap();
        assert!(!rep.ok, "ahead-count git failure must fail closed: {rep:#?}");
        assert!(
            rep.checks.iter().any(|c| {
                c.name.starts_with("standing_checkout:")
                    && c.status == CheckStatus::Fail
                    && c.detail.contains("git rev-list ahead count failed")
            }),
            "expected ahead-count failure check: {rep:#?}"
        );
    }

    #[test]
    fn post_land_checks_landed_rev_containment_even_when_task_source_is_unset() {
        let mut env = store_env();
        let cfg_path = agent_base::config::data_dir_config_path(&env.ctx.data_dir());
        std::fs::write(&cfg_path, "{}\n").unwrap();
        env.ctx.config_meta.exists = true;
        env.ctx.config_meta.path = cfg_path;
        env.ctx.config_meta.unknown_keys.clear();

        let tmp = tempfile::tempdir().unwrap();
        let bare1 = tmp.path().join("r1.git");
        let work1 = tmp.path().join("repo-one");
        let bare2 = tmp.path().join("r2.git");
        let work2 = tmp.path().join("repo-two");
        for (bare, work) in [(&bare1, &work1), (&bare2, &work2)] {
            std::fs::create_dir_all(bare).unwrap();
            std::fs::create_dir_all(work).unwrap();
            run_git(bare, &["init", "--bare", "-b", "main"]);
            run_git(work, &["init", "-b", "main"]);
            run_git(work, &["remote", "add", "origin", bare.to_str().unwrap()]);
            std::fs::write(work.join("README.md"), format!("{}\n", work.display())).unwrap();
            run_git(work, &["add", "."]);
            run_git(work, &["commit", "-m", "init"]);
            run_git(work, &["push", "-u", "origin", "main"]);
            run_git(work, &["remote", "set-head", "origin", "main"]);
        }
        let real_head1 = run_git(&work1, &["rev-parse", "HEAD"]);

        // Register two sources in task config; create a task with NO `source` set.
        let store = env.store();
        store
            .set_task_source("hub", "repo-one", work1.to_str().unwrap())
            .unwrap();
        store
            .set_task_source("hub", "repo-two", work2.to_str().unwrap())
            .unwrap();

        let src_url = agent_source::normalize_remote(bare1.to_str().unwrap());
        let create_done_with_rev = |rev: &str| {
            let TaskReply::Item(created) = call_task_op(
                &env.ctx,
                "",
                None,
                TaskAction::Create(TaskCreateRequest {
                    title: format!("No-source landed {rev}"),
                    source: String::new(),
                    ..Default::default()
                }),
                None,
            )
            .unwrap() else {
                panic!("expected Item");
            };
            let _ = call_task_op(
                &env.ctx,
                "",
                Some(&created.id),
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: created.id.clone(),
                    state: Some(TaskState::Done),
                    resolution: Some("landed".into()),
                    land_check: Some(agent_bus::TaskLandCheck {
                        published_line: "origin/main".into(),
                        published_tip: rev.to_string(),
                        source_url: src_url.clone(),
                        match_kind: agent_bus::LAND_MATCH_TRAILER.into(),
                        landed_revision: rev.to_string(),
                        ..Default::default()
                    }),
                    note: "landed".into(),
                    ..Default::default()
                })),
                None,
            )
            .unwrap();
            created.id
        };

        // 1. Missing landed_rev across registered sources with unset `task.source` -> MUST FAIL!
        let missing_id = create_done_with_rev("deadbeefdeadbeefdeadbeefdeadbeefdeadbeef");
        let rep_missing = run_post_land(
            &env.ctx,
            &PreflightArgs {
                dir: String::new(),
                post_land: true,
                store: String::new(),
                json: true,
                args: vec![missing_id],
            },
        )
        .unwrap();
        assert!(
            !rep_missing.ok,
            "missing landed_rev with unset task.source must fail: {rep_missing:#?}"
        );
        assert!(
            rep_missing.checks.iter().any(|c| {
                c.name == "landed_rev_containment" && c.status == CheckStatus::Fail
            }),
            "{rep_missing:#?}"
        );

        // 2. Real landed_rev present in one of the registered sources -> MUST PASS!
        let present_id = create_done_with_rev(&real_head1);
        let rep_present = run_post_land(
            &env.ctx,
            &PreflightArgs {
                dir: String::new(),
                post_land: true,
                store: String::new(),
                json: true,
                args: vec![present_id],
            },
        )
        .unwrap();
        assert!(
            rep_present.ok,
            "present landed_rev with unset task.source should pass: {rep_present:#?}"
        );
        assert!(
            rep_present.checks.iter().any(|c| {
                c.name == "landed_rev_containment" && c.status == CheckStatus::Pass
            }),
            "{rep_present:#?}"
        );
    }
}
