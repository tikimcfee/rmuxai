//! `agent task artifacts`: list cleanup artifacts, mark one cleaned, or scan
//! landed uncleaned artifacts on this host to report / mark already-gone
//! checkouts and git branches cleaned (`--prune-gone [--apply]`).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr as _;
use std::time::Duration;

use agent_bus::{
    TaskAction, TaskArtifact, TaskArtifactKind, TaskArtifactsRequest, TaskDetail, TaskReply,
};
use agent_source::{GitSource, Source as _};
use serde::Serialize;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::root::Ctx;
use crate::cli::task_route::{
    call_task_artifacts, call_task_op, clean_line, local_verified_host,
};

use super::format::format_artifact_table;

const LINE_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

pub const ARTIFACTS: Doc = Doc {
    use_line: "artifacts [id]",
    short: "List cleanup artifacts, mark one cleaned, or prune gone entries",
    long: r#"Artifacts lists tracked checkouts, lines, agents, jobs, and friction items
linked to tasks (for cleanup queries; nothing is deleted automatically), marks
an artifact cleaned with `--mark-cleaned ID`, or scans landed uncleaned
artifacts on this host with `--prune-gone` (dry-run by default; pass `--apply`
to mark already-gone checkouts and git branches cleaned in the store).
Note: with `--prune-gone`, checkouts on unmounted volumes read as missing."#,
    example: r#"  agent task artifacts hub-t1
  agent task artifacts --landed --uncleaned
  agent task artifacts --landed --uncleaned --host laptop --source rmuxai --json
  agent task artifacts --mark-cleaned 4
  agent task artifacts --prune-gone
  agent task artifacts --prune-gone --apply"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ArtifactsArgs {
    #[arg(long = "landed", help = "Only artifacts on done tasks")]
    pub landed: bool,
    #[arg(long = "uncleaned", help = "Only artifacts not yet marked cleaned")]
    pub uncleaned: bool,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Filter by host"
    )]
    pub host: String,
    // TODO(task-source): remove "repo" flag alias one release after task-source.
    #[arg(
        long = "source",
        alias = "repo",
        value_name = "string",
        default_value = "",
        help = "Filter by source name"
    )]
    pub source: String,
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "",
        help = "Filter by kind: checkout, line, agent, job, friction"
    )]
    pub kind: String,
    #[arg(
        long = "mark-cleaned",
        value_name = "int",
        default_value = "0",
        value_parser = flags::parse_int,
        help = "Mark this artifact ID as cleaned"
    )]
    pub mark_cleaned: i64,
    #[arg(
        long = "prune-gone",
        help = "Scan landed uncleaned artifacts on this host and report already-gone checkouts/lines (dry-run unless --apply)"
    )]
    pub prune_gone: bool,
    #[arg(
        long = "apply",
        help = "With --prune-gone, mark already-gone artifacts cleaned in the store"
    )]
    pub apply: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn artifacts_def() -> Def {
    leaf!(ARTIFACTS, ArtifactsArgs, run_artifacts)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CheckOutcome {
    Gone(String),
    Present(String),
    Skipped(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PruneGoneEntry {
    pub id: i64,
    pub item_id: String,
    pub kind: String,
    pub host: String,
    pub ref_value: String,
    pub status: String,
    pub action: String,
    pub marked_cleaned: bool,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PruneGoneReport {
    pub host: String,
    pub apply: bool,
    pub checked: usize,
    pub gone: usize,
    pub marked_cleaned: usize,
    pub present: usize,
    pub skipped: usize,
    pub entries: Vec<PruneGoneEntry>,
}

pub fn run_artifacts(ctx: &Ctx, args: &ArtifactsArgs) -> anyhow::Result<()> {
    let marking_one = ctx.changed("mark-cleaned") || args.mark_cleaned > 0;
    if args.apply && !args.prune_gone {
        anyhow::bail!("--apply requires --prune-gone");
    }
    if args.prune_gone && marking_one {
        anyhow::bail!("cannot combine --prune-gone with --mark-cleaned");
    }
    if args.prune_gone {
        return run_prune_gone(ctx, args);
    }

    if marking_one {
        if args.mark_cleaned <= 0 {
            anyhow::bail!("--mark-cleaned requires a positive artifact ID");
        }
        let target_id = args
            .args
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty());
        let reply = call_task_op(
            ctx,
            &args.store,
            target_id,
            TaskAction::MarkArtifactCleaned {
                artifact_id: args.mark_cleaned,
            },
            None,
        )?;
        let TaskReply::Artifact(art) = reply else {
            anyhow::bail!("unexpected mark-cleaned reply: {reply:?}");
        };
        if args.json {
            return ctx.print_json(&art);
        }
        return ctx.write_out(&format!(
            "Marked artifact #{} ({}, {}) on {} cleaned.\n",
            art.id,
            art.kind.as_str(),
            clean_line(&art.ref_value),
            clean_line(&art.item_id),
        ));
    }

    let kind = parse_artifact_kind(&args.kind)?;
    let req = TaskArtifactsRequest {
        item_id: args
            .args
            .first()
            .map(|s| s.trim().to_string())
            .unwrap_or_default(),
        landed: args.landed,
        uncleaned: args.uncleaned,
        host: args.host.clone(),
        source: args.source.clone(),
        kind,
    };
    let arts = call_task_artifacts(ctx, &args.store, req)?;
    if args.json {
        return ctx.print_json(&arts);
    }
    if arts.is_empty() {
        return ctx.write_out("No artifacts match.\n");
    }
    ctx.write_out(&format_artifact_table(&arts))
}

fn parse_artifact_kind(raw: &str) -> anyhow::Result<Option<TaskArtifactKind>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(TaskArtifactKind::from_str(trimmed)?))
    }
}

/// Checks whether a tracked `checkout` path still exists on disk without ever
/// modifying the filesystem. Fails closed (`Skipped`) on relative/empty paths
/// or non-`NotFound` stat errors.
fn inspect_checkout_artifact(ref_value: &str) -> CheckOutcome {
    let trimmed = ref_value.trim();
    if trimmed.is_empty() {
        return CheckOutcome::Skipped("checkout ref is empty".to_string());
    }
    let path = Path::new(trimmed);
    if !path.is_absolute() {
        return CheckOutcome::Skipped(format!("checkout ref {trimmed:?} is not an absolute path"));
    }
    match std::fs::symlink_metadata(path) {
        Ok(_) => CheckOutcome::Present("checkout path still exists".to_string()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            CheckOutcome::Gone("checkout path no longer exists on disk".to_string())
        }
        Err(e) => CheckOutcome::Skipped(format!("cannot stat checkout path: {e}")),
    }
}

/// Checks whether a tracked `line` git branch still exists in `repo_dir`.
/// Fails closed (`Skipped`) if the repo cannot be opened or git fails/times out.
fn inspect_line_in_repo(repo_dir: &Path, line: &str) -> CheckOutcome {
    let line = line.trim();
    if line.is_empty() {
        return CheckOutcome::Skipped("line ref is empty".to_string());
    }
    let git = match GitSource::open_with_timeout(repo_dir, LINE_CHECK_TIMEOUT) {
        Ok(g) => g,
        Err(e) => {
            return CheckOutcome::Skipped(format!(
                "cannot open repository {}: {e:#}",
                repo_dir.display()
            ));
        }
    };
    match git.line_tip(line) {
        Ok(None) => CheckOutcome::Gone(format!(
            "branch {line:?} no longer exists in {}",
            repo_dir.display()
        )),
        Ok(Some(tip)) => {
            let short = &tip[..tip.len().min(8)];
            CheckOutcome::Present(format!(
                "branch {line:?} still exists at {short} in {}",
                repo_dir.display()
            ))
        }
        Err(e) => CheckOutcome::Skipped(format!(
            "cannot check branch {line:?} in {}: {e:#}",
            repo_dir.display()
        )),
    }
}

fn load_local_source_map(ctx: &Ctx, store_flag: &str, local_host: &str) -> BTreeMap<String, PathBuf> {
    let Ok(TaskReply::Config(cfg)) =
        call_task_op(ctx, store_flag, None, TaskAction::ConfigShow, None)
    else {
        return BTreeMap::new();
    };
    if !cfg.store_host.eq_ignore_ascii_case(local_host) {
        return BTreeMap::new();
    }
    cfg.sources
        .into_iter()
        .map(|(name, dir)| (name.to_ascii_lowercase(), PathBuf::from(dir)))
        .collect()
}

fn resolve_repo_for_line(
    detail: &TaskDetail,
    local_host: &str,
    registered_sources: &BTreeMap<String, PathBuf>,
) -> Option<PathBuf> {
    let source = detail.item.source.trim();
    if !source.is_empty()
        && let Some(dir) = registered_sources.get(&source.to_ascii_lowercase())
        && dir.is_dir()
    {
        return Some(dir.clone());
    }
    // Check if any live checkout artifact on the same task & host still opens a git repo.
    for art in &detail.artifacts {
        if art.kind != TaskArtifactKind::Checkout
            || !art.host.trim().eq_ignore_ascii_case(local_host)
        {
            continue;
        }
        let p = Path::new(art.ref_value.trim());
        if !p.is_absolute() || !p.is_dir() {
            continue;
        }
        if let Ok(git) = GitSource::open_with_timeout(p, LINE_CHECK_TIMEOUT) {
            let root = git
                .primary_root()
                .ok()
                .flatten()
                .unwrap_or_else(|| git.root().to_path_buf());
            return Some(root);
        }
    }
    None
}

fn run_prune_gone(ctx: &Ctx, args: &ArtifactsArgs) -> anyhow::Result<()> {
    let local_host = local_verified_host(ctx);
    let local_host = local_host.trim().to_string();
    if local_host.is_empty() {
        anyhow::bail!(
            "--prune-gone requires a non-empty local host name so foreign hosts' checkouts are never inspected locally"
        );
    }
    let requested_host = args.host.trim();
    if !requested_host.is_empty() && !requested_host.eq_ignore_ascii_case(&local_host) {
        anyhow::bail!(
            "--prune-gone only inspects local paths and git branches on this host ({local_host}), not {}",
            clean_line(requested_host)
        );
    }

    let kind = parse_artifact_kind(&args.kind)?;
    let req = TaskArtifactsRequest {
        item_id: args
            .args
            .first()
            .map(|s| s.trim().to_string())
            .unwrap_or_default(),
        landed: true,
        uncleaned: true,
        host: local_host.clone(),
        source: args.source.clone(),
        kind,
    };
    let mut arts = call_task_artifacts(ctx, &args.store, req)?;
    arts.sort_by_key(|a| a.id);

    let has_lines = arts.iter().any(|a| a.kind == TaskArtifactKind::Line);
    let registered_sources = if has_lines {
        load_local_source_map(ctx, &args.store, &local_host)
    } else {
        BTreeMap::new()
    };
    let mut detail_cache: BTreeMap<String, Result<TaskDetail, String>> = BTreeMap::new();

    let mut entries = Vec::with_capacity(arts.len());
    let mut gone = 0usize;
    let mut marked_cleaned = 0usize;
    let mut present = 0usize;
    let mut skipped = 0usize;
    let mut apply_errors: Vec<String> = Vec::new();

    for art in &arts {
        let outcome = inspect_one_artifact(
            ctx,
            &args.store,
            art,
            &local_host,
            &registered_sources,
            &mut detail_cache,
        );
        let (status, mut action, mut marked, mut reason) = match outcome {
            CheckOutcome::Gone(r) => {
                gone += 1;
                ("gone", "would-mark-cleaned", false, r)
            }
            CheckOutcome::Present(r) => {
                present += 1;
                ("present", "keep", false, r)
            }
            CheckOutcome::Skipped(r) => {
                skipped += 1;
                ("skipped", "skip", false, r)
            }
        };

        if args.apply && status == "gone" {
            match call_task_op(
                ctx,
                &args.store,
                Some(&art.item_id),
                TaskAction::MarkArtifactCleaned {
                    artifact_id: art.id,
                },
                None,
            ) {
                Ok(TaskReply::Artifact(_)) => {
                    marked = true;
                    marked_cleaned += 1;
                    action = "marked-cleaned";
                }
                Ok(other) => {
                    let msg = format!("unexpected mark-cleaned reply for #{}: {other:?}", art.id);
                    reason = format!("{reason}; {msg}");
                    action = "error";
                    apply_errors.push(msg);
                }
                Err(e) => {
                    let msg = format!("marking artifact #{} cleaned: {e:#}", art.id);
                    reason = format!("{reason}; {msg}");
                    action = "error";
                    apply_errors.push(msg);
                }
            }
        }

        entries.push(PruneGoneEntry {
            id: art.id,
            item_id: art.item_id.clone(),
            kind: art.kind.as_str().to_string(),
            host: art.host.clone(),
            ref_value: art.ref_value.clone(),
            status: status.to_string(),
            action: action.to_string(),
            marked_cleaned: marked,
            reason,
        });
    }

    let report = PruneGoneReport {
        host: local_host,
        apply: args.apply,
        checked: arts.len(),
        gone,
        marked_cleaned,
        present,
        skipped,
        entries,
    };

    if args.json {
        ctx.print_json(&report)?;
    } else {
        ctx.write_out(&format_prune_gone_report(&report))?;
    }

    if !apply_errors.is_empty() {
        anyhow::bail!(
            "failed to mark {} artifact(s) cleaned: {}",
            apply_errors.len(),
            apply_errors.join("; ")
        );
    }
    Ok(())
}

fn inspect_one_artifact(
    ctx: &Ctx,
    store_flag: &str,
    art: &TaskArtifact,
    local_host: &str,
    registered_sources: &BTreeMap<String, PathBuf>,
    detail_cache: &mut BTreeMap<String, Result<TaskDetail, String>>,
) -> CheckOutcome {
    if !art.host.trim().eq_ignore_ascii_case(local_host) {
        return CheckOutcome::Skipped(format!(
            "artifact belongs to host {:?}, not local host {:?}",
            art.host, local_host
        ));
    }
    match art.kind {
        TaskArtifactKind::Checkout => inspect_checkout_artifact(&art.ref_value),
        TaskArtifactKind::Line => {
            let detail_res = detail_cache
                .entry(art.item_id.clone())
                .or_insert_with(|| {
                    match call_task_op(
                        ctx,
                        store_flag,
                        Some(&art.item_id),
                        TaskAction::Show {
                            id: art.item_id.clone(),
                        },
                        None,
                    ) {
                        Ok(TaskReply::Detail(d)) => Ok(d),
                        Ok(other) => Err(format!("unexpected task show reply: {other:?}")),
                        Err(e) => Err(format!("{e:#}")),
                    }
                });
            let detail = match detail_res {
                Ok(d) => d,
                Err(e) => {
                    return CheckOutcome::Skipped(format!(
                        "cannot inspect task {}: {e}",
                        clean_line(&art.item_id)
                    ));
                }
            };
            let Some(repo_dir) = resolve_repo_for_line(detail, local_host, registered_sources)
            else {
                let src = detail.item.source.trim();
                let hint = if src.is_empty() {
                    "task has no source configured".to_string()
                } else {
                    format!("no local repository checkout found for source {src:?}")
                };
                return CheckOutcome::Skipped(hint);
            };
            inspect_line_in_repo(&repo_dir, &art.ref_value)
        }
        TaskArtifactKind::Agent | TaskArtifactKind::Job | TaskArtifactKind::Friction => {
            CheckOutcome::Skipped(format!(
                "kind {} is not checked by --prune-gone",
                art.kind.as_str()
            ))
        }
    }
}

fn format_prune_gone_report(report: &PruneGoneReport) -> String {
    if report.entries.is_empty() {
        return format!(
            "No landed uncleaned artifacts on {} match.\n",
            clean_line(&report.host)
        );
    }
    let mode = if report.apply { "apply" } else { "dry-run" };
    let mut out = format!(
        "Prune gone artifacts on {} ({mode}): {} checked, {} gone, {} marked cleaned, {} present, {} skipped\n",
        clean_line(&report.host),
        report.checked,
        report.gone,
        report.marked_cleaned,
        report.present,
        report.skipped,
    );
    let _ = writeln!(
        out,
        "{:<5} {:<12} {:<10} {:<18} {:<24} REASON",
        "ID", "ITEM", "KIND", "ACTION", "REF",
    );
    for e in &report.entries {
        let _ = writeln!(
            out,
            "{:<5} {:<12} {:<10} {:<18} {:<24} {}",
            e.id,
            clean_line(&e.item_id),
            clean_line(&e.kind),
            clean_line(&e.action),
            clean_line(&e.ref_value),
            clean_line(&e.reason),
        );
    }
    if !report.apply && report.gone > 0 {
        let _ = writeln!(
            out,
            "Re-run with --apply to mark {} gone artifact(s) cleaned.",
            report.gone
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git_ok(dir: &Path, args: &[&str]) {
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
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn inspect_checkout_artifact_handles_present_gone_and_relative() {
        let tmp = tempfile::tempdir().unwrap();
        let existing = tmp.path().join("wt-live");
        std::fs::create_dir_all(&existing).unwrap();
        let missing = tmp.path().join("wt-gone");

        assert!(matches!(
            inspect_checkout_artifact(&existing.display().to_string()),
            CheckOutcome::Present(_)
        ));
        assert!(matches!(
            inspect_checkout_artifact(&missing.display().to_string()),
            CheckOutcome::Gone(_)
        ));
        assert!(matches!(
            inspect_checkout_artifact("relative/path"),
            CheckOutcome::Skipped(_)
        ));
        assert!(matches!(
            inspect_checkout_artifact(""),
            CheckOutcome::Skipped(_)
        ));
    }

    #[test]
    fn inspect_line_in_repo_handles_existing_and_deleted_branches() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git_ok(&repo, &["init", "-b", "main"]);
        std::fs::write(repo.join("a.txt"), "hello\n").unwrap();
        git_ok(&repo, &["add", "."]);
        git_ok(&repo, &["commit", "-m", "init"]);
        git_ok(&repo, &["branch", "wt/alive"]);

        assert!(matches!(
            inspect_line_in_repo(&repo, "wt/alive"),
            CheckOutcome::Present(_)
        ));
        assert!(matches!(
            inspect_line_in_repo(&repo, "wt/deleted"),
            CheckOutcome::Gone(_)
        ));
        // Invalid branch ref fails closed as Skipped, never Gone.
        assert!(matches!(
            inspect_line_in_repo(&repo, "--bad"),
            CheckOutcome::Skipped(_)
        ));
    }

    #[test]
    fn run_prune_gone_bails_loud_when_local_host_is_empty() {
        let mut env = crate::cli::testenv::TestEnv::new();
        env.change_cfg(|c| c.host.clear());
        env.no_bus();

        let args = ArtifactsArgs {
            landed: false,
            uncleaned: false,
            host: String::new(),
            source: String::new(),
            kind: String::new(),
            mark_cleaned: 0,
            prune_gone: true,
            apply: false,
            store: String::new(),
            json: false,
            args: Vec::new(),
        };
        let err = run_prune_gone(&env.ctx, &args).unwrap_err();
        assert!(
            format!("{err:#}").contains("non-empty local host"),
            "expected empty local host error, got: {err:#}"
        );
    }

    #[test]
    fn inspect_one_artifact_skips_foreign_and_empty_host_and_matches_case_insensitively() {
        let env = crate::cli::testenv::TestEnv::new();
        let tmp = tempfile::tempdir().unwrap();
        let missing = tmp.path().join("wt-missing");
        let registered = BTreeMap::new();
        let mut cache = BTreeMap::new();

        let foreign = TaskArtifact {
            id: 1,
            item_id: "hub-t1".into(),
            kind: TaskArtifactKind::Checkout,
            host: "laptop".into(),
            ref_value: missing.display().to_string(),
            ..Default::default()
        };
        assert!(matches!(
            inspect_one_artifact(&env.ctx, "", &foreign, "hub", &registered, &mut cache),
            CheckOutcome::Skipped(ref msg) if msg.contains("laptop")
        ));

        let empty_host = TaskArtifact {
            host: String::new(),
            ..foreign.clone()
        };
        assert!(matches!(
            inspect_one_artifact(&env.ctx, "", &empty_host, "hub", &registered, &mut cache),
            CheckOutcome::Skipped(_)
        ));

        // Same host with different ASCII case inspects locally and reports Gone.
        let same_host_diff_case = TaskArtifact {
            host: "HUB".into(),
            ..foreign
        };
        assert!(matches!(
            inspect_one_artifact(
                &env.ctx,
                "",
                &same_host_diff_case,
                "hub",
                &registered,
                &mut cache,
            ),
            CheckOutcome::Gone(_)
        ));
    }

    #[test]
    fn resolve_repo_for_line_returns_none_for_unregistered_source_with_no_cwd_fallback() {
        let tmp = tempfile::tempdir().unwrap();
        let scratch = tmp.path().join("demo");
        std::fs::create_dir_all(&scratch).unwrap();
        git_ok(&scratch, &["init", "-b", "main"]);
        std::fs::write(scratch.join("a.txt"), "hi\n").unwrap();
        git_ok(&scratch, &["add", "."]);
        git_ok(&scratch, &["commit", "-m", "init"]);

        let detail = TaskDetail {
            item: agent_bus::TaskItem {
                id: "hub-t1".into(),
                source: "demo".into(),
                ..Default::default()
            },
            ..Default::default()
        };

        // Without `demo` in registered_sources (and no live same-host checkout),
        // `resolve_repo_for_line` MUST return None -> Skipped (no cwd basename fallback).
        let empty = BTreeMap::new();
        assert_eq!(resolve_repo_for_line(&detail, "hub", &empty), None);

        // Once registered in `registered_sources`, it resolves cleanly.
        let registered = BTreeMap::from([("demo".to_string(), scratch.clone())]);
        assert_eq!(
            resolve_repo_for_line(&detail, "hub", &registered),
            Some(scratch)
        );
    }
}
