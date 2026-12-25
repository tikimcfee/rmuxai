//! `agent task land-check` — CLI, checkout verification, scan range, trailer
//! parsing, orchestration, and summary formatting.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use agent_base::gostd::strconv::quote;
use agent_bus::{
    LAND_MATCH_TRAILER, TaskAction, TaskDetail, TaskItem, TaskKind, TaskLandCheck, TaskListRequest,
    TaskReply, TaskState, TaskUpdateRequest,
};
use agent_source::Source as _;
use serde::Serialize;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;
use crate::cli::task_route::{call_task_list, call_task_op, clean_line};
use crate::cli::task_source;

use super::land_exec::{LandWriter, commit_resolution, land_write_is_transient};
use super::land_match::{filter_untracked_commits, plan_auto_landings};
use super::{refresh_capability, require_person_capability, short_sha};

// `agent task land-check`

pub const LAND_CHECK: Doc = Doc {
    use_line: "land-check --source <source> [--dir DIR]",
    short: "Move tasks whose work is published on the default line to done",
    long: r#"Land-check inspects a local checkout of `<source>` (`--dir`, default current
directory) and records what reached the published default line:

- Commits since the last scan carry trailers: `Task: t12` moves task t12 to
  done; `Resolves: t7` closes report t7 (with a `Task:` in the same commit it
  links the task to the report, which then closes with the task). Use the short
  id (`t12`); a full id also works.
- An open, active or blocked task for `<source>` whose check passed at its head
  revision moves to done when that revision is on the line: by ancestry,
  per-commit `git patch-id --stable` (cherry-pick or rebase), or cumulative
  squash patch-id. A batch child whose head is an ancestor of its landed
  parent's head lands with it.
- Commits with no trailer that no task claimed are recorded: as a note on the
  one parent every landed task shares, or on a new done task
  `Landed batch <source> <old>..<new>`.

Each landing stamps `landed_rev` (the published commit), outcome `commit`, and a
resolution: the one the task already has, else the commit body without its
trailers, else the commit subject. A task that lands without a passing check is
still recorded; its check badge shows `none`.

The scan starts at the tip the last run recorded (from the merge-base when
history was rewritten); a first run scans commits newer than the oldest open
item for `<source>`, at most 500, and says what it skipped. The new tip is
recorded with the run's last landing.

Read-only by default (no network traffic); `--refresh` refreshes remote tracking
state first and requires a person at an interactive terminal."#,
    example: r#"  agent task land-check --source rmuxai --dir /srv/rmuxai
  agent task land-check --source rmuxai --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct LandCheckArgs {
    #[arg(
        long = "source",
        value_name = "string",
        default_value = "",
        help = "Source name whose tasks and commits should be checked for landing"
    )]
    pub source: String,
    #[arg(
        long = "dir",
        alias = "cwd",
        value_name = "string",
        default_value = "",
        help = "Local checkout directory of the source (default: current directory, else the source's checkout registered on the store host)"
    )]
    pub dir: String,
    #[arg(
        long = "refresh",
        help = "Refresh remote tracking state before checking published default line (requires an interactive terminal; refused for agents)"
    )]
    pub refresh: bool,
    #[arg(
        long = "rescan-from",
        value_name = "string",
        default_value = "",
        help = "Scan from this revision on the published line instead of the last recorded tip, after the line was rewound (a person at a terminal only; refused for agents)"
    )]
    pub rescan_from: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "Target task store host (default: local store or all active stores)"
    )]
    pub store: String,
    #[arg(long = "json", help = "Print land-check summary as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// Most commits one land-check run reads (design S0 §9).
const LAND_SCAN_CAP: usize = 500;

#[derive(Debug, Clone, Serialize)]
pub(super) struct LandCheckLanded {
    pub id: String,
    pub revision: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub match_kind: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub landed_revision: String,
    pub version: i64,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct LandCheckLeft {
    pub id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub revision: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
struct LandCheckUntracked {
    /// `<12-char rev> <subject>`, oldest first.
    commits: Vec<String>,
    /// The shared parent noted, or the batch record created.
    recorded_on: String,
}

#[derive(Debug, Clone, Serialize)]
struct LandCheckSummary {
    source: String,
    published_line: String,
    published_tip: String,
    /// Where the commit scan started (`<rev>`, `since <time>`, or empty).
    scanned_from: String,
    scanned: usize,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    skipped_older: bool,
    landed: Vec<LandCheckLanded>,
    left: Vec<LandCheckLeft>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    linked: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    untracked: Option<LandCheckUntracked>,
    /// Whether the run recorded `published_tip` as the next scan's start.
    scan_recorded: bool,
}

pub fn land_check_def() -> Def {
    leaf!(LAND_CHECK, LandCheckArgs, run_land_check)
}

/// Where a run's commit scan starts.
pub(super) enum ScanStart {
    /// `exclude..tip`.
    From(String),
    /// Commits newer than this Unix time (a first run).
    Since(i64),
    /// No commits to read.
    Nothing,
}

/// One landing write a run makes.
pub(super) struct PlannedLanding {
    pub id: String,
    /// The item's own source: only a landing for `--source` carries the
    /// scanned tip (the store refuses it on another source's item).
    pub source: String,
    pub revision: String,
    pub req: TaskUpdateRequest,
    pub parent_id: String,
    pub target_hosts: Vec<String>,
    /// Head revision of an auto-landed task (its commits are on the line).
    pub head: String,
    /// Published commits a rewritten landing matched.
    pub matched: Vec<String>,
}

/// Shared checkout, source, and published-line context for one `land-check` run.
pub(super) struct LandContext<'a> {
    pub ctx: &'a Ctx,
    pub store: &'a str,
    pub source: &'a str,
    pub src: agent_source::LocalSource,
    pub checkout_url: String,
    pub published_line: agent_source::PublishedLine,
    pub tip: String,
    pub old_tip: Option<String>,
}

impl LandContext<'_> {
    pub(super) fn show(&self, id: &str) -> anyhow::Result<TaskDetail> {
        match call_task_op(
            self.ctx,
            self.store,
            Some(id),
            TaskAction::Show { id: id.to_string() },
            None,
        )? {
            TaskReply::Detail(d) => Ok(d),
            other => anyhow::bail!("unexpected task show reply: {other:?}"),
        }
    }

    pub(super) fn build_land_request(
        &self,
        id: &str,
        version: Option<i64>,
        kind: &str,
        rev: &str,
        resolution: String,
        batch_parent: &str,
    ) -> TaskUpdateRequest {
        TaskUpdateRequest {
            id: id.to_string(),
            state: Some(TaskState::Done),
            land_check: Some(TaskLandCheck {
                published_line: self.published_line.name.clone(),
                published_tip: self.tip.clone(),
                source_url: self.checkout_url.clone(),
                match_kind: kind.to_string(),
                landed_revision: rev.to_string(),
                batch_parent: batch_parent.to_string(),
                ..Default::default()
            }),
            resolution: Some(resolution),
            expected_version: version,
            ..Default::default()
        }
    }
}

/// Commits partitioned by `Task:` / `Resolves:` trailers during Phase 2.
pub(super) struct TrailerScan<'a> {
    pub trailer_tasks: BTreeMap<String, &'a agent_source::CommitMessage>,
    pub direct_reports: BTreeMap<String, &'a agent_source::CommitMessage>,
    pub links: Vec<(String, String)>,
    pub untracked: Vec<&'a agent_source::CommitMessage>,
}

impl<'a> TrailerScan<'a> {
    /// Parses trailers oldest commit first so the newest commit naming an item wins.
    fn collect(
        commits: &'a [agent_source::CommitMessage],
        store_host: &str,
        left: &mut Vec<LandCheckLeft>,
    ) -> Self {
        let mut trailer_tasks = BTreeMap::new();
        let mut direct_reports = BTreeMap::new();
        let mut links = Vec::new();
        let mut untracked = Vec::new();

        for c in commits.iter().rev() {
            let mut tasks = Vec::new();
            let mut reports = Vec::new();
            let mut any_trailer = false;
            for (key, value) in &c.trailers {
                let is_task = key.eq_ignore_ascii_case("task");
                if !is_task && !key.eq_ignore_ascii_case("resolves") {
                    continue;
                }
                any_trailer = true;
                match trailer_task_ids(value, store_host) {
                    Ok(ids) if is_task => tasks.extend(ids),
                    Ok(ids) => reports.extend(ids),
                    Err(reason) => left.push(LandCheckLeft {
                        id: format!("{key}: {value}"),
                        revision: c.id.clone(),
                        reason,
                    }),
                }
            }
            if !any_trailer {
                untracked.push(c);
                continue;
            }
            for t in &tasks {
                trailer_tasks.insert(t.clone(), c);
                for r in &reports {
                    links.push((t.clone(), r.clone()));
                }
            }
            if tasks.is_empty() {
                for r in reports {
                    direct_reports.insert(r, c);
                }
            }
        }

        Self {
            trailer_tasks,
            direct_reports,
            links,
            untracked,
        }
    }

    /// Applies `Task:` + `Resolves:` links first (so reports close with their tasks),
    /// then appends trailer-matched tasks and direct reports to `plan`.
    fn apply_links_and_plan(
        &self,
        land: &LandContext<'_>,
        versions: &mut HashMap<String, i64>,
        linked: &mut Vec<String>,
        left: &mut Vec<LandCheckLeft>,
        plan: &mut Vec<PlannedLanding>,
        transient_failure: &mut bool,
    ) {
        // Links first, so a report closes with the task that resolves it.
        for (task_id, report_id) in &self.links {
            match call_task_op(
                land.ctx,
                land.store,
                Some(task_id),
                TaskAction::Update(Box::new(TaskUpdateRequest {
                    id: task_id.clone(),
                    add_resolves: vec![report_id.clone()],
                    ..Default::default()
                })),
                None,
            ) {
                Ok(TaskReply::Item(it)) => {
                    versions.insert(it.id.clone(), it.version);
                    linked.push(format!("{task_id} resolves {report_id}"));
                }
                Ok(other) => left.push(LandCheckLeft {
                    id: task_id.clone(),
                    revision: String::new(),
                    reason: format!("unexpected task update reply: {other:?}"),
                }),
                Err(e) => {
                    *transient_failure |= land_write_is_transient(&e, task_id);
                    left.push(LandCheckLeft {
                        id: task_id.clone(),
                        revision: String::new(),
                        reason: format!("linking {report_id}: {e:#}"),
                    });
                }
            }
        }

        for (id, c) in &self.trailer_tasks {
            let detail = match land.show(id) {
                Ok(d) => d,
                Err(e) => {
                    *transient_failure |= land_write_is_transient(&e, id);
                    left.push(LandCheckLeft {
                        id: id.clone(),
                        revision: c.id.clone(),
                        reason: format!("{e:#}"),
                    });
                    continue;
                }
            };
            if detail.item.state.is_terminal() {
                left.push(LandCheckLeft {
                    id: id.clone(),
                    revision: c.id.clone(),
                    reason: format!("already {}", detail.item.state.as_str()),
                });
                continue;
            }
            let version = versions.get(id).copied().unwrap_or(detail.item.version);
            plan.push(PlannedLanding {
                id: id.clone(),
                revision: c.id.clone(),
                req: land.build_land_request(
                    id,
                    Some(version),
                    LAND_MATCH_TRAILER,
                    &c.id,
                    commit_resolution(c),
                    "",
                ),
                source: detail.item.source.clone(),
                parent_id: detail.item.parent_id.clone(),
                target_hosts: detail.item.target_hosts.clone(),
                head: String::new(),
                matched: Vec::new(),
            });
        }

        for (id, c) in &self.direct_reports {
            let detail = match land.show(id) {
                Ok(d) => d,
                Err(e) => {
                    *transient_failure |= land_write_is_transient(&e, id);
                    left.push(LandCheckLeft {
                        id: id.clone(),
                        revision: c.id.clone(),
                        reason: format!("{e:#}"),
                    });
                    continue;
                }
            };
            if detail.item.kind != TaskKind::Report {
                left.push(LandCheckLeft {
                    id: id.clone(),
                    revision: c.id.clone(),
                    reason: format!("{id} is not a report: name a task with Task:"),
                });
                continue;
            }
            if detail.item.state.is_terminal() {
                left.push(LandCheckLeft {
                    id: id.clone(),
                    revision: c.id.clone(),
                    reason: format!("already {}", detail.item.state.as_str()),
                });
                continue;
            }
            plan.push(PlannedLanding {
                id: id.clone(),
                revision: c.id.clone(),
                req: land.build_land_request(
                    id,
                    Some(detail.item.version),
                    LAND_MATCH_TRAILER,
                    &c.id,
                    commit_resolution(c),
                    "",
                ),
                source: detail.item.source.clone(),
                parent_id: detail.item.parent_id.clone(),
                target_hosts: detail.item.target_hosts.clone(),
                head: String::new(),
                matched: Vec::new(),
            });
        }
    }
}

/// The scan start for `source` (design S0 §9), and a line saying why when it
/// is not the plain continuation.
fn land_scan_start(
    src: &agent_source::LocalSource,
    source: &str,
    old_tip: Option<&str>,
    rescan_from: Option<&str>,
    tip: &str,
    items: &[TaskItem],
) -> anyhow::Result<(ScanStart, Option<String>)> {
    // A person's explicit start, for a line rewound behind the last scan.
    if let Some(from) = rescan_from {
        if !src.contains(from, tip)? {
            anyhow::bail!(
                "--rescan-from {} is not on the published line at {}",
                short_sha(from, 12),
                short_sha(tip, 12)
            );
        }
        let line = format!("rescanning from {} (--rescan-from)", short_sha(from, 12));
        return Ok((ScanStart::From(from.to_string()), Some(line)));
    }
    let first_run = |why: Option<String>| -> (ScanStart, Option<String>) {
        let oldest = items
            .iter()
            .filter(|it| !it.created_at.is_zero())
            .min_by_key(|it| it.created_at.timestamp());
        match oldest {
            Some(it) => {
                let secs = it.created_at.timestamp().as_second();
                let line = format!(
                    "{}scanning commits newer than the oldest open item {} ({})",
                    why.map(|w| format!("{w}; ")).unwrap_or_default(),
                    it.id,
                    it.created_at.timestamp().strftime("%Y-%m-%dT%H:%M:%SZ"),
                );
                (ScanStart::Since(secs), Some(line))
            }
            None => (
                ScanStart::Nothing,
                Some(format!(
                    "{}no open items for this source: no commits to scan",
                    why.map(|w| format!("{w}; ")).unwrap_or_default()
                )),
            ),
        }
    };
    let Some(old) = old_tip.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(first_run(Some("first scan".to_string())));
    };
    if old.eq_ignore_ascii_case(tip) {
        return Ok((ScanStart::Nothing, None));
    }
    // A checkout without the last scanned tip, or whose tip is behind it,
    // would rescan old commits and move the recorded tip backwards.
    let behind = || {
        anyhow::anyhow!(
            "this checkout is behind the last scan of {source} ({}): fetch first, or if the line was rewound, have a person run agent task land-check --source {source} --rescan-from <rev>",
            short_sha(old, 12)
        )
    };
    if !src.has_revision(old)? {
        return Err(behind());
    }
    if src.contains(old, tip)? {
        return Ok((ScanStart::From(old.to_string()), None));
    }
    if src.contains(tip, old)? {
        return Err(behind());
    }
    match src.merge_base(old, tip)? {
        Some(base) => {
            let line = format!(
                "history was rewritten since {}: scanning from the merge-base {}",
                short_sha(old, 12),
                short_sha(&base, 12)
            );
            Ok((ScanStart::From(base), Some(line)))
        }
        None => Ok(first_run(Some(format!(
            "history was rewritten since {} (no common ancestor)",
            short_sha(old, 12)
        )))),
    }
}

/// A trailer's task ids: `t12` expands against `store_host`; a full id is kept.
/// The value counts only when every token is an id (git also reads a prose
/// last paragraph of `Key: value` lines as trailers): otherwise the error
/// names the first token that is not.
pub(crate) fn trailer_task_ids(value: &str, store_host: &str) -> Result<Vec<String>, String> {
    value
        .split(|c: char| c == ',' || c.is_whitespace())
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(|tok| {
            let short = tok.strip_prefix('t').filter(|n| {
                !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) && !n.starts_with('0')
            });
            if short.is_some() {
                if store_host.is_empty() {
                    return Err(format!(
                        "{tok}: the store host is unknown, so a short id cannot expand"
                    ));
                }
                return Ok(format!("{store_host}-{tok}"));
            }
            match agent_store::task_items::parse_task_id(tok) {
                Ok(_) => Ok(tok.to_string()),
                Err(_) => Err(format!(
                    "{tok} is not a task id (use the short id, like t269)"
                )),
            }
        })
        .collect()
}

/// Verifies the checkout remote URL matches the source's pinned landing URL
/// (or on a first scan, the remote URL of its open items' head revisions).
fn verify_checkout_url(
    land: &LandContext<'_>,
    pinned_url: Option<&str>,
    items: &[TaskItem],
) -> anyhow::Result<()> {
    match pinned_url {
        Some(url) if !url.eq_ignore_ascii_case(&land.checkout_url) => anyhow::bail!(
            "checkout source URL {} is not {}, the URL {} is landed from (pass --dir for a checkout of the source)",
            quote(&land.checkout_url),
            quote(url),
            quote(land.source)
        ),
        Some(_) => Ok(()),
        None => {
            for it in items {
                let Ok(d) = land.show(&it.id) else {
                    continue;
                };
                let Some(url) = d
                    .refs
                    .iter()
                    .filter(|r| r.is_head && r.source.eq_ignore_ascii_case(land.source))
                    .map(|r| r.source_url.trim())
                    .find(|u| !u.is_empty())
                else {
                    continue;
                };
                if !url.eq_ignore_ascii_case(&land.checkout_url) {
                    anyhow::bail!(
                        "checkout source URL {} does not match {} of {}'s head revision (pass --dir for a checkout of the source)",
                        quote(&land.checkout_url),
                        quote(url),
                        it.id
                    );
                }
                break;
            }
            Ok(())
        }
    }
}

fn format_land_summary(summary: &LandCheckSummary) -> String {
    let mut out = format!(
        "Land check for {} against {} (tip {}): {} landed, {} left; {} commit(s) scanned{}.\n",
        clean_line(&summary.source),
        clean_line(&summary.published_line),
        short_sha(&summary.published_tip, 12),
        summary.landed.len(),
        summary.left.len(),
        summary.scanned,
        if summary.scan_recorded {
            ", tip recorded"
        } else {
            ""
        },
    );
    for l in &summary.linked {
        let _ = writeln!(out, "  linked {}", clean_line(l));
    }
    for l in &summary.landed {
        let _ = writeln!(
            out,
            "  landed {} ({} via {} -> {}, v{})",
            clean_line(&l.id),
            short_sha(&l.revision, 12),
            clean_line(&l.match_kind),
            short_sha(&l.landed_revision, 12),
            l.version,
        );
    }
    for l in &summary.left {
        let rev_label = if l.revision.is_empty() {
            "no revision".to_string()
        } else {
            short_sha(&l.revision, 12)
        };
        let _ = writeln!(
            out,
            "  left   {} ({}): {}",
            clean_line(&l.id),
            rev_label,
            clean_line(&l.reason),
        );
    }
    if let Some(u) = &summary.untracked {
        let _ = writeln!(
            out,
            "  untracked: {} commit(s) recorded on {}",
            u.commits.len(),
            if u.recorded_on.is_empty() {
                "(not recorded)".to_string()
            } else {
                clean_line(&u.recorded_on)
            }
        );
    }
    out
}

pub fn run_land_check(ctx: &Ctx, args: &LandCheckArgs) -> anyhow::Result<()> {
    let source = args.source.trim();
    if source.is_empty() {
        anyhow::bail!(
            "--source <source> is required: agent task land-check --source <source> [--dir DIR]"
        );
    }
    let person_refresh = refresh_capability(ctx, args.refresh)?;
    let src = task_source::open_task_source(
        ctx,
        &args.store,
        source,
        &args.dir,
        "--dir",
        &task_source::caller_cwd(ctx)?,
    )?;
    let checkout_url = task_source::required_remote_url(&src)?;
    let published_line = task_source::published_default_line(&src, person_refresh.as_ref())?;
    let tip = published_line.tip.clone();
    let rescan_from = match args.rescan_from.trim() {
        "" => None,
        raw => {
            require_person_capability(
                ctx,
                "--rescan-from moves land-check's recorded tip and is refused for agents: ask a person to run it",
            )?;
            Some(src.resolve_revision(raw)?.id)
        }
    };

    let reply = call_task_op(ctx, &args.store, None, TaskAction::ConfigShow, None)?;
    let TaskReply::Config(cfg) = reply else {
        anyhow::bail!("unexpected task config reply: {reply:?}");
    };
    let store_host = cfg.store_host.clone();
    let old_tip = cfg
        .land_scans
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(source))
        .map(|(_, v)| v.clone());

    let items = call_task_list(
        ctx,
        &args.store,
        TaskListRequest {
            source: source.to_string(),
            ..Default::default()
        },
    )?;
    let mut versions: HashMap<String, i64> =
        items.iter().map(|it| (it.id.clone(), it.version)).collect();

    let land = LandContext {
        ctx,
        store: &args.store,
        source,
        src,
        checkout_url,
        published_line,
        tip,
        old_tip,
    };

    // 0. The checkout must be the source's: the remote the source was last
    // scanned from, or on a first scan the remote of its open items' head
    // revisions (the store refuses a landing from another remote too).
    let pinned_url = cfg
        .land_urls
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(source))
        .map(|(_, v)| v.as_str());
    verify_checkout_url(&land, pinned_url, &items)?;

    // 1. The commits since the last scan.
    let (start, range_note) = land_scan_start(
        &land.src,
        source,
        land.old_tip.as_deref(),
        rescan_from.as_deref(),
        &land.tip,
        &items,
    )?;
    if let Some(line) = &range_note {
        let _ = writeln!(ctx.err(), "land-check: {line}");
    }
    let (scanned_from, scan) = match &start {
        ScanStart::From(x) => (
            x.clone(),
            Some(
                land.src
                    .commit_messages(Some(x), &land.tip, None, LAND_SCAN_CAP)?,
            ),
        ),
        ScanStart::Since(secs) => (
            format!("since {secs}"),
            Some(
                land.src
                    .commit_messages(None, &land.tip, Some(*secs), LAND_SCAN_CAP)?,
            ),
        ),
        ScanStart::Nothing => (String::new(), None),
    };
    let (commits, skipped_older) = match scan {
        Some(s) => (s.commits, s.exceeded_cap),
        None => (Vec::new(), false),
    };
    if skipped_older && let Some(oldest) = commits.last() {
        let _ = writeln!(
            ctx.err(),
            "land-check: read the newest {LAND_SCAN_CAP} commits; older ones before {} were skipped",
            short_sha(&oldest.id, 12)
        );
    }

    let mut landed = Vec::new();
    let mut left = Vec::new();
    let mut linked = Vec::new();

    // 2. Trailers, oldest commit first (the newest naming an item wins).
    let trailers = TrailerScan::collect(&commits, &store_host, &mut left);
    // A write that may succeed on a rerun withholds the tip; a refusal goes
    // to `left` and the tip still moves (design S0 §9, L1).
    let mut transient_failure = false;
    let mut plan: Vec<PlannedLanding> = Vec::new();
    trailers.apply_links_and_plan(
        &land,
        &mut versions,
        &mut linked,
        &mut left,
        &mut plan,
        &mut transient_failure,
    );

    // 3. Auto-done without a trailer: a task whose check passed at its head,
    // with that head on the line.
    plan_auto_landings(
        &land,
        &items,
        &commits,
        &trailers.trailer_tasks,
        &versions,
        &mut left,
        &mut plan,
    );

    // 4. Commits no trailer and no landing claimed.
    let untracked = filter_untracked_commits(&land, &commits, &plan, trailers.untracked)?;

    // 5. Write landings, record untracked commits, and advance the scan tip.
    let mut writer = LandWriter {
        land: &land,
        landed: &mut landed,
        left: &mut left,
        transient_failure,
    };
    let exec = writer.execute(plan, &untracked, &start, &commits);

    let summary = LandCheckSummary {
        source: source.to_string(),
        published_line: land.published_line.name.clone(),
        published_tip: land.tip.clone(),
        scanned_from,
        scanned: commits.len(),
        skipped_older,
        landed,
        left,
        linked,
        untracked: (!exec.untracked_lines.is_empty()).then_some(LandCheckUntracked {
            commits: exec.untracked_lines,
            recorded_on: exec.recorded_on,
        }),
        scan_recorded: exec.scan_recorded,
    };
    if args.json {
        return ctx.print_json(&summary);
    }
    ctx.write_out(&format_land_summary(&summary))
}
