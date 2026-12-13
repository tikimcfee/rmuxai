//! `agent friction`, `agent friction add`, `agent friction +1`, `agent friction list`,
//! `agent friction show`, `agent friction resolve`, `agent friction export`.
//!
//! Schema v3 stores friction entries as `kind = report` work items in the hub
//! task store (`OP_TASKS`). When the hub is unreachable, `add` and `+1` (without
//! `--if-version`) queue durably in the host's local task outbox.

use std::fmt::Write as _;
use std::io::Read as _;

use agent_base::gostd::{os, strconv};
use agent_base::util::{self, sanitize_terminal, shell_join};
use agent_bus::{
    OutboxAction, TaskAction, TaskCreateRequest, TaskDetail, TaskDoneRequest, TaskItem, TaskKind,
    TaskLinkKind, TaskListRequest, TaskNoteKind, TaskOutcome, TaskReply, TaskState,
    TaskVoteRequest, validate_host,
};
use agent_store::{AttachedCommand, CommandFilter, Time};
use chrono::TimeDelta;

use super::command::{ArgRule, Def, Doc};
use super::exit::ExitError;
use super::history::clip;
use super::root::{self, Ctx};
use super::task_outbox::{print_queued, queue_if_unreachable};
use super::task_route::{
    call_task_op, clean_inline_multiline, clean_line, is_store_unreachable, is_task_not_found,
    local_verified_host,
};

#[path = "friction_similar.rs"]
pub mod friction_similar;
use friction_similar::similar_friction;

/// The kinds a friction report can have; the first is the default for none given.
pub const FRICTION_KINDS: &[&str] = &[
    "other", "help", "error", "missing", "bug", "docs", "brief", "handover", "skill",
];

/// Valid `--status` filter values for `agent friction list` and `export`.
pub const FRICTION_FILTER_STATUSES: &[&str] = &[
    "open",
    "active",
    "blocked",
    "done",
    "cancelled",
    "resolved",
    "wontfix",
    "duplicate",
    "accepted",
];

/// add's exit code when it doesn't file because the summary looks like an
/// open report's.
pub const FRICTION_SIMILAR_EXIT_CODE: i32 = 3;

/// How far back add and +1 look for the caller's failed command.
const FRICTION_ATTACH_WINDOW: TimeDelta = TimeDelta::minutes(15);


/// Exact refusal returned by legacy `OP_FRICTION` and `OP_FRICTION_RESOLVE`
/// handlers in schema v3.
pub use agent_bus::FRICTION_MOVED_REFUSAL;

// `agent friction`

pub const DOC: Doc = Doc {
    use_line: "friction",
    short: "File what got in your way using agent, and read what others filed",
    long: r#"Friction files and reads fleet-wide reports stored as kind=report items in
the hub task store. If agent confuses you, gets in your way, or lacks
something you need, file it, then carry on with your work.

Kinds (--kind): help (a command's help confused you or left something out),
error (an error that didn't say what went wrong or what to do), missing (a
feature you needed), bug, docs (README, briefing), brief (a brief was
unclear), handover (a handover lost something), skill (the skill or
briefing misled), other (the default).

Check "agent friction list" first, and +1 a report that's already there.
add won't file a summary close to an open report's: it lists the matches and
exits 3, and --new files it anyway. add and +1 attach your last failed agent
command from the past 15 minutes; --no-command skips it. When the hub task
store is unreachable, add and +1 (without --if-version) queue locally and
drain when the hub is back ("agent task outbox").

IDs are task report ids (like t301 or workstation-t301). Pre-v3 legacy
numbers also resolve: 150 means friction:<this host>#150 and 13@laptop-2
means friction:laptop-2#13."#,
    example: r#"  agent friction list
  agent friction add "wait --timeout doesn't say what status it last saw" --kind error
  agent friction +1 t301 "hit it again with --next"
  agent friction show t301
  agent friction show 13@laptop-2
  agent friction resolve t301 --resolution "wait names the last status (abc1234)""#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            friction_add_def(),
            friction_vote_def(),
            friction_list_def(),
            friction_show_def(),
            friction_resolve_def(),
            friction_export_def(),
        ],
    )
}

/// Parsed friction ID ready to send to the hub task store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedFrictionId {
    /// ID string passed to `OP_TASKS` (e.g. `t301`, `hub-t301`,
    /// `friction:workstation#150`, `friction:laptop-2#13`).
    pub wire_id: String,
    /// When the caller named a legacy friction number (`150`, `#150`,
    /// `13@laptop-2`, or `friction:host#13`), holds `(host, number)` for the
    /// exact schema-v3 not-found message.
    pub legacy_friction: Option<(String, i64)>,
}

/// Parses a friction ID argument (`t301`, `hub-t301`, `150`, `#150`,
/// `13@laptop-2`, `#13@laptop-2`, `friction:host#n`, `finding:host#n`) into
/// the wire ID sent to `OP_TASKS`.
///
/// A bare number is always a legacy friction number on this host (never `tN`).
pub(crate) fn parse_friction_id(ctx: &Ctx, arg: &str) -> anyhow::Result<ParsedFrictionId> {
    let local_host = local_verified_host(ctx);
    parse_friction_id_with_host(&ctx.cfg().bus_dir(), &local_host, arg)
}

pub(crate) fn parse_friction_id_with_host(
    bus_dir: &str,
    local_host: &str,
    arg: &str,
) -> anyhow::Result<ParsedFrictionId> {
    let raw = arg.trim();
    if raw.is_empty() {
        anyhow::bail!(
            "{} isn't a friction id: pass a report id like t301 or a legacy number like 150 or 13@laptop-2 (agent friction list shows them)",
            strconv::quote(arg)
        );
    }

    if let Some(rest) = raw.strip_prefix("friction:") {
        let legacy = rest.rsplit_once('#').and_then(|(h, n_str)| {
            let n: i64 = n_str.parse().ok().filter(|n| *n >= 1)?;
            validate_host(h).ok()?;
            Some((h.to_string(), n))
        });
        return Ok(ParsedFrictionId {
            wire_id: raw.to_string(),
            legacy_friction: legacy,
        });
    }
    if raw.starts_with("finding:") {
        return Ok(ParsedFrictionId {
            wire_id: raw.to_string(),
            legacy_friction: None,
        });
    }

    if let Some((num_part, host_part)) = raw.split_once('@') {
        let n = parse_positive_friction_num(num_part).ok_or_else(|| {
            anyhow::anyhow!(
                "{} isn't a friction id: remote legacy ids look like 13@laptop-2 (agent friction list shows report ids)",
                strconv::quote(arg)
            )
        })?;
        validate_host(host_part)?;
        let canon = agent_bus::canonical_host(bus_dir, local_host, host_part);
        return Ok(ParsedFrictionId {
            wire_id: format!("friction:{canon}#{n}"),
            legacy_friction: Some((canon, n)),
        });
    }

    if let Some(n) = parse_positive_friction_num(raw) {
        return Ok(ParsedFrictionId {
            wire_id: format!("friction:{local_host}#{n}"),
            legacy_friction: Some((local_host.to_string(), n)),
        });
    }

    if is_short_task_id(raw) || agent_store::parse_task_id(raw).is_ok() {
        return Ok(ParsedFrictionId {
            wire_id: raw.to_string(),
            legacy_friction: None,
        });
    }

    anyhow::bail!(
        "{} isn't a friction id: pass a report id like t301 or a legacy number like 150 or 13@laptop-2 (agent friction list shows them)",
        strconv::quote(arg)
    )
}

fn parse_positive_friction_num(s: &str) -> Option<i64> {
    let s = s.strip_prefix('#').unwrap_or(s);
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok().filter(|n| *n >= 1)
}

pub(crate) use super::task_route::is_short_task_id;

/// Formats a report item ID for printed hints: returns the short form `t<N>`
/// when this host is the item's own store host (S0 decision 4), otherwise
/// returns `full_id` unchanged. Never dials the bus.
pub(crate) fn display_report_id(ctx: &Ctx, full_id: &str) -> String {
    let own = agent_bus::identity_host(ctx.cfg().bus_dir())
        .unwrap_or_else(|| ctx.cfg().host.clone());
    display_report_id_for_host(full_id, &own)
}

pub(crate) fn display_report_id_for_host(full_id: &str, own_host: &str) -> String {
    if let Ok((host, seq)) = agent_store::parse_task_id(full_id)
        && !own_host.is_empty()
        && host.eq_ignore_ascii_case(own_host)
    {
        return format!("t{seq}");
    }
    full_id.to_string()
}

/// Replaces a store "task not found" error for a legacy friction ref with the
/// exact schema-v3 message.
pub(crate) fn translate_legacy_not_found(
    parsed: &ParsedFrictionId,
    err: anyhow::Error,
) -> anyhow::Error {
    if let Some((host, num)) = &parsed.legacy_friction {
        let want = format!("task {:?} not found", parsed.wire_id.trim());
        if is_task_not_found(&err, &parsed.wire_id) || format!("{err:#}").contains(&want) {
            return anyhow::anyhow!(
                "no friction #{num} from {host}; reports now have ids like t301 (agent friction list)"
            );
        }
    }
    err
}

/// Encodes optional friction `--kind` (when non-default) and `--practice`
/// path as clean leading header lines above `detail`.
pub(crate) fn encode_report_body(kind: &str, practice_path: &str, detail: &str) -> String {
    agent_bus::encode_report_body_headers(kind, practice_path, detail)
}

/// Extracts optional leading `Kind:` / `Practice:` headers written by
/// [`encode_report_body`], returning `(kind, practice_path, remaining_detail)`.
pub(crate) fn parse_report_body(body: &str) -> (Option<&str>, Option<&str>, &str) {
    agent_bus::parse_report_body_headers(body)
}

/// Maps a schema-v3 report item's `(state, outcome)` back to the legacy
/// friction status string (`open`, `resolved`, `wontfix`, `duplicate`).
pub(crate) fn report_compat_status(state: TaskState, outcome: Option<TaskOutcome>) -> &'static str {
    agent_bus::report_compat_status(state.as_str(), outcome.map(TaskOutcome::as_str).unwrap_or(""))
}

/// Returns the effective friction kind of a report (`import` note meta takes
/// precedence, then leading `Kind:` header in `body`, else `"other"`).
pub(crate) fn report_kind(item: &TaskItem, notes: Option<&[agent_bus::TaskNote]>) -> String {
    if let Some(notes) = notes {
        for n in notes {
            if n.kind == TaskNoteKind::Import
                && let Some(k) = n
                    .meta
                    .get("kind")
                    .or_else(|| n.meta.get("friction_kind"))
                    .and_then(|v| v.as_str())
                && !k.trim().is_empty()
            {
                return k.trim().to_string();
            }
        }
    }
    if let (Some(k), _, _) = parse_report_body(&item.body) {
        return k.to_string();
    }
    "other".to_string()
}

/// Returns the effective practice path of a report (`import` note meta takes
/// precedence, then leading `Practice:` header in `body`).
pub(crate) fn report_practice_path(
    item: &TaskItem,
    notes: Option<&[agent_bus::TaskNote]>,
) -> String {
    if let Some(notes) = notes {
        for n in notes {
            if n.kind == TaskNoteKind::Import
                && let Some(p) = n.meta.get("practice_path").and_then(|v| v.as_str())
                && !p.trim().is_empty()
            {
                return p.trim().to_string();
            }
        }
    }
    if let (_, Some(p), _) = parse_report_body(&item.body) {
        return p.to_string();
    }
    String::new()
}

/// Parses `error_signature` as an [`AttachedCommand`] when it is JSON of one.
pub(crate) fn parse_attached_command(error_signature: &str) -> Option<AttachedCommand> {
    let trimmed = error_signature.trim();
    if !trimmed.starts_with('{') {
        return None;
    }
    let c: AttachedCommand = serde_json::from_str(trimmed).ok()?;
    if c.args.is_empty() && c.error.is_empty() {
        return None;
    }
    Some(c)
}

// `agent friction add`

pub const FRICTION_ADD: Doc = Doc {
    use_line: "add \"summary\"",
    short: "File a friction report in the hub task store",
    long: r#"Add files a friction report (kind=report) in the hub task store: a one-line
summary of what got in your way, optionally with a kind and more detail.

If your last failed agent command (same AGENT_NAME, or for a person, same
directory) ran in the past 15 minutes, it's attached in error_signature, and
add says so; --no-command skips it.

If the summary is close to an open report's on the hub, add doesn't file:
it lists the matches and exits 3. "agent friction +1 ID" adds your vote to
one of them; --new files yours anyway.

Once filed, add lists up to three work items like it from this host's
index server (agent index serve; its work corpus: reports and closed tasks,
with how they were fixed) under "Seen before:". With no server here, or
none answering within 2 s, it says so in one line and goes on; -q and
--json leave it out.

When the hub task store is unreachable, add queues the report in this host's
local outbox and exits 0; it is delivered automatically when the hub is back."#,
    example: r#"  agent friction add "send's help doesn't say the message is typed into the terminal" --kind help
  agent friction add "no way to wait for several agents at once" --kind missing --detail "..."
  agent friction add "status says unknown for aider agents" --kind bug --detail-file notes.md --new"#,
    args: ArgRule::Exact(1),
    exclusive: &[&["detail", "detail-file"]],
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent friction add`.
#[derive(clap::Args, Debug, Clone)]
pub struct FrictionAddArgs {
    #[arg(long = "detail", value_name = "string", default_value = "", help = "More detail")]
    pub detail: String,
    #[arg(
        long = "detail-file",
        value_name = "string",
        default_value = "",
        help = "Read the detail from a file (\"-\" for stdin)",
    )]
    pub detail_file: String,
    // The help is "Kind: " and FRICTION_KINDS joined (a test checks).
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "other",
        help = "Kind: other, help, error, missing, bug, docs, brief, handover, skill",
    )]
    pub kind: String,
    #[arg(long = "new", help = "File even if it looks like an open report")]
    pub new: bool,
    #[arg(long = "no-command", help = "Don't attach your last failed command")]
    pub no_command: bool,
    #[arg(
        long = "practice",
        value_name = "string",
        default_value = "",
        help = "Optional practice store file path cited by this report (e.g. rules/10-how-to-work.md)"
    )]
    pub practice: String,
    #[arg(long = "json", help = "Print the created report (or queued outbox receipt) as JSON")]
    pub json: bool,
    /// The positional arguments, checked against FRICTION_ADD.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn friction_add_def() -> Def {
    leaf!(FRICTION_ADD, FrictionAddArgs, run_friction_add)
}

/// Who is running the command, as friction/roster record it: the agent's name,
/// or "user" for a person; and the agent's recorded parent (Go: frictionCaller).
pub fn friction_caller(ctx: &Ctx) -> (String, String) {
    let name = ctx.caller_agent();
    if name.is_empty() {
        return ("user".to_string(), String::new());
    }
    let parent = match ctx.store().map(|s| s.get_agent(&name)) {
        Ok(Ok(Some(a))) => a.spawned_by,
        _ => String::new(),
    };
    (name, parent)
}

/// The caller's newest failed agent command from the past
/// FRICTION_ATTACH_WINDOW (by AGENT_NAME, or for a person, by directory), or
/// None. Friction's own commands don't count: add exits non-zero when it
/// doesn't file.
fn last_failed_command(ctx: &Ctx, no_command: bool) -> Option<AttachedCommand> {
    if no_command {
        return None;
    }
    let mut f = CommandFilter {
        by_agent: true,
        agent: ctx.caller_agent(),
        failed: true,
        since: Time::now() - FRICTION_ATTACH_WINDOW,
        limit: 20,
        ..Default::default()
    };
    if f.agent.is_empty() {
        f.cwd = os::getwd().unwrap_or_default();
    }
    let recs = ctx.store().ok()?.list_commands(&f).ok()?;
    recs.into_iter()
        .find(|r| !is_friction_command(&r.args))
        .map(|r| AttachedCommand {
            args: r.args,
            exit_code: r.exit_code,
            error: r.error,
            at: r.started_at,
        })
}

/// Whether a command line (without "agent") runs friction or one of its
/// subcommands.
fn is_friction_command(args: &[String]) -> bool {
    let (cmd, _) = root::find(root::tree(), args);
    let path = cmd.path_below_root();
    path == "friction" || path.starts_with("friction ")
}

/// What was attached, for add's and +1's line, e.g. ", with your failed
/// command from 3m ago: agent wait x --for idel (exit 1)".
fn describe_attached(c: Option<&AttachedCommand>) -> String {
    let Some(c) = c else {
        return String::new();
    };
    let a = age(Time::now() - c.at);
    let when = if a == "now" {
        "just now".to_string()
    } else {
        format!("{a} ago")
    };
    format!(
        ", with your failed command from {when}: {} (exit {})",
        clip(&format!("agent {}", shell_join(&c.args)), 80),
        c.exit_code
    )
}

/// Creates a friction report in the hub task store (or queues it in the local
/// outbox when the hub is unreachable) and returns the created `TaskItem` if
/// applied immediately (`None` when queued).
pub(crate) fn add_report(
    ctx: &Ctx,
    args: &FrictionAddArgs,
) -> anyhow::Result<Option<TaskItem>> {
    let summary = args.args[0].trim().to_string();
    if summary.is_empty() {
        anyhow::bail!("the summary is empty: say in one line what got in your way");
    }
    if summary.contains(['\r', '\n']) {
        anyhow::bail!(
            "the summary must be one line; put the rest in --detail or --detail-file"
        );
    }
    if !FRICTION_KINDS.contains(&args.kind.as_str()) {
        return Err(unknown_choice("kind", &args.kind, FRICTION_KINDS));
    }
    let practice_path = args.practice.trim().to_string();
    if !practice_path.is_empty() {
        let store_root = super::practice::configured_store_root(ctx).ok().flatten();
        let ddir = std::path::PathBuf::from(agent_base::gostd::filepath::dir(
            &ctx.cfg().database_path,
        ));
        agent_practice::view::validate_existing_store_path(
            store_root.as_deref(),
            &ddir,
            &practice_path,
        )?;
    }
    let mut detail = args.detail.clone();
    if !args.detail_file.is_empty() {
        let data = if args.detail_file == "-" {
            let mut buf = Vec::new();
            std::io::stdin()
                .read_to_end(&mut buf)
                .map_err(|e| anyhow::anyhow!("reading --detail-file: read /dev/stdin: {e}"))?;
            buf
        } else {
            os::read_file(&args.detail_file)
                .map_err(|e| anyhow::anyhow!("reading --detail-file: {e}"))?
        };
        detail = String::from_utf8_lossy(&data).into_owned();
    }
    let detail = detail.trim().to_string();

    if !args.new {
        match call_task_op(
            ctx,
            "",
            None,
            TaskAction::List(TaskListRequest {
                kind: Some(TaskKind::Report),
                all: false,
                ..Default::default()
            }),
            None,
        ) {
            Ok(TaskReply::Items(open)) => {
                let similar = similar_friction(&summary, &open);
                if !similar.is_empty() {
                    if args.json {
                        let matches: Vec<serde_json::Value> = similar
                            .iter()
                            .map(|f| {
                                serde_json::json!({
                                    "id": f.id,
                                    "kind": report_kind(f, None),
                                    "summary": f.title,
                                })
                            })
                            .collect();
                        ctx.print_json(&serde_json::json!({
                            "error": "similar",
                            "similar": matches,
                        }))?;
                    } else {
                        let mut out = String::from("Similar reports:\n");
                        for f in &similar {
                            let k = report_kind(f, None);
                            let _ = writeln!(
                                out,
                                "  {} {} {}",
                                clean_line(&f.id),
                                k,
                                clip(&clean_line(&f.title), 100)
                            );
                        }
                        ctx.write_out(&out)?;
                    }
                    let id = clean_line(&similar[0].id);
                    return Err(anyhow::Error::new(ExitError::new(
                        FRICTION_SIMILAR_EXIT_CODE,
                        anyhow::anyhow!(
                            "not filed: it looks like {id}; if it's the same, agent friction +1 {id} \"your note\"; if not, re-run with --new"
                        ),
                    )));
                }
            }
            Ok(other) => anyhow::bail!("unexpected task list reply: {other:?}"),
            Err(err) if is_store_unreachable(&err) => {
                // Skip similarity check when hub is unreachable; create below
                // will queue the entry into the local outbox.
            }
            Err(err) => return Err(err),
        }
    }

    let attached = last_failed_command(ctx, args.no_command);
    let error_signature = match &attached {
        Some(c) => serde_json::to_string(c)?,
        None => String::new(),
    };
    let req = TaskCreateRequest {
        title: summary,
        body: encode_report_body(&args.kind, &practice_path, &detail),
        source: "rmuxai".to_string(),
        kind: TaskKind::Report,
        error_signature,
        origin_host: local_verified_host(ctx),
        ..Default::default()
    };

    let attached_error = attached.as_ref().map(|c| c.error.clone()).unwrap_or_default();
    match call_task_op(ctx, "", None, TaskAction::Create(req.clone()), None) {
        Ok(TaskReply::Item(item)) => {
            if args.json {
                ctx.print_json(&item)?;
            } else {
                ctx.write_out(&format!(
                    "Filed report {} ({}){}.\n",
                    clean_line(&item.id),
                    args.kind,
                    describe_attached(attached.as_ref())
                ))?;
                super::index::print_seen_before(ctx, &item.title, &attached_error, &item.id);
            }
            Ok(Some(item))
        }
        Ok(other) => anyhow::bail!("unexpected task create reply: {other:?}"),
        Err(err) if is_store_unreachable(&err) => {
            let queued = queue_if_unreachable(ctx, &OutboxAction::Create(req.clone()), err)?;
            print_queued(ctx, &queued, args.json)?;
            if !args.json {
                super::index::print_seen_before(ctx, &req.title, &attached_error, "");
            }
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

pub fn run_friction_add(ctx: &Ctx, args: &FrictionAddArgs) -> anyhow::Result<()> {
    add_report(ctx, args)?;
    Ok(())
}

// `agent friction +1`

pub const FRICTION_VOTE: Doc = Doc {
    use_line: "+1 <id> [\"note\"]",
    aliases: &["vote"],
    short: "Add your vote to a friction report",
    long: r#"+1 records that a report got in your way too, with an optional note, and
your last failed agent command from the past 15 minutes (--no-command skips
it). A vote on a duplicate goes to its original.

When the hub task store is unreachable and --if-version is not given, +1
queues locally in the host's task outbox and drains when the hub is back."#,
    example: r#"  agent friction +1 t301
  agent friction +1 t301 "same with --next"
  agent friction +1 13@laptop-2 --if-version 2"#,
    args: ArgRule::Range(1, 2),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent friction +1`.
#[derive(clap::Args, Debug, Clone)]
pub struct FrictionVoteArgs {
    #[arg(long = "no-command", help = "Don't attach your last failed command")]
    pub no_command: bool,
    #[arg(
        long = "if-version",
        alias = "version",
        value_name = "int",
        value_parser = super::flags::parse_int,
        help = "Apply only if the report is at version N (never queued when hub is unreachable)"
    )]
    pub if_version: Option<i64>,
    #[arg(long = "json", help = "Print the updated report (or queued outbox receipt) as JSON")]
    pub json: bool,
    /// The positional arguments, checked against FRICTION_VOTE.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn friction_vote_def() -> Def {
    leaf!(FRICTION_VOTE, FrictionVoteArgs, run_friction_vote)
}

pub fn run_friction_vote(ctx: &Ctx, args: &FrictionVoteArgs) -> anyhow::Result<()> {
    let parsed = parse_friction_id(ctx, &args.args[0])?;
    let attached = last_failed_command(ctx, args.no_command);
    let error_signature = match &attached {
        Some(c) => serde_json::to_string(c)?,
        None => String::new(),
    };
    let note = args
        .args
        .get(1)
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    let req = TaskVoteRequest {
        id: parsed.wire_id.clone(),
        note,
        error_signature,
        expected_version: args.if_version,
    };

    match call_task_op(
        ctx,
        "",
        Some(&parsed.wire_id),
        TaskAction::Vote(req.clone()),
        None,
    ) {
        Ok(TaskReply::Detail(detail)) => {
            if args.json {
                return ctx.print_json(&detail);
            }
            let votes = detail
                .notes
                .iter()
                .filter(|n| n.kind == TaskNoteKind::Vote)
                .count();
            let via_dup = detail
                .notes
                .iter()
                .rev()
                .find(|n| n.kind == TaskNoteKind::Vote)
                .and_then(|n| n.meta.get("via_duplicate"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let redirected = via_dup
                .or_else(|| {
                    detail
                        .item
                        .links
                        .iter()
                        .find(|l| {
                            l.kind == TaskLinkKind::Duplicate
                                && l.report_id == detail.item.id
                                && (l.task_id == parsed.wire_id
                                    || l.task_id.ends_with(&format!("-{}", parsed.wire_id)))
                        })
                        .map(|l| l.task_id.clone())
                })
                .or_else(|| {
                    (parsed.legacy_friction.is_none()
                        && detail.item.id != parsed.wire_id
                        && !detail.item.id.ends_with(&format!("-{}", parsed.wire_id)))
                    .then(|| parsed.wire_id.clone())
                })
                .map(|d| format!("; {} is a duplicate of it", clean_line(&d)))
                .unwrap_or_default();
            ctx.write_out(&format!(
                "Voted on report {} (now +{votes}{redirected}){}.\n",
                clean_line(&detail.item.id),
                describe_attached(attached.as_ref())
            ))
        }
        Ok(other) => anyhow::bail!("unexpected task vote reply: {other:?}"),
        Err(err) if args.if_version.is_none() && is_store_unreachable(&err) => {
            let queued = queue_if_unreachable(ctx, &OutboxAction::Vote(req), err)?;
            print_queued(ctx, &queued, args.json)
        }
        Err(err) => Err(translate_legacy_not_found(&parsed, err)),
    }
}

// `agent friction list`

pub const FRICTION_LIST: Doc = Doc {
    use_line: "list",
    short: "List friction reports from the hub task store",
    long: r#"List shows friction reports (kind=report) from the hub task store, one line
each: id, state (unless all open), host, age, who filed it, and the summary.
By default it lists non-terminal reports; --all includes closed ones.

--host filters reports by the host they were filed from (origin_host).
--status takes open, active, blocked, done, cancelled, resolved, wontfix,
duplicate, all, or several separated by commas."#,
    example: r#"  agent friction list
  agent friction list --all --kind help
  agent friction list --by lead --json
  agent friction list --host laptop-2"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent friction list`.
#[derive(clap::Args, Debug, Clone)]
pub struct FrictionListArgs {
    #[arg(long = "all", help = "Include closed reports (done and cancelled)")]
    pub all: bool,
    #[arg(
        long = "by",
        value_name = "string",
        default_value = "",
        help = "Only reports filed by this agent (\"user\" for people)",
    )]
    pub by: String,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Only reports filed from this host (origin_host)"
    )]
    pub host: String,
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(long = "kind", value_name = "string", default_value = "", help = "Only this kind")]
    pub kind: String,
    #[arg(
        long = "status",
        value_name = "string",
        default_value = "",
        help = "open, active, blocked, done, cancelled, resolved, wontfix, duplicate, all; comma-separated",
    )]
    pub status: String,
    /// The positional arguments, checked against FRICTION_LIST.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn friction_list_def() -> Def {
    leaf!(FRICTION_LIST, FrictionListArgs, run_friction_list)
}

/// Validated filter options shared by `list` and `export`.
struct ReportFilter {
    statuses: Vec<String>,
    include_closed: bool,
    kind: String,
    by: String,
    origin_host: String,
}

fn build_report_filter(
    ctx: &Ctx,
    all: bool,
    status: &str,
    kind: &str,
    by: &str,
    host: &str,
    default_all: bool,
) -> anyhow::Result<ReportFilter> {
    let status_arg = if all {
        let given = status.trim();
        if !given.is_empty() && given != "all" {
            anyhow::bail!(
                "--all means --status all: pass one of --all or --status {}",
                strconv::quote(given)
            );
        }
        "all"
    } else {
        status.trim()
    };
    let statuses = if status_arg.is_empty() {
        Vec::new()
    } else {
        parse_friction_statuses(status_arg)?
    };
    if !kind.is_empty() && !FRICTION_KINDS.contains(&kind) {
        return Err(unknown_choice("kind", kind, FRICTION_KINDS));
    }
    let origin_host = if host.trim().is_empty() {
        String::new()
    } else {
        let h = host.trim();
        validate_host(h)?;
        agent_bus::canonical_host(ctx.cfg().bus_dir(), &local_verified_host(ctx), h)
    };
    let include_closed = if status_arg == "all" {
        true
    } else if !statuses.is_empty() {
        statuses.iter().any(|s| {
            matches!(
                s.as_str(),
                "done" | "cancelled" | "resolved" | "wontfix" | "duplicate"
            )
        })
    } else {
        default_all
    };
    Ok(ReportFilter {
        statuses,
        include_closed,
        kind: kind.to_string(),
        by: by.trim().to_string(),
        origin_host,
    })
}

fn report_matches_status(item: &TaskItem, want: &str) -> bool {
    match want {
        "open" => item.state == TaskState::Open,
        "active" | "accepted" => {
            item.state == TaskState::Active
        }
        "blocked" => item.state == TaskState::Blocked,
        "done" => item.state == TaskState::Done,
        "cancelled" => item.state == TaskState::Cancelled,
        "resolved" => {
            item.state == TaskState::Done
                && !matches!(
                    item.outcome,
                    Some(TaskOutcome::Wontfix | TaskOutcome::Duplicate)
                )
        }
        "wontfix" => {
            (item.state == TaskState::Done && item.outcome == Some(TaskOutcome::Wontfix))
                || item.state == TaskState::Cancelled
        }
        "duplicate" => {
            item.state == TaskState::Done && item.outcome == Some(TaskOutcome::Duplicate)
        }
        _ => false,
    }
}

fn report_matches_by(created_by: &str, want: &str) -> bool {
    if want.is_empty() {
        return true;
    }
    if created_by.eq_ignore_ascii_case(want) {
        return true;
    }
    let actor = created_by.split_once('@').map_or(created_by, |(a, _)| a);
    if actor.eq_ignore_ascii_case(want) {
        return true;
    }
    // Historical `--by user` matches person@<host> as well as legacy user@<host>.
    if want.eq_ignore_ascii_case("user") && actor.eq_ignore_ascii_case("person") {
        return true;
    }
    false
}

fn query_reports(ctx: &Ctx, filter: &ReportFilter) -> anyhow::Result<Vec<TaskItem>> {
    let reply = call_task_op(
        ctx,
        "",
        None,
        TaskAction::List(TaskListRequest {
            kind: Some(TaskKind::Report),
            origin_host: filter.origin_host.clone(),
            all: filter.include_closed,
            ..Default::default()
        }),
        None,
    )?;
    let TaskReply::Items(mut items) = reply else {
        anyhow::bail!("unexpected task list reply: {reply:?}");
    };
    items.retain(|it| {
        if !filter.statuses.is_empty()
            && !filter.statuses.iter().any(|s| report_matches_status(it, s))
        {
            return false;
        }
        if !filter.kind.is_empty() && report_kind(it, None) != filter.kind {
            return false;
        }
        if !filter.by.is_empty() && !report_matches_by(&it.created_by, &filter.by) {
            return false;
        }
        true
    });
    // Newest first.
    items.sort_by(|a, b| {
        b.created_at
            .0
            .cmp(&a.created_at.0)
            .then_with(|| b.id.cmp(&a.id))
    });
    Ok(items)
}

pub fn run_friction_list(ctx: &Ctx, args: &FrictionListArgs) -> anyhow::Result<()> {
    let filter = build_report_filter(
        ctx,
        args.all,
        &args.status,
        &args.kind,
        &args.by,
        &args.host,
        false,
    )?;
    let items = query_reports(ctx, &filter)?;
    if args.json {
        return ctx.print_json(&items);
    }
    if items.is_empty() {
        let filtered = !filter.statuses.is_empty()
            || !filter.kind.is_empty()
            || !filter.by.is_empty()
            || !filter.origin_host.is_empty();
        if !filtered && !filter.include_closed {
            let all_count = match call_task_op(
                ctx,
                "",
                None,
                TaskAction::List(TaskListRequest {
                    kind: Some(TaskKind::Report),
                    all: true,
                    ..Default::default()
                }),
                None,
            ) {
                Ok(TaskReply::Items(all)) => all.len(),
                _ => 0,
            };
            if all_count == 0 {
                ctx.write_out("No friction reports filed yet.\n")?;
                ctx.hint(
                    r#"if agent gets in your way, file it: agent friction add "what happened" --kind help|error|missing|bug|docs"#,
                );
                return Ok(());
            }
            let in_all = if all_count == 1 {
                "1 report in all".to_string()
            } else {
                format!("{all_count} reports in all")
            };
            return ctx.write_out(&format!(
                "No open reports ({in_all}: agent friction list --all).\n"
            ));
        }
        if !filter.origin_host.is_empty() {
            return ctx.write_out(&format!(
                "No matching reports from host {} (try agent friction list --all --host {}).\n",
                filter.origin_host, filter.origin_host
            ));
        }
        return ctx.write_out("No matching reports (try agent friction list --all).\n");
    }
    ctx.write_out(&format_report_list(&items, &Time::now()))
}

/// The error for a flag value that isn't one of choices, suggesting close
/// ones (Go: unknownChoice).
pub fn unknown_choice(what: &str, value: &str, choices: &[&str]) -> anyhow::Error {
    let similar = util::similar(value, choices);
    if !similar.is_empty() {
        return anyhow::anyhow!(
            "unknown {what} {}; did you mean {}? (want {})",
            strconv::quote(value),
            util::or_list(&similar, None),
            choices.join(", ")
        );
    }
    anyhow::anyhow!(
        "unknown {what} {} (want {})",
        strconv::quote(value),
        choices.join(", ")
    )
}

/// Reads a comma-separated `--status`; "all" is every status (empty vec).
fn parse_friction_statuses(s: &str) -> anyhow::Result<Vec<String>> {
    let mut statuses = Vec::new();
    for part in s.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if part == "all" {
            return Ok(Vec::new());
        }
        if FRICTION_FILTER_STATUSES.contains(&part) {
            statuses.push(part.to_string());
        } else {
            let mut choices = FRICTION_FILTER_STATUSES.to_vec();
            choices.push("all");
            return Err(unknown_choice("status", part, &choices));
        }
    }
    Ok(statuses)
}

fn state_label(item: &TaskItem) -> String {
    match (item.state, item.outcome) {
        (TaskState::Done, Some(TaskOutcome::Wontfix)) => "done/wontfix".to_string(),
        (TaskState::Done, Some(TaskOutcome::Duplicate)) => "done/duplicate".to_string(),
        (s, _) => s.as_str().to_string(),
    }
}

/// Renders reports one per line under a header. The STATE column only appears
/// if some report isn't `open`.
pub fn format_report_list(entries: &[TaskItem], now: &Time) -> String {
    let mut id_w = "ID".len();
    let mut state_w = "STATE".len();
    let mut host_w = "HOST".len();
    let mut by_w = "BY".len();
    let mut show_state = false;
    let mut show_host = false;
    for f in entries {
        id_w = id_w.max(clean_line(&f.id).len());
        let st = state_label(f);
        if f.state != TaskState::Open {
            show_state = true;
            state_w = state_w.max(st.len());
        }
        let h = clean_line(&f.origin_host);
        if !h.is_empty() {
            show_host = true;
            host_w = host_w.max(h.len());
        }
        by_w = by_w.max(clean_line(&f.created_by).len());
    }
    let mut b = String::new();
    let mut row = |id: &str, state: &str, host: &str, age_s: &str, by: &str, title: &str| {
        let _ = write!(b, "{id:<id_w$} ");
        if show_state {
            let _ = write!(b, "{state:<state_w$} ");
        }
        if show_host {
            let _ = write!(b, "{host:<host_w$} ");
        }
        let _ = writeln!(b, "{age_s:>4} {by:<by_w$} {title}");
    };
    row("ID", "STATE", "HOST", "AGE", "BY", "SUMMARY");
    for f in entries {
        let st = if f.state == TaskState::Open {
            String::new()
        } else {
            state_label(f)
        };
        let host = clean_line(&f.origin_host);
        let by = clean_line(&f.created_by);
        let title = clip(&clean_line(&f.title), 100);
        row(
            &clean_line(&f.id),
            &st,
            &host,
            &age(*now - Time(f.created_at.0)),
            &by,
            &title,
        );
    }
    b
}

/// Renders a duration as a short age: "now", "5m", "3h", "12d".
pub fn age(d: TimeDelta) -> String {
    if d < TimeDelta::minutes(1) {
        "now".to_string()
    } else if d < TimeDelta::hours(1) {
        format!("{}m", d.num_minutes())
    } else if d < TimeDelta::hours(48) {
        format!("{}h", d.num_hours())
    } else {
        format!("{}d", d.num_hours() / 24)
    }
}

// `agent friction show`

pub const FRICTION_SHOW: Doc = Doc {
    use_line: "show <id>",
    short: "Show everything about a friction report",
    long: r#"Show prints a friction report in full: who filed it, from which host, its
detail, attached failed command (error_signature), votes, linked tasks and
duplicates, and resolution.

ID can be a report id (t301, workstation-t301) or a pre-v3 legacy number
(150 for this host's friction #150, or 13@laptop-2 for laptop-2's #13)."#,
    example: r#"  agent friction show t301
  agent friction show t301 --json
  agent friction show 150
  agent friction show 13@laptop-2"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent friction show`.
#[derive(clap::Args, Debug, Clone)]
pub struct FrictionShowArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    /// The positional arguments, checked against FRICTION_SHOW.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn friction_show_def() -> Def {
    leaf!(FRICTION_SHOW, FrictionShowArgs, run_friction_show)
}

pub fn run_friction_show(ctx: &Ctx, args: &FrictionShowArgs) -> anyhow::Result<()> {
    let parsed = parse_friction_id(ctx, &args.args[0])?;
    let reply = call_task_op(
        ctx,
        "",
        Some(&parsed.wire_id),
        TaskAction::Show {
            id: parsed.wire_id.clone(),
        },
        None,
    )
    .map_err(|e| translate_legacy_not_found(&parsed, e))?;
    let TaskReply::Detail(detail) = reply else {
        anyhow::bail!("unexpected task show reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&detail);
    }
    ctx.write_out(&format_report_show(&detail))
}

pub fn format_report_show(d: &TaskDetail) -> String {
    let item = &d.item;
    let votes: Vec<_> = d
        .notes
        .iter()
        .filter(|n| n.kind == TaskNoteKind::Vote)
        .collect();
    let kind = report_kind(item, Some(&d.notes));
    let practice = report_practice_path(item, Some(&d.notes));
    let (_, _, clean_detail) = parse_report_body(&item.body);

    let mut b = String::new();
    let legacy_suffix = if item.legacy_ref.is_empty() {
        String::new()
    } else {
        format!(" [{}]", clean_line(&item.legacy_ref))
    };
    let _ = writeln!(
        b,
        "{} {}, {}, +{} (v{}){}: {}",
        clean_line(&item.id),
        kind,
        state_label(item),
        votes.len(),
        item.version,
        legacy_suffix,
        clean_line(&item.title)
    );
    let host_part = if item.origin_host.is_empty() {
        String::new()
    } else {
        format!(" on {}", clean_line(&item.origin_host))
    };
    let source_part = if item.source.is_empty() {
        String::new()
    } else {
        format!(", source {}", clean_line(&item.source))
    };
    let _ = writeln!(
        b,
        "Filed by {}{host_part}, {}{source_part}",
        clean_line(&item.created_by),
        stamp(&Time(item.created_at.0)),
    );
    if !item.owner.is_empty() {
        let _ = writeln!(b, "Owner: {}", clean_line(&item.owner));
    }
    if !practice.is_empty() {
        let _ = writeln!(b, "Practice: {}", clean_line(&practice));
    }
    if !item.error_signature.is_empty() {
        if let Some(c) = parse_attached_command(&item.error_signature) {
            let _ = writeln!(b, "Command: {}", format_attached(&c, None));
        } else {
            let _ = writeln!(
                b,
                "Error: {}",
                clean_inline_multiline(&item.error_signature, "       ")
            );
        }
    }
    if !clean_detail.is_empty() {
        let _ = write!(b, "\n{}\n\n", sanitize_terminal(clean_detail));
    }
    if !item.resolution.is_empty() || item.state.is_terminal() {
        let closed_at = if item.closed_at.is_zero() {
            String::new()
        } else {
            format!(", {}", stamp(&Time(item.closed_at.0)))
        };
        let res = clean_inline_multiline(&item.resolution, "  ");
        match item.outcome {
            Some(TaskOutcome::Wontfix) => {
                let _ = writeln!(b, "Won't fix{closed_at}{}", note_part(&res));
            }
            Some(TaskOutcome::Duplicate) => {
                let orig = item
                    .links
                    .iter()
                    .find(|l| l.kind == TaskLinkKind::Duplicate && l.task_id == item.id)
                    .map(|l| clean_line(&l.report_id))
                    .unwrap_or_default();
                if orig.is_empty() {
                    let _ = writeln!(b, "Duplicate{closed_at}{}", note_part(&res));
                } else {
                    let _ = writeln!(b, "Duplicate of {orig}{closed_at}{}", note_part(&res));
                }
            }
            Some(o) => {
                let _ = writeln!(b, "Resolved ({}{closed_at}){}", o.as_str(), note_part(&res));
            }
            None if item.state == TaskState::Cancelled => {
                let _ = writeln!(b, "Cancelled{closed_at}{}", note_part(&res));
            }
            None => {
                let _ = writeln!(b, "Resolved{closed_at}{}", note_part(&res));
            }
        }
    }

    let resolving_tasks: Vec<String> = item
        .links
        .iter()
        .filter(|l| l.kind == TaskLinkKind::Resolves && l.report_id == item.id)
        .map(|l| clean_line(&l.task_id))
        .collect();
    if !resolving_tasks.is_empty() {
        let _ = writeln!(b, "Resolved by tasks: {}", resolving_tasks.join(", "));
    }

    let duplicates: Vec<String> = item
        .links
        .iter()
        .filter(|l| l.kind == TaskLinkKind::Duplicate && l.report_id == item.id)
        .map(|l| clean_line(&l.task_id))
        .collect();
    if !duplicates.is_empty() {
        b.push_str("Duplicates:\n");
        for dup in &duplicates {
            let _ = writeln!(b, "  {dup}");
        }
    }

    if !votes.is_empty() {
        b.push_str("Votes:\n");
        for v in &votes {
            let _ = writeln!(
                b,
                "  {} {}{}",
                stamp(&Time(v.created_at.0)),
                clean_line(&v.author),
                note_part(&clean_inline_multiline(&v.body, "    "))
            );
            if let Some(sig) = v.meta.get("error_signature").and_then(|s| s.as_str()) {
                if let Some(c) = parse_attached_command(sig) {
                    let _ = writeln!(b, "    command: {}", format_attached(&c, None));
                } else if !sig.trim().is_empty() {
                    let _ = writeln!(b, "    error: {}", clean_line(sig));
                }
            }
        }
    }

    let other_notes: Vec<_> = d
        .notes
        .iter()
        .filter(|n| n.kind != TaskNoteKind::Vote && !n.body.trim().is_empty())
        .collect();
    if !other_notes.is_empty() {
        b.push_str("Notes:\n");
        for n in other_notes {
            let _ = writeln!(
                b,
                "  {} [{}] {}: {}",
                stamp(&Time(n.created_at.0)),
                n.kind.as_str(),
                clean_line(&n.author),
                clean_inline_multiline(&n.body, "    ")
            );
        }
    }
    b
}

pub fn note_part(note: &str) -> String {
    if note.is_empty() {
        return String::new();
    }
    format!(": {note}")
}

/// A time as friction prints it, in local time: "2026-10-24 14:02".
pub fn stamp(t: &Time) -> String {
    t.local().0.format("%Y-%m-%d %H:%M").to_string()
}

/// Renders an attached command, e.g. "agent wait x --for idel (exit 1,
/// 2026-10-24 14:02): invalid status", with the command line wrapped in code
/// (Markdown backticks), if given.
fn format_attached(c: &AttachedCommand, code: Option<fn(&str) -> String>) -> String {
    let mut line = format!("agent {}", shell_join(&c.args));
    if let Some(code) = code {
        line = code(&line);
    }
    let mut s = format!("{line} (exit {}, {})", c.exit_code, stamp(&c.at));
    if !c.error.is_empty() {
        s += ": ";
        s += &clean_line(&c.error);
    }
    s
}

// `agent friction resolve`

pub const FRICTION_RESOLVE: Doc = Doc {
    use_line: "resolve <id> (--resolution TEXT | --wontfix --resolution TEXT | --dup OTHER_ID)",
    short: "Close a friction report: fixed, won't fix, or duplicate",
    long: r#"Resolve closes an open or active friction report in the hub task store:

  --resolution TEXT              fixed; says how (a commit, a command); --note is an alias
  --wontfix --resolution TEXT    not going to change; says why
  --dup OTHER_ID                 duplicates another report (linked as duplicate)
  --if-version N                 close only if the report is still at version N"#,
    example: r#"  agent friction resolve t301 --resolution "wait names the last status (abc1234)"
  agent friction resolve t302 --wontfix --resolution "keys is raw by design; use send"
  agent friction resolve t303 --dup t301"#,
    args: ArgRule::Exact(1),
    exclusive: &[&["wontfix", "dup"]],
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent friction resolve`.
#[derive(clap::Args, Debug, Clone)]
pub struct FrictionResolveArgs {
    #[arg(
        long = "dup",
        value_name = "string",
        default_value = "",
        help = "Close it as a duplicate of this report",
    )]
    pub dup: String,
    #[arg(
        long = "resolution",
        alias = "note",
        value_name = "string",
        default_value = "",
        help = "How it was fixed, or why it won't be (alias: --note)",
    )]
    pub resolution: String,
    #[arg(long = "wontfix", help = "Close it as won't fix")]
    pub wontfix: bool,
    #[arg(
        long = "if-version",
        alias = "version",
        value_name = "int",
        value_parser = super::flags::parse_int,
        help = "Apply only if the report is at version N"
    )]
    pub if_version: Option<i64>,
    #[arg(long = "json", help = "Print the closed report as JSON")]
    pub json: bool,
    /// The positional arguments, checked against FRICTION_RESOLVE.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn friction_resolve_def() -> Def {
    leaf!(FRICTION_RESOLVE, FrictionResolveArgs, run_friction_resolve)
}

pub(crate) fn build_resolve_request(
    ctx: &Ctx,
    args: &FrictionResolveArgs,
) -> anyhow::Result<(ParsedFrictionId, TaskDoneRequest)> {
    let parsed = parse_friction_id(ctx, &args.args[0])?;
    let mut resolution = args.resolution.trim().to_string();
    let dup_id = if args.dup.trim().is_empty() {
        String::new()
    } else {
        let dup = parse_friction_id(ctx, &args.dup)?;
        if dup.wire_id == parsed.wire_id {
            anyhow::bail!("report {} can't be a duplicate of itself", parsed.wire_id);
        }
        dup.wire_id
    };

    if dup_id.is_empty() && resolution.is_empty() {
        anyhow::bail!(
            "--resolution (or --note) is required: say how it was fixed, or with --wontfix, why it won't be (or close it with --dup ID)"
        );
    }
    if !dup_id.is_empty() && resolution.is_empty() {
        resolution = format!("duplicate of {dup_id}");
    }

    let outcome = if args.wontfix {
        Some(TaskOutcome::Wontfix)
    } else if !dup_id.is_empty() {
        Some(TaskOutcome::Duplicate)
    } else {
        Some(TaskOutcome::Note)
    };

    let req = TaskDoneRequest {
        id: parsed.wire_id.clone(),
        note: resolution.clone(),
        force_reason: String::new(),
        resolution,
        outcome,
        duplicate_of: dup_id,
        expected_version: args.if_version,
    };
    Ok((parsed, req))
}

pub fn run_friction_resolve(ctx: &Ctx, args: &FrictionResolveArgs) -> anyhow::Result<()> {
    let (parsed, req) = build_resolve_request(ctx, args)?;
    let dup_target = req.duplicate_of.clone();
    let reply = call_task_op(
        ctx,
        "",
        Some(&parsed.wire_id),
        TaskAction::Done(req),
        None,
    )
    .map_err(|e| translate_legacy_not_found(&parsed, e))?;
    let TaskReply::Item(item) = reply else {
        anyhow::bail!("unexpected task done reply: {reply:?}");
    };
    if args.json {
        return ctx.print_json(&item);
    }
    let id = clean_line(&item.id);
    if args.wontfix {
        ctx.write_out(&format!("Closed report {id} as wontfix (v{}).\n", item.version))
    } else if !dup_target.is_empty() {
        ctx.write_out(&format!(
            "Closed report {id} as a duplicate of {} (v{}).\n",
            clean_line(&dup_target),
            item.version
        ))
    } else {
        ctx.write_out(&format!("Resolved report {id} (v{}).\n", item.version))
    }
}

// `agent friction export`

pub const FRICTION_EXPORT: Doc = Doc {
    use_line: "export",
    short: "Write friction reports as Markdown",
    long: r#"Export writes friction reports from the hub task store as Markdown to stdout,
one section per report, grouped by state/outcome. By default it writes every
report; --status, --host, --kind and --by filter as for list."#,
    example: r#"  agent friction export
  agent friction export --status resolved
  agent friction export --host laptop-2"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent friction export`.
#[derive(clap::Args, Debug, Clone)]
pub struct FrictionExportArgs {
    #[arg(
        long = "by",
        value_name = "string",
        default_value = "",
        help = "Only reports filed by this agent (\"user\" for people)",
    )]
    pub by: String,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Only reports filed from this host (origin_host)"
    )]
    pub host: String,
    #[arg(long = "kind", value_name = "string", default_value = "", help = "Only this kind")]
    pub kind: String,
    #[arg(
        long = "status",
        value_name = "string",
        default_value = "",
        help = "open, active, blocked, done, cancelled, resolved, wontfix, duplicate, all; comma-separated (default: all)",
    )]
    pub status: String,
    /// The positional arguments, checked against FRICTION_EXPORT.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn friction_export_def() -> Def {
    leaf!(FRICTION_EXPORT, FrictionExportArgs, run_friction_export)
}

pub fn run_friction_export(ctx: &Ctx, args: &FrictionExportArgs) -> anyhow::Result<()> {
    let filter = build_report_filter(
        ctx,
        false,
        &args.status,
        &args.kind,
        &args.by,
        &args.host,
        true,
    )?;
    let entries = query_reports(ctx, &filter)?;
    let scope = if filter.origin_host.is_empty() {
        "fleet".to_string()
    } else {
        filter.origin_host
    };
    ctx.write_out(&format_report_export(&entries, &scope))
}

/// Wraps s in a code span, with a fence of more backticks than s has in a
/// row.
pub fn markdown_code(s: &str) -> String {
    let mut fence = "`".to_string();
    while s.contains(&fence) {
        fence.push('`');
    }
    let s = if s.starts_with('`') || s.ends_with('`') {
        format!(" {s} ")
    } else {
        s.to_string()
    };
    format!("{fence}{s}{fence}")
}

fn export_bucket(item: &TaskItem) -> &'static str {
    match (item.state, item.outcome) {
        (TaskState::Open, _) => "Open",
        (TaskState::Active, _) => "Active",
        (TaskState::Blocked, _) => "Blocked",
        (TaskState::Done, Some(TaskOutcome::Wontfix)) => "Won't fix",
        (TaskState::Done, Some(TaskOutcome::Duplicate)) => "Duplicates",
        (TaskState::Done, _) => "Resolved",
        (TaskState::Cancelled, _) => "Cancelled",
    }
}

/// Renders reports as Markdown, grouped by lifecycle section.
pub fn format_report_export(entries: &[TaskItem], scope: &str) -> String {
    let mut b = String::new();
    let _ = writeln!(b, "# Friction reports ({scope})");
    if entries.is_empty() {
        b.push_str("\nNo entries.\n");
        return b;
    }
    const SECTIONS: &[&str] = &[
        "Open",
        "Active",
        "Blocked",
        "Resolved",
        "Won't fix",
        "Duplicates",
        "Cancelled",
    ];
    for section in SECTIONS {
        let group: Vec<&TaskItem> = entries
            .iter()
            .filter(|f| export_bucket(f) == *section)
            .collect();
        if group.is_empty() {
            continue;
        }
        let _ = writeln!(b, "\n## {section}");
        for f in group {
            let kind = report_kind(f, None);
            let practice = report_practice_path(f, None);
            let (_, _, clean_detail) = parse_report_body(&f.body);
            let _ = write!(b, "\n### {} {}\n\n", f.id, f.title);
            let host_part = if f.origin_host.is_empty() {
                String::new()
            } else {
                format!(" on {}", f.origin_host)
            };
            let _ = writeln!(
                b,
                "{kind}. Filed by {}{host_part}, {}.",
                f.created_by,
                stamp(&Time(f.created_at.0))
            );
            if !f.resolution.is_empty() {
                let closed = if f.closed_at.is_zero() {
                    String::new()
                } else {
                    format!(" ({})", stamp(&Time(f.closed_at.0)))
                };
                match f.outcome {
                    Some(TaskOutcome::Wontfix) => {
                        let _ = writeln!(b, "Won't fix{closed}: {}.", f.resolution);
                    }
                    Some(TaskOutcome::Duplicate) => {
                        let _ = writeln!(b, "Duplicate{closed}: {}.", f.resolution);
                    }
                    _ => {
                        let _ = writeln!(b, "Resolved{closed}: {}.", f.resolution);
                    }
                }
            }
            if !practice.is_empty() {
                let _ = writeln!(b, "Practice: {practice}");
            }
            if let Some(c) = parse_attached_command(&f.error_signature) {
                let _ = writeln!(b, "\nCommand: {}", format_attached(&c, Some(markdown_code)));
            } else if !f.error_signature.is_empty() {
                let _ = writeln!(b, "\nError: {}", f.error_signature);
            }
            if !clean_detail.is_empty() {
                let _ = writeln!(b, "\n{clean_detail}");
            }
        }
    }
    b
}

#[cfg(test)]
#[path = "friction_test.rs"]
pub(crate) mod friction_test;
