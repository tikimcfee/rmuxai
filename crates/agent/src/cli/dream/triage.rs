//! Dream triage and reporting verbs: `agent dream friction dup`,
//! `agent dream roster note`, `agent dream limitation`, and
//! `agent dream finding`.

use std::fmt::Write as _;
use std::path::Path;

use agent_dream::gather;
use agent_store::{Dream, DreamItem, DreamWorker, ROLE_DREAMER, ROLE_GENERATOR, ROLE_SWEEPER};

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::friction::friction_similar::similar_friction;
use crate::cli::friction::{
    FrictionAddArgs, FrictionResolveArgs, add_report, display_report_id, report_kind,
    run_friction_resolve,
};
use crate::cli::history::clip;
use crate::cli::root::Ctx;
use crate::cli::roster::{self, RosterNoteArgs};
use crate::cli::task_outbox;
use crate::cli::task_route;

use super::run::stamp_now;
use super::scope::{read_roots, read_scope};
use super::sources::{list_reports_for_dream, lookup_report_for_dream, report_in};
use super::verbs::{ANY_ROLE, DREAMER, own_worker};

// `agent dream friction`

pub const FRICTION: Doc = Doc {
    use_line: "friction",
    short: "Triage friction reports for your dream: duplicates",
    long: r#"The dream agent's friction triage. It never resolves a report as fixed:
that is for the people working on the tool.

  dup <id> <original>     close a report as a duplicate of another

Each records the reports it changed in the dream as it left them, so the
next dream doesn't take its own triage for news. Only a dream's own agent
runs it."#,
    example: r#"  agent dream friction dup t302 t301"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

// `agent dream roster note`

pub const ROSTER: Doc = Doc {
    use_line: "roster",
    short: "Note how a harness and model did, from a session your dream reviewed",
    long: r#"Roster note records a model evaluation on this host's roster (agent roster
note) from a dream: --by is the dream's agent, and --session must be one of
the sessions the dream was given to review. It takes roster note's flags
otherwise. Only a dream's own agent runs it."#,
    example: r#"  agent dream roster note claude/claude-haiku-5-5 --task edit --verdict good --session claude:3f3a9c "renamed across 12 files cleanly""#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub const ROSTER_NOTE: Doc = Doc {
    use_line: "note HARNESS/MODEL[@EFFORT] \"what happened\"",
    short: "Record a roster note from a session your dream reviewed",
    long: r#"Note records how a harness and model did on a task, as agent roster note
does, written by your dream's agent. --session must name a session your
dream was given (its digest lists them): a note rests on evidence the
dream reviewed. --by can't be given."#,
    example: r#"  agent dream roster note claude/claude-haiku-5-5 --task edit --verdict good --session claude:3f3a9c "renamed across 12 files cleanly""#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

pub fn roster_def() -> Def {
    Def::group(&ROSTER, vec![roster_note_def()])
}

pub fn roster_note_def() -> Def {
    leaf!(ROSTER_NOTE, RosterNoteArgs, run_roster_note)
}

pub fn run_roster_note(ctx: &Ctx, args: &RosterNoteArgs) -> anyhow::Result<()> {
    let d = own_worker(ctx, "roster note", DREAMER)?.0;
    if !args.by.trim().is_empty() {
        anyhow::bail!("--by is the dream's own agent ({}); leave it out", d.agent);
    }
    let session = args.session.trim();
    if session.is_empty() {
        anyhow::bail!("--session is required: a session your dream was given, as HARNESS:ID");
    }
    let given: Vec<String> = ctx
        .store()?
        .dream_items(d.id)?
        .into_iter()
        .filter(|i| i.kind == gather::KIND_SESSION && i.key.starts_with(session))
        .map(|i| i.key)
        .collect();
    match given.len() {
        0 => anyhow::bail!(
            "{session} is no session dream #{} was given: a roster note cites one its digest lists",
            d.id
        ),
        1 => {}
        _ => anyhow::bail!(
            "{session} names {} sessions of the dream: give more of the id",
            given.len()
        ),
    }
    roster::roster_note_by(ctx, args, d.agent.clone())
}

pub fn friction_def() -> Def {
    Def::group(&FRICTION, vec![friction_dup_def()])
}

/// Records friction reports in dream d at their fingerprint now.
fn record_friction_reports(ctx: &Ctx, d: &Dream, ids: &[&str]) -> anyhow::Result<()> {
    let store = ctx.store()?;
    let votes = store.list_report_vote_counts().unwrap_or_default();
    for id in ids {
        let Some(f) = lookup_report_for_dream(ctx, id)? else {
            continue;
        };
        let fi = report_in(ctx, &f, votes.get(&f.id).copied().unwrap_or(0));
        let display = fi.display();
        store.set_dream_item(
            d.id,
            &DreamItem {
                kind: gather::KIND_FRICTION.to_string(),
                key: f.id.clone(),
                fingerprint: fi.fingerprint(),
                summary: format!("{display} {}: {}", fi.kind, clip(&f.title, 100)),
                read: format!("agent friction show {display}"),
            },
        )?;
    }
    Ok(())
}

pub const FRICTION_DUP: Doc = Doc {
    use_line: "dup <id> <original-id>",
    short: "Close a friction report as a duplicate of another",
    long: r#"Dup closes an open or active report as a duplicate of another report
in the hub task store (agent friction resolve --dup)."#,
    example: "  agent dream friction dup t302 t301",
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct FrictionDupArgs {
    #[arg(
        long = "note",
        value_name = "string",
        default_value = "",
        help = "Why they're the same"
    )]
    pub note: String,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn friction_dup_def() -> Def {
    leaf!(FRICTION_DUP, FrictionDupArgs, run_friction_dup)
}

pub fn run_friction_dup(ctx: &Ctx, args: &FrictionDupArgs) -> anyhow::Result<()> {
    let d = own_worker(ctx, "friction dup", DREAMER)?.0;
    triage_dup(ctx, &d, &args.args[0], &args.args[1], &args.note)
}

/// Closes report `id` as a duplicate of `original` for dream d, recording
/// both as the dream left them: the dup verb, and an approved idea.
pub(crate) fn triage_dup(
    ctx: &Ctx,
    d: &Dream,
    id: &str,
    original: &str,
    note: &str,
) -> anyhow::Result<()> {
    let resolved_id = lookup_report_for_dream(ctx, id)?
        .map(|it| it.id)
        .unwrap_or_else(|| id.to_string());
    let resolved_orig = lookup_report_for_dream(ctx, original)?
        .map(|it| it.id)
        .unwrap_or_else(|| original.to_string());
    run_friction_resolve(
        ctx,
        &FrictionResolveArgs {
            dup: resolved_orig.clone(),
            resolution: note.to_string(),
            wontfix: false,
            if_version: None,
            json: false,
            args: vec![resolved_id.clone()],
        },
    )?;
    record_friction_reports(ctx, d, &[&resolved_id, &resolved_orig])
}

// `agent dream limitation`

pub const LIMITATION: Doc = Doc {
    use_line: "limitation \"summary\"",
    short: "File friction about dreaming itself",
    long: r#"Limitation files a friction report (kind other) about what got in the way of
dreaming: a verb that was missing, an item that couldn't be read. If the
summary is close to an open report's, it files nothing and names that report.
Only a dream's own agent runs it."#,
    example: r#"  agent dream limitation "no way to read a subagent's transcript from the digest""#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct LimitationArgs {
    #[arg(
        long = "detail",
        value_name = "string",
        default_value = "",
        help = "More detail"
    )]
    pub detail: String,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn limitation_def() -> Def {
    leaf!(LIMITATION, LimitationArgs, run_limitation)
}

pub fn run_limitation(ctx: &Ctx, args: &LimitationArgs) -> anyhow::Result<()> {
    // Name the worker that filed it: a global dream's record names only its
    // first agent, the synthesizer.
    let (d, w) = own_worker(ctx, "limitation", ANY_ROLE)?;
    let summary = args.args[0].trim().to_string();
    let open = list_reports_for_dream(ctx, false)?;
    if let Some(f) = similar_friction(&summary, &open).first() {
        return ctx.write_out(&format!(
            "Not filed: it looks like {} ({}): {}\n",
            f.id,
            report_kind(f, None),
            clip(&f.title, 100)
        ));
    }
    let mut detail = args.detail.trim().to_string();
    if !detail.is_empty() {
        detail += "\n\n";
    }
    detail += &format!("Filed by dream #{} ({}).", d.id, w.agent);
    if let Some(item) = add_report(
        ctx,
        &FrictionAddArgs {
            detail,
            detail_file: String::new(),
            kind: "other".to_string(),
            new: true,
            no_command: true,
            practice: String::new(),
            json: false,
            args: vec![summary],
        },
    )? {
        record_friction_reports(ctx, &d, &[&item.id])?;
    }
    Ok(())
}

// `agent dream finding` — files a hub report (`kind = report`, `source = <project>`).

const FINDING_MACHINE: &str = "machine";
const FINDING_KINDS: &[&str] = &[
    "stale-doc",
    "doc-kind",
    "uncommitted",
    "unpushed",
    "stray",
    "install",
    "rename",
    "bug",
    "other",
];
const MAX_FINDING_SUMMARY: usize = 200;
const MAX_FINDING_WORD: usize = 40;
const MAX_FINDING_CITE: usize = 200;
const MAX_FINDING_DETAIL: usize = 4000;

pub const DREAM_FINDING: Doc = Doc {
    use_line: "finding <summary>",
    short: "File a report: something wrong with the system as it is now (a dream's agent)",
    long: r#"Finding files what you found wrong with the system as it is now as a
report in the hub task store (kind=report, source=<project>): a doc that
says what is no longer so (stale-doc) or holds what belongs in another
kind of doc (doc-kind), work left uncommitted or unpushed, a stray
worktree or scratch dir, an install behind its repo, a rename left half
done, a bug.

<summary> says what is wrong, in one line; --detail the rest (where,
what shows it, what would fix it); --kind what sort; --cite each source
that shows it (commit:<hash>, claude:<session>, friction:<uid>, a path),
at least one. --project is the directory it is about (a project dream's
own by default; machine for the machine as a whole). A dreamer, sweeper
or synthesizer files; a critic doesn't."#,
    example: r#"  agent dream finding "docs/HANDOFF.md names agents that no longer run" --kind stale-doc --cite commit:ec04227 --detail "agent fleet shows app-builder; HANDOFF names app-m2-agy""#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct DreamFindingArgs {
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "The project directory it is about (machine: the machine as a whole)"
    )]
    pub project: String,
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "other",
        help = "stale-doc, doc-kind, uncommitted, unpushed, stray, install, rename, bug or other"
    )]
    pub kind: String,
    #[arg(
        long = "detail",
        value_name = "string",
        default_value = "",
        help = "The rest: what you saw, where, and what would fix it"
    )]
    pub detail: String,
    #[arg(
        long = "cite",
        value_name = "stringArray",
        help = "What shows it (commit:<hash>, claude:<session>, a path); repeatable"
    )]
    pub cite: Vec<String>,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn dream_finding_def() -> Def {
    leaf!(DREAM_FINDING, DreamFindingArgs, run_dream_finding)
}

fn finding_project_arg(ctx: &Ctx, arg: &str) -> anyhow::Result<String> {
    if arg == FINDING_MACHINE {
        return Ok(String::new());
    }
    let home = std::env::var("HOME").unwrap_or_default();
    let expanded = match arg.strip_prefix("~/") {
        Some(rest) => format!("{home}/{rest}"),
        None if arg == "~" => home,
        None => arg.to_string(),
    };
    let abs =
        agent_base::gostd::filepath::clean(&std::path::absolute(&expanded)?.to_string_lossy());
    let resolved = |p: &str| std::fs::canonicalize(p).unwrap_or_else(|_| p.into());
    let want = resolved(&abs);
    let mut dirs = read_scope(ctx)?;
    dirs.extend(read_roots(ctx)?);
    if let Some(d) = dirs.into_iter().find(|d| resolved(d) == want) {
        return Ok(d);
    }
    anyhow::bail!(
        "{abs} isn't a project in the dream scope (agent dream scope list); --project machine files one about the machine as a whole"
    )
}

fn finding_project_source(project: &str) -> String {
    if project.is_empty() {
        return FINDING_MACHINE.to_string();
    }
    Path::new(project)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| project.to_string())
}

/// Validated, normalized finding ready to submit to the hub task store.
struct ValidatedFinding {
    summary: String,
    source: String,
    body: String,
}

impl ValidatedFinding {
    fn parse(
        ctx: &Ctx,
        d: &Dream,
        w: &DreamWorker,
        args: &DreamFindingArgs,
    ) -> anyhow::Result<Self> {
        if args.cite.is_empty() {
            anyhow::bail!("--cite each source that shows it, at least one: a report is cited work");
        }
        let project = if args.project.is_empty() {
            if d.project.is_empty() {
                anyhow::bail!(
                    "--project names the directory it is about (machine for the machine as a whole)"
                );
            }
            d.project.clone()
        } else {
            finding_project_arg(ctx, &args.project)?
        };
        let summary = args.args[0]
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if summary.is_empty() {
            anyhow::bail!("a report needs a summary: what is wrong, in one line");
        }
        if summary.chars().count() > MAX_FINDING_SUMMARY {
            anyhow::bail!(
                "the summary is {} characters: keep it to one line of {MAX_FINDING_SUMMARY} at most, and put the rest in --detail",
                summary.chars().count()
            );
        }
        if summary.chars().any(char::is_control) {
            anyhow::bail!("the summary has control characters: write it as plain text");
        }
        if summary.to_lowercase().contains("[from ") {
            anyhow::bail!("a summary says what is wrong; it doesn't start a message (\"[from ...\")");
        }
        let kind = args.kind.trim();
        if kind.is_empty()
            || kind.chars().count() > MAX_FINDING_WORD
            || kind.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            anyhow::bail!("--kind is one word ({})", FINDING_KINDS.join(", "));
        }
        for c in &args.cite {
            if c.trim().is_empty()
                || c.chars().count() > MAX_FINDING_CITE
                || c.chars().any(|ch| ch.is_whitespace() || ch.is_control())
            {
                anyhow::bail!(
                    "--cite {c:?}: one source per --cite, with no spaces, at most {MAX_FINDING_CITE} characters (commit:<hash>, claude:<session>, a path)"
                );
            }
        }
        let detail = args.detail.trim();
        if detail.chars().count() > MAX_FINDING_DETAIL {
            anyhow::bail!(
                "--detail is {} characters: keep it under {MAX_FINDING_DETAIL}, and cite where the rest is",
                detail.chars().count()
            );
        }
        if detail
            .chars()
            .any(|c| c.is_control() && c != '\n' && c != '\t')
        {
            anyhow::bail!("--detail has control characters: write it as plain text");
        }
        if detail.to_lowercase().contains("[from ") {
            anyhow::bail!(
                "--detail says what is wrong; it doesn't quote a message (\"[from ...\")"
            );
        }
        let source = finding_project_source(&project);
        let mut rest = String::new();
        if !detail.is_empty() {
            rest.push_str(detail);
            rest.push_str("\n\n");
        }
        let _ = writeln!(rest, "cites: {}", args.cite.join(", "));
        let _ = writeln!(rest, "filed_by: dream #{} ({})", d.id, w.agent);
        let body = agent_bus::encode_report_body_headers(kind, "", rest.trim_end());
        Ok(Self {
            summary,
            source,
            body,
        })
    }
}

pub fn run_dream_finding(ctx: &Ctx, args: &DreamFindingArgs) -> anyhow::Result<()> {
    let (d, w) = own_worker(
        ctx,
        "finding",
        &[ROLE_DREAMER, ROLE_SWEEPER, ROLE_GENERATOR],
    )?;
    let finding = ValidatedFinding::parse(ctx, &d, &w, args)?;

    let create_req = agent_bus::TaskCreateRequest {
        title: finding.summary.clone(),
        body: finding.body,
        source: finding.source.clone(),
        kind: agent_bus::TaskKind::Report,
        origin_host: ctx.cfg().host.clone(),
        ..Default::default()
    };
    let reply = match task_route::call_task_op(
        ctx,
        "",
        None,
        agent_bus::TaskAction::Create(create_req.clone()),
        None,
    ) {
        Ok(r) => r,
        Err(err) => {
            let queued = task_outbox::queue_if_unreachable(
                ctx,
                &agent_bus::OutboxAction::Create(create_req),
                err,
            )?;
            ctx.store()?.append_dream_diary(
                d.id,
                &format!(
                    "{} queued report (outbox #{}) about {}: {}",
                    stamp_now(),
                    queued.outbox_seq,
                    finding.source,
                    finding.summary
                ),
            )?;
            return task_outbox::print_queued(ctx, &queued, false);
        }
    };
    let item_id = match reply {
        agent_bus::TaskReply::Item(item) => item.id,
        other => anyhow::bail!("unexpected task store reply for dream finding: {other:?}"),
    };
    ctx.store()?.append_dream_diary(
        d.id,
        &format!(
            "{} filed report {item_id} about {}: {}",
            stamp_now(),
            finding.source,
            finding.summary
        ),
    )?;
    let display = display_report_id(ctx, &item_id);
    ctx.write_out(&format!(
        "Filed report {display} (source {}).\n",
        finding.source
    ))
}
