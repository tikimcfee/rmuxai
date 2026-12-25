//! Dream target selection, reviewed cursor construction, host gathering, and
//! `agent dream gather`.

use std::fmt::Write as _;

use agent_dream::evidence;
use agent_dream::gather::{self, Cursor, Gathered, Item, KINDS};
use agent_store::{DREAM_KIND_GLOBAL, DreamOf, gojson};
use jiff::Timestamp;
use serde::Serialize;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::dream_evidence;
use crate::cli::root::Ctx;

use super::scope::{NO_SCOPE, read_floor, read_roots, read_scope, refresh_scope, scope_dir};
use super::sources::HostSources;

/// What a dream is over: one scoped project, or the machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Target {
    Project(String),
    Global,
}

impl Target {
    pub(super) fn of(&self) -> DreamOf {
        match self {
            Target::Project(dir) => DreamOf::project(dir),
            Target::Global => DreamOf::global(),
        }
    }

    /// "over /srv/app", "over the machine".
    pub(super) fn over(&self) -> String {
        match self {
            Target::Project(dir) => format!("over {dir}"),
            Target::Global => "over the machine (global)".to_string(),
        }
    }
}

/// The reviewed cursor for a dream over target, as the store has it. A
/// project's covers that project, and its last committed dream is that
/// project's (or one from before projects). The global dream's covers the
/// whole scope, its last committed dream is the last global one, and a
/// memory directory counts as reviewed only as a global dream left it.
fn cursor(ctx: &Ctx, target: &Target) -> anyhow::Result<Cursor> {
    let store = ctx.store()?;
    let mut reviewed = store.reviewed_fingerprints()?;
    let roots = match target {
        Target::Project(_) => Vec::new(),
        Target::Global => read_roots(ctx)?,
    };
    let scope = match target {
        Target::Project(dir) => vec![dir.clone()],
        Target::Global => {
            reviewed.retain(|(kind, _), _| kind != gather::KIND_MEMORY);
            reviewed.extend(
                store
                    .reviewed_fingerprints_by(DREAM_KIND_GLOBAL)?
                    .into_iter()
                    .filter(|((kind, _), _)| kind == gather::KIND_MEMORY),
            );
            read_scope(ctx)?
        }
    };
    Ok(Cursor {
        reviewed,
        dream_agents: store.dream_agents()?,
        last_committed: store
            .last_committed_dream_of(&target.of())?
            .map(|d| d.started_at.timestamp()),
        now: Timestamp::now(),
        scope,
        floor: read_floor(ctx)?,
        roots,
    })
}

/// What the next dream would be: its target and what it gathers. When no
/// target was asked for and no project has anything, `g` is quiet and
/// `quiet` says why for each project.
pub(super) struct Plan {
    pub(super) target: Target,
    pub(super) g: Gathered,
    pub(super) quiet: Vec<(String, String)>,
}

/// --project as a scope dir: made absolute, and in the scope.
fn project_arg(ctx: &Ctx, dir: &str) -> anyhow::Result<String> {
    let dir = scope_dir(dir)?;
    if !read_scope(ctx)?.contains(&dir) {
        anyhow::bail!(
            "{dir} isn't in the dream scope: --project takes one of its directories (agent dream scope list shows them)"
        );
    }
    Ok(dir)
}

/// The target --project and --global ask for, or None for the pick.
pub(super) fn target_arg(ctx: &Ctx, project: &str, global: bool) -> anyhow::Result<Option<Target>> {
    match (project.is_empty(), global) {
        (false, true) => anyhow::bail!("--project and --global can't go together"),
        (false, false) => Ok(Some(Target::Project(project_arg(ctx, project)?))),
        (true, true) => Ok(Some(Target::Global)),
        (true, false) => Ok(None),
    }
}

/// Gathers for target, with the evidence when it isn't quiet.
fn gather_for(ctx: &Ctx, src: &HostSources, target: &Target) -> anyhow::Result<(Cursor, Gathered)> {
    let cur = cursor(ctx, target)?;
    let mut g = match target {
        Target::Project(_) => gather::gather(src, &cur)?,
        Target::Global => gather::gather_global(src, &cur)?,
    };
    if !g.quiet {
        g.evidence = Some(dream_evidence::evidence(
            ctx,
            &g,
            &cur.scope,
            *target == Target::Global,
        )?);
    }
    Ok((cur, g))
}

/// What the next dream would be. Without a target, the project dream of
/// the scoped dir with something new (or due) whose last committed dream is
/// oldest.
pub(super) fn gather_host(ctx: &Ctx, want: Option<Target>) -> anyhow::Result<Plan> {
    let src = HostSources::new(ctx);
    let scope = refresh_scope(ctx)?;
    if scope.is_empty() {
        let target = want.unwrap_or(Target::Global);
        let (_, g) = gather_for(ctx, &src, &target)?;
        return Ok(Plan {
            target,
            g,
            quiet: Vec::new(),
        });
    }
    if let Some(target) = want {
        let (_, g) = gather_for(ctx, &src, &target)?;
        return Ok(Plan {
            target,
            g,
            quiet: Vec::new(),
        });
    }
    let mut candidates = Vec::new();
    let mut quiet = Vec::new();
    for dir in &scope {
        let target = Target::Project(dir.clone());
        let cur = cursor(ctx, &target)?;
        let g = gather::gather(&src, &cur)?;
        if g.quiet {
            quiet.push((dir.clone(), g.reason.clone()));
        } else {
            candidates.push((cur.last_committed, dir.clone()));
        }
    }
    candidates.sort();
    match candidates.into_iter().next() {
        Some((_, dir)) => {
            let target = Target::Project(dir);
            let (_, g) = gather_for(ctx, &src, &target)?;
            Ok(Plan {
                target,
                g,
                quiet: Vec::new(),
            })
        }
        None => Ok(Plan {
            target: Target::Project(String::new()),
            g: Gathered {
                quiet: true,
                reason: "no project has anything new".into(),
                ..Default::default()
            },
            quiet,
        }),
    }
}

/// "Evidence: 12 failed agent commands in 4 groups, ...": one line.
fn describe_evidence(e: &evidence::Evidence) -> String {
    let groups = |n: usize| format!("{n} group{}", if n == 1 { "" } else { "s" });
    format!(
        "Evidence: {} failed agent command{} ({}), {} failed tool call{} in {} session{} ({}), {} correction{}.\n",
        e.commands_failed,
        if e.commands_failed == 1 { "" } else { "s" },
        groups(e.commands.len()),
        e.tools_failed,
        if e.tools_failed == 1 { "" } else { "s" },
        e.sessions_read,
        if e.sessions_read == 1 { "" } else { "s" },
        groups(e.tools.len()),
        e.corrections.len(),
        if e.corrections.len() == 1 { "" } else { "s" },
    )
}

/// "3 sessions, 1 friction entry, 2 commits".
pub(super) fn describe_counts(g: &Gathered) -> String {
    let parts: Vec<String> = g
        .counts()
        .iter()
        .map(|(k, n)| {
            let noun = match *k {
                "friction" => "friction entr",
                "memory" => "memory director",
                "handoff" => "handoff doc",
                "dream" => "project dream",
                other => other,
            };
            let plural = match (*k, *n == 1) {
                ("friction" | "memory", true) => "y",
                ("friction" | "memory", false) => "ies",
                (_, true) => "",
                (_, false) => "s",
            };
            format!("{n} {noun}{plural}")
        })
        .collect();
    if parts.is_empty() {
        "nothing".to_string()
    } else {
        parts.join(", ")
    }
}

/// The items one per line under their kind.
fn format_items(items: &[Item]) -> String {
    let mut b = String::new();
    for kind in KINDS {
        let of: Vec<&Item> = items.iter().filter(|i| i.kind == *kind).collect();
        if of.is_empty() {
            continue;
        }
        let _ = writeln!(b, "{kind}:");
        for i in of {
            let mark = if i.new { "" } else { " (unchanged)" };
            let _ = writeln!(b, "  {}  {}{mark}", i.key, i.summary);
        }
    }
    b
}

// `agent dream gather`

pub const GATHER: Doc = Doc {
    use_line: "gather",
    short: "List what the next dream would review, without starting one",
    long: r#"Gather lists what agent dream run would give the next dream, and records
nothing. A project dream covers one directory of the dream scope: the one
--project names, or else the one with something new (or due) whose last
committed dream is oldest. It gets:

  sessions    run in the project (agent dream scope), or in a worktree of
              it, running or not, not untracked, not a dream agent's own
              (subagents' sessions go with the session that started them),
              last written after the floor; one a dream read comes back
              when it has grown 64 KB since (or 6 hours on), read from
              where that dream left it (agent logs --since); at most 200,
              oldest first, the rest wait
  handoff     the docs agents' handoff state keys name: in the project, or
              anywhere when the agent works in it
  doc         the project's agent-facing docs (AGENTS, CLAUDE, README,
              HANDOFF, LEAD, STATUS, ... and docs/lanes), new when changed
              or when the repo has moved 20 more commits past one; a doc
              alone never makes a dream
  memory      the project's memory/ directory, and each session's
  commit      commits in the project's repo and the repos its sessions
              ran in, since the project's last committed dream (before
              any, since the floor), whether or not a session ended

The global dream (--global) gets:

  dream       the project dreams committed since the last global dream
  friction    this host's open and accepted entries, and closed ones that
              changed since a dream saw them
  session     the sessions run in a scope root itself (the machine's own
              project)
  handoff     the handoff docs of agents working in scope
  doc         the agent-facing docs that changed or that their repo left
              behind (at most 40)
  memory      every scoped project's memory, the roots', and the machine
              memory (<data dir>/memory), new when changed since a global
              dream reviewed them

and the evidence of every scoped project's sessions since the last global
dream. It is quiet with none of those new (docs aside), until the last
global dream is 7 days old.

The floor is set by the first agent dream run, 7 days before it: nothing
last written earlier is ever taken, unless it is written to again. Until
then gather looks back 7 days. An item a committed dream reviewed is left
out until it changes. With nothing new, the dream would be quiet; with
nothing in scope, there is nothing to gather: it says which.

It also counts the evidence the digest's evidence section lists: failed
agent commands run in the dream's directories, failed tool calls in those
sessions' transcripts, and messages that corrected an agent, grouped and
ranked (--json has them whole)."#,
    example: r#"  agent dream gather
  agent dream gather --project ~/src/app
  agent dream gather --global --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct GatherArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Gather for a dream over this scope directory"
    )]
    pub project: String,
    #[arg(long = "global", help = "Gather for the global dream")]
    pub global: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn gather_def() -> Def {
    leaf!(GATHER, GatherArgs, run_gather)
}

#[derive(Serialize)]
struct GatherView<'a> {
    kind: String,
    project: String,
    #[serde(flatten)]
    gathered: &'a Gathered,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    quiet_projects: Vec<QuietProject>,
}

#[derive(Serialize)]
struct QuietProject {
    project: String,
    reason: String,
}

pub fn run_gather(ctx: &Ctx, args: &GatherArgs) -> anyhow::Result<()> {
    let want = target_arg(ctx, &args.project, args.global)?;
    let plan = gather_host(ctx, want)?;
    if args.json {
        let of = plan.target.of();
        let v = GatherView {
            kind: of.kind,
            project: of.project,
            gathered: &plan.g,
            quiet_projects: plan
                .quiet
                .iter()
                .map(|(p, r)| QuietProject {
                    project: p.clone(),
                    reason: r.clone(),
                })
                .collect(),
        };
        return ctx.write_out(&format!("{}\n", gojson::marshal(&v)?));
    }
    ctx.write_out(&describe_plan(&plan))
}

pub(super) fn describe_plan(plan: &Plan) -> String {
    let g = &plan.g;
    let mut out = String::new();
    if g.no_scope {
        return NO_SCOPE.to_string();
    }
    if g.quiet {
        if plan.quiet.is_empty() {
            let _ = writeln!(
                out,
                "Nothing for a dream {}: {}.",
                plan.target.over(),
                g.reason
            );
        } else {
            let _ = writeln!(out, "Nothing for a dream: {}.", g.reason);
            for (dir, why) in &plan.quiet {
                let _ = writeln!(out, "  {dir}: {why}");
            }
        }
        return out;
    }
    let _ = writeln!(
        out,
        "The next dream {} would review {} ({} new).",
        plan.target.over(),
        describe_counts(g),
        g.new_count()
    );
    if !g.reason.is_empty() {
        let _ = writeln!(out, "It runs with {}.", g.reason);
    }
    if g.sessions_left > 0 {
        let _ = writeln!(
            out,
            "{} more session{} wait for a later dream.",
            g.sessions_left,
            if g.sessions_left == 1 { "" } else { "s" }
        );
    }
    if let Some(e) = &g.evidence {
        out += &describe_evidence(e);
    }
    out += &format_items(&g.items);
    out
}
