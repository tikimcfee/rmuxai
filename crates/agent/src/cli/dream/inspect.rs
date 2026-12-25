//! `agent dream list` and `agent dream show`.

use std::fmt::Write as _;
use std::path::Path;

use agent_dream::gather::KINDS;
use agent_store::{DREAM_KIND_GLOBAL, Dream, DreamItem, ROLE_DREAMER, gojson};
use serde::Serialize;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::friction::stamp;
use crate::cli::history::clip;
use crate::cli::root::Ctx;

use super::run::describe_worker;

// `agent dream list`

pub const LIST: Doc = Doc {
    use_line: "list",
    short: "List the dreams so far",
    long: r#"List shows the dreams on this host, newest first: id, status (open,
committed, abandoned, quiet), its agent, when it started, how many items it
was given, what it was over (global, a project's folder name, or all: a
dream from before project dreams, or a quiet run that found nothing in any
project), and the first line of its diary. --json has each dream's kind
(project or global) and project directory."#,
    example: r#"  agent dream list
  agent dream list --limit 5 --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ListArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(
        long = "limit",
        value_name = "int",
        default_value_t = 20,
        help = "At most this many (0: all)"
    )]
    pub limit: i64,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn list_def() -> Def {
    leaf!(LIST, ListArgs, run_list)
}

pub fn run_list(ctx: &Ctx, args: &ListArgs) -> anyhow::Result<()> {
    let dreams = ctx.store()?.list_dreams(args.limit)?;
    if args.json {
        return ctx.write_out(&format!("{}\n", gojson::marshal(&dreams)?));
    }
    if dreams.is_empty() {
        ctx.write_out("No dreams on this host yet.\n")?;
        ctx.hint("agent dream gather shows what the first would review; agent dream run starts it");
        return Ok(());
    }
    let mut b = String::new();
    let _ = writeln!(
        b,
        "{:<5} {:<10} {:<10} {:<16} {:>5}  {:<14} DIARY",
        "ID", "STATUS", "AGENT", "STARTED", "ITEMS", "OVER"
    );
    for d in &dreams {
        let first = d.diary.lines().next().unwrap_or_default();
        let _ = writeln!(
            b,
            "{:<5} {:<10} {:<10} {:<16} {:>5}  {:<14} {}",
            format!("#{}", d.id),
            d.status,
            if d.agent.is_empty() { "-" } else { &d.agent },
            stamp(&d.started_at),
            d.items,
            clip(&dream_over(d), 14),
            clip(first, 60)
        );
    }
    ctx.write_out(&b)
}

/// What a dream was over, short: "global", its project's folder name, or
/// "all" (a project dream from before projects, or a quiet pick).
fn dream_over(d: &Dream) -> String {
    if d.kind == DREAM_KIND_GLOBAL {
        return "global".to_string();
    }
    if d.project.is_empty() {
        return "all".to_string();
    }
    Path::new(&d.project)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| d.project.clone())
}

// `agent dream show`

pub const SHOW: Doc = Doc {
    use_line: "show [id]",
    short: "Show a dream: its diary and what it was given",
    long: r#"Show prints a dream (the newest, without an id): its status, what it was
over (a project directory, or the machine for the global dream), its agent
and times, its diary, and each item it was given, with how to read it."#,
    example: r#"  agent dream show
  agent dream show 3 --json"#,
    args: ArgRule::Range(0, 1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ShowArgs {
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn show_def() -> Def {
    leaf!(SHOW, ShowArgs, run_show)
}

#[derive(Serialize)]
struct ShowView<'a> {
    #[serde(flatten)]
    dream: &'a Dream,
    item_list: &'a [DreamItem],
}

pub fn run_show(ctx: &Ctx, args: &ShowArgs) -> anyhow::Result<()> {
    let store = ctx.store()?;
    let d = match args.args.first() {
        Some(a) => {
            let id = a
                .strip_prefix('#')
                .unwrap_or(a)
                .parse::<i64>()
                .map_err(|_| {
                    anyhow::anyhow!("{a:?} isn't a dream id (agent dream list shows them)")
                })?;
            store.get_dream(id)?.ok_or_else(|| {
                anyhow::anyhow!("there is no dream #{id} (agent dream list shows them)")
            })?
        }
        None => store
            .list_dreams(1)?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("no dreams on this host yet"))?,
    };
    let items = store.dream_items(d.id)?;
    if args.json {
        let v = ShowView {
            dream: &d,
            item_list: &items,
        };
        return ctx.write_out(&format!("{}\n", gojson::marshal(&v)?));
    }
    let mut b = format!("Dream #{} ({}) on {}\n", d.id, d.status, d.host);
    let over = if d.kind == DREAM_KIND_GLOBAL {
        "the machine (global)".to_string()
    } else if d.project.is_empty() {
        "every project in scope".to_string()
    } else {
        d.project.clone()
    };
    let _ = writeln!(b, "Over:     {over}");
    let workers = store.dream_workers(d.id)?;
    if workers.len() > 1 || workers.first().is_some_and(|w| w.role != ROLE_DREAMER) {
        for w in &workers {
            let _ = writeln!(b, "Worker:   {} {}", describe_worker(w), w.status);
        }
    } else if !d.agent.is_empty() {
        let _ = writeln!(b, "Agent:    {}", d.agent);
    }
    let ideas = store.dream_ideas(d.id)?;
    if !ideas.is_empty() {
        let count = |s: &str| ideas.iter().filter(|i| i.status == s).count();
        let _ = writeln!(
            b,
            "Ideas:    {} ({} applied, {} skipped, {} rejected, {} approved, {} not judged; agent dream ideas {} lists them)",
            ideas.len(),
            count(agent_store::IDEA_APPLIED),
            count(agent_store::IDEA_SKIPPED),
            count(agent_store::IDEA_REJECTED),
            count(agent_store::IDEA_APPROVED),
            count(agent_store::IDEA_PROPOSED),
            d.id
        );
    }
    let _ = writeln!(b, "Started:  {}", stamp(&d.started_at));
    if !d.finished_at.is_zero() {
        let _ = writeln!(b, "Finished: {}", stamp(&d.finished_at));
    }
    if !d.diary.is_empty() {
        let _ = writeln!(b, "\nDiary:");
        for l in d.diary.lines() {
            let _ = writeln!(b, "  {l}");
        }
    }
    if !items.is_empty() {
        let _ = writeln!(b, "\nItems ({}):", items.len());
        for kind in KINDS {
            for i in items.iter().filter(|i| i.kind == *kind) {
                let _ = writeln!(b, "  {:<8} {}  {}", i.kind, i.key, i.summary);
                if !i.read.is_empty() {
                    let _ = writeln!(b, "           read: {}", i.read);
                }
            }
        }
    }
    ctx.write_out(&b)
}
