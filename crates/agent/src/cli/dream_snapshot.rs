//! `agent dream snapshot`, `agent dream changes` and `agent dream undo`: the
//! undo for a dream (docs/DREAMING-SLEEP.md). A dream starts with a
//! read-only btrfs snapshot of the trees it may change, taken by the
//! root-owned helper dream-snapshot; changes says what changed since, and
//! undo puts paths back from it.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use agent_dream::snapshot::{self, CONF_PATH, Config, RefChange, TreeChanges};
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;

/// The helper's configuration. AGENT_DREAM_SNAPSHOT_CONF reads another copy
/// (for tests; the helper itself only ever reads its own).
pub(crate) fn config() -> anyhow::Result<Config> {
    match std::env::var_os("AGENT_DREAM_SNAPSHOT_CONF") {
        Some(p) => Config::load(Path::new(&p)),
        None => Config::load(Path::new(CONF_PATH)),
    }
}

fn parse_id(s: &str) -> anyhow::Result<i64> {
    s.strip_prefix('#')
        .unwrap_or(s)
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0)
        .ok_or_else(|| anyhow::anyhow!("{s:?} isn't a dream id (agent dream list shows them)"))
}

// `agent dream snapshot`

pub const SNAPSHOT: Doc = Doc {
    use_line: "snapshot",
    short: "The undo for dreams: btrfs snapshots taken when a dream starts",
    long: r#"Every dream starts with a read-only btrfs snapshot of the trees it may
change (the sources in /etc/dream-snapshot.conf: the projects, research and
the agent data directory), taken by the root-owned helper dream-snapshot
through sudo, so nothing a dream runs can delete it. Build output is kept
out (each build directory is a subvolume of its own), a fixed number of
snapshots is kept (the oldest go first), and a dream doesn't start when free
space is below the floor. status shows the setup, free space and the
snapshots; take takes one for a dream by hand. agent dream changes says what
changed since a snapshot, and agent dream undo puts paths back from it.
docs/DREAMING-SLEEP.md says how it is set up."#,
    example: "  agent dream snapshot status\n  agent dream snapshot take 14",
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(&SNAPSHOT, vec![status_def(), take_def()])
}

pub const STATUS: Doc = Doc {
    use_line: "status",
    short: "Show the snapshot setup, free space and the snapshots kept",
    long: "Status runs the helper's check (its configuration, free space against the floor, and whether each source is a btrfs subvolume it can snapshot) and lists the snapshots kept. It exits 1 when a dream couldn't start.",
    example: "  agent dream snapshot status",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct NoArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn status_def() -> Def {
    leaf!(STATUS, NoArgs, run_status)
}

fn run_status(ctx: &Ctx, _args: &NoArgs) -> anyhow::Result<()> {
    config()?;
    let check = snapshot::helper(&["check"]);
    let list = snapshot::helper(&["list"]).unwrap_or_default();
    let mut out = match &check {
        Ok(s) => s.clone(),
        Err(e) => format!("{e}\n"),
    };
    out += if list.trim().is_empty() {
        "no snapshots yet\n"
    } else {
        "snapshots (id, taken, trees):\n"
    };
    for line in list.lines() {
        let _ = writeln!(out, "  {line}");
    }
    ctx.write_out(&out)?;
    if check.is_err() {
        anyhow::bail!("a dream couldn't start now");
    }
    Ok(())
}

pub const TAKE: Doc = Doc {
    use_line: "take <id>",
    short: "Take dream <id>'s snapshot by hand (a person)",
    long: "Take asks the helper for snapshot <id> of every source, then prunes the oldest beyond the number kept. A dream takes its own when it starts; this is for a person, and a dream's agent is refused.",
    example: "  agent dream snapshot take 14",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

fn take_def() -> Def {
    leaf!(TAKE, NoArgs, run_take)
}

fn run_take(ctx: &Ctx, args: &NoArgs) -> anyhow::Result<()> {
    if super::logs::in_dream(ctx) {
        anyhow::bail!("a dream's agent doesn't take snapshots: its own was taken when it started");
    }
    let id = parse_id(&args.args[0])?;
    config()?;
    let out = take(id)?;
    ctx.write_out(&out)
}

/// Takes snapshot `id`, returning what the helper printed.
pub fn take(id: i64) -> anyhow::Result<String> {
    snapshot::helper(&["take", &id.to_string()])
}

// `agent dream changes`

pub const CHANGES: Doc = Doc {
    use_line: "changes <id>",
    short: "What changed since dream <id>'s snapshot",
    long: r#"Changes compares each tree with dream <id>'s snapshot of it and lists the
files added (A), deleted (D) and modified (M) since, and for each git
repository the refs that moved (a new dream/<id>/<topic> branch, say). It
lists every change in that time, by anyone: other agents and people go on
working while a dream runs. Build output and the insides of .git aren't
listed. --path keeps one subtree; --diff shows one file as a unified diff
against the snapshot; a tree's list stops at 50 lines unless --all."#,
    example: "  agent dream changes 14\n  agent dream changes 14 --path ~/dev/rmuxai\n  agent dream changes 14 --diff ~/dev/rmuxai/docs/DREAMING.md",
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ChangesArgs {
    #[arg(
        long = "path",
        value_name = "string",
        help = "Only changes inside this directory"
    )]
    pub path: Option<String>,
    #[arg(
        long = "diff",
        value_name = "string",
        help = "Show this file's diff against the snapshot"
    )]
    pub diff: Option<String>,
    #[arg(long = "all", help = "Every change, not the first 50 of each tree")]
    pub all: bool,
    #[arg(long = "json", help = "Print as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn changes_def() -> Def {
    leaf!(CHANGES, ChangesArgs, run_changes)
}

fn absolute(p: &str) -> anyhow::Result<PathBuf> {
    let p = match p.strip_prefix("~/") {
        Some(rest) => PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(rest),
        None => PathBuf::from(p),
    };
    Ok(std::path::absolute(&p)?)
}

#[derive(Serialize)]
struct ChangesView<'a> {
    id: i64,
    taken: Option<String>,
    trees: &'a [TreeChanges],
}

fn run_changes(ctx: &Ctx, args: &ChangesArgs) -> anyhow::Result<()> {
    let id = parse_id(&args.args[0])?;
    let conf = config()?;
    if let Some(f) = &args.diff {
        return ctx.write_out(&diff_one(&conf, id, &absolute(f)?)?);
    }
    let only = match &args.path {
        Some(p) => {
            let p = absolute(p)?;
            let Some((name, _, rel)) = conf.locate(&p) else {
                anyhow::bail!("{} isn't in a tree the snapshots cover", p.display());
            };
            Some((name.to_string(), rel.to_string_lossy().into_owned()))
        }
        None => None,
    };
    let mut trees = Vec::new();
    for (name, root) in &conf.sources {
        if only.as_ref().is_some_and(|(n, _)| n != name) {
            continue;
        }
        let snap = conf.snapshot_dir(id).join(name);
        let mut t = snapshot::changes(name, &snap, root)?;
        if let Some((_, rel)) = &only
            && !rel.is_empty()
        {
            let inside = |p: &str| p == rel || p.starts_with(&format!("{rel}/"));
            t.files.retain(|c| inside(c.path.trim_end_matches('/')));
            t.repos
                .retain(|r| inside(&r.path) || rel.starts_with(&format!("{}/", r.path)));
        }
        trees.push(t);
    }
    let taken = snapshot::taken_at(&conf, id);
    if args.json {
        return ctx.print_json(&ChangesView {
            id,
            taken,
            trees: &trees,
        });
    }
    let mut out = format!(
        "Since snapshot {id} (taken {}), by anyone:\n",
        taken.as_deref().unwrap_or("at an unknown time")
    );
    for (t, (_, root)) in trees.iter().zip(
        conf.sources
            .iter()
            .filter(|(n, _)| only.as_ref().is_none_or(|(o, _)| o == n)),
    ) {
        let _ = write!(out, "{} ({}):", t.name, root.display());
        if t.files.is_empty() && t.repos.is_empty() {
            out += " nothing\n";
            continue;
        }
        out.push('\n');
        for r in &t.repos {
            let at = if r.path.is_empty() { "." } else { &r.path };
            let _ = writeln!(out, "  {at} (git): {}", describe_refs(&r.refs));
        }
        let limit = if args.all { usize::MAX } else { 50 };
        for c in t.files.iter().take(limit) {
            let _ = writeln!(out, "  {} {}", c.kind.letter(), c.path);
        }
        if t.files.len() > limit {
            let _ = writeln!(
                out,
                "  ... and {} more (--all lists them)",
                t.files.len() - limit
            );
        }
    }
    ctx.write_out(&out)
}

fn short(oid: &str) -> &str {
    &oid[..oid.len().min(7)]
}

fn describe_refs(refs: &[RefChange]) -> String {
    refs.iter()
        .map(|r| {
            let name = if let Some(b) = r.name.strip_prefix("refs/heads/") {
                format!("branch {b}")
            } else if let Some(t) = r.name.strip_prefix("refs/tags/") {
                format!("tag {t}")
            } else {
                r.name.clone()
            };
            match (&r.before, &r.after) {
                (None, Some(a)) => format!("{name} new at {}", short(a)),
                (Some(b), None) => format!("{name} deleted (was {})", short(b)),
                (Some(b), Some(a)) => format!("{name} {}..{}", short(b), short(a)),
                (None, None) => name,
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}

fn diff_one(conf: &Config, id: i64, path: &Path) -> anyhow::Result<String> {
    let Some((name, _, rel)) = conf.locate(path) else {
        anyhow::bail!("{} isn't in a tree the snapshots cover", path.display());
    };
    let before = conf.snapshot_dir(id).join(name).join(&rel);
    let null = Path::new("/dev/null");
    let side = |p: &Path| {
        if p.exists() {
            p.to_path_buf()
        } else {
            null.to_path_buf()
        }
    };
    let rel = rel.display().to_string();
    let out = Command::new("diff")
        .args(["-u", "--label"])
        .arg(format!("{rel} (snapshot {id})"))
        .arg("--label")
        .arg(format!("{rel} (now)"))
        .arg(side(&before))
        .arg(side(path))
        .output()?;
    // diff exits 1 when the files differ, 2 on trouble.
    if out.status.code() == Some(2) {
        anyhow::bail!(
            "diff failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    Ok(if text.is_empty() {
        format!("{rel}: the same as in snapshot {id}\n")
    } else {
        text
    })
}

// `agent dream undo`

pub const UNDO: Doc = Doc {
    use_line: "undo <id> <path>...",
    short: "Put paths back as they were in dream <id>'s snapshot",
    long: r#"Undo puts each path (a file or a directory, inside a tree the snapshots
cover) back as it was in dream <id>'s snapshot. Nothing is deleted: what is
there now moves aside to <path>.undone-<id> first, and a path the dream
added just moves aside. Build output inside a directory put back moves back
from the aside copy, so no rebuild is needed. Others may have changed the
same paths since (agent dream changes lists everything that changed), so
look with --dry-run first. Undo takes paths inside a tree, not a whole tree
at once: to put back all of one, name what's in it (<tree>/*)."#,
    example: "  agent dream undo 14 ~/dev/rmuxai/docs/DREAMING.md --dry-run\n  agent dream undo 14 ~/dev/rmuxai/docs/DREAMING.md\n  agent dream undo 14 ~/dev/myproject",
    args: ArgRule::Min(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct UndoArgs {
    #[arg(long = "dry-run", help = "Say what it would do, and change nothing")]
    pub dry_run: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn undo_def() -> Def {
    leaf!(UNDO, UndoArgs, run_undo)
}

fn run_undo(ctx: &Ctx, args: &UndoArgs) -> anyhow::Result<()> {
    let id = parse_id(&args.args[0])?;
    let conf = config()?;
    let mut plans = Vec::new();
    for p in &args.args[1..] {
        plans.push(snapshot::plan_undo(&conf, id, &absolute(p)?)?);
    }
    let mut out = String::new();
    for u in &plans {
        let _ = writeln!(out, "{}", u.describe());
    }
    if args.dry_run {
        out += "(dry run: nothing changed)\n";
        return ctx.write_out(&out);
    }
    for u in &plans {
        for note in snapshot::apply_undo(u)? {
            let _ = writeln!(out, "  {note}");
        }
    }
    out += "Done.\n";
    ctx.write_out(&out)
}
