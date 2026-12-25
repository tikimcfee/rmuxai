//! `agent index root`, `agent index skip`, and `agent index project` subcommands.

use std::fmt::Write as _;

use agent_index::Index;
use serde::Serialize;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

use super::watch::{reload_watcher, tell_watcher};
use super::{abs_dir, open, resync};

// `agent index root`

pub const ROOT: Doc = Doc {
    use_line: "root",
    short: "Add, remove and list the trees the index covers",
    long: r#"Root holds the trees the index covers. Every directory directly under a
root is a project, a repo or not (hidden directories and build output
aside); a git worktree is skipped, since it is its main repo's. A project
name is its directory's name and must be unique: a clash is skipped and
said, and agent index project add DIR --name OTHER adds it under another
name."#,
    example: r#"  agent index root add ~/dev
  agent index root list
  agent index root remove ~/dev"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub(super) fn root_def() -> Def {
    Def::group(
        &ROOT,
        vec![root_add_def(), root_remove_def(), root_list_def()],
    )
}

pub const ROOT_ADD: Doc = Doc {
    use_line: "add DIR",
    short: "Add a tree: every directory directly under it becomes a project",
    long: r#"Add makes DIR a root. Nothing is read until agent index crawl.
--depth sets how deep its projects go: full (dirs, files, symbols,
sections; the default), files (no symbols), or shallow (the project and
its top directories, from READMEs). agent index project add changes one
project's depth."#,
    example: r#"  agent index root add ~/dev
  agent index root add ~/src/vendor --depth shallow"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RootAddArgs {
    #[arg(
        long = "depth",
        value_name = "string",
        default_value = "full",
        help = "How deep its projects go: full, files or shallow"
    )]
    pub depth: String,
    #[arg(long = "json", help = "Print the root as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn root_add_def() -> Def {
    leaf!(ROOT_ADD, RootAddArgs, run_root_add)
}

fn run_root_add(ctx: &Ctx, a: &RootAddArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    let r = agent_index::roots::add_root(&ix, &abs_dir(&a.args[0])?, &a.depth)?;
    if a.json {
        return ctx.print_json(&r);
    }
    ctx.write_out(&format!(
        "Added root {} ({}), its projects at depth {}.\nNext: agent index crawl reads it.\n",
        r.id, r.path, r.depth
    ))?;
    tell_watcher(ctx)
}

pub const ROOT_REMOVE: Doc = Doc {
    use_line: "remove DIR|ID",
    short: "Remove a root and the projects found under it",
    long: r#"Remove drops a root and every project found under it from the index (not
the files: only the index's rows). Projects added with agent index
project add stay. Labels a person or a glossary added stay too, keyed by
id, for when the tree comes back."#,
    example: r#"  agent index root remove ~/dev
  agent index root remove @dev"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RootRemoveArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn root_remove_def() -> Def {
    leaf!(ROOT_REMOVE, RootRemoveArgs, run_root_remove)
}

fn run_root_remove(ctx: &Ctx, a: &RootRemoveArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    let (r, removed) = agent_index::roots::remove_root(&ix, &a.args[0])?;
    resync(ctx, &ix)?;
    let list = if removed.is_empty() {
        "none".to_string()
    } else {
        removed.join(", ")
    };
    ctx.write_out(&format!(
        "Removed root {} ({}) and {} projects found under it: {list}.\n",
        r.id,
        r.path,
        removed.len()
    ))?;
    tell_watcher(ctx)
}

// `agent index skip`

pub const SKIP: Doc = Doc {
    use_line: "skip",
    short: "List, add and remove the directory names no walk goes into",
    long: r#"Skip holds the skip list: directory names that no walk of a project goes
into (build output, caches, VCS internals), for the index's crawl and
watcher and for dreams alike. It is a file a person may edit too, one name
per line, # for comments: ~/.config/rmuxai/skip-dirs.txt
($XDG_CONFIG_HOME/rmuxai/ when set, whatever --config names). It is in
no configuration fingerprint; agent index config prints its source and
hash. With no file, the
list is the defaults (list --defaults prints them); add and remove write
the file, starting from the defaults.

add and remove tell a running index watcher, which reads the list again,
crawls, and stops watching what is now skipped. A dream never changes the
list: it proposes a change, and a person accepts or rejects it (agent
dream proposals)."#,
    example: r#"  agent index skip list
  agent index skip add .next
  agent index skip remove build"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub(super) fn skip_def() -> Def {
    Def::group(
        &SKIP,
        vec![skip_list_def(), skip_add_def(), skip_remove_def()],
    )
}

pub const SKIP_LIST: Doc = Doc {
    use_line: "list",
    short: "Print the skip list in effect, and where it comes from",
    long: r#"List prints the skip list in effect, one name per line, after a line
saying which file it comes from (or that it is the defaults)."#,
    example: r#"  agent index skip list
  agent index skip list --defaults"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SkipListArgs {
    #[arg(long = "defaults", help = "Print the defaults, whatever the file says")]
    pub defaults: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn skip_list_def() -> Def {
    leaf!(SKIP_LIST, SkipListArgs, run_skip_list)
}

fn run_skip_list(ctx: &Ctx, a: &SkipListArgs) -> anyhow::Result<()> {
    use agent_dream::skip;
    let (head, list) = if a.defaults {
        (
            "# The defaults.".to_string(),
            skip::DEFAULT_DIRS.iter().map(|s| s.to_string()).collect(),
        )
    } else {
        let file = skip::default_file();
        let head = match &file {
            Some(f) if f.exists() => format!("# From {}.", f.display()),
            Some(f) => format!("# The defaults ({} isn't there).", f.display()),
            None => "# The defaults (no config directory).".to_string(),
        };
        (head, skip::read(file.as_deref())?)
    };
    ctx.write_out(&format!("{head}\n{}\n", list.join("\n")))
}

pub const SKIP_ADD: Doc = Doc {
    use_line: "add NAME",
    short: "Add a directory name to the skip list",
    long: r#"Add puts NAME (a directory name, not a path) on the skip list, writing
the file from the defaults when there is none, and tells a running index
watcher."#,
    example: r#"  agent index skip add .next"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SkipEditArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn skip_add_def() -> Def {
    leaf!(SKIP_ADD, SkipEditArgs, run_skip_add)
}

fn run_skip_add(ctx: &Ctx, a: &SkipEditArgs) -> anyhow::Result<()> {
    skip_edit(ctx, &a.args[0], true)
}

pub const SKIP_REMOVE: Doc = Doc {
    use_line: "remove NAME",
    short: "Take a directory name off the skip list",
    long: r#"Remove takes NAME off the skip list, writing the file from the defaults
when there is none, and tells a running index watcher. The next crawl
reads what it skipped."#,
    example: r#"  agent index skip remove build"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

fn skip_remove_def() -> Def {
    leaf!(SKIP_REMOVE, SkipEditArgs, run_skip_remove)
}

fn run_skip_remove(ctx: &Ctx, a: &SkipEditArgs) -> anyhow::Result<()> {
    skip_edit(ctx, &a.args[0], false)
}

/// Adds or removes a name, says so, and tells the watcher if it changed.
pub(crate) fn skip_edit(ctx: &Ctx, name: &str, add: bool) -> anyhow::Result<()> {
    use agent_dream::skip::{self, Change};
    let file = skip::default_file().ok_or_else(|| {
        anyhow::anyhow!("no config directory for the skip list: set HOME or XDG_CONFIG_HOME")
    })?;
    let change = if add {
        skip::add(&file, name)?
    } else {
        skip::remove(&file, name)?
    };
    skip::reload();
    match change {
        Change::Unchanged => ctx.write_out(&format!(
            "The skip list already {} {name} ({}).\n",
            if add { "has" } else { "leaves out" },
            file.display()
        )),
        Change::Added | Change::Removed => {
            ctx.write_out(&format!(
                "{} {name} {} the skip list ({}).\n",
                if add { "Added" } else { "Took" },
                if add { "to" } else { "off" },
                file.display()
            ))?;
            tell_watcher(ctx)
        }
    }
}

pub const ROOT_LIST: Doc = Doc {
    use_line: "list",
    short: "List the roots and their projects",
    long: r#"List prints each root, its default depth and how many projects it has,
then every project: its depth, whether it is a git repo, and when it was
last crawled.

Then what the index can't see: a project whose checkout is behind its
upstream branch (the index reads the checkout, so what landed upstream
isn't indexed; a push from any worktree moves the upstream, no fetch
needed), a project git couldn't answer that for, and each directory the
last root sync skipped, and why (a name another project holds, git
failing). Git worktrees are counted: their main checkouts are the
projects."#,
    example: r#"  agent index root list
  agent index root list --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RootListArgs {
    #[arg(
        long = "json",
        help = "Print {\"roots\", \"projects\", \"behind\", \"behind_unknown\", \"skipped\"}"
    )]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn root_list_def() -> Def {
    leaf!(ROOT_LIST, RootListArgs, run_root_list)
}

fn run_root_list(ctx: &Ctx, a: &RootListArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    let roots = agent_index::roots::list_roots(&ix.conn)?;
    let projects = agent_index::roots::list_projects(&ix.conn)?;
    let blind = Blind::read(&ix, &projects)?;
    if a.json {
        #[derive(Serialize)]
        struct Out<'a> {
            index: String,
            roots: &'a [agent_index::roots::Root],
            projects: &'a [agent_index::roots::Project],
            /// Checkouts behind their upstream: what landed there isn't indexed.
            behind: &'a [agent_index::blind::Behind],
            /// Projects git couldn't say that of, and why.
            behind_unknown: &'a [Unknown],
            /// What the last root sync didn't make a project, and why.
            skipped: &'a [agent_index::roots::Skip],
        }
        return ctx.print_json(&Out {
            index: ix.path.display().to_string(),
            roots: &roots,
            projects: &projects,
            behind: &blind.behind,
            behind_unknown: &blind.unknown,
            skipped: &blind.skipped,
        });
    }
    let mut o = String::new();
    if roots.is_empty() && projects.is_empty() {
        o.push_str("The index covers nothing yet.\nNext: agent index root add DIR adds a tree.\n");
        return ctx.write_out(&o);
    }
    let _ = writeln!(o, "Index {}:", ix.path.display());
    for r in &roots {
        let _ = writeln!(
            o,
            "root {}  {}  depth {}, {} projects",
            r.id, r.path, r.depth, r.projects
        );
    }
    for p in &projects {
        let crawled = if p.last_crawled_at.is_empty() {
            "never crawled".to_string()
        } else {
            format!("crawled {}", p.last_crawled_at)
        };
        let kind = if p.last_crawled_at.is_empty() {
            ""
        } else if p.is_git {
            "git, "
        } else {
            "not git, "
        };
        let added = if p.explicit {
            ", added by project add"
        } else {
            ""
        };
        let _ = writeln!(
            o,
            "  {}  {}  {}{}, {crawled}{added}",
            p.name, p.path, kind, p.depth
        );
    }
    blind.write(&mut o);
    ctx.write_out(&o)
}

/// What root list says the index can't see.
struct Blind {
    behind: Vec<agent_index::blind::Behind>,
    unknown: Vec<Unknown>,
    skipped: Vec<agent_index::roots::Skip>,
}

/// A project git couldn't say was behind its upstream or not.
#[derive(Serialize)]
struct Unknown {
    project: String,
    error: String,
}

impl Blind {
    fn read(ix: &Index, projects: &[agent_index::roots::Project]) -> anyhow::Result<Blind> {
        let mut b = Blind {
            behind: Vec::new(),
            unknown: Vec::new(),
            skipped: agent_index::roots::skipped_dirs(&ix.conn)?,
        };
        for p in projects {
            match agent_index::blind::behind(p) {
                Ok(Some(x)) => b.behind.push(x),
                Ok(None) => {}
                Err(e) => b.unknown.push(Unknown {
                    project: p.name.clone(),
                    error: format!("{e:#}"),
                }),
            }
        }
        Ok(b)
    }

    fn write(&self, o: &mut String) {
        let worktrees = self.skipped.iter().filter(|k| k.kind == "worktree").count();
        let others: Vec<_> = self
            .skipped
            .iter()
            .filter(|k| k.kind != "worktree")
            .collect();
        if self.behind.is_empty() && self.unknown.is_empty() && others.is_empty() && worktrees == 0
        {
            return;
        }
        let _ = writeln!(o, "Not seen by the index:");
        for b in &self.behind {
            let _ = writeln!(o, "  {}", b.line());
        }
        for u in &self.unknown {
            let _ = writeln!(
                o,
                "  {}: git couldn't say whether its checkout is behind its upstream ({})",
                u.project, u.error
            );
        }
        for k in others {
            let _ = writeln!(o, "  {k}");
        }
        if worktrees > 0 {
            let _ = writeln!(
                o,
                "  {worktrees} git worktrees, which aren't projects of their own: their main checkouts are (agent index root list --json lists them)"
            );
        }
    }
}

// `agent index project`

pub const PROJECT: Doc = Doc {
    use_line: "project",
    short: "Make a deeper directory a project, or change a project's depth",
    long: r#"Project add makes any directory a project of its own (a deeper one than
a root's children; a root's own children are projects already), or
changes an existing project's depth."#,
    example: r#"  agent index project add ~/dev/big/vendor/lib --depth files"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub(super) fn project_def() -> Def {
    Def::group(&PROJECT, vec![project_add_def()])
}

pub const PROJECT_ADD: Doc = Doc {
    use_line: "add DIR",
    short: "Add a directory as a project, or set a project's depth",
    long: r#"Add makes DIR a project (named after it, or --name), or sets the depth
of the project DIR already is: full (dirs, files, symbols, sections),
files (no symbols) or shallow (the project and its top directories). A
project inside another is left out of the outer one's crawl.

Given a --name other than its own, add renames the project DIR already
is (to free its name for another directory, say): its ids move to the new
name at its next crawl, and its summaries, aliases and a person's labels
follow. A name another project holds is refused.

A running index watcher is told: it crawls, mirrors the change into the
pg store, and watches the project under its new name."#,
    example: r#"  agent index project add ~/dev/alpha/vendor/lib --depth files
  agent index project add ~/notes --name notes
  agent index project add ~/dev/shelf/alpha --name shelf-alpha --depth shallow"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ProjectAddArgs {
    #[arg(
        long = "depth",
        value_name = "string",
        default_value = "",
        help = "full, files or shallow (default: full, or the project's own depth when DIR is one)"
    )]
    pub depth: String,
    #[arg(
        long = "name",
        value_name = "string",
        default_value = "",
        help = "The project's name (default: the directory's)"
    )]
    pub name: String,
    #[arg(long = "json", help = "Print what was done as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn project_add_def() -> Def {
    leaf!(PROJECT_ADD, ProjectAddArgs, run_project_add)
}

fn run_project_add(ctx: &Ctx, a: &ProjectAddArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    let r = agent_index::roots::add_project(&ix, &abs_dir(&a.args[0])?, &a.depth, &a.name)?;
    if a.json {
        if r.outcome != "unchanged" {
            reload_watcher(ctx)?;
        }
        return ctx.print_json(&r);
    }
    if let Some(old) = r.outcome.strip_prefix("renamed from ") {
        ctx.write_out(&format!(
            "Renamed project {old} to {} ({}), depth {}.\nWith no watcher: agent index crawl --project {} reads it under the new name; agent index sync drops {old} from the pg store.\n",
            r.name, r.path, r.depth, r.name
        ))?;
    } else {
        let what = match r.outcome.as_str() {
            "added" => "Added project",
            "updated" => "Updated project",
            _ => "Project",
        };
        ctx.write_out(&format!(
            "{what} {} ({}), depth {}.\nNext: agent index crawl --project {} reads it.\n",
            r.name, r.path, r.depth, r.name
        ))?;
        if r.outcome == "unchanged" {
            return Ok(());
        }
    }
    tell_watcher(ctx)
}
