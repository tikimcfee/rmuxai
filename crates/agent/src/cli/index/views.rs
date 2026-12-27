//! Read/view and label commands: `show`, `tree`, `related`, `stale`, `alias`, `lexicon`.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::Path;

use agent_index::remote;
use agent_index::view;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::index_remote::{ViewFlags, ViewTarget, run_remote_view, view_target};
use crate::cli::root::Ctx;

use super::qlog::{log_call, log_common};
use super::{
    caller_project, cwd, cwd_string, int_flag, load_config, open, open_with, pg_read,
    require_projects, resolve, resync,
};

// `agent index show`

pub const SHOW: Doc = Doc {
    use_line: "show [ID|PATH]",
    short: "Show one entity: where it sits, its summary, children, edges and symbols",
    long: r#"Show prints an entity (an id, an old id, or a path; default ".", where you
are): its id, kind and freshness, its absolute path, a breadcrumb up to
the root with each ancestor's title and summary, its summary, its labels,
a file's symbols and sections, its children by importance, and its edges
by kind (depends on, used by, documented by, documents, tests, tested by,
changes with). A path is canonicalized: one that leads out of every
indexed project (a symlink, say) is refused.

ID@HOST, or --host, reads HOST's index over the agent bus (search's ids
are its index's: it says which host answered). HOST after an @ is this
host, a peer its bus trusts, or a host serving an index; any other word
is part of the id (vendor/react@18). With no index here, every host that
serves one is asked. Another host's index takes an id or an old id,
never a path; it says what it holds of the entity's project, and whether
this host's copy of its file matches (same here, differs here, not on
this host). It sends at most 200 of each list."#,
    example: r#"  agent index show .
  agent index show alpha:src/lib.rs
  agent index show src/lib.rs --json
  agent index show alpha:src/lib.rs@workstation"#,
    args: ArgRule::Max(1),
    ..Doc::DEFAULT
};

/// `--host` for show, tree and related.
const VIEW_HOST_HELP: &str = "Read this host's index over the agent bus (default: ID@HOST's host, else this host's own index; with none here, every host on the bus that has one)";

#[derive(clap::Args, Debug, Clone)]
pub struct ShowArgs {
    #[arg(long = "host", value_name = "string", default_value = "", help = VIEW_HOST_HELP)]
    pub host: String,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "sqlite or pg (default: AGENT_INDEX_STORE, else [store].kind in the index configuration, else sqlite)"
    )]
    pub store: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the entity and its neighborhood as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn show_def() -> Def {
    leaf!(SHOW, ShowArgs, run_show)
}

fn run_show(ctx: &Ctx, a: &ShowArgs) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let cfg = load_config(&a.config)?.config;
    let arg = a.args.first().map(String::as_str).unwrap_or(".");
    let arg = match view_target(ctx, &cfg, &a.store, &a.host, arg)? {
        ViewTarget::Here(arg) => arg,
        ViewTarget::There { host, id } => {
            let f = ViewFlags {
                depth: 0,
                budget: 0,
                json: a.json,
            };
            return run_remote_view(ctx, &cfg, remote::ASK_SHOW, &host, &id, &f);
        }
    };
    let arg = arg.as_str();
    let res = show(ctx, a, arg);
    let mut e = agent_index::qlog::Entry::new("show", arg);
    log_common(&mut e, &a.store, &a.config, a.json);
    log_call(&cfg, e, t0, cfg.wants_pg(&a.store)?, &res);
    res.map(|_| ())
}

/// Show; the entity's path.
fn show(ctx: &Ctx, a: &ShowArgs, arg: &str) -> anyhow::Result<Vec<String>> {
    let s = if let Some(pg) = pg_read(&a.store, &a.config)? {
        agent_index::pg::view::show(&pg, agent_index::pg::view::resolve(&pg, arg, &cwd()?)?)?
    } else {
        let ix = open_with(ctx, &a.config)?;
        require_projects(&ix)?;
        view::show(&ix.conn, resolve(&ix, arg)?)?
    };
    if a.json {
        ctx.print_json(&s)?;
    } else {
        ctx.write_out(&view::render_show(&s))?;
    }
    Ok(vec![s.entity.path.clone()])
}

// `agent index tree`

pub const TREE: Doc = Doc {
    use_line: "tree [ID|PATH]",
    short: "Print a map of a project or directory, with one-line summaries",
    long: r#"Tree prints the entities under an id or path (default: the project you
are in, or every root and project when you are in none) to --depth, one
line each with its title and summary's first sentence, the most
important first, and a directory's count of children in brackets. It is
fitted to --budget tokens (default 1500), saying how many were left out.

ID@HOST, or --host, reads HOST's index over the agent bus, as show does;
with no index here, every host that serves one is asked. With no ID
there, the tree is of the project you are in, by the name that index
knows it by ([remote] in the index configuration), when it has one, else
every root and project. Another host holds --depth to 10 (3 for every
root and project) and --budget to 20000."#,
    example: r#"  agent index tree
  agent index tree alpha --depth 1
  agent index tree . --depth 3 --budget 3000
  agent index tree alpha@workstation --depth 1"#,
    args: ArgRule::Max(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct TreeArgs {
    #[arg(long = "host", value_name = "string", default_value = "", help = VIEW_HOST_HELP)]
    pub host: String,
    #[arg(long = "depth", value_name = "int", default_value = "2", value_parser = flags::parse_int, help = "How many levels down")]
    pub depth: i64,
    #[arg(long = "budget", value_name = "int", default_value = "1500", value_parser = flags::parse_int, help = "Fit to this many tokens (0: no limit)")]
    pub budget: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "sqlite or pg (default: AGENT_INDEX_STORE, else [store].kind in the index configuration, else sqlite)"
    )]
    pub store: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the tree as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn tree_def() -> Def {
    leaf!(TREE, TreeArgs, run_tree)
}

fn run_tree(ctx: &Ctx, a: &TreeArgs) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let cfg = load_config(&a.config)?.config;
    let given = a.args.first().map(String::as_str).unwrap_or("");
    let arg = match view_target(ctx, &cfg, &a.store, &a.host, given)? {
        ViewTarget::Here(arg) => arg,
        ViewTarget::There { host, id } => {
            let f = ViewFlags {
                depth: a.depth,
                budget: a.budget,
                json: a.json,
            };
            return run_remote_view(ctx, &cfg, remote::ASK_TREE, &host, &id, &f);
        }
    };
    let res = tree(ctx, a, (!arg.is_empty()).then_some(arg.as_str()));
    let mut e = agent_index::qlog::Entry::new("tree", &arg);
    e.flag("depth", a.depth, a.depth == 2);
    e.flag("budget", a.budget, a.budget == 1500);
    log_common(&mut e, &a.store, &a.config, a.json);
    log_call(&cfg, e, t0, cfg.wants_pg(&a.store)?, &res);
    res.map(|_| ())
}

/// Tree; the path it maps.
fn tree(ctx: &Ctx, a: &TreeArgs, arg: Option<&str>) -> anyhow::Result<Vec<String>> {
    let (depth, budget) = (int_flag(a.depth, "depth")?, int_flag(a.budget, "budget")?);
    let (t, head) = if let Some(pg) = pg_read(&a.store, &a.config)? {
        use agent_index::pg::view as pgview;
        let id = match arg {
            Some(arg) => pgview::resolve(&pg, arg, &cwd()?)?.id,
            None => pgview::project_at(&pg, &cwd_string())?,
        };
        let t = pgview::tree(&pg, &id, depth, budget)?;
        let head = if id.is_empty() {
            None
        } else {
            pgview::get(&pg, &id)?
        };
        (t, head)
    } else {
        let ix = open_with(ctx, &a.config)?;
        require_projects(&ix)?;
        let id = match arg {
            Some(arg) => resolve(&ix, arg)?.id,
            None => caller_project(&ix),
        };
        let t = view::tree(&ix.conn, &id, depth, budget)?;
        let head = match agent_index::model::get(&ix.conn, &id)? {
            Some(e) if !id.is_empty() => Some((e, agent_index::model::summary(&ix.conn, &id)?)),
            _ => None,
        };
        (t, head)
    };
    let top: Vec<String> = head.iter().map(|(e, _)| e.path.clone()).collect();
    if a.json {
        ctx.print_json(&t)?;
        return Ok(top);
    }
    let mut o = String::new();
    if let Some((e, s)) = head {
        let mut head = format!("{}  {}", e.id, e.display_title());
        if let Some(s) = s {
            head = format!("{head}: {}", agent_index::extract::first_sentence(&s.text));
        }
        let _ = writeln!(o, "{}", agent_index::extract::clip(&head, 160));
    }
    o.push_str(&view::render_tree(&t));
    if t.left_out > 0 {
        let _ = writeln!(
            o,
            "{} more entries left out to fit --budget {}: a larger --budget or a smaller --depth.",
            t.left_out, a.budget
        );
    }
    ctx.write_out(&o)?;
    Ok(top)
}

// `agent index related`

pub const RELATED: Doc = Doc {
    use_line: "related ID|PATH",
    short: "List an entity's neighbors by edge: dependencies, docs, tests, co-changes",
    long: r#"Related lists what an entity is tied to, grouped by how the edge reads from
it (depends on, used by, documented by, documents, tests, tested by,
changes with), each group by weight, with each neighbor's summary.

ID@HOST, or --host, reads HOST's index over the agent bus, as show does;
with no index here, every host that serves one is asked."#,
    example: r#"  agent index related alpha:src/lib.rs
  agent index related src/lib.rs --json
  agent index related alpha:src/lib.rs@workstation"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RelatedArgs {
    #[arg(long = "host", value_name = "string", default_value = "", help = VIEW_HOST_HELP)]
    pub host: String,
    #[arg(long = "budget", value_name = "int", default_value = "1500", value_parser = flags::parse_int, help = "Fit to this many tokens (0: no limit)")]
    pub budget: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "sqlite or pg (default: AGENT_INDEX_STORE, else [store].kind in the index configuration, else sqlite)"
    )]
    pub store: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the neighbors as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn related_def() -> Def {
    leaf!(RELATED, RelatedArgs, run_related)
}

fn run_related(ctx: &Ctx, a: &RelatedArgs) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let cfg = load_config(&a.config)?.config;
    let arg = match view_target(ctx, &cfg, &a.store, &a.host, &a.args[0])? {
        ViewTarget::Here(arg) => arg,
        ViewTarget::There { host, id } => {
            let f = ViewFlags {
                depth: 0,
                budget: a.budget,
                json: a.json,
            };
            return run_remote_view(ctx, &cfg, remote::ASK_RELATED, &host, &id, &f);
        }
    };
    let res = related(ctx, a, &arg);
    let mut e = agent_index::qlog::Entry::new("related", &arg);
    e.flag("budget", a.budget, a.budget == 1500);
    log_common(&mut e, &a.store, &a.config, a.json);
    log_call(&cfg, e, t0, cfg.wants_pg(&a.store)?, &res);
    res.map(|_| ())
}

/// Related; its neighbors' ids, heaviest edges first.
fn related(ctx: &Ctx, a: &RelatedArgs, arg: &str) -> anyhow::Result<Vec<String>> {
    let r = if let Some(pg) = pg_read(&a.store, &a.config)? {
        let res = agent_index::pg::view::resolve(&pg, arg, &cwd()?)?;
        agent_index::pg::view::related(&pg, &res.id)?
    } else {
        let ix = open_with(ctx, &a.config)?;
        require_projects(&ix)?;
        let res = resolve(&ix, arg)?;
        view::related(&ix.conn, &res.id)?
    };
    let mut near: Vec<(f64, String)> = r
        .groups
        .values()
        .flatten()
        .map(|(edge, b)| (edge.weight, b.id.clone()))
        .collect();
    near.sort_by(|x, y| y.0.total_cmp(&x.0));
    let top: Vec<String> = near.into_iter().map(|(_, p)| p).take(5).collect();
    if a.json {
        ctx.print_json(&r)?;
        return Ok(top);
    }
    ctx.write_out(&related_text(&r, a.budget)?)?;
    Ok(top)
}

/// Related's text, fitted to `budget` tokens (0: no limit).
pub(crate) fn related_text(r: &view::Related, budget: i64) -> anyhow::Result<String> {
    let (text, left) = view::render_related(r, int_flag(budget, "budget")?);
    let mut o = format!("Related to {}:\n", r.id);
    if r.groups.is_empty() {
        o.push_str(
            "No edges yet: nothing depends on it, documents it, tests it or changes with it.\n",
        );
    }
    o.push_str(&text);
    if left > 0 {
        let _ = writeln!(o, "{left} more left out to fit --budget {budget}.");
    }
    Ok(o)
}

// `agent index stale`

pub const STALE: Doc = Doc {
    use_line: "stale",
    short: "List what needs a summary, by importance, and doc references that resolve nowhere",
    long: r#"Stale counts the projects, directories and files of the index (or of
--project) by freshness (fresh, seed, stale, none), lists those that are
stale or have no summary at all, most important first, and the
backticked references in docs that resolve to no indexed path (doc
drift)."#,
    example: r#"  agent index stale
  agent index stale --project alpha --limit 20"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct StaleArgs {
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Only this project"
    )]
    pub project: String,
    #[arg(long = "limit", value_name = "int", default_value = "50", value_parser = flags::parse_int, help = "At most this many of each list")]
    pub limit: i64,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "sqlite or pg (default: AGENT_INDEX_STORE, else [store].kind in the index configuration, else sqlite)"
    )]
    pub store: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the counts and lists as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn stale_def() -> Def {
    leaf!(STALE, StaleArgs, run_stale)
}

fn run_stale(ctx: &Ctx, a: &StaleArgs) -> anyhow::Result<()> {
    let limit = int_flag(a.limit, "limit")?;
    // The pg store holds the summaries a batch wrote there; the ledger doesn't.
    let s = if let Some(pg) = pg_read(&a.store, &a.config)? {
        agent_index::pg::view::stale(&pg, &a.project, limit)?
    } else {
        let ix = open_with(ctx, &a.config)?;
        require_projects(&ix)?;
        view::stale(&ix.conn, &a.project, limit)?
    };
    if a.json {
        return ctx.print_json(&s);
    }
    let mut o = String::new();
    let counts: Vec<String> = s.counts.iter().map(|(k, n)| format!("{k} {n}")).collect();
    let scope = if a.project.is_empty() {
        "the index".to_string()
    } else {
        a.project.clone()
    };
    let _ = writeln!(
        o,
        "Freshness in {scope} (projects, dirs and files): {}.",
        counts.join(", ")
    );
    if s.entities.is_empty() {
        let _ = writeln!(o, "Nothing is stale or without a summary.");
    } else {
        let _ = writeln!(o, "Stale or without a summary, most important first:");
        for b in &s.entities {
            let _ = writeln!(o, "  {}  {}  {}", b.id, b.kind, b.freshness);
        }
    }
    if !s.dangling.is_empty() {
        let _ = writeln!(o, "References in docs that resolve nowhere:");
        for d in &s.dangling {
            let _ = writeln!(o, "  {} line {}: `{}`", d.doc, d.line, d.reference);
        }
    }
    ctx.write_out(&o)
}

// `agent index alias`

pub const ALIAS: Doc = Doc {
    use_line: "alias",
    short: "Add a person's label to an entity",
    long: r#"Alias add gives an entity a name people use for it ("the word wall"), so
search finds it by that name first. Labels survive crawls and renames."#,
    example: r#"  agent index alias add alpha:word-wall "the word wall""#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub(super) fn alias_def() -> Def {
    Def::group(&ALIAS, vec![alias_add_def()])
}

pub const ALIAS_ADD: Doc = Doc {
    use_line: "add ID|PATH LABEL",
    short: "Give an entity a label search answers to",
    long: r#"Add labels an entity (an id, an old id or a path) with LABEL, as a
person's alternative label: a search whose words are the label, or
contain it, puts the entity first and prints the mapping."#,
    example: r#"  agent index alias add alpha:word-wall "the word wall"
  agent index alias add src/deliver.rs "the part that types into busy agents""#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct AliasAddArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn alias_add_def() -> Def {
    leaf!(ALIAS_ADD, AliasAddArgs, run_alias_add)
}

fn run_alias_add(ctx: &Ctx, a: &AliasAddArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    require_projects(&ix)?;
    let res = resolve(&ix, &a.args[0])?;
    let id = agent_index::labels::alias_add(&ix.conn, &res.id, &a.args[1])?;
    resync(ctx, &ix)?;
    ctx.write_out(&format!(
        "Labeled {id} \"{}\".\nNext: agent index search {:?} finds it first.\n",
        a.args[1].trim(),
        a.args[1].trim()
    ))
}

// `agent index lexicon`

pub const LEXICON: Doc = Doc {
    use_line: "lexicon",
    short: "Import an existing glossary as labels",
    long: r#"Lexicon import reads a project's glossary into labels, so search answers
to the words people use."#,
    example: r#"  agent index lexicon import docs/lexicon.jsonl"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub(super) fn lexicon_def() -> Def {
    Def::group(&LEXICON, vec![lexicon_import_def()])
}

pub const LEXICON_IMPORT: Doc = Doc {
    use_line: "import FILE",
    short: "Import a JSONL glossary: lay phrasings, canonical names, provenance",
    long: r#"Import reads FILE, one JSON object a line: {"term", "canonical",
"definition", "confusables", "provenance": ["path:line", ...],
"lay_phrasings": [...]}. Each row's provenance names the entities it is
about (a path relative to the file's directory or a project, an absolute
path, or an id; the line is dropped); a row without one goes to the
entities its canonical name already labels. Its lay phrasings become ask
labels and its term and canonical name alternative labels, with the
definition and confusables kept as the labels' evidence. Rows that
resolve to no entity are skipped and counted."#,
    example: r#"  agent index lexicon import docs/lexicon.jsonl
  agent index lexicon import lexicon.jsonl --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct LexiconImportArgs {
    #[arg(long = "json", help = "Print the import's report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn lexicon_import_def() -> Def {
    leaf!(LEXICON_IMPORT, LexiconImportArgs, run_lexicon_import)
}

fn run_lexicon_import(ctx: &Ctx, a: &LexiconImportArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    require_projects(&ix)?;
    let file = {
        let p = Path::new(&a.args[0]);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            cwd()?.join(p)
        }
    };
    let r = agent_index::labels::lexicon_import(&ix.conn, &file)?;
    resync(ctx, &ix)?;
    if a.json {
        return ctx.print_json(&r);
    }
    let mut o = format!(
        "Imported {} of {} rows from {}: {} labels.\n",
        r.imported, r.rows, r.file, r.labels
    );
    if r.unresolved > 0 {
        let terms: BTreeSet<&String> = r.unresolved_terms.iter().collect();
        let _ = writeln!(
            o,
            "Skipped {} rows that resolve to no entity (their provenance names no indexed path): {}.",
            r.unresolved,
            terms
                .into_iter()
                .map(|t| format!("{t:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    if r.unreadable > 0 {
        let _ = writeln!(
            o,
            "Skipped {} lines that aren't JSON objects.",
            r.unreadable
        );
    }
    ctx.write_out(&o)
}
