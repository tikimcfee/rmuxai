//! `agent index` and its subcommands (no Go file: new in the Rust build;
//! docs/INDEX.md). The index is agent_index's; this file parses flags and
//! prints. It lives in `index.db`, beside this binary's `rmuxai.db`.

mod crawl;
mod embed;
mod push;
mod qlog;
mod roots;
mod search;
mod side_work;
mod summarize;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod sync_listener;
mod views;
mod watch;

use std::path::{Path, PathBuf};

use agent_index::Index;
use agent_index::pg::Pg;
use agent_index::view::{self, Resolved};
use anyhow::Context as _;

use super::command::{ArgRule, Def, Doc};
use super::root::Ctx;

pub use crawl::{CONFIG, CRAWL, ConfigArgs, CrawlArgs, SYNC, SyncArgs};
pub use embed::{EMBED, EmbedArgs};
pub use push::{PUSH, PushArgs};
pub use qlog::{GAPS, GapsArgs, MISSES, MissesArgs, USAGE, UsageArgs};
pub use roots::{
    PROJECT, PROJECT_ADD, ProjectAddArgs, ROOT, ROOT_ADD, ROOT_LIST, ROOT_REMOVE, RootAddArgs,
    RootListArgs, RootRemoveArgs, SKIP, SKIP_ADD, SKIP_LIST, SKIP_REMOVE, SkipEditArgs,
    SkipListArgs,
};
pub use search::{SEARCH, SERVE, SearchArgs, ServeArgs};
pub use summarize::{SUMMARIZE, SummarizeArgs};
pub use views::{
    ALIAS, ALIAS_ADD, AliasAddArgs, LEXICON, LEXICON_IMPORT, LexiconImportArgs, RELATED,
    RelatedArgs, SHOW, STALE, ShowArgs, StaleArgs, TREE, TreeArgs,
};
pub use watch::{TOUCH, TouchArgs, WATCH, WatchArgs};

// Crate-internal re-exports used by sibling CLI modules (`index_brief`,
// `index_remote`, `index_probe`, `dream_proposals`, `task`, `friction`, `spawn`).
pub(crate) use qlog::{corpus_tops, log_call, log_common, top_paths};
pub(crate) use roots::skip_edit;
pub(crate) use search::{answer_text, pg_answer, print_seen_before, print_seen_before_task};
pub(crate) use views::related_text;
pub(crate) use watch::nudge_watcher;

// Re-export for `index_eval` (child module).
use embed::query_embedder;

// Test-only re-exports for `index_remote_test` and `index_test`.
#[cfg(test)]
pub(crate) use qlog::log_since;
#[cfg(test)]
use side_work::{
    WorkSource, collect_leaf_work_notes, remote_work_notes, work_notes_from_store, work_source,
    work_upsert_ids,
};
#[cfg(all(target_os = "linux", test))]
pub(crate) use sync_listener::start_index_sync_listener;

// `agent index`

pub const DOC: Doc = Doc {
    use_line: "index",
    short: "Find things across the dev tree: search, show and map its projects",
    long: r#"Index is one queryable map of the trees you add: every project, directory,
file, symbol and doc section gets a stable id (alpha:src/lib.rs,
alpha:src/lib.rs#parse, alpha:docs/X.md#a-heading), its place in the tree,
edges to other entities (depends-on, documented-by, tests, co-changes),
and a short summary. Ask it before grep and find: search ranks entities
and gives their paths, show . says where you are and what is here, and
tree PROJECT --depth 1 prints a project's map.

Opt-in: agent index root add DIR adds a parent tree where every directory
directly under it becomes a project, a repo or not; agent index project add DIR
adds one standalone directory (or nested repo) as a single project without
adding its parent tree. agent index crawl reads them. A crawl is cheap and
incremental: it re-reads only files whose git blob (or, outside git, content
hash) changed, and carries renamed files' summaries and labels over, keeping
the old id as an alias. It never indexes .env*, *.pem, *.key, id_* or *.p12
files, reads no file over 1 MB or binary file (an entity, no content), and
never follows a symlink out of its project.

Summaries in this version are seeds: what the code itself says (a crate's
description and //! doc, a Go package comment, a docstring, a doc's first
paragraph, a README's first paragraph for its directory, doc comments).
Freshness reads seed (only a seed exists), fresh, stale or none.

The index lives in index.db beside this binary's rmuxai.db; everything
but labels a person or a glossary added is rebuilt by crawl --rebuild."#,
    example: r#"  agent index root add ~/dev
  agent index project add ~/dev/alpha
  agent index crawl
  agent index search "word wall"
  agent index show .
  agent index tree alpha --depth 1"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            roots::root_def(),
            roots::skip_def(),
            roots::project_def(),
            crawl::crawl_def(),
            crawl::sync_def(),
            push::push_def(),
            summarize::summarize_def(),
            crawl::config_def(),
            search::serve_def(),
            embed::embed_def(),
            search::search_def(),
            super::index_brief::brief_def(),
            views::show_def(),
            views::tree_def(),
            views::related_def(),
            views::stale_def(),
            qlog::usage_def(),
            qlog::misses_def(),
            qlog::gaps_def(),
            index_eval::eval_def(),
            watch::watch_def(),
            watch::touch_def(),
            views::alias_def(),
            views::lexicon_def(),
        ],
    )
}

/// The index (the pg store's crawl ledger): the one the configuration
/// names (`[ledger].path`, the configuration as Config::load finds it),
/// else index.db beside this binary's rmuxai.db.
fn open(ctx: &Ctx) -> anyhow::Result<Index> {
    open_with(ctx, "")
}

/// [`open`], with `--config`.
fn open_with(ctx: &Ctx, config: &str) -> anyhow::Result<Index> {
    open_cfg(ctx, &load_config(config)?.config)
}

/// [`open`], with a configuration in hand.
fn open_cfg(ctx: &Ctx, cfg: &agent_index::config::Config) -> anyhow::Result<Index> {
    Index::open(&cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path)))
}

/// The pg store's URL and schema (AGENT_INDEX_PG, else `[store].url`), or
/// an error saying how to give one.
fn pg_target(cfg: &agent_index::config::Config) -> anyhow::Result<(String, String)> {
    cfg.pg_target().ok_or_else(|| {
        anyhow::anyhow!(
            "the pg store needs its database URL (postgresql:///DB?host=SOCKET_DIR): AGENT_INDEX_PG, or [store].url in the index configuration"
        )
    })
}

/// The Postgres store, when the command uses it: `--store pg`, else
/// `AGENT_INDEX_STORE=pg`, else `[store].kind = "pg"` in the configuration.
/// Its URL is `AGENT_INDEX_PG`, else `[store].url`; its schema
/// `AGENT_INDEX_PG_SCHEMA`, else `[store].schema`, else idx. None for the
/// SQLite store (the default). With Postgres, index.db is the crawl's
/// ledger only: every query reads Postgres. Its tunables come from the
/// configuration file (`--config`, else AGENT_INDEX_CONFIG, else
/// ~/.config/rmuxai/index.toml; none there means the defaults).
fn pg_store(store: &str, config: &str) -> anyhow::Result<Option<Pg>> {
    let cfg = load_config(config)?.config;
    if !cfg.wants_pg(store)? {
        return Ok(None);
    }
    let (url, schema) = pg_target(&cfg)?;
    Ok(Some(Pg::connect_with(&url, &schema, cfg)?))
}

/// The pg store with something in it, or None for the sqlite store.
fn pg_read(store: &str, config: &str) -> anyhow::Result<Option<Pg>> {
    let Some(pg) = pg_store(store, config)? else {
        return Ok(None);
    };
    if agent_index::pg::view::project_count(&pg)? == 0 {
        anyhow::bail!(
            "nothing is in the pg store yet: agent index root add DIR, then agent index crawl --store pg"
        );
    }
    Ok(Some(pg))
}

/// The configuration: `--config` when given, else as Config::load finds it.
pub(crate) fn load_config(config: &str) -> anyhow::Result<agent_index::config::Loaded> {
    let given = (!config.is_empty()).then(|| Path::new(config));
    agent_index::config::Config::load(given)
}

/// After a command changed the ledger outside a crawl (a label, a root
/// removed): with the pg store chosen by AGENT_INDEX_STORE, syncs it.
fn resync(ctx: &Ctx, ix: &Index) -> anyhow::Result<()> {
    if let Some(pg) = pg_store("", "")? {
        side_work::sync_pg(ctx, ix, &pg, false)?;
    }
    Ok(())
}

fn cwd() -> anyhow::Result<PathBuf> {
    std::env::current_dir().context("reading the current directory")
}

/// A path argument against the current directory, canonical.
pub(crate) fn abs_dir(arg: &str) -> anyhow::Result<PathBuf> {
    let p = Path::new(arg);
    let p = if p.is_absolute() {
        p.to_path_buf()
    } else {
        cwd()?.join(p)
    };
    std::fs::canonicalize(&p).with_context(|| p.display().to_string())
}

/// The current directory, canonical, as a string.
pub(crate) fn cwd_string() -> String {
    let Ok(cwd) = cwd() else {
        return String::new();
    };
    std::fs::canonicalize(&cwd)
        .unwrap_or(cwd)
        .to_string_lossy()
        .into_owned()
}

/// The project the caller works in: the deepest whose directory holds the
/// current directory.
pub(crate) fn caller_project(ix: &Index) -> String {
    let Ok(cwd) = cwd() else {
        return String::new();
    };
    let cwd = std::fs::canonicalize(&cwd).unwrap_or(cwd);
    let cwd = cwd.to_string_lossy().into_owned();
    agent_index::roots::list_projects(&ix.conn)
        .unwrap_or_default()
        .into_iter()
        .filter(|p| cwd == p.path || cwd.starts_with(&format!("{}/", p.path)))
        .max_by_key(|p| p.path.len())
        .map(|p| p.name)
        .unwrap_or_default()
}

/// Refuses to read an index nothing has been added to, saying how to start.
fn require_projects(ix: &Index) -> anyhow::Result<()> {
    let n: i64 = ix.conn.query_row(
        "SELECT count(*) FROM entities WHERE kind = 'project'",
        [],
        |r| r.get(0),
    )?;
    if n == 0 {
        anyhow::bail!(
            "nothing is indexed yet: agent index root add DIR adds a tree, then agent index crawl reads it"
        );
    }
    Ok(())
}

fn resolve(ix: &Index, arg: &str) -> anyhow::Result<Resolved> {
    view::resolve(&ix.conn, arg, &cwd()?)
}

pub(crate) fn int_flag(v: i64, name: &str) -> anyhow::Result<usize> {
    if v < 0 {
        anyhow::bail!("--{name} can't be negative: {v}");
    }
    Ok(v as usize)
}

/// The warm process's socket: [serve].socket, else index.sock in the data
/// directory.
pub(crate) fn serve_socket(ctx: &Ctx, cfg: &agent_index::config::Config) -> PathBuf {
    if cfg.serve.socket.is_empty() {
        agent_index::pg::serve::default_socket(&agent_index::path_beside(&ctx.cfg().database_path))
    } else {
        PathBuf::from(&cfg.serve.socket)
    }
}

fn secs(ms: u128) -> String {
    format!("{:.2}s", ms as f64 / 1000.0)
}

#[path = "index_eval.rs"]
mod index_eval;

#[cfg(test)]
#[path = "index_test.rs"]
mod index_test;
