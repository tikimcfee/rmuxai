//! `agent index crawl`, `agent index config`, and `agent index sync` subcommands.

use std::fmt::Write as _;

use agent_index::CrawlOptions;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

use super::side_work::{sync_pg, sync_pg_with};
use super::{load_config, open_with, pg_store, secs};

// `agent index crawl`

pub const CRAWL: Doc = Doc {
    use_line: "crawl",
    short: "Bring the index up to date with the files on disk",
    long: r#"Crawl reads every project (or --project's): in a git repo the tracked
files and the untracked ones git doesn't ignore, keyed by blob id; outside
git a walk that honors .gitignore files, keyed by a content hash. Only
files whose key changed are read again: their kind and language, seed
summary, symbols (Rust, Go, TS/JS, Python, Swift, shell, Make), Markdown
sections and backticked references. A file renamed since the last crawl
keeps its summaries and labels, and its old id answers as an alias.

Then, across every project: depends-on edges from Cargo.toml, go.mod,
package.json and pyproject.toml; documented-by edges from backticked paths
in Markdown (a reference that resolves nowhere is listed by agent index
stale); tests edges by file naming; co-changes from git history (every
100 commits or a week); and importance (fan-in and co-change degree).
Changed entities are queued for embedding.

--rebuild reads every file again; --dry-run works it all out and writes
nothing."#,
    example: r#"  agent index crawl
  agent index crawl --project alpha
  agent index crawl --rebuild --dry-run"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct CrawlArgs {
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Only this project"
    )]
    pub project: String,
    #[arg(
        long = "rebuild",
        help = "Read every file again, not only what changed"
    )]
    pub rebuild: bool,
    #[arg(
        long = "dry-run",
        help = "Work out what would change, and write nothing"
    )]
    pub dry_run: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "sqlite or pg (default: AGENT_INDEX_STORE, else [store].kind in the index configuration, else sqlite); pg syncs the crawl into Postgres"
    )]
    pub store: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the crawl's report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn crawl_def() -> Def {
    leaf!(CRAWL, CrawlArgs, run_crawl)
}

fn run_crawl(ctx: &Ctx, a: &CrawlArgs) -> anyhow::Result<()> {
    let mut ix = open_with(ctx, &a.config)?;
    let opts = CrawlOptions {
        project: (!a.project.is_empty()).then(|| a.project.clone()),
        rebuild: a.rebuild,
        dry_run: a.dry_run,
        ..Default::default()
    };
    let pg = pg_store(&a.store, &a.config)?;
    let r = agent_index::crawl(&mut ix, &opts)?;
    let synced = match &pg {
        Some(pg) if !a.dry_run => Some(sync_pg(ctx, &ix, pg, a.rebuild)?),
        _ => None,
    };
    if a.json {
        let mut v = serde_json::to_value(&r)?;
        if let (Some(s), Some(m)) = (&synced, v.as_object_mut()) {
            m.insert("sync".into(), serde_json::to_value(s)?);
        }
        return ctx.print_json(&v);
    }
    let mut o = String::new();
    if r.projects.is_empty() {
        o.push_str("The index covers nothing yet.\nNext: agent index root add DIR adds a tree.\n");
        return ctx.write_out(&o);
    }
    let _ = writeln!(
        o,
        "Crawled {} projects in {}{}",
        r.projects.len(),
        secs(r.ms),
        if r.dry_run {
            " (dry run: nothing written)"
        } else {
            ""
        }
    );
    for p in &r.projects {
        if !p.error.is_empty() {
            let _ = writeln!(
                o,
                "  {}  left as it was, tried again next crawl: {}",
                p.name,
                p.error.replace(['\n', '\r'], " ")
            );
            continue;
        }
        let git = if p.git { "git" } else { "not git" };
        let mut changes = format!(
            "{} added, {} changed, {} removed, {} renamed",
            p.added, p.changed, p.removed, p.renamed
        );
        if p.commits_since > 0 {
            changes = format!(
                "{changes}; {} commits since the last crawl",
                p.commits_since
            );
        }
        let _ = writeln!(
            o,
            "  {}  {git}, {}: {} files, {} dirs ({changes}), {} symbols and {} sections read, {}",
            p.name,
            p.depth,
            p.files,
            p.dirs,
            p.symbols,
            p.sections,
            secs(p.ms)
        );
        let mut notes = Vec::new();
        if p.secret_skipped > 0 {
            notes.push(format!(
                "{} secret-looking files never indexed",
                p.secret_skipped
            ));
        }
        if p.truncated {
            notes.push(format!(
                "its walk stopped at {} files: the deepest directories are left out",
                agent_index::walk::MAX_FILES
            ));
        }
        if p.capped {
            notes.push(format!(
                "over {} files, so crawled shallow: its top directories only (agent index project add {} --depth files|full asks for more)",
                agent_index::crawl::LARGE_PROJECT,
                p.path
            ));
        }
        if p.no_content > 0 {
            notes.push(format!(
                "{} files without content read (large, binary or symlinks)",
                p.no_content
            ));
        }
        if p.cochange {
            notes.push("co-change recomputed".to_string());
        }
        if p.history_missing {
            notes.push(
                "a partial clone without the history it needed (never fetched): renames read as removed and added, co-change kept as it was"
                    .to_string(),
            );
        }
        if !notes.is_empty() {
            let _ = writeln!(o, "    {}", notes.join("; "));
        }
    }
    let edges: Vec<String> = r.edges.iter().map(|(k, n)| format!("{k} {n}")).collect();
    let _ = writeln!(o, "Edges: {}.", edges.join(", "));
    if r.dangling > 0 {
        let _ = writeln!(
            o,
            "{} backticked references in docs resolve nowhere (agent index stale lists them).",
            r.dangling
        );
    }
    let _ = writeln!(
        o,
        "Search rows rewritten: {}; queued for embedding: {}.",
        r.search_rows, r.queued
    );
    for s in &r.sync.added {
        let _ = writeln!(o, "New project: {s}.");
    }
    for s in &r.sync.removed {
        let _ = writeln!(o, "Removed project (its directory is gone): {s}.");
    }
    for s in &r.sync.skipped {
        let _ = writeln!(o, "Skipped {s}.");
    }
    ctx.write_out(&o)
}

// `agent index config`

pub const CONFIG: Doc = Doc {
    use_line: "config",
    short: "Print the index configuration in effect, and its fingerprint",
    long: r#"Config prints the configuration the pg store's commands run with, every
key resolved (a key the file leaves out has its default), as TOML, with
where it came from and its fingerprint (a hash of the values: search
--json reports it, and syncs, embeds and logged queries record it).

The file is --config FILE, else AGENT_INDEX_CONFIG, else
~/.config/rmuxai/index.toml ($XDG_CONFIG_HOME/rmuxai/index.toml); with
no file there, the built-in defaults apply. A file named by --config or
the environment must exist, and an unknown key is an error. Print the
defaults into a file to start one: agent index config > index.toml. See
docs/INDEX-V2.md, "Configuration", for what each section tunes."#,
    example: r#"  agent index config
  agent index config --config tune/rrf30.toml --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigArgs {
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print {\"path\", \"fingerprint\", \"config\"}")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn config_def() -> Def {
    leaf!(CONFIG, ConfigArgs, run_config)
}

fn run_config(ctx: &Ctx, a: &ConfigArgs) -> anyhow::Result<()> {
    let l = load_config(&a.config)?;
    let path = l.path.as_ref().map(|p| p.display().to_string());
    let fp = l.config.fingerprint();
    // The skip list is its own file (agent index skip), not in the
    // fingerprint above: its source and hash, so a run can record it.
    let skip_file = agent_dream::skip::default_file();
    let skip = agent_dream::skip::read(skip_file.as_deref())?;
    let skip_fp = agent_dream::skip::fingerprint(&skip);
    let skip_from = match &skip_file {
        Some(f) if f.exists() => f.display().to_string(),
        _ => "the defaults".to_string(),
    };
    if a.json {
        return ctx.print_json(&serde_json::json!({
            "path": path,
            "fingerprint": fp,
            "config": l.config,
            "skip": {"from": skip_from, "fingerprint": skip_fp, "dirs": skip},
        }));
    }
    let from = match &path {
        Some(p) => format!("from {p}"),
        None => "the built-in defaults (no configuration file)".to_string(),
    };
    ctx.write_out(&format!(
        "# The index configuration in effect: {from}.\n# Fingerprint {fp}.\n# Skip list: {skip_from}, fingerprint {skip_fp} (agent index skip list).\n\n{}",
        l.config.to_toml()
    ))
}

// `agent index sync`

pub const SYNC: Doc = Doc {
    use_line: "sync",
    short: "Mirror the crawl's index.db into Postgres (the pg store)",
    long: r#"Sync writes what the last crawl found into the Postgres store
(AGENT_INDEX_PG; schema AGENT_INDEX_PG_SCHEMA, default idx): every entity
whose row changed, its labels, the chunks of files whose content changed
(read from disk again), edges and projects, in one transaction. Entities
whose card text changed are queued for agent index embed. crawl --store pg
runs it after crawling; run it alone after a crawl with the sqlite store.

--rebuild empties the schema's tables and writes everything again (card
vectors whose text is unchanged are kept); the rows are the same an
incremental sync reaches.

A schema is synced from one ledger (the index.db [ledger].path names,
else the one beside this binary): its first sync records it, and a sync
from any other is refused, since another ledger's crawl would re-key and
remove rows. --adopt-ledger moves the schema to this ledger on purpose
(a copy put at a fixed path)."#,
    example: r#"  AGENT_INDEX_PG='postgresql:///devindex?host=/run/pg' agent index sync
  agent index sync --rebuild --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SyncArgs {
    #[arg(
        long = "rebuild",
        help = "Empty the hub-local Postgres tables and write everything again (preserves remote-origin hosts unless --all-hosts is set)"
    )]
    pub rebuild: bool,
    #[arg(
        long = "all-hosts",
        help = "With --rebuild: also wipe rows synced from remote hosts"
    )]
    pub all_hosts: bool,
    #[arg(
        long = "adopt-ledger",
        help = "Make this ledger the one the schema is synced from (a schema refuses a sync from any other ledger than its own)"
    )]
    pub adopt_ledger: bool,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the sync's report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn sync_def() -> Def {
    leaf!(SYNC, SyncArgs, run_sync)
}

fn run_sync(ctx: &Ctx, a: &SyncArgs) -> anyhow::Result<()> {
    let ix = open_with(ctx, &a.config)?;
    let Some(pg) = pg_store("pg", &a.config)? else {
        unreachable!("pg asked")
    };
    if a.adopt_ledger {
        let was = agent_index::pg::sync::synced_ledger(&pg)?;
        let now = agent_index::pg::sync::adopt_ledger(&ix.conn, &pg)?;
        ctx.notice(format!(
            "Schema {} is synced from the ledger {now} now{}.",
            pg.schema,
            if was.is_empty() || was == now {
                String::new()
            } else {
                format!(" (it was {was})")
            }
        ));
    }
    let r = sync_pg_with(ctx, &ix, &pg, a.rebuild, a.all_hosts)?;
    if a.json {
        return ctx.print_json(&r);
    }
    let phases: Vec<String> = r
        .phases
        .iter()
        .map(|(k, v)| format!("{k} {}", secs(*v)))
        .collect();
    ctx.write_out(&format!(
        "Synced {} entities into {} (schema {}) in {}: {} written, {} removed, {} labels, {} files cut into {} chunks, {} queued for embedding{}{}.\nPhases: {}.\n",
        r.entities,
        pg.url_shown,
        pg.schema,
        secs(r.ms),
        r.written,
        r.deleted,
        r.labels,
        r.chunked_files,
        r.chunks,
        r.queued,
        if r.edges_replaced {
            format!("; edges rewritten ({})", r.edges)
        } else {
            String::new()
        },
        if r.tables_replaced.is_empty() {
            String::new()
        } else {
            format!("; {} rewritten", r.tables_replaced.join(", "))
        },
        phases.join(", ")
    ))
}
