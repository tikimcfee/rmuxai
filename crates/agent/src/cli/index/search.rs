//! `agent index search`, `agent index serve`, and intake `seen_before` lookups.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use agent_index::pg::Pg;
use agent_index::view;
use agent_index::{Index, NoSemantic, SearchOptions};

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::root::Ctx;

use super::embed::{embedder_models, query_embedder, semantic};
use super::qlog::{corpus_tops, log_call, log_common, top_paths};
use super::watch::nudge_watcher;
use super::{
    abs_dir, caller_project, cwd_string, int_flag, load_config, open_with, pg_target,
    require_projects, serve_socket,
};

// `agent index search`

pub const SEARCH: Doc = Doc {
    use_line: "search QUERY",
    short: "Search the index: ranked entities with their paths and summaries",
    long: r#"Search finds entities by their names, paths, titles, summaries, symbols
and labels. First the query, or a run of its words, is matched against
labels (names in all their spellings, package names, README titles, old
ids, and what people and glossaries added): an exact match goes to the
top. Then bm25 over the words (identifiers whole and split: gather_global
matches "gather global") and over trigrams of names and paths (substrings
and typos), fused by reciprocal rank; then your own project first, files
and symbols over doc sections, important entities up, and directories
kept out of the way (_x, archive, old) down unless --under is in one.
At most two results come from one file.

A question about two things (how project A and project B each do
something) can come in parts, on the pg store: the words cut by a lone |
("layout engine cache | build script cache"), or --query for each further
part. Each part is searched on its own over the whole tree, each gets
places among what the reranker reads, and each result is reranked against
the part that found it.

Each result: its id, kind and freshness; the absolute path to open (with
a line for a symbol or section); its summary; and what matched. The
labels used are printed first, and any word no entity mentions is named.

--budget fits the text to that many tokens (four characters a token,
default 1500): summaries are cut to a sentence, then the tail dropped,
and it says how many were left out. --json prints every result, unfitted:
{"query", "terms", "hits": [{"rank", "id", "kind", "file_kind",
"project", "freshness", "path", "line", "title", "summary", "why",
"untracked", "matched", "score", "explain"}], "mapping", "absent",
"candidates", "ms" (milliseconds per stage)}.

On a host with no index of its own (or with --host naming another), the
search goes over the agent bus to every host whose index answers, each
answer under its source: the host, and for each project it answered from,
the branch and commit checked out there and when its index last read it.
Each result's path is this host's copy when there is one, marked "same
here" or "differs here: lines may be off", else HOST:path, "not on this
host"; [remote] in the index configuration maps the other host's roots
and project directories to this host's. Blocks pasted into sessions stay
on their host, and --under (a path here) is refused. --json then prints
{"answers": [{"host", "indexed", "result", "limit", "projects", "left_out",
"cut", "hint", "miss"}]}. The answering host logs each search with the
host that asked (agent index misses lists those that found nothing)."#,
    example: r#"  agent index search "held message delivery"
  agent index search deliver --kind symbol --project alpha
  agent index search "wire layout" --under ~/dev/beta --budget 800
  agent index search "word wall" --explain
  agent index search "window focus events" --host hub"#,
    args: ArgRule::Min(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SearchArgs {
    #[arg(
        long = "kind",
        value_name = "string",
        default_value = "",
        help = "Only this kind: project, dir, symbol, section; or file, or a file kind (source, test, fixture, doc, config, build, data, asset, submodule), one row per file, a symbol or section counting for its file"
    )]
    pub kind: String,
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Only this project"
    )]
    pub project: String,
    #[arg(
        long = "under",
        value_name = "string",
        default_value = "",
        help = "Only entities at or under this path"
    )]
    pub under: String,
    #[arg(long = "limit", value_name = "int", default_value = "0", value_parser = flags::parse_int, help = "At most this many results (default 10; the pg store's search.limit)")]
    pub limit: i64,
    #[arg(long = "budget", value_name = "int", default_value = "1500", value_parser = flags::parse_int, help = "Fit the text to this many tokens (0: no limit)")]
    pub budget: i64,
    #[arg(
        long = "explain",
        help = "Say which list found each result, and the priors applied"
    )]
    pub explain: bool,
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
    #[arg(
        long = "lexical",
        value_name = "string",
        default_value = "",
        help = "pg store: bm25 (pg_search), fts (native full text), both, or auto (default: AGENT_INDEX_LEXICAL, else [search].lexical, else auto: bm25 where the schema has its indexes)"
    )]
    pub lexical: String,
    #[arg(
        long = "corpus",
        value_name = "string",
        default_value = "",
        help = "pg store: only these corpora, comma-separated: code, prose, memory, work (reports and closed tasks; friction is its old name), session, pasted (default: all of them, grouped, pasted shown only when it matched; code and prose for a --kind)"
    )]
    pub corpus: String,
    #[arg(
        long = "rerank",
        help = "pg store: rerank the top candidates with the cross-encoder ([reranker] in the configuration), even when it is off there"
    )]
    pub rerank: bool,
    #[arg(
        long = "cold",
        help = "pg store: search in this process even when agent index serve is up"
    )]
    pub cold: bool,
    #[arg(
        long = "query",
        value_name = "string",
        help = "pg store: another part of the question, searched on its own and pooled with the others (repeatable; or cut the words with a lone |)"
    )]
    pub queries: Vec<String>,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Ask this host's index over the agent bus (default: this host's own index; with none here, every host on the bus that has one)"
    )]
    pub host: String,
    #[arg(
        long = "origin",
        value_name = "string",
        default_value = "",
        help = "pg store: only entities synced from this origin host (\"local\" or this host's name for hub-local rows; default: all hosts)"
    )]
    pub origin: String,
    #[arg(long = "json", help = "Print the results as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn search_def() -> Def {
    leaf!(SEARCH, SearchArgs, run_search)
}

/// Summary fields returned by a local SQLite search for query logging.
struct SqliteSearchOutcome {
    top: Vec<String>,
    miss: Option<String>,
}

/// Summary fields returned by a local Postgres search for query logging:
/// its top paths, where its query was embedded, why it missed, and its
/// side corpora's first hits.
struct PgSearchOutcome {
    top: Vec<String>,
    embed_on: Option<String>,
    miss: Option<String>,
    corpus_top: BTreeMap<String, String>,
}

fn run_search(ctx: &Ctx, a: &SearchArgs) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let cfg = load_config(&a.config)?.config;
    // Another host's index: --host names one, or this host has none.
    if crate::cli::index_remote::wants_remote(ctx, a, &cfg)? {
        return crate::cli::index_remote::run_remote_search(ctx, a, &cfg);
    }
    let pg = cfg.wants_pg(&a.store)?;
    let mut embed_on = None;
    let mut miss = None;
    let mut corpus_top = Default::default();
    let res = if pg {
        run_search_pg(ctx, a).map(|out| {
            embed_on = out.embed_on;
            miss = out.miss;
            corpus_top = out.corpus_top;
            out.top
        })
    } else {
        run_search_sqlite(ctx, a).map(|out| {
            miss = out.miss;
            out.top
        })
    };
    let mut e = agent_index::qlog::Entry::new(
        "search",
        &crate::cli::index_remote::logged_query(&a.args.join(" "), &a.queries),
    );
    e.embed_on = embed_on;
    e.host = ctx.cfg().host.clone();
    e.miss = miss;
    e.corpus_top = corpus_top;
    e.flag("kind", a.kind.as_str(), a.kind.is_empty());
    e.flag("project", a.project.as_str(), a.project.is_empty());
    e.flag("under", a.under.as_str(), a.under.is_empty());
    e.flag("limit", a.limit, a.limit == 0);
    e.flag("budget", a.budget, a.budget == 1500);
    e.flag("explain", a.explain, !a.explain);
    e.flag("lexical", a.lexical.as_str(), a.lexical.is_empty());
    e.flag("corpus", a.corpus.as_str(), a.corpus.is_empty());
    e.flag("rerank", a.rerank, !a.rerank);
    e.flag("cold", a.cold, !a.cold);
    e.flag("origin", a.origin.as_str(), a.origin.is_empty());
    log_common(&mut e, &a.store, &a.config, a.json);
    log_call(&cfg, e, t0, pg, &res);
    res.map(|_| ())
}

/// Search on the sqlite store; the answer's top paths, and why it found
/// nothing useful when it didn't (no reranker here: only "no hits").
fn run_search_sqlite(ctx: &Ctx, a: &SearchArgs) -> anyhow::Result<SqliteSearchOutcome> {
    let ix = open_with(ctx, &a.config)?;
    require_projects(&ix)?;
    let under = if a.under.is_empty() {
        String::new()
    } else {
        abs_dir(&a.under)?.to_string_lossy().into_owned()
    };
    let caller = caller_project(&ix);
    let o = SearchOptions {
        query: a.args.join(" "),
        kind: a.kind.clone(),
        project: a.project.clone(),
        under,
        // 0 means the default, as search takes it, so "more matched" is said.
        limit: match int_flag(a.limit, "limit")? {
            0 => 10,
            n => n,
        },
        caller_project: caller.clone(),
        scope: String::new(),
        corpora: Vec::new(),
        // The sqlite store searches the parts as one query.
        queries: Vec::new(),
        origin: String::new(),
        caller_host: String::new(),
        local_host: String::new(),
        skip_stage2: false,
    };
    let o = SearchOptions {
        query: agent_index::pg::serve::split_query(&o.query, &a.queries).0,
        ..o
    };
    let r = match semantic(ctx, &ix) {
        Some(sem) => agent_index::search(&ix.conn, &o, sem.as_ref())?,
        None => agent_index::search(&ix.conn, &o, &NoSemantic)?,
    };
    let outcome = SqliteSearchOutcome {
        top: top_paths(&r),
        miss: agent_index::remote::miss(&r),
    };
    // For the blind-spot notes: none under --quiet, and a failed read says
    // so instead of failing the search.
    let projects = if ctx.quiet() {
        Vec::new()
    } else {
        agent_index::roots::list_projects(&ix.conn).unwrap_or_else(|e| {
            ctx.notice(format!("No checkout notes: {e:#}."));
            Vec::new()
        })
    };
    if a.json {
        ctx.print_json(&r)?;
        search_notes(ctx, &projects, &r, outcome.miss.as_deref());
        return Ok(outcome);
    }
    let (text, left) = view::render_search(&r, int_flag(a.budget, "budget")?, a.explain);
    let mut out = text;
    if left > 0 {
        let _ = writeln!(
            out,
            "{left} more left out to fit --budget {}: a larger --budget, or --json, shows them.",
            a.budget
        );
    } else if r.hits.len() == o.limit && r.candidates > o.limit {
        let _ = writeln!(
            out,
            "{} more matched: --limit N shows more.",
            r.candidates - o.limit
        );
    }
    ctx.write_out(&out)?;
    search_notes(ctx, &projects, &r, outcome.miss.as_deref());
    // The project searched, else the one you are in.
    let project = if a.project.is_empty() {
        &caller
    } else {
        &a.project
    };
    behind_hint(ctx, &ix, project);
    Ok(outcome)
}

/// Search on the pg store: the same options, output and `--json` shape as
/// the sqlite store's, every list read from Postgres. The warm process
/// answers when it is up (and runs this build under this configuration);
/// otherwise the search runs cold, through the same code. Returns the
/// answer's top paths, where its query vector was made (gpu or cpu) when the
/// embedder has a server, why it found nothing useful when it didn't
/// (`agent_index::remote::miss`), and its side corpora's first hits.
fn run_search_pg(ctx: &Ctx, a: &SearchArgs) -> anyhow::Result<PgSearchOutcome> {
    use agent_index::pg::serve;
    let loaded = load_config(&a.config)?;
    let lexical = if a.lexical.is_empty() {
        std::env::var("AGENT_INDEX_LEXICAL").unwrap_or_default()
    } else {
        a.lexical.clone()
    };
    let under = if a.under.is_empty() {
        String::new()
    } else {
        abs_dir(&a.under)?.to_string_lossy().into_owned()
    };
    let req = serve::Request {
        query: a.args.join(" "),
        queries: a.queries.clone(),
        kind: a.kind.clone(),
        project: a.project.clone(),
        under,
        limit: int_flag(a.limit, "limit")?,
        cwd: cwd_string(),
        lexical,
        corpus: a.corpus.clone(),
        rerank: a.rerank,
        who: std::env::var("AGENT_NAME").unwrap_or_default(),
        fingerprint: loaded.config.fingerprint(),
        build: serve::build_id(),
        status: false,
        caller_project: String::new(),
        origin: a.origin.clone(),
        caller_host: ctx.cfg().host.clone(),
        local_host: ctx.cfg().host.clone(),
        skip_stage2: false,
    };
    let resp = pg_answer(ctx, &loaded.config, &req, a.cold)?;
    nudge_watcher(ctx, &loaded.config, &resp.stale);
    let Some(r) = resp.result else {
        anyhow::bail!("the search gave no result");
    };
    let outcome = PgSearchOutcome {
        top: top_paths(&r),
        embed_on: r.embedder.as_ref().map(|e| e.on.clone()),
        miss: agent_index::remote::miss(&r),
        corpus_top: corpus_tops(&r),
    };
    // The ledger names the projects, for the blind-spot notes, read without
    // writing it; there are none to tell without one (a host that only
    // searches).
    let ledger = loaded
        .config
        .ledger_path(agent_index::path_beside(&ctx.cfg().database_path));
    // Read when the notes are said (after the answer), and only when a hit
    // has a project to check.
    let projects = || {
        if !ledger.exists() || ctx.quiet() || !agent_index::blind::has_hit_projects(&r) {
            return Vec::new();
        }
        agent_index::roots::read_projects(&ledger).unwrap_or_else(|e| {
            ctx.notice(format!("No checkout notes: {e:#}."));
            Vec::new()
        })
    };
    if a.json {
        ctx.print_json(&r)?;
        search_notes(ctx, &projects(), &r, outcome.miss.as_deref());
        return Ok(outcome);
    }
    // The query embedded on the CPU because the server didn't answer: one
    // line on stderr (--json has it in "embedder").
    if let Some(e) = r.embedder.as_ref().filter(|e| e.on == "cpu") {
        ctx.notice(format!("Query embedded on the CPU: {}.", e.note));
    }
    ctx.write_out(&answer_text(&r, resp.limit, a)?)?;
    search_notes(ctx, &projects(), &r, outcome.miss.as_deref());
    if let Some(h) = resp.hint {
        ctx.hint(h);
    }
    Ok(outcome)
}

/// Says, on stderr (with --json too: stdout stays the answer), what the
/// answer can't show: a hit's project whose checkout is behind its
/// upstream, and, for a query of exact names no hit names, that rg finds
/// exact text (`agent_index::blind`). Nothing under --quiet, and no git
/// read for it.
fn search_notes(
    ctx: &Ctx,
    projects: &[agent_index::roots::Project],
    r: &agent_index::query::SearchResult,
    miss: Option<&str>,
) {
    if ctx.quiet() {
        return;
    }
    for n in agent_index::blind::search_notes(projects, true, r, miss) {
        ctx.notice(n);
    }
}

/// How many work items intake shows under "Seen before:".
const SEEN_BEFORE: usize = 3;

/// How long intake waits for the index server's answer (a bound on a
/// command a person is waiting for, not a liveness wait; large enough for
/// CPU Stage 1 reranking even under concurrent load).
const SEEN_BEFORE_WAIT: std::time::Duration = std::time::Duration::from_secs(20);

/// A work item intake found like the one being filed: its id, its state
/// label (`DONE:commit`) and its seed (problem and fix).
#[derive(Debug, Clone, PartialEq, Eq)]
struct SeenBefore {
    pub id: String,
    pub state: String,
    pub seed: String,
}

/// Up to [`SEEN_BEFORE`] work items like `title` (and `error`, a failed
/// command's error), `exclude` (the item just filed) left out, from this
/// host's index server (`agent index serve`), given [`SEEN_BEFORE_WAIT`]
/// to answer. An error when no server runs here, or it fails or is slow.
fn seen_before(
    ctx: &Ctx,
    title: &str,
    error: &str,
    exclude: &str,
) -> anyhow::Result<Vec<SeenBefore>> {
    use agent_index::pg::{serve, side};
    let cfg = load_config("")?.config;
    let mut query = title.trim().to_string();
    let error = error.trim();
    if !error.is_empty() {
        query = format!("{query} {}", agent_index::extract::clip(error, 200));
    }
    let req = serve::Request {
        query,
        limit: SEEN_BEFORE + 1,
        corpus: side::WORK.to_string(),
        who: std::env::var("AGENT_NAME").unwrap_or_default(),
        fingerprint: cfg.fingerprint(),
        build: serve::build_id(),
        skip_stage2: true,
        ..Default::default()
    };
    // The index server only, briefly: intake never waits on Postgres, the
    // embedder or the reranker itself.
    let socket = serve_socket(ctx, &cfg);
    if !socket.exists() {
        anyhow::bail!("no index server on this host");
    }
    let r = serve::ask(&socket, &req, SEEN_BEFORE_WAIT)?;
    let Some(result) = r.result else {
        anyhow::bail!("the search gave no result");
    };
    let hits = match &result.groups {
        Some(groups) => groups
            .iter()
            .filter(|g| g.corpus == side::WORK)
            .flat_map(|g| g.hits.iter())
            .collect::<Vec<_>>(),
        None => result.hits.iter().collect(),
    };
    let skip = side::work_id(exclude);
    Ok(hits
        .into_iter()
        .filter(|h| h.corpus == side::WORK && h.id != skip)
        .take(SEEN_BEFORE)
        .map(|h| {
            let state = h
                .title
                .strip_prefix('[')
                .and_then(|t| t.split_once(']'))
                .map(|(s, _)| s.to_string())
                .unwrap_or_default();
            SeenBefore {
                id: h.id.strip_prefix("work:").unwrap_or(&h.id).to_string(),
                state,
                seed: h.summary.clone(),
            }
        })
        .collect())
}

/// Intake's "Seen before:" on stdout: up to three work items like the one
/// being filed, one line each; or, when there is no index here or it
/// fails, one line on stderr. Never fails the command; `-q` leaves it out
/// (and so do callers printing `--json`).
pub(crate) fn print_seen_before(ctx: &Ctx, title: &str, error: &str, exclude: &str) {
    if ctx.quiet() {
        return;
    }
    match seen_before(ctx, title, error, exclude) {
        Ok(seen) if seen.is_empty() => {}
        Ok(seen) => {
            let mut out = String::from("Seen before:\n");
            for s in &seen {
                let _ = writeln!(
                    out,
                    "  {} [{}] {}",
                    crate::cli::task_route::clean_line(&s.id),
                    crate::cli::task_route::clean_line(&s.state),
                    agent_index::extract::clip(&crate::cli::task_route::clean_line(&s.seed), 160)
                );
            }
            let _ = ctx.write_out(&out);
        }
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "Seen before: not searched ({}).",
                crate::cli::task_route::clean_line(&format!("{e:#}"))
            );
        }
    }
}

/// [`print_seen_before`] for a task named by id (`spawn --task-id`): its
/// title and error read from the task store first; one line on stderr when
/// that fails.
pub(crate) fn print_seen_before_task(ctx: &Ctx, task_id: &str) {
    if ctx.quiet() {
        return;
    }
    match crate::cli::task_route::call_task_op(
        ctx,
        "",
        Some(task_id),
        agent_bus::TaskAction::Show {
            id: task_id.to_string(),
        },
        None,
    ) {
        Ok(agent_bus::TaskReply::Detail(d)) => {
            let error = crate::cli::friction::parse_attached_command(&d.item.error_signature)
                .map(|c| c.error)
                .unwrap_or_else(|| d.item.error_signature.clone());
            print_seen_before(ctx, &d.item.title, &error, &d.item.id);
        }
        Ok(_) => {
            let _ = writeln!(ctx.err(), "Seen before: not searched (no task {task_id}).");
        }
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "Seen before: not searched (reading task {task_id}: {}).",
                crate::cli::task_route::clean_line(&format!("{e:#}"))
            );
        }
    }
}

/// A pg search, by the warm process when it is up (and runs this build
/// under this configuration), else cold in this process, through the same
/// code.
pub(crate) fn pg_answer(
    ctx: &Ctx,
    cfg: &agent_index::config::Config,
    req: &agent_index::pg::serve::Request,
    cold: bool,
) -> anyhow::Result<agent_index::pg::serve::Response> {
    use agent_index::pg::serve;
    let socket = serve_socket(ctx, cfg);
    match (!cold && socket.exists())
        .then(|| serve::ask(&socket, req, std::time::Duration::from_secs(120)))
    {
        Some(Ok(r)) => Ok(r),
        other => {
            if let Some(Err(e)) = other {
                ctx.hint(format!(
                    "searched cold: the index server didn't answer ({e:#})"
                ));
            }
            let (url, schema) = pg_target(cfg)?;
            let pg = Pg::connect_with(&url, &schema, cfg.clone())?;
            if agent_index::pg::view::project_count(&pg)? == 0 {
                anyhow::bail!(
                    "nothing is in the pg store yet: agent index root add DIR, then agent index crawl --store pg"
                );
            }
            let emb = query_embedder(ctx, &pg.cfg);
            serve::answer(&pg, req, emb.as_ref(), None)
        }
    }
}

/// A pg answer as text: its groups, or its flat list with what the
/// reranker did and what was left out; `limit` is the one it used.
pub(crate) fn answer_text(
    r: &agent_index::SearchResult,
    limit: usize,
    a: &SearchArgs,
) -> anyhow::Result<String> {
    let budget = int_flag(a.budget, "budget")?;
    if let Some(groups) = &r.groups {
        return Ok(render_groups(r, groups, budget, a.explain));
    }
    let (text, left) = view::render_search(r, budget, a.explain);
    let mut out = text;
    if let Some(ri) = &r.rerank {
        match &ri.error {
            Some(e) => {
                let _ = writeln!(
                    out,
                    "The reranker didn't answer ({e}): this is the fused order."
                );
            }
            None => {
                if a.explain {
                    let _ = writeln!(
                        out,
                        "Reranked {} candidates with {} in {:.0} ms.",
                        ri.scored, ri.model, ri.ms
                    );
                }
                if a.explain
                    && let (Some(n), Some(m), Some(ms)) =
                        (ri.stage2_scored, &ri.stage2_model, ri.stage2_ms)
                {
                    let _ = writeln!(
                        out,
                        "Stage 2 reranked {n} candidates with {m} in {ms:.0} ms."
                    );
                }
                if let Some(e) = &ri.stage2_error {
                    let _ = writeln!(
                        out,
                        "Stage 2 reranker didn't answer ({e}): Stage 1 order kept."
                    );
                }
            }
        }
    }
    if left > 0 {
        let _ = writeln!(
            out,
            "{left} more left out to fit --budget {}: a larger --budget, or --json, shows them.",
            a.budget
        );
    } else if r.hits.len() == limit && r.candidates > limit {
        let _ = writeln!(
            out,
            "{} more matched: --limit N shows more.",
            r.candidates - limit
        );
    }
    Ok(out)
}

/// A grouped answer as text: each corpus under its name, fitted to its
/// share of `--budget` (the shares scale with it; 0 is no limit), the
/// labels and absent terms once at the top, and one line for a corpus with
/// nothing.
fn render_groups(
    r: &agent_index::SearchResult,
    groups: &[agent_index::query::Group],
    budget: usize,
    explain: bool,
) -> String {
    let mut out = String::new();
    let total: usize = groups.iter().map(|g| g.budget).sum::<usize>().max(1);
    for (i, g) in groups.iter().enumerate() {
        let name = {
            let mut c = g.corpus.chars();
            c.next()
                .map(|f| f.to_uppercase().chain(c).collect::<String>())
                .unwrap_or_default()
        };
        if g.hits.is_empty() {
            let _ = writeln!(
                out,
                "{name}: {}.",
                g.note.as_deref().unwrap_or("nothing good here")
            );
            continue;
        }
        let _ = writeln!(out, "{name} ({} of {}):", g.hits.len(), g.candidates);
        let sub = agent_index::SearchResult {
            hits: g.hits.clone(),
            // Labels and absent terms once, above the first group.
            mapping: if i == 0 {
                r.mapping.clone()
            } else {
                Vec::new()
            },
            absent: if i == 0 { r.absent.clone() } else { Vec::new() },
            groups: None,
            ..r.clone()
        };
        let share = if budget == 0 {
            0
        } else {
            (budget * g.budget / total).max(1)
        };
        let (text, left) = view::render_search(&sub, share, explain);
        out.push_str(&text);
        if left > 0 {
            let _ = writeln!(
                out,
                "   ({left} more {} left out to fit the budget.)",
                g.corpus
            );
        }
    }
    if let Some(ri) = &r.rerank {
        match &ri.error {
            Some(e) => {
                let _ = writeln!(
                    out,
                    "The reranker didn't answer ({e}): this is the fused order."
                );
            }
            None => {
                if explain {
                    let _ = writeln!(
                        out,
                        "Reranked {} candidates with {} in {:.0} ms.",
                        ri.scored, ri.model, ri.ms
                    );
                }
                if explain
                    && let (Some(n), Some(m), Some(ms)) =
                        (ri.stage2_scored, &ri.stage2_model, ri.stage2_ms)
                {
                    let _ = writeln!(
                        out,
                        "Stage 2 reranked {n} candidates with {m} in {ms:.0} ms."
                    );
                }
                if let Some(e) = &ri.stage2_error {
                    let _ = writeln!(
                        out,
                        "Stage 2 reranker didn't answer ({e}): Stage 1 order kept."
                    );
                }
            }
        }
    }
    out
}

// `agent index serve`

pub const SERVE: Doc = Doc {
    use_line: "serve",
    short: "Keep the pg store's search warm: a process on a Unix socket",
    long: r#"Serve answers agent index search for the pg store from a warm process:
it holds [serve].workers database connections, the query embedder (its
model loaded once) and the reranker's client, on a Unix socket
([serve].socket, else index.sock beside index.db). A search uses it when
it answers and runs cold otherwise, through the same code, so the answer
is the same; it runs cold too when the server is another build of agent
or runs another configuration (its fingerprint), and says why. search
--cold skips it. Serve runs until it is stopped (Ctrl-C); run it in a
session of its own.

With [embedder].endpoint, queries are embedded by that server and on the
CPU when it doesn't answer (a failed server is asked again after
[embedder].recheck_s); a search says when the CPU did it. --status asks
the running server for its health: its configuration and how each
embedding server has done."#,
    example: r#"  agent index serve
  agent index serve --config tune/rerank50.toml
  agent index serve --status"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ServeArgs {
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "status", help = "Ask the running server for its health")]
    pub status: bool,
    #[arg(long = "json", help = "Print the status as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub(super) fn serve_def() -> Def {
    leaf!(SERVE, ServeArgs, run_serve)
}

fn run_serve(ctx: &Ctx, a: &ServeArgs) -> anyhow::Result<()> {
    use agent_index::pg::serve;
    let loaded = load_config(&a.config)?;
    let socket = serve_socket(ctx, &loaded.config);
    if a.status {
        return serve_status(ctx, a, &socket);
    }
    let (url, schema) = pg_target(&loaded.config)?;
    // The embedder loaded now, not at the first search.
    let embed = query_embedder(ctx, &loaded.config);
    if let Some(e) = &embed {
        for m in embedder_models(&loaded.config) {
            if let Err(err) = e(&m, "warm up") {
                ctx.hint(format!("serving without the semantic list of {m}: {err:#}"));
            }
        }
    }
    let workers = loaded.config.serve.workers;
    ctx.notice(format!(
        "Serving the index (schema {schema}, configuration {}) on {} with {workers} workers; Ctrl-C stops it.",
        loaded.config.fingerprint(),
        socket.display()
    ));
    let srv = serve::Server {
        url,
        schema,
        config: loaded.config,
        embed,
    };
    serve::serve(srv, &socket, workers)
}

/// `agent index serve --status`: the running server's health.
fn serve_status(ctx: &Ctx, a: &ServeArgs, socket: &Path) -> anyhow::Result<()> {
    use agent_index::pg::serve;
    let req = serve::Request {
        status: true,
        ..Default::default()
    };
    let resp = serve::ask(socket, &req, std::time::Duration::from_secs(5))?;
    let st = resp.status.ok_or_else(|| {
        anyhow::anyhow!("the index server at {} sent no status", socket.display())
    })?;
    if a.json {
        return ctx.print_json(&st);
    }
    let mut out = format!(
        "The index server on {} serves schema {} (configuration {}).\n",
        socket.display(),
        st.schema,
        st.fingerprint
    );
    if st.embedders.is_empty() {
        out.push_str("Its embedder has no server: queries are embedded on the CPU.\n");
    }
    for e in &st.embedders {
        let state = if e.up {
            "up".to_string()
        } else {
            format!("down since {} ({})", e.down_since, e.error)
        };
        let _ = writeln!(
            out,
            "Embedding server {} ({}): {state}; {} texts embedded by it, {} on the CPU instead.",
            e.endpoint, e.model, e.served, e.fell_back
        );
    }
    ctx.write_out(&out)
}

/// Says when the caller's project moved since its last crawl.
fn behind_hint(ctx: &Ctx, ix: &Index, project: &str) {
    if project.is_empty() {
        return;
    }
    let Ok(Some(p)) = agent_index::roots::get_project(&ix.conn, project) else {
        return;
    };
    if !p.is_git || p.last_commit.is_empty() {
        return;
    }
    let Ok(src) = agent_source::GitSource::open(Path::new(&p.path)) else {
        return;
    };
    // A hint only: when git doesn't answer, none is given.
    if let Ok(Some(head)) = src.head()
        && head != p.last_commit
        && let Ok(n) = src.revisions_between(&p.last_commit, &head)
    {
        ctx.hint(format!(
            "{project} is {n} commits ahead of its last crawl: agent index crawl --project {project}"
        ));
    }
}
