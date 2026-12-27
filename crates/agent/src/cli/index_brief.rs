//! `agent index brief` — deterministic Context Compiler (Slice 2).
//!
//! Compiles a single, token-budgeted task-startup packet for an agent's first
//! forward pass by combining:
//! 1. Noise-filtered, chunk-snippet retrieval from `agent-index` (code, prose,
//!    memory, work, session).
//! 2. Compiler- and AST-exact Rust grounding from `agent-code` (live `sym://`
//!    and `slice://` handles, signatures, caller/ref counts).
//! 3. Recent `git log` commits touching the top matched files.
//! 4. Ready-to-run `agent code` next calls (zero LLM hallucination).

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use agent_code::{
    InspectOptions, LspMode, Options as CodeOptions, Session, ast, handles, lsp, workspace,
};
use agent_index::query::{Hit, SearchOptions, SearchResult};
use agent_index::view::tokens;
use agent_index::{NoSemantic, pg::serve};
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::index::{
    abs_dir, caller_project, corpus_tops, cwd_string, int_flag, load_config, log_call, log_common,
    nudge_watcher, pg_answer, top_paths,
};
use super::root::Ctx;

pub const DOC: Doc = Doc {
    use_line: "brief <QUERY>...",
    short: "Compile a grounded, token-budgeted task brief from the index and Rust code lens",
    long: r#"Brief compiles a deterministic task-startup context packet in four sections
instead of a raw search listing:

  1. Code Anchors      — live sym:// and slice:// handles grounded via
                         agent-code (warm lspmux/rust-analyzer + ast-grep)
                         with signatures, caller/ref counts, and matched excerpts
  2. Decisions & Docs  — deduplicated docs and memory notes above the reranker
                         floor with exact path:line and matched excerpts
  3. History & Work    — matching tasks/friction, recent git commits touching
                         the top anchors, and matched session turn excerpts
  4. Next Calls        — copy-paste agent code commands for the top anchors

Runs over the warm index server when up (cold otherwise), uses warm lspmux
for Rust identifier grounding when reachable (never spawning cold rust-analyzer
unless --direct is passed), and fits the output to --budget tokens.

On a host with no local index (or with --host naming another host, or when a
local SQLite index lacks --project or returns no hits), queries the remote
index over the agent bus and skips local LSP grounding."#,
    example: r#"  agent index brief "reranker flat_depth"
  agent index brief "why did we build data.sock QUIC"
  agent index brief "terminal resize double pop" --project glyph3d-rs --budget 1000
  agent index brief "window focus events" --host hub
  agent index brief "Fingerprint::key" --json"#,
    args: ArgRule::Min(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct BriefArgs {
    #[arg(
        long = "budget",
        value_name = "int",
        default_value_t = 1200,
        help = "Fit the brief to this many tokens (0: no limit)"
    )]
    pub budget: i64,
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Restrict retrieval to one project"
    )]
    pub project: String,
    #[arg(
        long = "under",
        value_name = "string",
        default_value = "",
        help = "Restrict retrieval to entities at or under this path"
    )]
    pub under: String,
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
        help = "pg store: only entities synced from this origin host"
    )]
    pub origin: String,
    #[arg(
        long = "no-lsp",
        help = "Skip LSP grounding (use ast-grep + git + index only)"
    )]
    pub no_lsp: bool,
    #[arg(
        long = "direct",
        help = "Spawn rust-analyzer directly instead of connecting via lspmux"
    )]
    pub direct: bool,
    #[arg(long = "no-git", help = "Skip recent git commit history for top files")]
    pub no_git: bool,
    #[arg(
        long = "cold",
        help = "pg store: search in this process even when agent index serve is up"
    )]
    pub cold: bool,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the compiled brief packet as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn brief_def() -> Def {
    leaf!(DOC, BriefArgs, run_brief)
}

#[derive(Debug, Clone, Serialize)]
pub struct BriefPacket {
    pub query: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_host: Option<String>,
    pub budget: usize,
    pub code_anchors: Vec<CodeAnchor>,
    pub decisions_docs: Vec<DocAnchor>,
    pub work_items: Vec<WorkAnchor>,
    pub recent_commits: Vec<CommitAnchor>,
    pub session_excerpts: Vec<SessionAnchor>,
    pub next_calls: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
    pub ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CodeAnchor {
    pub handle: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slice_handle: Option<String>,
    pub project: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub origin_host: String,
    pub path: String,
    pub abs_path: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub symbol: String,
    pub kind: String,
    pub start_line: u32,
    pub end_line: u32,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub signature: String,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub callers_count: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub refs_count: usize,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub excerpt: String,
    pub source: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub secondary: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rerank: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DocAnchor {
    pub id: String,
    pub corpus: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub origin_host: String,
    pub path: String,
    pub line: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub heading: String,
    pub excerpt: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub secondary: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rerank: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkAnchor {
    pub id: String,
    pub kind: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rerank: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CommitAnchor {
    pub project: String,
    pub sha: String,
    pub date: String,
    pub author: String,
    pub subject: String,
    pub files: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionAnchor {
    pub id: String,
    pub path: String,
    pub line_start: i64,
    pub line_end: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub heading: String,
    pub excerpt: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rerank: Option<f64>,
}

fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}

/// Initial retrieval route selected before running a brief query.
#[derive(Debug, Clone, PartialEq, Eq)]
enum BriefRoute {
    /// `--host` explicitly names a remote host.
    RemoteExplicit,
    /// Local Postgres store is configured.
    LocalPg,
    /// `--host` explicitly named this host (stay local, no remote fallback).
    LocalSqliteOnly,
    /// `--host` is empty and this host has no local index (no pg, 0 sqlite projects).
    RemoteNoLocalIndex,
    /// `--host` is empty, local SQLite has projects, and `--project <P>` is absent locally.
    LocalSqliteMissingProject,
    /// `--host` is empty and local SQLite has projects (`--project` is empty or present locally).
    LocalSqlite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BriefStore {
    LocalPg,
    LocalSqlite,
    Remote,
}

fn plan_brief_route(
    host_arg: &str,
    host_is_remote: bool,
    pg_configured: bool,
    local_sqlite_projects: &[String],
    project_arg: &str,
) -> BriefRoute {
    if !host_arg.is_empty() {
        if host_is_remote {
            return BriefRoute::RemoteExplicit;
        }
        return if pg_configured {
            BriefRoute::LocalPg
        } else {
            BriefRoute::LocalSqliteOnly
        };
    }
    if pg_configured {
        return BriefRoute::LocalPg;
    }
    if local_sqlite_projects.is_empty() {
        return BriefRoute::RemoteNoLocalIndex;
    }
    if !project_arg.is_empty() && !local_sqlite_projects.iter().any(|p| p == project_arg) {
        return BriefRoute::LocalSqliteMissingProject;
    }
    BriefRoute::LocalSqlite
}

fn search_has_hits(res: &SearchResult) -> bool {
    !res.hits.is_empty()
        || res
            .groups
            .as_ref()
            .is_some_and(|gs| gs.iter().any(|g| !g.hits.is_empty()))
}

fn local_sqlite_notice(projects: &[String]) -> Option<String> {
    if projects.is_empty() {
        return None;
    }
    const MAX_SHOWN: usize = 5;
    let listed = if projects.len() <= MAX_SHOWN {
        projects.join(", ")
    } else {
        format!(
            "{}, +{} more",
            projects[..MAX_SHOWN].join(", "),
            projects.len() - MAX_SHOWN
        )
    };
    let noun = if projects.len() == 1 {
        "project"
    } else {
        "projects"
    };
    Some(format!(
        "Local SQLite index covers {} {noun} ({listed}); use --host <hub> to query fleet repos.",
        projects.len()
    ))
}

fn should_use_lsp(
    a: &BriefArgs,
    source_host: Option<&str>,
    lspmux_up: impl FnOnce() -> bool,
) -> bool {
    source_host.is_none() && !a.no_lsp && (a.direct || lspmux_up())
}

fn log_brief_call(
    host: &str,
    cfg: &agent_index::config::Config,
    a: &BriefArgs,
    query: &str,
    t0: Instant,
    store: BriefStore,
    search_res: &anyhow::Result<SearchResult>,
) {
    let mut e = agent_index::qlog::Entry::new("brief", query);
    e.host = host.to_string();
    if let Ok(r) = search_res {
        e.embed_on = r.embedder.as_ref().map(|x| x.on.clone());
        e.miss = agent_index::remote::miss(r);
        e.corpus_top = corpus_tops(r);
    }
    e.flag("project", a.project.as_str(), a.project.is_empty());
    e.flag("under", a.under.as_str(), a.under.is_empty());
    e.flag("host", a.host.as_str(), a.host.is_empty());
    e.flag("origin", a.origin.as_str(), a.origin.is_empty());
    e.flag("budget", a.budget, a.budget == 1200);
    e.flag("no_lsp", a.no_lsp, !a.no_lsp);
    e.flag("direct", a.direct, !a.direct);
    e.flag("no_git", a.no_git, !a.no_git);
    e.flag("cold", a.cold, !a.cold);
    if store == BriefStore::Remote {
        e.flag("bus", true, false);
    }
    log_common(&mut e, "", &a.config, a.json);
    let top_res: anyhow::Result<Vec<String>> = match search_res {
        Ok(r) => Ok(top_paths(r)),
        Err(err) => Err(anyhow::anyhow!("{err:#}")),
    };
    log_call(cfg, e, t0, store == BriefStore::LocalPg, &top_res);
}

fn run_brief(ctx: &Ctx, a: &BriefArgs) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let budget = int_flag(a.budget, "budget")?;
    let query = a.args.join(" ").trim().to_string();
    if query.is_empty() {
        anyhow::bail!("empty brief query");
    }

    let host_is_remote = if !a.host.is_empty() {
        agent_bus::validate_host(&a.host)?;
        super::remote::is_remote_host(ctx, &a.host)
    } else {
        false
    };

    let loaded = load_config(&a.config)?;
    let pg = loaded.config.wants_pg("")?;
    let local_projects = if !host_is_remote && !pg {
        super::index_remote::local_sqlite_projects(ctx, &loaded.config)?
    } else {
        Vec::new()
    };
    let route = plan_brief_route(&a.host, host_is_remote, pg, &local_projects, &a.project);

    let remote_req = super::index_remote::RemoteBriefAsk {
        query: &query,
        project: &a.project,
        under: &a.under,
        origin: &a.origin,
        limit: 10,
    };

    let mut source_host: Option<String> = None;
    let mut remote_hints: Vec<String> = Vec::new();
    let mut used_local_sqlite_with_notice = false;

    let search_res: anyhow::Result<SearchResult> = match route {
        BriefRoute::RemoteExplicit => {
            super::index_remote::query_remote_for_brief(ctx, &loaded.config, &a.host, &remote_req)
                .map(|r| {
                    source_host = Some(r.host);
                    remote_hints = r.hints;
                    r.result
                })
        }
        BriefRoute::RemoteNoLocalIndex => {
            super::index_remote::query_remote_for_brief(ctx, &loaded.config, "", &remote_req).map(
                |r| {
                    source_host = Some(r.host);
                    remote_hints = r.hints;
                    r.result
                },
            )
        }
        BriefRoute::LocalPg => run_brief_pg(ctx, &loaded.config, a, &query),
        BriefRoute::LocalSqliteOnly => {
            if local_projects.is_empty() {
                Err(anyhow::anyhow!(
                    "nothing is indexed yet: agent index root add DIR adds a tree, then agent index crawl reads it"
                ))
            } else {
                run_brief_sqlite(ctx, &loaded.config, a, &query)
            }
        }
        BriefRoute::LocalSqliteMissingProject => {
            match super::index_remote::try_query_remote_for_brief(ctx, &loaded.config, &remote_req)
            {
                Ok(Some(r)) => {
                    source_host = Some(r.host);
                    remote_hints = r.hints;
                    Ok(r.result)
                }
                Ok(None) => run_brief_sqlite(ctx, &loaded.config, a, &query),
                Err(e) => {
                    ctx.hint(format!("remote index fallback failed: {e:#}"));
                    run_brief_sqlite(ctx, &loaded.config, a, &query)
                }
            }
        }
        BriefRoute::LocalSqlite => match run_brief_sqlite(ctx, &loaded.config, a, &query) {
            Ok(local_res) if search_has_hits(&local_res) => {
                used_local_sqlite_with_notice = true;
                Ok(local_res)
            }
            Ok(local_res) => {
                match super::index_remote::try_query_remote_for_brief(
                    ctx,
                    &loaded.config,
                    &remote_req,
                ) {
                    Ok(Some(r)) if search_has_hits(&r.result) => {
                        source_host = Some(r.host);
                        remote_hints = r.hints;
                        Ok(r.result)
                    }
                    Ok(_) => Ok(local_res),
                    Err(e) => {
                        ctx.hint(format!("remote index fallback failed: {e:#}"));
                        Ok(local_res)
                    }
                }
            }
            Err(e) => Err(e),
        },
    };

    let log_store = if source_host.is_some()
        || matches!(
            route,
            BriefRoute::RemoteExplicit | BriefRoute::RemoteNoLocalIndex
        ) {
        BriefStore::Remote
    } else if pg {
        BriefStore::LocalPg
    } else {
        BriefStore::LocalSqlite
    };
    let host = &ctx.cfg().host;
    let packet = match &search_res {
        Ok(r) => {
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            Some(compile_brief(
                r,
                &query,
                budget,
                &cwd,
                a,
                source_host.as_deref(),
                t0,
            ))
        }
        Err(_) => None,
    };
    log_brief_call(host, &loaded.config, a, &query, t0, log_store, &search_res);
    search_res?;
    let packet = packet.expect("packet compiled on Ok(search_res)");

    if a.json {
        ctx.print_json(&packet)?;
    } else {
        ctx.write_out(&render_brief(&packet))?;
    }
    if used_local_sqlite_with_notice && let Some(notice) = local_sqlite_notice(&local_projects) {
        ctx.notice(notice);
    }
    if !a.json && !remote_hints.is_empty() {
        ctx.hint(remote_hints.join("; "));
    }
    Ok(())
}

fn run_brief_pg(
    ctx: &Ctx,
    cfg: &agent_index::config::Config,
    a: &BriefArgs,
    query: &str,
) -> anyhow::Result<SearchResult> {
    let under = if a.under.is_empty() {
        String::new()
    } else {
        abs_dir(&a.under)?.to_string_lossy().into_owned()
    };
    let lexical = std::env::var("AGENT_INDEX_LEXICAL").unwrap_or_default();
    let req = serve::Request {
        query: query.to_string(),
        queries: Vec::new(),
        kind: String::new(),
        project: a.project.clone(),
        under,
        limit: 10,
        cwd: cwd_string(),
        lexical,
        corpus: String::new(),
        rerank: false,
        who: std::env::var("AGENT_NAME").unwrap_or_default(),
        fingerprint: cfg.fingerprint(),
        build: serve::build_id(),
        status: false,
        caller_project: String::new(),
        origin: a.origin.clone(),
        caller_host: ctx.cfg().host.clone(),
        local_host: ctx.cfg().host.clone(),
        skip_stage2: false,
    };
    let resp = pg_answer(ctx, cfg, &req, a.cold)?;
    nudge_watcher(ctx, cfg, &resp.stale);
    resp.result
        .ok_or_else(|| anyhow::anyhow!("index search returned no result"))
}

fn run_brief_sqlite(
    ctx: &Ctx,
    cfg: &agent_index::config::Config,
    a: &BriefArgs,
    query: &str,
) -> anyhow::Result<SearchResult> {
    let path = cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path));
    let ix = agent_index::Index::open(&path)?;
    let under = if a.under.is_empty() {
        String::new()
    } else {
        abs_dir(&a.under)?.to_string_lossy().into_owned()
    };
    let o = SearchOptions {
        query: query.to_string(),
        project: a.project.clone(),
        under,
        limit: 10,
        caller_project: caller_project(&ix),
        ..Default::default()
    };
    agent_index::search(&ix.conn, &o, &NoSemantic)
}

fn compile_brief(
    res: &SearchResult,
    query: &str,
    budget: usize,
    cwd: &Path,
    a: &BriefArgs,
    source_host: Option<&str>,
    t0: Instant,
) -> BriefPacket {
    let mut code_hits: Vec<&Hit> = Vec::new();
    let mut prose_hits: Vec<&Hit> = Vec::new();
    let mut memory_hits: Vec<&Hit> = Vec::new();
    let mut work_hits: Vec<&Hit> = Vec::new();
    let mut session_hits: Vec<&Hit> = Vec::new();
    let mut notes: Vec<String> = Vec::new();

    if let Some(groups) = &res.groups {
        for g in groups {
            if g.hits.is_empty() {
                if let Some(n) = &g.note {
                    notes.push(format!("{}: {n}", g.corpus));
                }
                continue;
            }
            match g.corpus.as_str() {
                "code" => code_hits.extend(g.hits.iter()),
                "prose" => prose_hits.extend(g.hits.iter()),
                "memory" => memory_hits.extend(g.hits.iter()),
                "work" => work_hits.extend(g.hits.iter()),
                "session" => session_hits.extend(g.hits.iter()),
                _ => {}
            }
        }
    } else {
        for h in &res.hits {
            if h.file_kind == "doc" || h.kind == "section" {
                prose_hits.push(h);
            } else {
                code_hits.push(h);
            }
        }
    }

    // Collect candidate Rust workspace roots for identifier grounding.
    let mut candidate_roots: Vec<PathBuf> = Vec::new();
    let mut seen_roots: HashSet<PathBuf> = HashSet::new();
    let mut push_root = |p: &Path| -> usize {
        if let Ok(r) = workspace::find_root(p)
            && r.join("Cargo.toml").is_file()
            && seen_roots.insert(r.clone())
        {
            candidate_roots.push(r);
        }
        candidate_roots.len()
    };
    if !a.under.is_empty()
        && let Ok(p) = abs_dir(&a.under)
    {
        push_root(&p);
    }
    for h in code_hits.iter().chain(prose_hits.iter()) {
        if h.origin_host.is_empty() && !h.path.is_empty() {
            let p = Path::new(&h.path);
            if p.exists() && push_root(p) >= 3 {
                break;
            }
        }
    }
    // Only fall back to `cwd` when the query is unscoped (or explicitly targets
    // `cwd`'s own workspace), so `--project`/`--under`/`--origin` briefs never
    // leak unrelated symbols from the caller's working directory.
    if a.under.is_empty() && a.origin.is_empty() {
        if a.project.is_empty() {
            push_root(cwd);
        } else if let Ok(r) = workspace::find_root(cwd)
            && handles::project_name(&r) == a.project
        {
            push_root(cwd);
        }
    }

    let secondary_projects: HashSet<&str> = code_hits
        .iter()
        .chain(prose_hits.iter())
        .filter(|h| h.secondary)
        .flat_map(|h| {
            [
                h.project.as_str(),
                agent_index::model::display_project(&h.project, &h.origin_host),
            ]
        })
        .collect();

    // Stage 2a: Resolve explicit Rust identifiers from the query via warm LSP.
    // Skipped automatically when answering from a remote host to prevent futile
    // local rust-analyzer spawns on remote paths.
    // Dedup by both handle and canonical `(abs_path, sel_line)` so documented
    // symbols (where rust-analyzer's `start_line` begins on `///` while
    // ast-grep's starts on `pub fn`) never appear twice.
    let mut code_anchors: Vec<CodeAnchor> = Vec::new();
    let mut seen_handles: HashSet<String> = HashSet::new();
    let mut seen_sel: HashSet<(String, PathBuf, u32)> = HashSet::new();
    let idents = extract_query_identifiers(query);
    let use_lsp = should_use_lsp(a, source_host, lsp::lspmux_reachable);
    if use_lsp && !idents.is_empty() && !candidate_roots.is_empty() {
        // Strict `LspMode::Lspmux` when `--direct` is not passed, upholding
        // the guarantee that `brief` never spawns a cold direct rust-analyzer.
        let mode = if a.direct {
            LspMode::Direct
        } else {
            LspMode::Lspmux
        };
        let timeout = Duration::from_secs(12);
        let mut session = Session::new(mode, timeout);
        for ident in idents.iter().take(3) {
            for root in candidate_roots.iter().take(2) {
                let opts = CodeOptions {
                    root: Some(root.clone()),
                    cwd: root.clone(),
                    lsp: mode,
                    timeout,
                };
                let iopts = InspectOptions {
                    max_refs: 5,
                    include_git: false,
                    include_diag: false,
                    git_limit: 0,
                };
                if let Ok(ins) = agent_code::inspect(&mut session, &opts, ident, &iopts) {
                    let canon = canon_path(&ins.abs_path);
                    let is_new_handle = seen_handles.insert(ins.handle.clone());
                    let is_new_sel =
                        ins.sel_line == 0 || seen_sel.insert((String::new(), canon, ins.sel_line));
                    if !is_new_handle || !is_new_sel {
                        break;
                    }
                    let sl_handle = handles::slice_handle(
                        &ins.project,
                        &ins.path,
                        ins.start_line,
                        ins.end_line,
                    );
                    let excerpt = ins.hover.as_deref().map(first_doc_line).unwrap_or_default();
                    let is_secondary = secondary_projects.contains(ins.project.as_str());
                    code_anchors.push(CodeAnchor {
                        handle: ins.handle,
                        slice_handle: Some(sl_handle),
                        project: ins.project,
                        origin_host: String::new(),
                        path: ins.path,
                        abs_path: ins.abs_path,
                        symbol: ins.name,
                        kind: ins.kind,
                        start_line: ins.start_line,
                        end_line: ins.end_line,
                        signature: ins.signature,
                        callers_count: ins.total_callers,
                        refs_count: ins.total_refs,
                        excerpt,
                        source: "lsp-ident".into(),
                        secondary: is_secondary,
                        rerank: None,
                    });
                    break;
                }
            }
        }
    }

    // Stage 2b: Ground top matched code hits with fast AST enclosing-symbol mapping.
    let mut git_files: Vec<(PathBuf, String, String)> = Vec::new();
    let mut seen_git_files: HashSet<String> = HashSet::new();
    for a_item in &code_anchors {
        if a_item.origin_host.is_empty()
            && git_files.len() < 3
            && seen_git_files.insert(a_item.abs_path.clone())
        {
            git_files.push((
                PathBuf::from(&a_item.abs_path),
                a_item.project.clone(),
                a_item.path.clone(),
            ));
        }
    }
    for h in &code_hits {
        if is_non_code_asset(h) {
            continue;
        }
        let p = Path::new(&h.path);
        let is_local_file = h.origin_host.is_empty() && p.is_file();
        let line_hint = if h.line > 0 {
            h.line as u32
        } else if h.snippet_start > 0 {
            h.snippet_start as u32
        } else {
            0
        };
        let end_hint = if h.snippet_end > 0 {
            h.snippet_end as u32
        } else {
            line_hint
        };

        let (mut anchor, sel_line) =
            if is_local_file && p.extension().and_then(|e| e.to_str()) == Some("rs") {
                ground_rust_hit(h, p, line_hint, end_hint)
            } else {
                let rel = rel_from_id(&h.id, &h.path);
                let handle = if h.origin_host.is_empty() && line_hint > 0 {
                    handles::slice_handle(&h.project, &rel, line_hint, end_hint.max(line_hint))
                } else {
                    h.id.clone()
                };
                let excerpt = best_hit_excerpt(h);
                (
                    CodeAnchor {
                        handle,
                        slice_handle: None,
                        project: h.project.clone(),
                        origin_host: h.origin_host.clone(),
                        path: rel,
                        abs_path: h.path.clone(),
                        symbol: String::new(),
                        kind: h.kind.clone(),
                        start_line: line_hint,
                        end_line: end_hint,
                        signature: String::new(),
                        callers_count: 0,
                        refs_count: 0,
                        excerpt,
                        source: "index".into(),
                        secondary: h.secondary,
                        rerank: h.rerank,
                    },
                    line_hint,
                )
            };

        let key_path = if anchor.origin_host.is_empty() {
            canon_path(&anchor.abs_path)
        } else {
            PathBuf::from(&anchor.abs_path)
        };
        let dup_handle = !seen_handles.insert(anchor.handle.clone());
        let dup_sel =
            sel_line > 0 && !seen_sel.insert((anchor.origin_host.clone(), key_path, sel_line));
        if dup_handle || dup_sel {
            continue;
        }
        if anchor.excerpt.is_empty() {
            anchor.excerpt = best_hit_excerpt(h);
        }
        if is_local_file && git_files.len() < 3 && seen_git_files.insert(anchor.abs_path.clone()) {
            git_files.push((p.to_path_buf(), anchor.project.clone(), anchor.path.clone()));
        }
        code_anchors.push(anchor);
        if code_anchors.len() >= 6 {
            break;
        }
    }

    // Stage 2c: Deduplicated Decisions & Docs (`prose` + `memory`).
    let mut decisions_docs: Vec<DocAnchor> = Vec::new();
    for h in prose_hits.iter().take(4).chain(memory_hits.iter().take(3)) {
        let line = if h.line > 0 { h.line } else { h.snippet_start };
        // Prefer the matched chunk snippet when `line` came from `snippet_start`
        // so `path:line` and the printed excerpt refer to the same passage.
        let excerpt = if h.line == 0 && h.snippet_start > 0 && !h.snippet.is_empty() {
            agent_index::extract::clip(&h.snippet, 200)
        } else {
            best_hit_excerpt(h)
        };
        if h.origin_host.is_empty()
            && git_files.len() < 3
            && Path::new(&h.path).is_file()
            && seen_git_files.insert(h.path.clone())
        {
            git_files.push((
                PathBuf::from(&h.path),
                h.project.clone(),
                rel_from_id(&h.id, &h.path),
            ));
        }
        decisions_docs.push(DocAnchor {
            id: h.id.clone(),
            corpus: if h.corpus.is_empty() {
                "prose".into()
            } else {
                h.corpus.clone()
            },
            origin_host: h.origin_host.clone(),
            path: h.path.clone(),
            line,
            heading: h.snippet_heading.clone(),
            excerpt,
            secondary: h.secondary,
            rerank: h.rerank,
        });
    }

    // Stage 2d: Work items + session excerpts + recent git history.
    let work_items: Vec<WorkAnchor> = work_hits
        .iter()
        .take(4)
        .map(|h| WorkAnchor {
            id: h.id.strip_prefix("work:").unwrap_or(&h.id).to_string(),
            kind: h.kind.clone(),
            summary: best_hit_excerpt(h),
            rerank: h.rerank,
        })
        .collect();

    let session_excerpts: Vec<SessionAnchor> = session_hits
        .iter()
        .take(3)
        .map(|h| SessionAnchor {
            id: h.id.strip_prefix("session:").unwrap_or(&h.id).to_string(),
            path: h.path.clone(),
            line_start: h.snippet_start,
            line_end: h.snippet_end,
            heading: h.snippet_heading.clone(),
            excerpt: best_hit_excerpt(h),
            rerank: h.rerank,
        })
        .collect();

    let recent_commits = if a.no_git {
        Vec::new()
    } else {
        collect_recent_commits(&git_files, 5)
    };

    // Stage 2e: Copy-paste next calls for the top local anchors (adding
    // `--root` when the anchor lives outside `cwd` so every command runs as-is;
    // skipping remote-origin or non-existent paths).
    let mut next_calls: Vec<String> = Vec::new();
    let mut seen_calls: HashSet<String> = HashSet::new();
    for a_item in &code_anchors {
        if !a_item.origin_host.is_empty()
            || a_item.abs_path.is_empty()
            || !Path::new(&a_item.abs_path).exists()
        {
            continue;
        }
        let root_flag = anchor_root_flag(cwd, &a_item.abs_path, &a_item.path);
        let cmd = if a_item.source == "lsp-ident" {
            if let Some(sl) = &a_item.slice_handle {
                format!("agent code slice{root_flag} {sl}")
            } else {
                format!("agent code slice{root_flag} {}", a_item.handle)
            }
        } else if a_item.handle.starts_with("sym://") {
            format!("agent code inspect{root_flag} {}", a_item.handle)
        } else if a_item.handle.starts_with("slice://") {
            format!("agent code slice{root_flag} {}", a_item.handle)
        } else {
            continue;
        };
        if seen_calls.insert(cmd.clone()) {
            next_calls.push(cmd);
            if next_calls.len() >= 3 {
                break;
            }
        }
    }

    BriefPacket {
        query: query.to_string(),
        source_host: source_host.filter(|h| !h.is_empty()).map(str::to_string),
        budget,
        code_anchors,
        decisions_docs,
        work_items,
        recent_commits,
        session_excerpts,
        next_calls,
        notes,
        ms: t0.elapsed().as_millis() as u64,
    }
}

fn is_non_code_asset(h: &Hit) -> bool {
    if h.kind != "file" {
        return false;
    }
    if h.file_kind == "asset" {
        return true;
    }
    let ext = Path::new(&h.path)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    matches!(
        ext.as_str(),
        "log"
            | "png"
            | "jpg"
            | "jpeg"
            | "gif"
            | "webp"
            | "svg"
            | "ico"
            | "icns"
            | "bmp"
            | "pdf"
            | "mp4"
            | "mov"
            | "webm"
            | "mp3"
            | "wav"
            | "ogg"
            | "flac"
            | "ttf"
            | "otf"
            | "woff"
            | "woff2"
            | "wasm"
            | "bin"
    )
}

fn canon_path(path: &str) -> PathBuf {
    let p = Path::new(path);
    std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

fn ground_rust_hit(h: &Hit, path: &Path, line_hint: u32, end_hint: u32) -> (CodeAnchor, u32) {
    let rel = rel_from_id(&h.id, &h.path);
    let project = if h.project.is_empty() {
        workspace::find_root(path)
            .map(|r| handles::project_name(&r))
            .unwrap_or_else(|_| "workspace".into())
    } else {
        h.project.clone()
    };
    if let Ok(items) = ast::outline_file(path)
        && line_hint > 0
        && let Some((sym_name, item)) = ground_outline_symbol(&items, line_hint, end_hint)
    {
        let sym_h = handles::sym_handle(&project, &rel, &sym_name, item.sel_line);
        let sl_h = handles::slice_handle(&project, &rel, item.start_line, item.end_line);
        return (
            CodeAnchor {
                handle: sym_h,
                slice_handle: Some(sl_h),
                project,
                origin_host: h.origin_host.clone(),
                path: rel,
                abs_path: h.path.clone(),
                symbol: sym_name,
                kind: item.kind.clone(),
                start_line: item.start_line,
                end_line: item.end_line,
                signature: item.signature.clone(),
                callers_count: 0,
                refs_count: 0,
                excerpt: best_hit_excerpt(h),
                source: "index+ast".into(),
                secondary: h.secondary,
                rerank: h.rerank,
            },
            item.sel_line,
        );
    }
    let handle = if line_hint > 0 {
        handles::slice_handle(&project, &rel, line_hint, end_hint.max(line_hint))
    } else {
        handles::outline_handle(&project, &rel)
    };
    (
        CodeAnchor {
            handle,
            slice_handle: None,
            project,
            origin_host: h.origin_host.clone(),
            path: rel,
            abs_path: h.path.clone(),
            symbol: String::new(),
            kind: h.kind.clone(),
            start_line: line_hint,
            end_line: end_hint,
            signature: String::new(),
            callers_count: 0,
            refs_count: 0,
            excerpt: best_hit_excerpt(h),
            source: "index".into(),
            secondary: h.secondary,
            rerank: h.rerank,
        },
        line_hint,
    )
}

/// Resolves a matched line window to a concrete Rust symbol (never a raw `impl`
/// or `mod` container): first checks the deepest enclosing non-container item,
/// then snaps forward up to 12 lines so doc comments sitting right above a
/// method/struct/enum bind to that symbol instead of the enclosing `impl` block.
fn ground_outline_symbol(
    items: &[ast::OutlineItem],
    line_hint: u32,
    end_hint: u32,
) -> Option<(String, &ast::OutlineItem)> {
    if let Some((name, item)) = enclosing_outline_item(items, line_hint)
        && is_concrete_symbol(item, &name)
    {
        return Some((name, item));
    }
    let window_end = end_hint.max(line_hint).saturating_add(12);
    nearest_following_symbol(items, "", line_hint, window_end)
}

fn is_concrete_symbol(item: &ast::OutlineItem, name: &str) -> bool {
    !matches!(item.kind.as_str(), "impl" | "mod")
        && !name.starts_with("impl ")
        && !name.contains(char::is_whitespace)
}

fn nearest_following_symbol<'a>(
    items: &'a [ast::OutlineItem],
    prefix: &str,
    from_line: u32,
    max_line: u32,
) -> Option<(String, &'a ast::OutlineItem)> {
    let mut best: Option<(u32, String, &'a ast::OutlineItem)> = None;
    for item in items {
        let qualified = if prefix.is_empty() || item.name.contains("::") {
            item.name.clone()
        } else {
            format!("{prefix}::{}", item.name)
        };
        if is_concrete_symbol(item, &qualified)
            && item.start_line >= from_line
            && item.start_line <= max_line
            && best.as_ref().is_none_or(|(d, _, _)| item.start_line < *d)
        {
            best = Some((item.start_line, qualified.clone(), item));
        }
        if !item.children.is_empty() {
            let next_prefix = if item.kind == "impl" {
                impl_target_name(&item.name)
            } else if item.kind == "mod" {
                item.name.as_str()
            } else {
                prefix
            };
            if let Some((cname, citem)) =
                nearest_following_symbol(&item.children, next_prefix, from_line, max_line)
                && best.as_ref().is_none_or(|(d, _, _)| citem.start_line < *d)
            {
                best = Some((citem.start_line, cname, citem));
            }
        }
    }
    best.map(|(_, name, item)| (name, item))
}

fn anchor_root_flag(cwd: &Path, abs_path: &str, rel: &str) -> String {
    if abs_path.is_empty() {
        return String::new();
    }
    let root = derive_workspace_root(abs_path, rel);
    let Some(root) = root else {
        return String::new();
    };
    let cwd_canon = std::fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
    let root_canon = std::fs::canonicalize(&root).unwrap_or_else(|_| root.clone());
    if cwd_canon.starts_with(&root_canon) {
        return String::new();
    }
    let s = root.to_string_lossy();
    let safe = !s.is_empty()
        && s.chars().all(|c| {
            c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '+' | '@' | ':')
        });
    if safe {
        format!(" --root {s}")
    } else {
        format!(" --root '{}'", s.replace('\'', "'\\''"))
    }
}

fn derive_workspace_root(abs_path: &str, rel: &str) -> Option<PathBuf> {
    let norm_abs = abs_path.replace('\\', "/");
    let norm_rel = rel.trim_start_matches('/').replace('\\', "/");
    if !norm_rel.is_empty() {
        let suffix = format!("/{norm_rel}");
        if let Some(prefix) = norm_abs.strip_suffix(&suffix)
            && !prefix.is_empty()
        {
            return Some(PathBuf::from(prefix));
        }
    }
    workspace::find_root(Path::new(abs_path)).ok()
}

/// Finds the deepest [`ast::OutlineItem`] enclosing `line`, returning its
/// qualified display name (e.g. `Engine::run`) and reference.
fn enclosing_outline_item(
    items: &[ast::OutlineItem],
    line: u32,
) -> Option<(String, &ast::OutlineItem)> {
    for item in items {
        if line >= item.start_line && line <= item.end_line {
            if let Some((child_name, child)) = enclosing_outline_item(&item.children, line) {
                let parent_prefix = impl_target_name(&item.name);
                let qualified = if parent_prefix.is_empty() || child_name.contains("::") {
                    child_name
                } else {
                    format!("{parent_prefix}::{child_name}")
                };
                return Some((qualified, child));
            }
            return Some((item.name.clone(), item));
        }
    }
    None
}

/// Extracts the bare type name from a Rust `impl` header, handling leading
/// generic parameter lists (`impl<T> Foo<T>`), lifetimes (`impl<'a> Keep<'a>`),
/// trait impls (`impl Default for &mut crate::Foo<T>`), and `where` clauses.
fn impl_target_name(header: &str) -> &str {
    let mut rest = header.trim();
    if let Some(after) = rest.strip_prefix("impl")
        && after
            .chars()
            .next()
            .is_some_and(|c| c.is_whitespace() || c == '<')
    {
        rest = after.trim_start();
    }
    if rest.starts_with('<') {
        rest = skip_angle_group(rest).trim_start();
    }
    // Split on top-level ` for ` (outside `<...>`).
    let mut target = split_top_level_for(rest).unwrap_or(rest).trim();
    if let Some((before_where, _)) = target.split_once(" where ") {
        target = before_where.trim();
    }
    // Strip leading reference/pointer/mut/const/dyn/lifetime modifiers.
    loop {
        target = target.trim_start_matches(['&', '*', '(', ' ']);
        if let Some(r) = target.strip_prefix('\'') {
            target = r
                .trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_')
                .trim_start();
            continue;
        }
        let mut stripped = false;
        for kw in ["mut ", "const ", "dyn "] {
            if let Some(r) = target.strip_prefix(kw) {
                target = r.trim_start();
                stripped = true;
                break;
            }
        }
        if !stripped {
            break;
        }
    }
    // Drop generic arguments and trailing punctuation, then take the final path segment.
    let before_generics = target.split('<').next().unwrap_or(target).trim();
    let path_only = before_generics
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == ':'))
        .next()
        .unwrap_or("");
    let seg = path_only.rsplit("::").next().unwrap_or("");
    if seg
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
    {
        seg
    } else {
        ""
    }
}

fn skip_angle_group(s: &str) -> &str {
    let mut depth = 0usize;
    let mut prev = '\0';
    for (idx, ch) in s.char_indices() {
        match ch {
            '<' => depth += 1,
            '>' if prev != '-' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return &s[idx + ch.len_utf8()..];
                }
            }
            _ => {}
        }
        prev = ch;
    }
    ""
}

fn split_top_level_for(s: &str) -> Option<&str> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'<' => depth += 1,
            b'>' => depth = depth.saturating_sub(1),
            b' ' if depth == 0 && s[i..].starts_with(" for ") => {
                return Some(&s[i + 5..]);
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn rel_from_id(id: &str, fallback_path: &str) -> String {
    let without_frag = id.split_once('#').map_or(id, |(f, _)| f);
    if let Some((_, rel)) = without_frag.split_once(':')
        && !rel.is_empty()
    {
        return rel.to_string();
    }
    fallback_path.to_string()
}

fn best_hit_excerpt(h: &Hit) -> String {
    if h.corpus == "session" && !h.snippet.is_empty() {
        return h.snippet.clone();
    }
    if !h.snippet.is_empty() && h.summary.is_empty() {
        return h.snippet.clone();
    }
    if !h.summary.is_empty() {
        if !h.snippet.is_empty() && h.corpus == "code" {
            return format!(
                "{} | {}",
                agent_index::extract::clip(&h.summary, 110),
                agent_index::extract::clip(&h.snippet, 120)
            );
        }
        return agent_index::extract::clip(&h.summary, 200);
    }
    h.snippet.clone()
}

fn first_doc_line(hover: &str) -> String {
    let mut in_fence = false;
    for raw in hover.lines() {
        let t = raw.trim();
        if t.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence || t.is_empty() || t == "---" {
            continue;
        }
        return agent_index::extract::clip(t, 160);
    }
    String::new()
}

/// Extracts Rust-like identifier tokens from a query (`Foo::bar`, `snake_case`,
/// `CamelCase`), skipping plain English words and dotted file/socket names.
fn extract_query_identifiers(query: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for raw in query.split_whitespace() {
        let tok = raw.trim_matches(|c: char| {
            matches!(
                c,
                '"' | '\'' | '`' | '(' | ')' | '[' | ']' | ',' | '?' | '!' | ';' | '.' | ':'
            )
        });
        if tok.len() < 3 || tok.contains('/') || tok.contains('.') || tok.contains('-') {
            continue;
        }
        if !tok
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
        {
            continue;
        }
        let is_qualified = tok.contains("::");
        let is_snake = tok.contains('_') && tok.chars().any(|c| c.is_ascii_alphabetic());
        let is_camel = tok.chars().next().is_some_and(|c| c.is_ascii_uppercase())
            && tok.chars().any(|c| c.is_ascii_lowercase())
            && tok.chars().skip(1).any(|c| c.is_ascii_uppercase());
        if (is_qualified || is_snake || is_camel) && seen.insert(tok.to_string()) {
            out.push(tok.to_string());
        }
    }
    out
}

fn collect_recent_commits(
    files: &[(PathBuf, String, String)],
    max_commits: usize,
) -> Vec<CommitAnchor> {
    let mut by_sha: HashMap<String, (i64, CommitAnchor)> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    for (abs_path, project, rel_display) in files {
        let Some(parent) = abs_path.parent() else {
            continue;
        };
        let Ok(root_out) = Command::new("git")
            .arg("-C")
            .arg(parent)
            .stdin(Stdio::null())
            .args(["rev-parse", "--show-toplevel"])
            .output()
        else {
            continue;
        };
        if !root_out.status.success() {
            continue;
        }
        let repo_root = PathBuf::from(String::from_utf8_lossy(&root_out.stdout).trim());
        let rel = abs_path
            .strip_prefix(&repo_root)
            .map(|p| p.to_string_lossy().replace('\\', "/"))
            .unwrap_or_else(|_| rel_display.clone());
        let Ok(out) = Command::new("git")
            .arg("-C")
            .arg(&repo_root)
            .stdin(Stdio::null())
            .args([
                "log",
                "-n",
                "3",
                "--date=short",
                "--format=%ct%x09%h%x09%ad%x09%an%x09%s",
                "--",
                &rel,
            ])
            .output()
        else {
            continue;
        };
        if !out.status.success() {
            continue;
        }
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            let mut parts = line.splitn(5, '\t');
            let (Some(ts_raw), Some(sha), Some(date), Some(author), Some(subject)) = (
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
                parts.next(),
            ) else {
                continue;
            };
            let ts: i64 = ts_raw.parse().unwrap_or(0);
            if let Some((_, existing)) = by_sha.get_mut(sha) {
                if !existing.files.contains(&rel) {
                    existing.files.push(rel.clone());
                }
            } else {
                order.push(sha.to_string());
                by_sha.insert(
                    sha.to_string(),
                    (
                        ts,
                        CommitAnchor {
                            project: project.clone(),
                            sha: sha.to_string(),
                            date: date.to_string(),
                            author: author.to_string(),
                            subject: subject.to_string(),
                            files: vec![rel.clone()],
                        },
                    ),
                );
            }
        }
    }
    let mut commits: Vec<(i64, CommitAnchor)> = order
        .into_iter()
        .filter_map(|sha| by_sha.remove(&sha))
        .collect();
    commits.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.date.cmp(&a.1.date))
            .then_with(|| a.1.sha.cmp(&b.1.sha))
    });
    commits.truncate(max_commits);
    commits.into_iter().map(|(_, c)| c).collect()
}

/// Renders a [`BriefPacket`] into compact, scannable Markdown fitted to
/// `packet.budget` tokens (0 = unlimited).
pub fn render_brief(p: &BriefPacket) -> String {
    let budget = p.budget;
    let mut out = String::new();
    let mut header = format!("Brief: {:?}  ({} ms)\n", p.query, p.ms);
    if let Some(host) = p.source_host.as_deref().filter(|h| !h.is_empty()) {
        let _ = writeln!(header, "Host: {host}");
    }
    out.push_str(&header);
    let mut used = tokens(&header);

    let push_section = |out: &mut String,
                        used: &mut usize,
                        title: &str,
                        blocks: &[String],
                        sec_cap: usize,
                        limit_budget: usize| {
        if blocks.is_empty() {
            return;
        }
        let sec_head = format!("\n## {title}\n");
        let head_cost = tokens(&sec_head);
        if limit_budget > 0 && *used + head_cost >= limit_budget {
            return;
        }
        let mut sec_used = 0usize;
        let mut wrote_head = false;
        for b in blocks {
            let cost = tokens(b);
            let total_next = *used + cost + if wrote_head { 0 } else { head_cost };
            if limit_budget > 0
                && (total_next > limit_budget || (sec_cap > 0 && sec_used + cost > sec_cap))
            {
                if wrote_head {
                    break;
                }
                if total_next > limit_budget {
                    break;
                }
            }
            if !wrote_head {
                out.push_str(&sec_head);
                *used += head_cost;
                wrote_head = true;
            }
            out.push_str(b);
            *used += cost;
            sec_used += cost;
        }
    };

    // 1. Code Anchors
    let code_blocks: Vec<String> = p
        .code_anchors
        .iter()
        .map(|a| {
            let mut b = String::new();
            let mut meta = Vec::new();
            if !a.origin_host.is_empty() {
                meta.push(format!("origin {}", a.origin_host));
            }
            if a.secondary {
                meta.push("secondary".into());
            }
            if a.start_line > 0 {
                if a.end_line > a.start_line {
                    meta.push(format!("L{}-{}", a.start_line, a.end_line));
                } else {
                    meta.push(format!("L{}", a.start_line));
                }
            }
            if a.callers_count > 0 {
                meta.push(format!("{} callers", a.callers_count));
            }
            if a.refs_count > 0 {
                meta.push(format!("{} refs", a.refs_count));
            }
            if let Some(rr) = a.rerank {
                meta.push(format!("rerank {rr:.2}"));
            }
            let meta_s = if meta.is_empty() {
                String::new()
            } else {
                format!("  ({})", meta.join(", "))
            };
            let _ = writeln!(b, "- {}{meta_s}", a.handle);
            if !a.signature.is_empty() {
                let _ = writeln!(b, "  {}", agent_index::extract::clip(&a.signature, 160));
            }
            if !a.excerpt.is_empty() {
                let _ = writeln!(b, "  {}", agent_index::extract::clip(&a.excerpt, 180));
            }
            b
        })
        .collect();

    // 2. Decisions & Docs
    let doc_blocks: Vec<String> = p
        .decisions_docs
        .iter()
        .map(|d| {
            let mut b = String::new();
            let already_prefixed = !d.origin_host.is_empty()
                && d.path
                    .split_once(':')
                    .is_some_and(|(pfx, _)| pfx.eq_ignore_ascii_case(&d.origin_host));
            let loc = if !d.origin_host.is_empty() && !already_prefixed {
                if d.line > 0 {
                    format!("{}:{}:{}", d.origin_host, d.path, d.line)
                } else {
                    format!("{}:{}", d.origin_host, d.path)
                }
            } else if d.line > 0 {
                format!("{}:{}", d.path, d.line)
            } else {
                d.path.clone()
            };
            let mut dmeta = Vec::new();
            if d.secondary {
                dmeta.push("secondary".to_string());
            }
            if let Some(s) = d.rerank {
                dmeta.push(format!("rerank {s:.2}"));
            }
            let rr = if dmeta.is_empty() {
                String::new()
            } else {
                format!("  ({})", dmeta.join(", "))
            };
            let _ = writeln!(b, "- [{}] {loc}{rr}", d.corpus);
            if !d.excerpt.is_empty() {
                let _ = writeln!(b, "  {}", agent_index::extract::clip(&d.excerpt, 180));
            }
            b
        })
        .collect();

    // 3. History & Open Work
    let mut hist_blocks: Vec<String> = Vec::new();
    for w in &p.work_items {
        let rr = w
            .rerank
            .map(|s| format!(" (rerank {s:.2})"))
            .unwrap_or_default();
        hist_blocks.push(format!(
            "- [work/{}] {}{rr}: {}\n",
            w.kind,
            w.id,
            agent_index::extract::clip(&w.summary, 160)
        ));
    }
    for c in &p.recent_commits {
        hist_blocks.push(format!(
            "- [git] {} {} {}: {} ({})\n",
            c.sha,
            c.date,
            c.project,
            agent_index::extract::clip(&c.subject, 100),
            c.files.join(", ")
        ));
    }
    for s in &p.session_excerpts {
        let turns = if !s.heading.is_empty() {
            format!(" [{}]", s.heading)
        } else if s.line_start > 0 {
            format!(
                " [turns {}..{}]",
                s.line_start,
                s.line_end.max(s.line_start)
            )
        } else {
            String::new()
        };
        let rr = s
            .rerank
            .map(|v| format!(" (rerank {v:.2})"))
            .unwrap_or_default();
        hist_blocks.push(format!(
            "- [session] {}{turns}{rr}: {}\n",
            s.id,
            agent_index::extract::clip(&s.excerpt, 160)
        ));
    }

    // 4. Next Calls + concise gaps note
    let mut next_blocks: Vec<String> = p.next_calls.iter().map(|c| format!("- `{c}`\n")).collect();
    if !p.notes.is_empty() {
        next_blocks.push(format!("- gaps: {}\n", p.notes.join("; ")));
    }

    // Reserve room for `Next Calls` so copy-paste commands aren't squeezed out
    // when earlier sections fill the budget.
    let next_cost = if next_blocks.is_empty() {
        0
    } else {
        tokens("\n## Next Calls\n") + next_blocks.iter().map(|b| tokens(b)).sum::<usize>()
    };
    let next_reserve = if budget > 0 && next_cost > 0 {
        next_cost.min(budget / 4)
    } else {
        0
    };
    let body_budget = if budget > 0 {
        budget.saturating_sub(next_reserve)
    } else {
        0
    };

    // Generous per-section soft caps when budget is active, allowing unused
    // tokens from empty/small sections to carry forward automatically.
    let code_cap = if body_budget > 0 {
        body_budget * 50 / 100
    } else {
        0
    };
    let doc_cap = if body_budget > 0 {
        body_budget * 35 / 100
    } else {
        0
    };
    let hist_cap = if body_budget > 0 {
        body_budget * 35 / 100
    } else {
        0
    };
    push_section(
        &mut out,
        &mut used,
        "Code Anchors",
        &code_blocks,
        code_cap,
        body_budget,
    );
    push_section(
        &mut out,
        &mut used,
        "Decisions & Docs",
        &doc_blocks,
        doc_cap,
        body_budget,
    );
    push_section(
        &mut out,
        &mut used,
        "History & Open Work",
        &hist_blocks,
        hist_cap,
        body_budget,
    );
    push_section(&mut out, &mut used, "Next Calls", &next_blocks, 0, budget);

    if p.code_anchors.is_empty()
        && p.decisions_docs.is_empty()
        && p.work_items.is_empty()
        && p.session_excerpts.is_empty()
    {
        let _ = writeln!(out, "\nNo strong matches for {:?}.", p.query);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_query_identifiers_finds_rust_names_and_skips_prose() {
        assert_eq!(
            extract_query_identifiers(
                "reranker flat_depth Fingerprint::key LspClient data.sock why"
            ),
            vec!["flat_depth", "Fingerprint::key", "LspClient"]
        );
        assert!(extract_query_identifiers("why did we build data.sock QUIC").is_empty());
        assert_eq!(
            extract_query_identifiers(
                "`apply_rerank`, (SearchOptions), SEED_MAX, handle_hook: why"
            ),
            vec!["apply_rerank", "SearchOptions", "SEED_MAX", "handle_hook"]
        );
    }

    #[test]
    fn impl_target_name_handles_generics_lifetimes_refs_and_paths() {
        assert_eq!(impl_target_name("impl Engine"), "Engine");
        assert_eq!(impl_target_name("impl <T> Foo<T>"), "Foo");
        assert_eq!(impl_target_name("impl<'a, T: Clone> Keep<'a, T>"), "Keep");
        assert_eq!(
            impl_target_name("impl Default for &mut crate::bar::Foo<T>"),
            "Foo"
        );
        assert_eq!(
            impl_target_name("impl<T> From<T> for Box<T> where T: Copy"),
            "Box"
        );
        assert_eq!(
            impl_target_name("impl<'a> Trait<'a> for &'a mut dyn Widget"),
            "Widget"
        );
    }

    #[test]
    fn enclosing_symbol_maps_chunk_line_to_method_and_handles() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("demo.rs");
        std::fs::write(
            &f,
            "pub struct Engine {\n    pub factor: i32,\n}\n\nimpl Engine {\n    pub fn run(&self, x: i32) -> i32 {\n        x * self.factor\n    }\n}\n",
        )
        .unwrap();
        let hit = Hit {
            id: "demo:src/demo.rs".into(),
            corpus: "code".into(),
            kind: "file".into(),
            project: "demo".into(),
            path: f.to_string_lossy().into_owned(),
            snippet: "x * self.factor".into(),
            snippet_start: 7,
            snippet_end: 7,
            rerank: Some(0.92),
            ..Default::default()
        };
        let (anchor, _) = ground_rust_hit(&hit, &f, 7, 7);
        assert_eq!(anchor.symbol, "Engine::run");
        assert_eq!(anchor.handle, "sym://demo/src/demo.rs#Engine::run");
        assert_eq!(
            anchor.slice_handle.as_deref(),
            Some("slice://demo/src/demo.rs:L6-L8")
        );
        assert_eq!(anchor.source, "index+ast");

        // Doc comment inside `impl` snaps forward to the method instead of `impl Engine`.
        std::fs::write(
            &f,
            "pub struct Engine;\n\nimpl Engine {\n    /// Doc comment for deliver.\n    pub fn deliver(&self) {}\n    // trailing blank zone\n    \n    \n    \n    \n    \n    \n    \n    \n    \n    \n    \n    \n    \n    \n}\n",
        )
        .unwrap();
        let doc_hit = Hit {
            id: "demo:src/demo.rs".into(),
            corpus: "code".into(),
            kind: "file".into(),
            project: "demo".into(),
            path: f.to_string_lossy().into_owned(),
            snippet_start: 4,
            snippet_end: 4,
            ..Default::default()
        };
        let (doc_anchor, _) = ground_rust_hit(&doc_hit, &f, 4, 4);
        assert_eq!(doc_anchor.symbol, "Engine::deliver");
        assert_eq!(doc_anchor.handle, "sym://demo/src/demo.rs#Engine::deliver");

        // Line inside `impl` with no nearby symbol falls back to `slice://`, never `sym://...#impl`.
        let (bare_anchor, _) = ground_rust_hit(&doc_hit, &f, 8, 9);
        assert!(
            bare_anchor
                .handle
                .starts_with("slice://demo/src/demo.rs:L8-L9")
        );
        assert!(!bare_anchor.handle.contains("impl"));
    }

    #[test]
    fn remote_hits_keep_raw_id_and_skip_local_next_calls() {
        let res = SearchResult {
            query: "remote test".into(),
            terms: vec!["remote".into()],
            hits: vec![],
            mapping: vec![],
            absent: vec![],
            candidates: 1,
            ms: Default::default(),
            config: None,
            rerank: None,
            groups: Some(vec![agent_index::query::Group {
                corpus: "code".into(),
                hits: vec![Hit {
                    rank: 1,
                    id: "laptop/myproj:src/lib.rs".into(),
                    corpus: "code".into(),
                    kind: "file".into(),
                    project: "laptop/myproj".into(),
                    origin_host: "laptop".into(),
                    path: "/remote/dev/myproj/src/lib.rs".into(),
                    snippet: "pub fn remote_fn() {}".into(),
                    snippet_start: 10,
                    snippet_end: 12,
                    ..Default::default()
                }],
                candidates: 1,
                budget: 500,
                note: None,
            }]),
            lexical: None,
            cross: None,
            embedder: None,
        };
        let args = BriefArgs {
            budget: 1200,
            project: String::new(),
            under: String::new(),
            host: String::new(),
            origin: "laptop".into(),
            no_lsp: true,
            direct: false,
            no_git: true,
            cold: true,
            config: String::new(),
            json: false,
            args: vec!["remote".into()],
        };
        let pkt = compile_brief(
            &res,
            "remote",
            1200,
            Path::new("/tmp"),
            &args,
            None,
            Instant::now(),
        );
        assert_eq!(pkt.code_anchors.len(), 1);
        assert_eq!(pkt.code_anchors[0].handle, "laptop/myproj:src/lib.rs");
        assert_eq!(pkt.code_anchors[0].origin_host, "laptop");
        assert!(pkt.next_calls.is_empty(), "{:?}", pkt.next_calls);
    }

    #[test]
    fn brief_skips_binary_and_log_assets_and_labels_secondary() {
        let res = SearchResult {
            query: "approval".into(),
            terms: vec!["approval".into()],
            hits: vec![],
            mapping: vec![],
            absent: vec![],
            candidates: 3,
            ms: Default::default(),
            config: None,
            rerank: None,
            groups: Some(vec![agent_index::query::Group {
                corpus: "code".into(),
                hits: vec![
                    Hit {
                        rank: 1,
                        id: "notes:shots/approve.png".into(),
                        corpus: "code".into(),
                        kind: "file".into(),
                        file_kind: "asset".into(),
                        project: "notes".into(),
                        path: "/tmp/approve.png".into(),
                        rerank: Some(0.90),
                        ..Default::default()
                    },
                    Hit {
                        rank: 2,
                        id: "notes:bench.log".into(),
                        corpus: "code".into(),
                        kind: "file".into(),
                        file_kind: "data".into(),
                        project: "notes".into(),
                        path: "/tmp/bench.log".into(),
                        rerank: Some(0.80),
                        ..Default::default()
                    },
                    Hit {
                        rank: 3,
                        id: "dep:src/rules.ts".into(),
                        corpus: "code".into(),
                        kind: "file".into(),
                        file_kind: "source".into(),
                        project: "dep".into(),
                        path: "/tmp/dep/src/rules.ts".into(),
                        snippet: "export function approve() {}".into(),
                        snippet_start: 1,
                        snippet_end: 1,
                        secondary: true,
                        rerank: Some(0.70),
                        ..Default::default()
                    },
                ],
                candidates: 3,
                budget: 500,
                note: None,
            }]),
            lexical: None,
            cross: None,
            embedder: None,
        };
        let args = BriefArgs {
            budget: 1200,
            project: String::new(),
            under: String::new(),
            host: String::new(),
            origin: String::new(),
            no_lsp: true,
            direct: false,
            no_git: true,
            cold: true,
            config: String::new(),
            json: false,
            args: vec!["approval".into()],
        };
        let pkt = compile_brief(
            &res,
            "approval",
            1200,
            Path::new("/tmp"),
            &args,
            None,
            Instant::now(),
        );
        assert_eq!(pkt.code_anchors.len(), 1, "{:#?}", pkt.code_anchors);
        assert_eq!(pkt.code_anchors[0].project, "dep");
        assert!(pkt.code_anchors[0].secondary);
        let rendered = render_brief(&pkt);
        assert!(rendered.contains("secondary"), "{rendered}");
        assert!(!rendered.contains("approve.png"), "{rendered}");
        assert!(!rendered.contains("bench.log"), "{rendered}");
    }

    #[test]
    fn anchor_root_flag_adds_root_only_when_outside_cwd() {
        let dir = tempfile::tempdir().unwrap();
        let other = dir.path().join("other");
        let here = dir.path().join("here");
        std::fs::create_dir_all(other.join("src")).unwrap();
        std::fs::create_dir_all(&here).unwrap();
        let f = other.join("src/lib.rs");
        std::fs::write(&f, "pub fn a() {}\n").unwrap();
        let abs = f.to_string_lossy();
        assert_eq!(anchor_root_flag(&other, &abs, "src/lib.rs"), "");
        assert_eq!(
            anchor_root_flag(&here, &abs, "src/lib.rs"),
            format!(" --root {}", other.display())
        );
    }

    #[test]
    fn render_brief_respects_token_budget_and_all_four_sections() {
        let pkt = BriefPacket {
            query: "reranker flat_depth".into(),
            source_host: None,
            budget: 300,
            code_anchors: vec![CodeAnchor {
                handle: "sym://rmuxai/crates/agent-index/src/config.rs#flat_depth".into(),
                slice_handle: Some(
                    "slice://rmuxai/crates/agent-index/src/config.rs:L936-L939".into(),
                ),
                project: "rmuxai".into(),
                origin_host: String::new(),
                path: "crates/agent-index/src/config.rs".into(),
                abs_path: "/tmp/config.rs".into(),
                symbol: "flat_depth".into(),
                kind: "field".into(),
                start_line: 938,
                end_line: 938,
                signature: "pub flat_depth: usize".into(),
                callers_count: 0,
                refs_count: 4,
                excerpt: "A flat search reranks its top this many as one pool.".into(),
                source: "lsp-ident".into(),
                secondary: false,
                rerank: None,
            }],
            decisions_docs: vec![DocAnchor {
                id: "rmuxai-index:pgsearch-rerank.md#depth".into(),
                corpus: "prose".into(),
                origin_host: String::new(),
                path: "/tmp/pgsearch-rerank.md".into(),
                line: 12,
                heading: "depth".into(),
                excerpt: "Measured at flat_depth 20.".into(),
                secondary: false,
                rerank: Some(0.82),
            }],
            work_items: vec![WorkAnchor {
                id: "hub-t587".into(),
                kind: "task".into(),
                summary: "Slice 2 brief".into(),
                rerank: Some(0.61),
            }],
            recent_commits: vec![CommitAnchor {
                project: "rmuxai".into(),
                sha: "8662caa".into(),
                date: "2026-12-23".into(),
                author: "Alice".into(),
                subject: "agent-code polish".into(),
                files: vec!["crates/agent-code/src/lsp.rs".into()],
            }],
            session_excerpts: vec![],
            next_calls: vec![
                "agent code slice slice://rmuxai/crates/agent-index/src/config.rs:L936-L939".into(),
            ],
            notes: vec!["memory: nothing strong here (best memory rerank 0.04 < 0.15)".into()],
            ms: 420,
        };
        let rendered = render_brief(&pkt);
        assert!(rendered.contains("## Code Anchors"), "{rendered}");
        assert!(rendered.contains("## Decisions & Docs"), "{rendered}");
        assert!(rendered.contains("## History & Open Work"), "{rendered}");
        assert!(rendered.contains("## Next Calls"), "{rendered}");
        assert!(tokens(&rendered) <= 300, "tok={}", tokens(&rendered));
    }

    #[test]
    fn brief_logs_to_query_log_for_usage() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("queries.jsonl");
        let mut cfg = agent_index::config::Config::default();
        cfg.log.enabled = true;
        cfg.log.path = log_path.to_string_lossy().into_owned();

        let args = BriefArgs {
            budget: 1200,
            project: "rmuxai".into(),
            under: String::new(),
            host: String::new(),
            origin: String::new(),
            no_lsp: true,
            direct: false,
            no_git: false,
            cold: false,
            config: String::new(),
            json: false,
            args: vec!["stage2".into(), "cascade".into()],
        };
        let mut r = agent_index::remote::empty_result("stage2 cascade");
        r.hits.push(Hit {
            path: "/repo/crates/agent-index/src/pg/rerank.rs".into(),
            line: 42,
            corpus: "code".into(),
            ..Default::default()
        });
        log_brief_call(
            "workstation",
            &cfg,
            &args,
            "stage2 cascade",
            Instant::now(),
            BriefStore::LocalPg,
            &Ok(r),
        );
        // Empty result logs as a miss, and Err logs as a failed call.
        let empty = agent_index::remote::empty_result("missing topic");
        log_brief_call(
            "workstation",
            &cfg,
            &args,
            "missing topic",
            Instant::now(),
            BriefStore::LocalPg,
            &Ok(empty),
        );
        log_brief_call(
            "workstation",
            &cfg,
            &args,
            "broken brief",
            Instant::now(),
            BriefStore::LocalPg,
            &Err(anyhow::anyhow!("index server down")),
        );

        let usage = agent_index::qlog::usage(&log_path, None, true).unwrap();
        assert_eq!(usage.entries, 3);
        assert_eq!(usage.errors, 1);
        let counts: usize = usage.by_day.values().filter_map(|m| m.get("brief")).sum();
        assert_eq!(
            counts, 3,
            "expected brief to be tallied in usage: {usage:?}"
        );
        let misses = agent_index::qlog::misses(&log_path, None, None, true).unwrap();
        assert_eq!(misses.len(), 1);
        assert_eq!(misses[0].command, "brief");
        assert_eq!(misses[0].query, "missing topic");
    }

    #[test]
    fn brief_args_parses_host_flag() {
        use clap::FromArgMatches as _;

        let cmd = crate::cli::root::command("index brief");
        let parsed = crate::cli::root::parse_flags(
            &cmd,
            &[
                "window".into(),
                "focus".into(),
                "--host".into(),
                "hub".into(),
                "--project".into(),
                "alpha".into(),
            ],
        )
        .unwrap();
        let a = BriefArgs::from_arg_matches(&parsed).unwrap();
        assert_eq!(a.host, "hub");
        assert_eq!(a.project, "alpha");
        assert_eq!(a.args, vec!["window", "focus"]);

        let def_parsed = crate::cli::root::parse_flags(&cmd, &["query".into()]).unwrap();
        let def_a = BriefArgs::from_arg_matches(&def_parsed).unwrap();
        assert_eq!(def_a.host, "");
    }

    #[test]
    fn local_sqlite_notice_formats_count_and_names() {
        assert_eq!(local_sqlite_notice(&[]), None);
        assert_eq!(
            local_sqlite_notice(&["alpha".into()]).as_deref(),
            Some(
                "Local SQLite index covers 1 project (alpha); use --host <hub> to query fleet repos."
            )
        );
        assert_eq!(
            local_sqlite_notice(&["alpha".into(), "beta".into()]).as_deref(),
            Some(
                "Local SQLite index covers 2 projects (alpha, beta); use --host <hub> to query fleet repos."
            )
        );
        let seven: Vec<String> = (1..=7).map(|i| format!("p{i}")).collect();
        assert_eq!(
            local_sqlite_notice(&seven).as_deref(),
            Some(
                "Local SQLite index covers 7 projects (p1, p2, p3, p4, p5, +2 more); use --host <hub> to query fleet repos."
            )
        );
    }

    #[test]
    fn plan_brief_route_covers_all_routing_rules() {
        let local = vec!["alpha".to_string()];
        // Explicit remote host always routes remotely, even with local pg or sqlite.
        assert_eq!(
            plan_brief_route("hub", true, true, &local, ""),
            BriefRoute::RemoteExplicit
        );
        assert_eq!(
            plan_brief_route("hub", true, false, &local, "alpha"),
            BriefRoute::RemoteExplicit
        );
        // Explicit local host stays local (no remote fallback).
        assert_eq!(
            plan_brief_route("workstation", false, true, &[], ""),
            BriefRoute::LocalPg
        );
        assert_eq!(
            plan_brief_route("workstation", false, false, &local, "beta"),
            BriefRoute::LocalSqliteOnly
        );
        // Empty --host with local pg routes to pg.
        assert_eq!(
            plan_brief_route("", false, true, &[], ""),
            BriefRoute::LocalPg
        );
        // Empty --host with no local index (no pg, 0 sqlite projects) routes remotely.
        assert_eq!(
            plan_brief_route("", false, false, &[], ""),
            BriefRoute::RemoteNoLocalIndex
        );
        // Empty --host with local sqlite and missing --project triggers missing-project fallback.
        assert_eq!(
            plan_brief_route("", false, false, &local, "beta"),
            BriefRoute::LocalSqliteMissingProject
        );
        // Empty --host with local sqlite and empty or matching --project searches local sqlite first.
        assert_eq!(
            plan_brief_route("", false, false, &local, ""),
            BriefRoute::LocalSqlite
        );
        assert_eq!(
            plan_brief_route("", false, false, &local, "alpha"),
            BriefRoute::LocalSqlite
        );
    }

    #[test]
    fn should_use_lsp_skips_for_remote_source_host() {
        let args = BriefArgs {
            budget: 1200,
            project: String::new(),
            under: String::new(),
            host: "hub".into(),
            origin: String::new(),
            no_lsp: false,
            direct: true,
            no_git: true,
            cold: false,
            config: String::new(),
            json: false,
            args: vec!["Engine::run".into()],
        };
        assert!(!should_use_lsp(&args, Some("hub"), || {
            panic!("lspmux_reachable must not be called for remote brief")
        }));
        assert!(should_use_lsp(&args, None, || false));
        let mut no_direct = args.clone();
        no_direct.direct = false;
        assert!(should_use_lsp(&no_direct, None, || true));
        assert!(!should_use_lsp(&no_direct, None, || false));
        let mut no_lsp = args;
        no_lsp.no_lsp = true;
        assert!(!should_use_lsp(&no_lsp, None, || true));
    }

    #[test]
    fn render_brief_and_json_handle_source_host_and_doc_prefix() {
        let mut pkt = BriefPacket {
            query: "remote topic".into(),
            source_host: Some("hub".into()),
            budget: 1200,
            code_anchors: vec![],
            decisions_docs: vec![DocAnchor {
                id: "laptop/proj:docs/a.md".into(),
                corpus: "prose".into(),
                origin_host: "laptop".into(),
                path: "laptop:/srv/proj/docs/a.md".into(),
                line: 14,
                heading: String::new(),
                excerpt: "Synced doc note.".into(),
                secondary: false,
                rerank: Some(0.88),
            }],
            work_items: vec![],
            recent_commits: vec![],
            session_excerpts: vec![],
            next_calls: vec![],
            notes: vec![],
            ms: 42,
        };
        let rendered = render_brief(&pkt);
        assert!(
            rendered.starts_with("Brief: \"remote topic\"  (42 ms)\nHost: hub\n"),
            "{rendered}"
        );
        assert!(
            rendered.contains("laptop:/srv/proj/docs/a.md:14"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("laptop:laptop:"),
            "must not double-prefix origin_host: {rendered}"
        );
        let v = serde_json::to_value(&pkt).unwrap();
        assert_eq!(v["source_host"], "hub");

        pkt.source_host = None;
        let local_rendered = render_brief(&pkt);
        assert!(
            !local_rendered.contains("Host:"),
            "local brief omits Host header: {local_rendered}"
        );
        let local_v = serde_json::to_value(&pkt).unwrap();
        assert!(
            local_v.get("source_host").is_none(),
            "local JSON omits source_host: {local_v}"
        );
    }

    #[test]
    fn compile_brief_with_source_host_sets_field_and_skips_local_lsp() {
        let res = agent_index::remote::empty_result("Engine::run");
        let args = BriefArgs {
            budget: 1200,
            project: String::new(),
            under: String::new(),
            host: "hub".into(),
            origin: String::new(),
            no_lsp: false,
            direct: true,
            no_git: true,
            cold: false,
            config: String::new(),
            json: false,
            args: vec!["Engine::run".into()],
        };
        let pkt = compile_brief(
            &res,
            "Engine::run",
            1200,
            Path::new("/tmp"),
            &args,
            Some("hub"),
            Instant::now(),
        );
        assert_eq!(pkt.source_host.as_deref(), Some("hub"));
        assert!(pkt.code_anchors.is_empty());
    }
}
