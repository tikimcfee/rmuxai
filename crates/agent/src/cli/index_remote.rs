//! `agent index search` across hosts (docs/INDEX-V2.md, "Across hosts"):
//! the bus's `index` op, served here for other hosts from this host's
//! index, and asked of other hosts when this one has none (or `--host`
//! names one). Every answer says which index it came from and what that
//! index holds of each project it answers from; each hit says where this
//! host has it and whether it matches.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use agent_bus::{Context, RpcClient};
use agent_index::config::Config;
use agent_index::remote::{self, Answer, Ask, Drift};
use anyhow::Context as _;

use super::index::{SearchArgs, answer_text, pg_answer, top_paths};
use super::remote::{canonical_host, is_remote_host, trusted_hosts};
use super::root::Ctx;

/// Whether this search asks another host's index: `--host` names another
/// host, or this host has no index of its own.
pub(crate) fn wants_remote(ctx: &Ctx, a: &SearchArgs, cfg: &Config) -> anyhow::Result<bool> {
    if !a.host.is_empty() {
        agent_bus::validate_host(&a.host)?;
        return Ok(is_remote_host(ctx, &a.host));
    }
    Ok(!has_local_index(ctx, a, cfg)?)
}

/// This host has an index: the pg store is configured, or the SQLite one
/// holds a project.
fn has_local_index(ctx: &Ctx, a: &SearchArgs, cfg: &Config) -> anyhow::Result<bool> {
    if cfg.wants_pg(&a.store)? {
        return Ok(true);
    }
    let path = cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path));
    if !path.exists() {
        return Ok(false);
    }
    let ix = agent_index::Index::open(&path)?;
    let n: i64 = ix.conn.query_row(
        "SELECT count(*) FROM entities WHERE kind = 'project'",
        [],
        |r| r.get(0),
    )?;
    Ok(n > 0)
}

/// The hosts to ask: every trusted peer. A host with no index answers so
/// at once, and is passed over.
///
/// To change: once hosts advertise that they serve their index (a
/// liveliness token, `rmux/<host>/serves/index`, from the bus-events work),
/// this asks the bus who holds one instead of asking every peer.
fn index_hosts(ctx: &Ctx) -> Vec<String> {
    let me = ctx.cfg().host.to_ascii_lowercase();
    trusted_hosts(ctx)
        .into_iter()
        .filter(|h| !h.is_empty() && h.to_ascii_lowercase() != me)
        .collect()
}

/// The project the caller works in, by the name another index would know
/// it by: its git checkout's directory, mapped back through
/// `[remote].projects` when it is named differently here.
fn caller_project(cfg: &Config) -> String {
    let Ok(cwd) = std::env::current_dir() else {
        return String::new();
    };
    let Ok(top) = agent_index::git::run(&cwd, &["rev-parse", "--show-toplevel"]) else {
        return String::new();
    };
    let top = PathBuf::from(top.trim());
    let Some(name) = top.file_name().map(|n| n.to_string_lossy().into_owned()) else {
        return String::new();
    };
    cfg.remote
        .projects
        .iter()
        .find(|(_, dir)| {
            Path::new(dir.as_str())
                .file_name()
                .is_some_and(|n| n.to_string_lossy() == name)
        })
        .map(|(there, _)| there.clone())
        .unwrap_or(name)
}

/// Asks other hosts' indexes and prints each answer under its source.
pub(crate) fn run_remote_search(ctx: &Ctx, a: &SearchArgs, cfg: &Config) -> anyhow::Result<()> {
    if !a.under.is_empty() {
        anyhow::bail!(
            "--under names a path on this host, and the answer comes from another host's index: --project P narrows it there"
        );
    }
    let ask = Ask {
        query: a.args.join(" "),
        queries: a.queries.clone(),
        kind: a.kind.clone(),
        project: a.project.clone(),
        limit: a.limit.max(0) as usize,
        corpus: a.corpus.clone(),
        lexical: a.lexical.clone(),
        rerank: a.rerank,
        caller_project: caller_project(cfg),
        who: std::env::var("AGENT_NAME").unwrap_or_default(),
        host: ctx.cfg().host.clone(),
    };
    let named = !a.host.is_empty();
    let hosts = if named {
        vec![canonical_host(ctx, &a.host)]
    } else {
        index_hosts(ctx)
    };
    let to_index_here = "to index this host: agent index root add DIR, then agent index crawl";
    if hosts.is_empty() {
        anyhow::bail!(
            "nothing is indexed on this host, and it trusts no other host to ask: {to_index_here}"
        );
    }
    let nc = match ctx.bus_connect() {
        Ok(nc) => nc,
        Err(e) if agent_bus::is_no_bus(&e) => {
            anyhow::bail!(
                "nothing is indexed on this host, and no agent bus runs here to ask {}'s index: agent bus start ({to_index_here})",
                hosts.join(", ")
            );
        }
        Err(e) => return Err(e.context("connecting to the agent bus")),
    };
    let rpc = RpcClient::new(nc.clone(), Duration::ZERO);
    let replies: Vec<(String, anyhow::Result<Answer>)> = std::thread::scope(|s| {
        let handles: Vec<_> = hosts
            .iter()
            .map(|h| {
                let (rpc, ask) = (&rpc, &ask);
                s.spawn(move || {
                    rpc.index(&Context::background(), h, ask)
                        .and_then(|v| serde_json::from_value::<Answer>(v).map_err(Into::into))
                })
            })
            .collect();
        hosts
            .iter()
            .cloned()
            .zip(handles.into_iter().map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("asking it failed")))
            }))
            .collect()
    });
    nc.close();
    let mut answers = Vec::new();
    let mut unindexed = Vec::new();
    let mut unanswered = Vec::new();
    for (host, reply) in replies {
        match reply {
            Ok(mut ans) if ans.indexed => {
                ans.host = host;
                answers.push(ans);
            }
            Ok(_) => unindexed.push(host),
            Err(e) if named => {
                return Err(e.context(format!("asking {host}'s index")));
            }
            Err(e) if agent_bus::is_unanswered(&e) => unanswered.push(format!(
                "{host} (its bus doesn't answer index: it is down, runs an older agent, or leaves index out of its --remote-ops)"
            )),
            Err(e) => unanswered.push(format!("{host} ({e:#})")),
        }
    }
    if answers.is_empty() {
        let mut why = Vec::new();
        if !unindexed.is_empty() {
            why.push(format!("no index on {}", unindexed.join(", ")));
        }
        why.extend(unanswered);
        anyhow::bail!(
            "no host on the bus answered with an index: {}. {to_index_here}",
            why.join("; ")
        );
    }
    if !unanswered.is_empty() {
        ctx.hint(format!("not asked: {}", unanswered.join("; ")));
    }
    let home = dirs_home();
    for ans in &mut answers {
        mark_here(cfg, ans, &home);
    }
    if a.json {
        return ctx.print_json(&serde_json::json!({ "answers": answers }));
    }
    let mut out = String::new();
    for (i, ans) in answers.iter().enumerate() {
        if i > 0 {
            out.push('\n');
        }
        out.push_str(&header(ans));
        if let Some(r) = &ans.result {
            out.push_str(&answer_text(r, ans.limit, a)?);
        }
    }
    ctx.write_out(&out)
}

/// The home directory, for `~` in `[remote]`.
fn dirs_home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default()
}

/// Each hit's path as this host has it, and whether it matches: the copy
/// here when there is one, else `HOST:path` (and a hit not on a tree, a
/// session or a note, as `HOST:path`).
fn mark_here(cfg: &Config, ans: &mut Answer, home: &Path) {
    let host = ans.host.clone();
    let projects = ans.projects.clone();
    let Some(r) = ans.result.as_mut() else { return };
    let mark =
        |h: &mut agent_index::query::Hit| match remote::locate(&cfg.remote, &projects, h, home) {
            Some((p, d)) => {
                h.here = d.word().to_string();
                h.path = if d == Drift::NotHere {
                    format!("{host}:{}", h.path)
                } else {
                    p.to_string_lossy().into_owned()
                };
            }
            None => h.path = format!("{host}:{}", h.path),
        };
    r.hits.iter_mut().for_each(mark);
    if let Some(gs) = r.groups.as_mut() {
        for g in gs {
            g.hits.iter_mut().for_each(mark);
        }
    }
}

/// An answer's source, said first: the host whose index answered, and for
/// each project it answered from, what is checked out there and when the
/// index last read it.
fn header(ans: &Answer) -> String {
    let mut s = format!("Answered by {}'s index", ans.host);
    if ans.projects.is_empty() {
        s.push_str(".\n");
    } else {
        s.push_str(", which holds:\n");
        for p in &ans.projects {
            let checkout = match (p.branch.as_str(), short(&p.head)) {
                ("", "") => "not a git checkout".to_string(),
                ("HEAD", head) => format!("detached at {head}"),
                (b, head) => format!("{b} at {head}"),
            };
            let synced = if p.synced_at.is_empty() {
                "never synced".to_string()
            } else {
                let behind = if !p.synced_commit.is_empty() && p.synced_commit != p.head {
                    format!(" at {}", short(&p.synced_commit))
                } else {
                    String::new()
                };
                format!("synced {}{behind}", p.synced_at)
            };
            let _ = writeln!(s, "  {}: {checkout}, {synced}", p.project);
        }
    }
    if !ans.left_out.is_empty() {
        let _ = writeln!(
            s,
            "Left out: {} stays on {} (kept apart there).",
            ans.left_out.join(", "),
            ans.host
        );
    }
    if ans.cut > 0 {
        let _ = writeln!(
            s,
            "{} results cut to fit the bus's reply limit: --limit N, or --corpus, asks for fewer.",
            ans.cut
        );
    }
    if let Some(m) = &ans.miss {
        let _ = writeln!(
            s,
            "Nothing useful found ({m}); {} logged it as a miss.",
            ans.host
        );
    }
    if let Some(h) = &ans.hint {
        let _ = writeln!(s, "{} says: {h}.", ans.host);
    }
    s.push('\n');
    s
}

/// A commit's short form.
fn short(c: &str) -> &str {
    &c[..c.len().min(9)]
}

/// Answers another host's search from this host's index (the bus's `index`
/// op): `{"indexed": false}` with none; else the answer, its provenance,
/// cut to fit the reply limit, pasted blocks left out. Each search is
/// logged with the host that asked, and why it found nothing useful when
/// it didn't (`agent index misses`).
pub(crate) fn serve_index(ctx: &Ctx, req: serde_json::Value) -> anyhow::Result<serde_json::Value> {
    let ask: Ask = serde_json::from_value(req).context("reading the index request")?;
    let cfg = Config::load(None)?.config;
    Ok(serde_json::to_value(answer_ask(ctx, &cfg, &ask)?)?)
}

/// [`serve_index`]'s answer to `ask` from the index `cfg` names. Only the
/// pg store answers another host: a host whose index is a SQLite ledger
/// alone searches it for itself, and answers others `indexed: false`. What
/// another host asks for is held to `remote::{MAX_LIMIT, MAX_PARTS,
/// MAX_QUERY_CHARS}`, and the answer's hint says what was cut.
pub(crate) fn answer_ask(ctx: &Ctx, cfg: &Config, ask: &Ask) -> anyhow::Result<Answer> {
    use agent_index::pg::{Pg, serve};
    let t0 = Instant::now();
    let (ask, clamped) = ask.clamped();
    let ask = &ask;
    let cfg = cfg.clone();
    if !cfg.wants_pg("")? {
        return Ok(Answer::default());
    }
    let Some((url, schema)) = cfg.pg_target() else {
        return Ok(Answer::default());
    };
    let pg = Pg::connect_with(&url, &schema, cfg.clone())?;
    if agent_index::pg::view::project_count(&pg)? == 0 {
        return Ok(Answer::default());
    }
    // A --kind is a flat list of code and prose, as here.
    let (corpus, left_out) = if ask.corpus.is_empty() && !ask.kind.is_empty() {
        (String::new(), Vec::new())
    } else {
        remote::remote_corpora(&ask.corpus)
    };
    let who = match (ask.who.as_str(), ask.host.as_str()) {
        ("", "") => String::new(),
        ("", h) => format!("@{h}"),
        (w, h) => format!("{w}@{h}"),
    };
    let req = serve::Request {
        query: ask.query.clone(),
        queries: ask.queries.clone(),
        kind: ask.kind.clone(),
        project: ask.project.clone(),
        under: String::new(),
        limit: ask.limit,
        cwd: String::new(),
        lexical: ask.lexical.clone(),
        corpus,
        rerank: ask.rerank,
        who: who.clone(),
        fingerprint: cfg.fingerprint(),
        build: serve::build_id(),
        status: false,
        caller_project: ask.caller_project.clone(),
    };
    let res = pg_answer(ctx, &cfg, &req, false).and_then(|resp| {
        let mut r = resp
            .result
            .ok_or_else(|| anyhow::anyhow!("the search gave no result"))?;
        let projects = remote::provenance(&pg, &mut r)?;
        Ok(Answer {
            host: String::new(),
            indexed: true,
            limit: resp.limit,
            projects,
            left_out,
            cut: 0,
            hint: if clamped.is_empty() {
                resp.hint
            } else {
                let held = format!(
                    "asked for more than another host may: {}",
                    clamped.join(", ")
                );
                Some(match resp.hint {
                    Some(h) => format!("{held}; {h}"),
                    None => held,
                })
            },
            miss: remote::miss(&r),
            result: Some(r),
        })
    });
    let mut e = agent_index::qlog::Entry::new("search", &ask.query);
    e.agent = (!ask.who.is_empty()).then(|| ask.who.clone());
    e.host = ask.host.clone();
    e.flag("kind", ask.kind.as_str(), ask.kind.is_empty());
    e.flag("project", ask.project.as_str(), ask.project.is_empty());
    e.flag("limit", ask.limit, ask.limit == 0);
    e.flag("corpus", ask.corpus.as_str(), ask.corpus.is_empty());
    e.flag("bus", true, false);
    e.fingerprint = cfg.fingerprint();
    e.store = "pg".into();
    match &res {
        Ok(ans) => {
            e.miss = ans.miss.clone();
            if let Some(r) = &ans.result {
                e.top = top_paths(r);
                e.embed_on = r.embedder.as_ref().map(|x| x.on.clone());
            }
        }
        Err(err) => e.error = Some(format!("{err:#}")),
    }
    e.ms = (t0.elapsed().as_secs_f64() * 1e4).round() / 10.0;
    if let Some(path) = cfg.log_path() {
        agent_index::qlog::append(&path, &e);
    }
    let mut ans = res?;
    // Room for the reply's own wrapping.
    remote::cut_to_fit(&mut ans, agent_bus::MAX_INDEX_REPLY - 4096);
    Ok(ans)
}

#[cfg(test)]
#[path = "index_remote_test.rs"]
mod index_remote_test;
