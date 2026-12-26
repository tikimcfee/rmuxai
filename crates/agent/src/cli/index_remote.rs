//! `agent index search` across hosts (docs/INDEX-V2.md, "Across hosts"):
//! the bus's `index` op, served here for other hosts from this host's
//! index, and asked of other hosts when this one has none (or `--host`
//! names one). Every answer says which index it came from and what that
//! index holds of each project it answers from; each hit says where this
//! host has it and whether it matches. `agent index show`, `tree` and
//! `related` read another host's index the same way (`ID@HOST`, `--host`,
//! or no index here), by id alone.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use agent_bus::{Context, RpcClient};
use agent_index::config::Config;
use agent_index::remote::{self, Answer, Ask, Drift, ViewAnswer, ViewAsk};
use anyhow::Context as _;

use super::index::{SearchArgs, answer_text, int_flag, nudge_watcher, pg_answer, top_paths};

/// A search's question as the query log keeps it: the words, and each
/// `--query` part after a lone `|`, as the search cuts them.
pub(crate) fn logged_query(query: &str, queries: &[String]) -> String {
    let mut q = query.to_string();
    for p in queries {
        if !q.is_empty() {
            q.push_str(" | ");
        }
        q.push_str(p);
    }
    q
}
use super::remote::{canonical_host, is_remote_host, trusted_hosts};
use super::root::Ctx;

/// Whether this search asks another host's index: `--host` names another
/// host, or this host has no index of its own.
pub(crate) fn wants_remote(ctx: &Ctx, a: &SearchArgs, cfg: &Config) -> anyhow::Result<bool> {
    if !a.host.is_empty() {
        agent_bus::validate_host(&a.host)?;
        return Ok(is_remote_host(ctx, &a.host));
    }
    Ok(!has_local_index(ctx, &a.store, cfg)?)
}

/// This host has an index: the pg store is configured, or the SQLite one
/// holds a project.
fn has_local_index(ctx: &Ctx, store: &str, cfg: &Config) -> anyhow::Result<bool> {
    if cfg.wants_pg(store)? {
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

/// Exposed for `agent index push` hub discovery.
pub(crate) fn discover_index_hosts(ctx: &Ctx, nc: &agent_bus::Conn) -> anyhow::Result<Vec<String>> {
    index_hosts(ctx, nc)
}

/// The hosts to ask: those whose bus holds `rmux/<host>/serves/index`
/// now (a liveliness get: no poll, and a host that drops off loses its
/// token), this one left out.
fn index_hosts(ctx: &Ctx, nc: &agent_bus::Conn) -> anyhow::Result<Vec<String>> {
    let me = ctx.cfg().host.to_ascii_lowercase();
    // The bound only caps a half-open link; the get ends when every route answers.
    let keys = nc.alive_now(
        &agent_bus::subject_serves("*", agent_bus::OP_INDEX),
        agent_bus::FLEET_TIMEOUT,
    )?;
    let what = format!("serves/{}", agent_bus::OP_INDEX);
    let mut hosts: Vec<String> = keys
        .iter()
        .map(|k| agent_bus::host_of_key(k, &what).to_string())
        .filter(|h| !h.is_empty() && h.to_ascii_lowercase() != me)
        .collect();
    hosts.sort();
    hosts.dedup();
    Ok(hosts)
}

/// Whether this host's bus should say it serves an index: its index
/// configuration names the pg store (only that answers another host). From
/// the configuration alone, never Postgres itself: a bus starting before
/// its database (a boot) still says so, and a search while Postgres is down
/// gets an error saying that, at once. One with no projects yet answers
/// `indexed: false`.
pub(crate) fn serves_an_index() -> bool {
    let Ok(loaded) = Config::load(None) else {
        return false;
    };
    let cfg = loaded.config;
    cfg.wants_pg("").unwrap_or(false) && cfg.pg_target().is_some()
}

/// The project the caller works in, by the name another index would know
/// it by: the deepest project `[remote].projects` names whose directory here
/// (absolute, or under a root here, or the home directory) holds the
/// current directory; else its first directory under a root here
/// (`[remote].roots`); else its git checkout's directory name.
fn caller_project(cfg: &Config) -> String {
    let Ok(cwd) = std::env::current_dir() else {
        return String::new();
    };
    caller_project_at(cfg, &cwd, &dirs_home())
}

fn caller_project_at(cfg: &Config, cwd: &Path, home: &Path) -> String {
    let canon = |p: PathBuf| std::fs::canonicalize(&p).unwrap_or(p);
    let cwd = canon(cwd.to_path_buf());
    let roots: Vec<PathBuf> = cfg
        .remote
        .roots
        .values()
        .map(|r| canon(remote::expand(r, home)))
        .collect();
    let mut best: Option<(usize, &String)> = None;
    for (there, dir) in &cfg.remote.projects {
        let d = remote::expand(dir, home);
        let places: Vec<PathBuf> = if d.is_absolute() {
            vec![d]
        } else {
            roots
                .iter()
                .map(|r| r.join(&d))
                .chain([home.join(&d)])
                .collect()
        };
        for p in places.into_iter().map(canon) {
            let n = p.components().count();
            if cwd.starts_with(&p) && best.is_none_or(|(m, _)| n > m) {
                best = Some((n, there));
            }
        }
    }
    if let Some((_, there)) = best {
        return there.clone();
    }
    for r in &roots {
        if let Ok(rest) = cwd.strip_prefix(r)
            && let Some(first) = rest.components().next()
        {
            return first.as_os_str().to_string_lossy().into_owned();
        }
    }
    agent_source::open(&cwd)
        .ok()
        .and_then(|src| {
            agent_source::Source::root(&src)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
        })
        .unwrap_or_default()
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
        limit: int_flag(a.limit, "limit")?,
        corpus: a.corpus.clone(),
        lexical: a.lexical.clone(),
        rerank: a.rerank,
        caller_project: caller_project(cfg),
        who: std::env::var("AGENT_NAME").unwrap_or_default(),
        host: ctx.cfg().host.clone(),
        origin: a.origin.clone(),
    };
    let mut answers: Vec<Answer> = ask_index(ctx, &a.host, &ask, |host, v| {
        let mut ans: Answer = serde_json::from_value(v)?;
        ans.host = host.to_string();
        Ok(ans.indexed.then_some(ans))
    })?;
    let home = dirs_home();
    let this_host = ctx.cfg().host.clone();
    for ans in &mut answers {
        mark_here_for_host(cfg, ans, &home, &this_host);
    }
    // The exact-name note is the query's and the hits', so it is said here;
    // the checkout notes need the answering host's checkouts, so they aren't.
    // One note per text: hosts that all miss the same names say it once.
    let notes = |ctx: &Ctx| {
        let mut said = std::collections::BTreeSet::new();
        for ans in &answers {
            let Some(r) = ans.result.as_ref() else {
                continue;
            };
            for n in agent_index::blind::search_notes(&[], false, r, ans.miss.as_deref()) {
                if !ctx.quiet() && said.insert(n.clone()) {
                    ctx.notice(n);
                }
            }
        }
    };
    if a.json {
        ctx.print_json(&serde_json::json!({ "answers": answers }))?;
        notes(ctx);
        return Ok(());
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
    ctx.write_out(&out)?;
    notes(ctx);
    Ok(())
}

/// What to run to index this host, said when no index answers.
const TO_INDEX_HERE: &str = "to index this host: agent index root add DIR, then agent index crawl";

/// Asks `host`'s index over the bus's `index` op, or with `host` "" every
/// host whose bus says it serves one, all at once; `read` reads each reply
/// as `Some` answer, or None from a host with no index. Fails when none
/// answers with one, saying why for each; with `host` named, when it
/// doesn't answer. Hosts that didn't answer, when others did, are a hint.
fn ask_index<Req: serde::Serialize + Sync, T>(
    ctx: &Ctx,
    host: &str,
    req: &Req,
    mut read: impl FnMut(&str, serde_json::Value) -> anyhow::Result<Option<T>>,
) -> anyhow::Result<Vec<T>> {
    let named = !host.is_empty();
    let nc = match ctx.bus_connect() {
        Ok(nc) => nc,
        Err(e) if agent_bus::is_no_bus(&e) && named => {
            anyhow::bail!(
                "asking {host}'s index needs the agent bus, and none runs here: agent bus start"
            );
        }
        Err(e) if agent_bus::is_no_bus(&e) => {
            anyhow::bail!(
                "nothing is indexed on this host, and no agent bus runs here to ask another host's index: agent bus start ({TO_INDEX_HERE})"
            );
        }
        Err(e) => return Err(e.context("connecting to the agent bus")),
    };
    let hosts = if named {
        vec![canonical_host(ctx, host)]
    } else {
        match index_hosts(ctx, &nc) {
            Ok(h) => h,
            Err(e) => {
                nc.close();
                return Err(e);
            }
        }
    };
    if hosts.is_empty() {
        nc.close();
        anyhow::bail!(
            "nothing is indexed on this host, and no host on the bus says it serves an index (its bus holds rmux/HOST/serves/index while it does): {TO_INDEX_HERE}"
        );
    }
    let rpc = RpcClient::new(nc.clone(), Duration::from_secs(30));
    let replies: Vec<(String, anyhow::Result<serde_json::Value>)> = std::thread::scope(|s| {
        let handles: Vec<_> = hosts
            .iter()
            .map(|h| {
                let rpc = &rpc;
                s.spawn(move || rpc.index(&Context::background(), h, req))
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
        match reply.and_then(|v| read(&host, v)) {
            Ok(Some(ans)) => answers.push(ans),
            Ok(None) => unindexed.push(host),
            Err(e) if named => {
                return Err(e.context(format!("asking {host}'s index")));
            }
            Err(e) if agent_bus::is_unanswered(&e) => unanswered.push(format!(
                "{host} (its bus doesn't answer index: it is down or leaves index out of its --remote-ops)"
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
            "no host on the bus answered with an index: {}. {TO_INDEX_HERE}",
            why.join("; ")
        );
    }
    if !unanswered.is_empty() {
        ctx.hint(format!("not asked: {}", unanswered.join("; ")));
    }
    Ok(answers)
}

/// Where a show, tree or related reads from: this host's index, with the
/// argument as given; or another host's (named, or "" for every host that
/// serves one), with the id to ask it for.
#[derive(Debug, PartialEq)]
pub(crate) enum ViewTarget {
    Here(String),
    There { host: String, id: String },
}

/// `ID@HOST`'s parts: the last `@`, with an id before it and a host name
/// after (so `@dev`, a root, is no host). None for anything else.
pub(crate) fn split_host(arg: &str) -> Option<(&str, &str)> {
    let (id, host) = arg.rsplit_once('@')?;
    (!id.is_empty() && agent_bus::validate_host(host).is_ok()).then_some((id, host))
}

/// Whether `host` is one `ID@HOST` may name: this host, a peer its bus
/// trusts, or a host on the bus serving an index (asked only when neither
/// of the others is it). Anything else after an `@` is part of the id
/// (`vendor/react@18`).
fn known_host(ctx: &Ctx, host: &str) -> bool {
    if ctx.cfg().host.eq_ignore_ascii_case(host)
        || trusted_hosts(ctx)
            .iter()
            .any(|p| p.eq_ignore_ascii_case(host))
    {
        return true;
    }
    let Ok(nc) = ctx.bus_connect() else {
        return false;
    };
    let serving = index_hosts(ctx, &nc);
    nc.close();
    serving.is_ok_and(|hs| hs.iter().any(|h| h.eq_ignore_ascii_case(host)))
}

/// `ID@HOST`'s parts when HOST is a [`known_host`] and the whole argument
/// isn't a path here (a directory named `pkg@1.2`).
fn split_known_host<'a>(ctx: &Ctx, arg: &'a str) -> Option<(&'a str, &'a str)> {
    split_host(arg).filter(|(_, h)| !Path::new(arg).exists() && known_host(ctx, h))
}

/// Where `arg` reads from: `--host`, else the host `ID@HOST` names
/// ([`split_known_host`]), else this host's index, or every host that
/// serves one when this host has none. Naming this host reads here.
/// `--host H` with `ID@OTHER` names two hosts: refused.
pub(crate) fn view_target(
    ctx: &Ctx,
    cfg: &Config,
    store: &str,
    host: &str,
    arg: &str,
) -> anyhow::Result<ViewTarget> {
    let (id, host) = if !host.is_empty() {
        agent_bus::validate_host(host)?;
        match split_known_host(ctx, arg) {
            Some((id, h)) if h.eq_ignore_ascii_case(host) => (id, host),
            Some((_, other)) => anyhow::bail!(
                "--host {host} and {arg} name two hosts ({host}, {other}): name one (ID@HOST, or ID with --host HOST)"
            ),
            None => (arg, host),
        }
    } else {
        match split_known_host(ctx, arg) {
            Some((id, h)) => (id, h),
            None => (arg, ""),
        }
    };
    let there = if host.is_empty() {
        !has_local_index(ctx, store, cfg)?
    } else {
        is_remote_host(ctx, host)
    };
    Ok(if there {
        ViewTarget::There {
            host: host.to_string(),
            id: id.to_string(),
        }
    } else {
        ViewTarget::Here(id.to_string())
    })
}

/// Whether an argument is plainly a path, never sent to another host: `.`,
/// `..`, or one starting `./`, `../`, `/` or `~`. An id may start with a
/// dot (a `.dotfiles` project).
pub(crate) fn looks_like_path(arg: &str) -> bool {
    arg == "." || arg == ".." || ["./", "../", "/", "~"].iter().any(|p| arg.starts_with(p))
}

/// A view's flags that shape another host's answer.
pub(crate) struct ViewFlags {
    pub depth: i64,
    pub budget: i64,
    pub json: bool,
}

/// Asks another host's index (`host`, or every one that serves one) for a
/// show, tree or related of `id`, and prints each answer that has it under
/// its source. None has it: each host's own word for why, attributed.
pub(crate) fn run_remote_view(
    ctx: &Ctx,
    cfg: &Config,
    what: &str,
    host: &str,
    id: &str,
    f: &ViewFlags,
) -> anyhow::Result<()> {
    // A path is read on the host that answers: never sent.
    if looks_like_path(id) || (id.is_empty() && what != remote::ASK_TREE) {
        anyhow::bail!(
            "another host's index answers ids, not paths here: agent index search gives them (ID@HOST names the host)"
        );
    }
    let ask = ViewAsk {
        ask: what.to_string(),
        id: id.to_string(),
        depth: int_flag(f.depth, "depth")?,
        budget: int_flag(f.budget, "budget")?,
        caller_project: caller_project(cfg),
        who: std::env::var("AGENT_NAME").unwrap_or_default(),
        host: ctx.cfg().host.clone(),
    };
    let answers: Vec<ViewAnswer> = ask_index(ctx, host, &ask, |h, v| {
        let mut ans: ViewAnswer = serde_json::from_value(v)?;
        if ans.ask != what {
            anyhow::bail!("{h}'s index answered {:?}, expected {what:?}", ans.ask);
        }
        ans.host = h.to_string();
        Ok(ans.indexed.then_some(ans))
    })?;
    let (found, missing): (Vec<ViewAnswer>, Vec<ViewAnswer>) =
        answers.into_iter().partition(|a| a.missing.is_none());
    let said: Vec<String> = missing
        .iter()
        .map(|a| {
            format!(
                "{}'s index says: {}",
                a.host,
                a.missing.as_deref().unwrap_or_default()
            )
        })
        .collect();
    if found.is_empty() {
        anyhow::bail!("{}", said.join("; "));
    }
    if !said.is_empty() {
        ctx.hint(said.join("; "));
    }
    let home = dirs_home();
    let mut found = found;
    let mut here = Vec::new();
    for a in &mut found {
        here.push(mark_view(cfg, a, &home));
    }
    if f.json {
        return ctx.print_json(&serde_json::json!({ "answers": found }));
    }
    let mut out = String::new();
    for (i, (a, here)) in found.iter().zip(here).enumerate() {
        if i > 0 {
            out.push('\n');
        }
        out.push_str(&view_header(a, here));
        out.push_str(&view_text(a, f)?);
    }
    ctx.write_out(&out)
}

/// A shown entity's path as this host has it, like a search hit's
/// ([`mark_here`]): the copy here when there is one, else `HOST:path`.
/// Returns whether the copy here matches, when the entity is on a tree.
fn mark_view(cfg: &Config, a: &mut ViewAnswer, home: &Path) -> Option<Drift> {
    let host = a.host.clone();
    let s = a.show.as_mut()?;
    let e = &mut s.entity;
    let found = remote::locate_id(&cfg.remote, &a.projects, &e.project, &e.id, &a.blob, home);
    match found {
        Some((p, d)) if d != Drift::NotHere => {
            e.path = p.to_string_lossy().into_owned();
            Some(d)
        }
        Some((_, d)) => {
            e.path = format!("{host}:{}", e.path);
            Some(d)
        }
        None => {
            if !e.path.is_empty() {
                e.path = format!("{host}:{}", e.path);
            }
            None
        }
    }
}

/// A view's source, said first: the host whose index answered, what it
/// holds of the entity's project, and for a shown entity on a tree,
/// whether this host's copy matches.
fn view_header(a: &ViewAnswer, here: Option<Drift>) -> String {
    let mut s = source(&a.host, &a.projects);
    if let Some(d) = here {
        let _ = writeln!(s, "This host's copy: {}.", d.word());
    }
    if a.cut > 0 {
        let _ = writeln!(
            s,
            "{} entries cut: another host gets at most {} of each list, within the bus's reply limit{}.",
            a.cut,
            remote::MAX_ITEMS,
            if a.ask == remote::ASK_TREE {
                ": a smaller --depth or --budget asks for fewer"
            } else {
                ""
            }
        );
    }
    if let Some(h) = &a.hint {
        let _ = writeln!(s, "{} says: {h}.", a.host);
    }
    s.push('\n');
    s
}

/// A view's text, as this host prints its own.
fn view_text(a: &ViewAnswer, f: &ViewFlags) -> anyhow::Result<String> {
    use agent_index::view;
    let mut o = String::new();
    if let Some(s) = &a.show {
        o.push_str(&view::render_show(s));
    }
    if let Some(t) = &a.tree {
        let mut t = t.clone();
        // As the answering index walked it: under an entity, or the whole.
        t.base = usize::from(!t.root.is_empty());
        if !t.root.is_empty() {
            let _ = writeln!(o, "{}", t.root);
        }
        o.push_str(&view::render_tree(&t));
        if t.left_out > 0 {
            // The budget the answering host applied, which may be less than
            // asked for, and its reply limit when it cut.
            let fit = if a.budget as i64 == f.budget {
                format!("--budget {}", f.budget)
            } else {
                format!("the {} tokens {} allows another host", a.budget, a.host)
            };
            let cut = if a.cut > 0 {
                " and the bus's reply limit"
            } else {
                ""
            };
            let _ = writeln!(
                o,
                "{} more entries left out to fit {fit}{cut}: a smaller --depth, or a larger --budget, shows others.",
                t.left_out
            );
        }
    }
    if let Some(r) = &a.related {
        o.push_str(&super::index::related_text(r, f.budget)?);
    }
    Ok(o)
}

/// The home directory, for `~` in `[remote]`.
fn dirs_home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default()
}

/// Each hit's path as this host has it, and whether it matches: the copy
/// here when there is one, else `HOST:path` (and a hit not on a tree, a
/// session or a note, as `HOST:path`; one with no path, friction, as `on
/// HOST`). Each hit is looked for once, however many lists hold it.
#[cfg_attr(not(test), allow(dead_code))]
fn mark_here(cfg: &Config, ans: &mut Answer, home: &Path) {
    mark_here_for_host(cfg, ans, home, "");
}

/// [`mark_here`], aware of `this_host` for multi-host synced hits
/// (`Hit::origin_host`, `PLAN.md §4.4C`, Phase 2b-4):
/// - If `h.origin_host` equals `this_host`, checks `h.path` directly on this
///   host's disk (no `HOST:` prefix).
/// - If `h.origin_host` is another synced host, attributes missing files to
///   `h.origin_host` rather than the answering hub `ans.host`.
fn mark_here_for_host(cfg: &Config, ans: &mut Answer, home: &Path, this_host: &str) {
    let ans_host = ans.host.clone();
    let projects = ans.projects.clone();
    let Some(r) = ans.result.as_mut() else { return };
    let mut seen: std::collections::HashMap<String, Option<(PathBuf, Drift)>> =
        std::collections::HashMap::new();
    let mut mark = |h: &mut agent_index::query::Hit| {
        let hit_host = if h.origin_host.is_empty() {
            ans_host.as_str()
        } else {
            h.origin_host.as_str()
        };
        // Hit originated on THIS asking host: stat/compare its own path directly.
        if !h.origin_host.is_empty()
            && !this_host.is_empty()
            && h.origin_host.eq_ignore_ascii_case(this_host)
            && !h.path.is_empty()
        {
            let p = PathBuf::from(&h.path);
            let drift = match std::fs::symlink_metadata(&p) {
                Err(_) => Drift::NotHere,
                Ok(md) if md.is_dir() => Drift::Same,
                Ok(_) if h.blob.is_empty() => Drift::Unchecked,
                Ok(_) => match remote::same_content(&p, &h.blob) {
                    Some(true) => Drift::Same,
                    Some(false) => Drift::Differs,
                    None => Drift::Unchecked,
                },
            };
            h.here = drift.word().to_string();
            return;
        }
        let found = seen
            .entry(h.id.clone())
            .or_insert_with(|| remote::locate(&cfg.remote, &projects, h, home))
            .clone();
        match found {
            Some((p, d)) if d != Drift::NotHere => {
                h.here = d.word().to_string();
                h.path = p.to_string_lossy().into_owned();
            }
            Some((_, d)) => {
                h.here = d.word().to_string();
                h.path = format!("{hit_host}:{}", h.path);
            }
            None if h.path.is_empty() => h.here = format!("on {hit_host}"),
            None => h.path = format!("{hit_host}:{}", h.path),
        }
    };
    r.hits.iter_mut().for_each(&mut mark);
    if let Some(gs) = r.groups.as_mut() {
        for g in gs {
            g.hits.iter_mut().for_each(&mut mark);
        }
    }
}

/// An answer's source, said first: the host whose index answered, and for
/// each project it answered from, what is checked out there and when the
/// index last read it.
fn header(ans: &Answer) -> String {
    let mut s = source(&ans.host, &ans.projects);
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
    let _ = writeln!(
        s,
        "Ids are {}'s: agent index show ID@{} opens one.",
        ans.host, ans.host
    );
    s.push('\n');
    s
}

/// The host whose index answered, and for each project it answered from,
/// what is checked out there and when the index last read it.
fn source(host: &str, projects: &[remote::Provenance]) -> String {
    let mut s = format!("Answered by {host}'s index");
    if projects.is_empty() {
        s.push_str(".\n");
    } else {
        s.push_str(", which holds:\n");
        for p in projects {
            let checkout = match (p.git, p.branch.as_str(), short(&p.head)) {
                (false, _, _) => "not a git checkout".to_string(),
                (true, "", "") => "a git checkout git couldn't read there".to_string(),
                (true, "HEAD" | "", head) => format!("detached at {head}"),
                (true, b, "") => format!("{b}, with no commit yet"),
                (true, b, head) => format!("{b} at {head}"),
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
    // A show, tree or related ask names itself; anything else is a search.
    if remote::is_view_ask(&req) {
        let ask: ViewAsk = serde_json::from_value(req).context("reading the index request")?;
        let cfg = Config::load(None)?.config;
        return Ok(serde_json::to_value(answer_view_ask(&cfg, &ask)?)?);
    }
    let ask: Ask = serde_json::from_value(req).context("reading the index request")?;
    let cfg = Config::load(None)?.config;
    Ok(serde_json::to_value(answer_ask(ctx, &cfg, &ask)?)?)
}

/// [`serve_index`]'s answer to a show, tree or related ask from the index
/// `cfg` names, as [`answer_ask`] answers a search: only the pg store
/// answers; the ask held to `remote::{MAX_DEPTH, MAX_BUDGET}`, its hint
/// saying what was cut; logged with the host that asked (never as a miss);
/// cut to fit the reply limit. Read-only.
pub(crate) fn answer_view_ask(cfg: &Config, ask: &ViewAsk) -> anyhow::Result<ViewAnswer> {
    use agent_index::pg::Pg;
    let t0 = Instant::now();
    let (ask, clamped) = ask.clamped();
    let not_indexed = ViewAnswer {
        ask: ask.ask.clone(),
        ..Default::default()
    };
    if !remote::VIEW_ASKS.contains(&ask.ask.as_str()) {
        anyhow::bail!(
            "no index ask {:?}: this host's index answers search, {}",
            ask.ask,
            remote::VIEW_ASKS.join(", ")
        );
    }
    if !cfg.wants_pg("")? {
        return Ok(not_indexed);
    }
    let Some((url, schema)) = cfg.pg_target() else {
        return Ok(not_indexed);
    };
    let pg = Pg::connect_with(&url, &schema, cfg.clone())?;
    if agent_index::pg::view::project_count(&pg)? == 0 {
        return Ok(not_indexed);
    }
    let res = remote::answer_view(&pg, &ask);
    let mut e = agent_index::qlog::Entry::new(&ask.ask, &ask.id);
    e.agent = (!ask.who.is_empty()).then(|| ask.who.clone());
    e.host = if agent_bus::validate_host(&ask.host).is_ok() {
        ask.host.clone()
    } else {
        "(not a host name)".into()
    };
    if ask.ask == remote::ASK_TREE {
        e.flag("depth", ask.depth, ask.depth == 2);
        e.flag("budget", ask.budget, ask.budget == 1500);
    }
    e.flag("bus", true, false);
    e.fingerprint = cfg.fingerprint();
    e.store = "pg".into();
    match &res {
        Ok(a) => {
            e.top = a.show.iter().map(|s| s.entity.path.clone()).collect();
            // The asker can't tell a held-back entity from a missing one;
            // this host's own log says which it was.
            e.error = a.missing.as_ref().map(|m| {
                if a.held_back {
                    format!("{m} (held back: it stays on this host)")
                } else {
                    m.clone()
                }
            });
        }
        Err(err) => e.error = Some(format!("{err:#}")),
    }
    e.ms = (t0.elapsed().as_secs_f64() * 1e4).round() / 10.0;
    if let Some(path) = cfg.log_path() {
        agent_index::qlog::append(&path, &e);
    }
    let mut ans = res?;
    if !clamped.is_empty() {
        let held = format!(
            "asked for more than another host may: {}",
            clamped.join(", ")
        );
        ans.hint = Some(match ans.hint.take() {
            Some(h) => format!("{held}; {h}"),
            None => held,
        });
    }
    // Room for the reply's own wrapping.
    remote::cut_view_to_fit(&mut ans, agent_bus::MAX_INDEX_REPLY - 4096);
    Ok(ans)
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
    // Every corpus asked for stays here: nothing to search. (An empty list
    // would mean every corpus to the search, pasted blocks too.)
    if !ask.corpus.trim().is_empty() && corpus.is_empty() {
        return Ok(Answer {
            indexed: true,
            result: Some(remote::empty_result(&ask.query)),
            limit: ask.limit,
            left_out,
            ..Default::default()
        });
    }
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
        origin: ask.origin.clone(),
        caller_host: ask.host.clone(),
        local_host: ctx.cfg().host.clone(),
        skip_stage2: false,
    };
    let res = pg_answer(ctx, &cfg, &req, false).and_then(|resp| {
        nudge_watcher(ctx, &cfg, &resp.stale);
        let mut r = resp
            .result
            .ok_or_else(|| anyhow::anyhow!("the search gave no result"))?;
        // Whatever the search did, what stays here never goes.
        remote::strip_left_out(&mut r);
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
    let mut e = agent_index::qlog::Entry::new("search", &logged_query(&ask.query, &ask.queries));
    e.agent = (!ask.who.is_empty()).then(|| ask.who.clone());
    // As claimed; a claim that isn't a host name is logged as such.
    e.host = if agent_bus::validate_host(&ask.host).is_ok() {
        ask.host.clone()
    } else {
        "(not a host name)".into()
    };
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
                e.corpus_top = super::index::corpus_tops(r);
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
