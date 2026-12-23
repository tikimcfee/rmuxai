//! Searching across hosts (docs/INDEX-V2.md, "Across hosts"): what a host
//! with an index answers another host over the bus's `index` op, and how
//! the asking host reads that answer: which index it came from and what
//! that index holds of each project, and for each hit, the copy here and
//! whether it matches the one indexed. The same for a show, tree or related
//! of one of its ids ([`ViewAsk`], [`ViewAnswer`]).
//!
//! A search answered here, for this host or another, is logged with the
//! asking host and, when it found nothing useful, why ([`miss`]): `agent
//! index misses` lists those.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::config::Remote;
use crate::model;
use crate::pg::Pg;
use crate::query::{Hit, SearchResult};

/// The corpora an answer for another host leaves out: what was pasted into
/// sessions, kept apart in this host's index, stays on this host.
pub const LEFT_OUT: &[&str] = &["pasted"];

/// The corpora a file on a project's tree answers from: a hit in these has
/// a copy to look for here. The others (sessions, memory, work) are the
/// answering host's own.
pub const ON_A_TREE: &[&str] = &["code", "prose"];

/// Below this best reranker score an answer is weak. The reranker
/// (Qwen3-Reranker) scores P(yes), and in use its best score splits cleanly:
/// 0.88 to 0.998 on questions the index answers, at most 0.002 on ones about
/// what it doesn't hold (13 questions, 2026-12-03). Half is the model's own
/// yes/no line.
pub const WEAK_TOP: f64 = 0.5;

/// What another host may ask for at most, each search costing the
/// answering host's GPU (an embed and a rerank per part): this many
/// results...
pub const MAX_LIMIT: usize = 100;
/// ...this many parts of a question (the query's and `queries`)...
pub const MAX_PARTS: usize = 8;
/// ...and this many characters of query, each part's too.
pub const MAX_QUERY_CHARS: usize = 2000;

impl Ask {
    /// The ask within what another host may ask for ([`MAX_LIMIT`],
    /// [`MAX_PARTS`], [`MAX_QUERY_CHARS`]), and what was cut, to say so.
    pub fn clamped(&self) -> (Ask, Vec<String>) {
        let mut a = self.clone();
        let mut cut = Vec::new();
        if a.limit > MAX_LIMIT {
            a.limit = MAX_LIMIT;
            cut.push(format!("at most {MAX_LIMIT} results"));
        }
        // The parts as the search cuts them: the query's own (at a lone
        // `|`) and `queries`.
        let (whole, mut parts) = crate::pg::serve::split_query(&a.query, &a.queries);
        if parts.is_empty() {
            parts.push(whole);
        }
        if parts.len() > MAX_PARTS {
            parts.truncate(MAX_PARTS);
            cut.push(format!("at most {MAX_PARTS} parts"));
        }
        let mut long = false;
        for p in &mut parts {
            if p.chars().count() > MAX_QUERY_CHARS {
                *p = p.chars().take(MAX_QUERY_CHARS).collect();
                long = true;
            }
        }
        if long {
            cut.push(format!("at most {MAX_QUERY_CHARS} characters a part"));
        }
        // The parts as they are, each one part: the search splits only the
        // query at a lone `|`, never a `queries` entry, so none can grow
        // past the cap again.
        if !cut.is_empty() {
            a.query.clear();
            a.queries = parts;
        }
        (a, cut)
    }
}

/// Another host's question: a search's own flags, and the project its
/// caller works in, by name.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct Ask {
    pub query: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queries: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub project: String,
    /// 0: the answering index's own.
    #[serde(default)]
    pub limit: usize,
    /// The corpora, comma-separated ("": all but [`LEFT_OUT`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub corpus: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub lexical: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rerank: bool,
    /// The project the caller works in, by its directory's name there
    /// (ranked first when this index has one by that name).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub caller_project: String,
    /// Who asks (`AGENT_NAME`), for the log: as the asker claims it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub who: String,
    /// The host that asks, for the log. The serving host's bus puts the
    /// caller's verified host here (the call's key names it, and the access
    /// lists let a host call only as itself). Historical query-log entries
    /// written by earlier releases can still carry `(host not verified)`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub host: String,
    /// Only entities synced from this origin host (`""` = all origins;
    /// `"local"` or hub host = hub-local rows).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin: String,
}

/// What a host's index answers.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Answer {
    /// The host that answered: set by the asker, from the host it asked.
    #[serde(default)]
    pub host: String,
    /// The host has an index. When false, nothing else is set: ask another.
    pub indexed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<SearchResult>,
    /// The limit used (what "more matched" compares with).
    #[serde(default)]
    pub limit: usize,
    /// What the index holds of each project a hit is in.
    #[serde(default)]
    pub projects: Vec<Provenance>,
    /// The corpora asked for by name that are left out for a caller on
    /// another host ([`LEFT_OUT`]).
    #[serde(default)]
    pub left_out: Vec<String>,
    /// Hits cut to fit the bus's reply limit, last first.
    #[serde(default)]
    pub cut: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    /// Why it found nothing useful ([`miss`]), as logged there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub miss: Option<String>,
}

/// What an index holds of one project: where it is there, what is checked
/// out, and when the index last read it.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct Provenance {
    pub project: String,
    /// Host where this project originated (`""` when local to the answering host).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin_host: String,
    /// Its directory there.
    pub path: String,
    /// The root it is under (`@dev`), that root's directory there, and the
    /// project's directory relative to it.
    pub root: String,
    pub root_path: String,
    pub rel: String,
    /// It is a git checkout there (as the crawl found it).
    #[serde(default)]
    pub git: bool,
    /// The branch checked out there ("HEAD" when detached) and its commit:
    /// both "" outside git or when git didn't say, and the commit "" on a
    /// branch with no commit yet.
    pub branch: String,
    pub head: String,
    /// When the index last read it (RFC 3339), and the commit it read.
    pub synced_at: String,
    pub synced_commit: String,
}

/// Every hit of an answer, the flat list's and each group's.
pub(crate) fn all_hits(r: &SearchResult) -> impl Iterator<Item = &Hit> {
    r.hits
        .iter()
        .chain(r.groups.iter().flatten().flat_map(|g| g.hits.iter()))
}

/// Why an answer found nothing useful, or None when it found something:
/// `no hits`; or, when the reranker read every group and no hit was pinned
/// (`Hit::pinned`), a best score under [`WEAK_TOP`].
pub fn miss(r: &SearchResult) -> Option<String> {
    if all_hits(r).next().is_none() {
        return Some("no hits".into());
    }
    if all_hits(r).any(|h| h.pinned) {
        return None;
    }
    let ri = r.rerank.as_ref().filter(|ri| ri.ok)?;
    let top = ri.top?;
    (top < WEAK_TOP).then(|| format!("weak: the reranker's best score is {top:.3}"))
}

/// An answer with nothing in it, for a question nothing could be searched
/// for (every corpus asked for is left out).
pub fn empty_result(query: &str) -> SearchResult {
    SearchResult {
        query: query.to_string(),
        terms: Vec::new(),
        hits: Vec::new(),
        mapping: Vec::new(),
        absent: Vec::new(),
        candidates: 0,
        ms: Default::default(),
        config: None,
        rerank: None,
        groups: None,
        lexical: None,
        cross: None,
        embedder: None,
    }
}

/// Removes every hit, and every group, of a corpus in [`LEFT_OUT`]: what
/// stays on this host never goes in an answer for another, whatever the
/// search did. Returns how many hits went.
pub fn strip_left_out(r: &mut SearchResult) -> usize {
    let out = |c: &str| LEFT_OUT.contains(&c);
    let before = all_hits(r).count();
    r.hits.retain(|h| !out(&h.corpus));
    if let Some(gs) = r.groups.as_mut() {
        gs.retain(|g| !out(&g.corpus));
        for g in gs.iter_mut() {
            g.hits.retain(|h| !out(&h.corpus));
        }
    }
    before - all_hits(r).count()
}

/// The corpora to answer another host from: those asked for, or every one,
/// less [`LEFT_OUT`]. Returns them comma-separated, and those asked for by
/// name that were left out (to say so).
pub fn remote_corpora(asked: &str) -> (String, Vec<String>) {
    let asked: Vec<&str> = asked
        .split(',')
        .map(str::trim)
        .filter(|c| !c.is_empty())
        .collect();
    let mut left: Vec<String> = asked
        .iter()
        .filter(|c| LEFT_OUT.contains(c))
        .map(|c| c.to_string())
        .collect();
    left.sort();
    left.dedup();
    let all: Vec<&str> = if asked.is_empty() {
        crate::config::CORPORA.to_vec()
    } else {
        asked
    };
    let kept: Vec<&str> = all.into_iter().filter(|c| !LEFT_OUT.contains(c)).collect();
    (kept.join(","), left)
}

/// Every hit of the answer, the flat list's and each group's.
fn hits_mut(r: &mut SearchResult) -> impl Iterator<Item = &mut Hit> {
    let groups = r.groups.iter_mut().flat_map(|gs| gs.iter_mut());
    r.hits
        .iter_mut()
        .chain(groups.flat_map(|g| g.hits.iter_mut()))
}

/// What the index holds of each project the answer's hits on a tree are
/// in, and each such hit's file's blob id (`Hit::blob`).
pub fn provenance(pg: &Pg, r: &mut SearchResult) -> Result<Vec<Provenance>> {
    let mut projects: BTreeSet<String> = BTreeSet::new();
    let mut files: BTreeSet<String> = BTreeSet::new();
    for h in hits_mut(r) {
        if !ON_A_TREE.contains(&h.corpus.as_str()) || h.project.is_empty() {
            continue;
        }
        projects.insert(h.project.clone());
        let f = model::file_of(&h.id);
        if f.contains(':') {
            files.insert(f.to_string());
        }
    }
    let files: Vec<String> = files.into_iter().collect();
    let blobs = content_keys(pg, &files)?;
    for h in hits_mut(r) {
        if let Some(b) = blobs.get(model::file_of(&h.id)) {
            h.blob = b.clone();
        }
    }
    let names: Vec<String> = projects.into_iter().collect();
    project_provenance(pg, &names)
}

/// Each file's content key, by id, when it hashes the content: not one made
/// from a file's size and time (too big to read, unreadable, a shallow
/// project's).
fn content_keys(pg: &Pg, files: &[String]) -> Result<HashMap<String, String>> {
    let mut blobs: HashMap<String, String> = HashMap::new();
    if files.is_empty() {
        return Ok(blobs);
    }
    for row in pg.query(
        "SELECT e.id, e.content_key FROM entities e JOIN projects p ON p.name = e.project \
         WHERE e.id = ANY($1) AND e.kind = 'file' AND e.no_content = '' \
         AND p.crawled_depth <> 'shallow'",
        &[&files],
    )? {
        blobs.insert(row.get(0), row.get(1));
    }
    Ok(blobs)
}

/// What the index holds of each project named.
fn project_provenance(pg: &Pg, names: &[String]) -> Result<Vec<Provenance>> {
    let mut out = Vec::new();
    if names.is_empty() {
        return Ok(out);
    }
    let roots: BTreeMap<String, String> = pg
        .query("SELECT id, path FROM roots", &[])?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    for row in pg.query(
        "SELECT name, path, root, is_git, crawled_commit, crawled_at, origin_host, branch, head_commit FROM projects \
         WHERE name = ANY($1) ORDER BY name",
        &[&names],
    )? {
        let path: String = row.get(1);
        let root: String = row.get(2);
        let root_path = roots.get(&root).cloned().unwrap_or_default();
        // A project under no root (added by path) has no relative path:
        // strip_prefix("") would give back its whole absolute path.
        let rel = if root_path.is_empty() {
            String::new()
        } else {
            Path::new(&path)
                .strip_prefix(&root_path)
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default()
        };
        let is_git: bool = row.get(3);
        let origin_host: String = row.get(6);
        let stored_branch: String = row.get(7);
        let stored_head: String = row.get(8);
        let (branch, head) = if !origin_host.is_empty() {
            // Remote-origin project: read stored branch/head_commit, never hub-local disk.
            (stored_branch, stored_head)
        } else {
            match is_git
                .then(|| agent_source::GitSource::open(Path::new(&path)).ok())
                .flatten()
            {
                // git didn't answer: both "" ("a git checkout git couldn't read").
                Some(src) => match (src.head(), src.current_line()) {
                    (Ok(head), Ok(line)) => {
                        let head = head.unwrap_or_default();
                        // No line checked out, with a commit: detached ("HEAD", as
                        // git's --abbrev-ref says it, and as older hosts send it).
                        let branch = line.unwrap_or_else(|| {
                            if head.is_empty() {
                                String::new()
                            } else {
                                "HEAD".to_string()
                            }
                        });
                        (branch, head)
                    }
                    _ => (String::new(), String::new()),
                },
                None => (String::new(), String::new()),
            }
        };
        out.push(Provenance {
            project: row.get(0),
            origin_host,
            path,
            root,
            root_path,
            rel,
            git: is_git,
            branch,
            head,
            synced_at: row.get(5),
            synced_commit: row.get(4),
        });
    }
    Ok(out)
}

/// What a group emptied to fit says in place of "nothing good here".
pub const CUT_NOTE: &str = "cut to fit the bus's reply limit";

/// Cuts hits, the longest list's last first, until the answer is at most
/// `max` bytes as JSON; the provenance stays whole. A grouped answer is cut
/// by its groups (what is shown), each hit cut from a group leaving the
/// flat list too, and a group cut to nothing says so ([`CUT_NOTE`]).
/// Returns how many hits went, as shown.
pub fn cut_to_fit(a: &mut Answer, max: usize) -> usize {
    let size = |a: &Answer| serde_json::to_vec(a).map(|v| v.len()).unwrap_or(0);
    let mut cut = 0;
    while size(a) > max {
        let Some(r) = a.result.as_mut() else { break };
        match r.groups.as_mut() {
            Some(gs) => {
                let Some(g) = gs
                    .iter_mut()
                    .filter(|g| !g.hits.is_empty())
                    .max_by_key(|g| g.hits.len())
                else {
                    // Every group empty: the flat list (not shown) goes.
                    if r.hits.pop().is_none() {
                        break;
                    }
                    continue;
                };
                let h = g.hits.pop().expect("a group with hits");
                if g.hits.is_empty() {
                    g.note = Some(CUT_NOTE.into());
                }
                r.hits.retain(|x| x.id != h.id);
            }
            None => {
                if r.hits.pop().is_none() {
                    break;
                }
            }
        }
        cut += 1;
    }
    a.cut += cut;
    // No hits left and still too big (it never is in use: a project's
    // provenance is a few hundred bytes): the rest of the answer goes, the
    // project list last, then the hint; `indexed`, `cut` and `miss` stay.
    if size(a) > max {
        if let Some(r) = a.result.as_mut() {
            r.mapping.clear();
            r.absent.clear();
            r.ms.clear();
            r.terms.clear();
            r.groups = None;
        }
        while size(a) > max && a.projects.pop().is_some() {}
        if size(a) > max {
            a.hint = None;
            a.left_out.clear();
        }
    }
    cut
}

/// The asks that read one entity or its neighborhood (`agent index show`,
/// `tree`, `related` with `ID@HOST`, `--host`, or no index here).
pub const ASK_SHOW: &str = "show";
pub const ASK_TREE: &str = "tree";
pub const ASK_RELATED: &str = "related";
pub const VIEW_ASKS: &[&str] = &[ASK_SHOW, ASK_TREE, ASK_RELATED];

/// What another host may ask of a tree at most: this many levels down...
pub const MAX_DEPTH: usize = 10;
/// ...and this many tokens (no limit, 0, is held to it too).
pub const MAX_BUDGET: usize = 20_000;
/// A tree of every root and project (no id) walks the whole index before
/// its budget applies: held to this many levels for another host.
pub const MAX_ROOTLESS_DEPTH: usize = 3;
/// What another host gets of each list at most (a shown entity's edges of
/// one kind, symbols, labels, dangling references; one kind of related
/// neighbor): a hub entity has thousands, and the rest is cut to fit.
pub const MAX_ITEMS: usize = 200;

/// The end of a session's pasted blocks' id ([`LEFT_OUT`]'s corpus): known
/// by its form alone, so an edge to one whose row is gone still goes.
pub const PASTED_SUFFIX: &str = "#pasted";

/// Whether an id has the form of a session's pasted blocks.
pub fn is_pasted_id(id: &str) -> bool {
    id.ends_with(PASTED_SUFFIX)
}

/// Another host's ask to read one entity or its neighborhood, by id (or an
/// old id): never a path, which would be read on the answering host.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct ViewAsk {
    /// One of [`VIEW_ASKS`].
    pub ask: String,
    /// The entity: an id or an old id. For a tree, "" is the caller's
    /// project when this index has one by that name, else every root and
    /// project.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    /// A tree's levels down and its budget in tokens (0: no limit), as the
    /// asker's flags say; held to [`MAX_DEPTH`] and [`MAX_BUDGET`].
    #[serde(default)]
    pub depth: usize,
    #[serde(default)]
    pub budget: usize,
    /// As in [`Ask`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub caller_project: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub who: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub host: String,
}

/// Whether a request on the `index` op is a [`ViewAsk`]: it names an ask
/// other than a search.
pub fn is_view_ask(req: &serde_json::Value) -> bool {
    req.get("ask")
        .and_then(|a| a.as_str())
        .is_some_and(|a| !a.is_empty() && a != "search")
}

impl ViewAsk {
    /// The ask within what another host may ask for ([`MAX_DEPTH`],
    /// [`MAX_BUDGET`], [`MAX_QUERY_CHARS`] of id), and what was cut, to say
    /// so.
    pub fn clamped(&self) -> (ViewAsk, Vec<String>) {
        let mut a = self.clone();
        let mut cut = Vec::new();
        if a.ask == ASK_TREE {
            if a.depth > MAX_DEPTH {
                a.depth = MAX_DEPTH;
                cut.push(format!("at most {MAX_DEPTH} levels"));
            }
            if a.budget == 0 || a.budget > MAX_BUDGET {
                a.budget = MAX_BUDGET;
                cut.push(format!("at most {MAX_BUDGET} tokens"));
            }
        }
        if a.id.chars().count() > MAX_QUERY_CHARS {
            a.id = a.id.chars().take(MAX_QUERY_CHARS).collect();
            cut.push(format!("an id of at most {MAX_QUERY_CHARS} characters"));
        }
        (a, cut)
    }
}

/// What a host's index answers a [`ViewAsk`].
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ViewAnswer {
    /// The ask it answers. An answer that doesn't name the one sent came
    /// from an index that didn't read it as such: the asker refuses it.
    #[serde(default)]
    pub ask: String,
    /// The host that answered: set by the asker, from the host it asked.
    #[serde(default)]
    pub host: String,
    /// The host has an index. When false, nothing else is set: ask another.
    pub indexed: bool,
    /// Why nothing is shown, in the index's own words: no such entity, or
    /// one that stays on that host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub show: Option<crate::view::Show>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tree: Option<crate::view::Tree>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub related: Option<crate::view::Related>,
    /// What the index holds of the entity's project (a tree's, a shown or
    /// related entity's when it is on a tree).
    #[serde(default)]
    pub projects: Vec<Provenance>,
    /// The shown entity's file's content key, as [`Hit::blob`].
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub blob: String,
    /// Entries cut to fit the bus's reply limit, or past [`MAX_ITEMS`].
    #[serde(default)]
    pub cut: usize,
    /// The budget a tree was fitted to there, in tokens (what was held, not
    /// what was asked for).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub budget: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    /// The entity was refused because it stays on this host ([`LEFT_OUT`]),
    /// for the answering host's own query log: never sent, so the asker
    /// sees the same "no entity" as for one that doesn't exist.
    #[serde(skip)]
    pub held_back: bool,
}

/// The project an answer's entity belongs to, when it is on a tree: the
/// shown or related entity's, or the tree's own.
fn view_project(pg: &Pg, id: &str) -> Result<Option<String>> {
    Ok(pg
        .query_opt(
            "SELECT project FROM entities WHERE id = $1 AND corpus = ANY($2)",
            &[&id, &ON_A_TREE],
        )?
        .map(|r| r.get::<_, String>(0))
        .filter(|p| !p.is_empty()))
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// Of `ids`, those in a corpus in [`LEFT_OUT`], and those with a pasted
/// id's form whatever the table holds ([`is_pasted_id`]).
pub fn left_out_ids(pg: &Pg, ids: &[String]) -> Result<BTreeSet<String>> {
    let mut out: BTreeSet<String> = ids.iter().filter(|i| is_pasted_id(i)).cloned().collect();
    if ids.is_empty() {
        return Ok(out);
    }
    out.extend(
        pg.query(
            "SELECT id FROM entities WHERE id = ANY($1) AND corpus = ANY($2)",
            &[&ids, &LEFT_OUT],
        )?
        .into_iter()
        .map(|r| r.get::<_, String>(0)),
    );
    Ok(out)
}

/// Every id an answer names: the entity's, its breadcrumb's, children's,
/// symbols', edges' and neighbors', a tree's lines'.
pub fn view_ids(a: &ViewAnswer) -> Vec<String> {
    let mut ids = BTreeSet::new();
    if let Some(s) = &a.show {
        ids.insert(s.entity.id.clone());
        for b in s.breadcrumb.iter().chain(&s.children).chain(&s.symbols) {
            ids.insert(b.id.clone());
        }
        for e in s.edges.values().flatten() {
            ids.insert(e.other.clone());
        }
    }
    if let Some(t) = &a.tree {
        ids.extend(t.lines.iter().map(|l| l.id.clone()));
    }
    if let Some(r) = &a.related {
        for (e, b) in r.groups.values().flatten() {
            ids.insert(e.other.clone());
            ids.insert(b.id.clone());
        }
    }
    ids.into_iter().collect()
}

/// Drops every entity in `out`, and every id of a pasted id's form, from an
/// answer: from a shown entity's breadcrumb, children, symbols and edges,
/// from a tree's lines, from related's groups (a group left empty goes).
/// Returns how many entries went.
pub fn strip_view(a: &mut ViewAnswer, out: &BTreeSet<String>) -> usize {
    let keep = |id: &str| !out.contains(id) && !is_pasted_id(id);
    // Each list's entries removed, counted by its length before and after.
    fn drop_from<T>(v: &mut Vec<T>, keep: impl Fn(&T) -> bool) -> usize {
        let before = v.len();
        v.retain(keep);
        before - v.len()
    }
    let mut n = 0;
    if let Some(s) = a.show.as_mut() {
        n += drop_from(&mut s.breadcrumb, |b| keep(&b.id));
        let children = drop_from(&mut s.children, |b| keep(&b.id));
        s.children_total -= children;
        n += children;
        n += drop_from(&mut s.symbols, |b| keep(&b.id));
        for v in s.edges.values_mut() {
            n += drop_from(v, |e| keep(&e.other));
        }
        s.edges.retain(|_, v| !v.is_empty());
    }
    if let Some(t) = a.tree.as_mut() {
        n += drop_from(&mut t.lines, |l| keep(&l.id));
    }
    if let Some(r) = a.related.as_mut() {
        for v in r.groups.values_mut() {
            n += drop_from(v, |(e, b)| keep(&e.other) && keep(&b.id));
        }
        r.groups.retain(|_, v| !v.is_empty());
    }
    n
}

/// Answers a [`ViewAsk`] (already clamped) from `pg`: the entity resolved
/// by id or old id alone, refused like one not there when it, or the id
/// asked for, is in a corpus in [`LEFT_OUT`]; what it names in such a corpus
/// dropped; the provenance of its project. Not cut to fit: see
/// [`cut_view_to_fit`].
pub fn answer_view(pg: &Pg, ask: &ViewAsk) -> Result<ViewAnswer> {
    use crate::pg::view as pgview;
    let mut a = ViewAnswer {
        ask: ask.ask.clone(),
        indexed: true,
        ..Default::default()
    };
    let not_found = |id: &str| format!("no entity {id} in its index: agent index search finds ids");
    // The entity asked for, resolved, unless it stays here. A tree with no
    // id is the caller's project, else every root and project ("").
    let id = if ask.ask == ASK_TREE && ask.id.is_empty() {
        match pgview::get(pg, &ask.caller_project)? {
            Some((e, _)) if !ask.caller_project.is_empty() && e.kind == "project" => e.id,
            _ => String::new(),
        }
    } else {
        let resolved = pgview::resolve_id(pg, &ask.id)?;
        let mut asked = vec![ask.id.clone()];
        asked.extend(resolved.iter().map(|r| r.id.clone()));
        // The id asked for and the one it resolved to: an old id could lead
        // to what stays here.
        let stays = !left_out_ids(pg, &asked)?.is_empty();
        let Some(r) = resolved.filter(|_| !stays) else {
            a.missing = Some(not_found(&ask.id));
            a.held_back = stays;
            return Ok(a);
        };
        if ask.ask == ASK_SHOW {
            let s = pgview::show(pg, r)?;
            a.show = Some(s);
            String::new()
        } else {
            r.id
        }
    };
    match ask.ask.as_str() {
        ASK_SHOW => {}
        ASK_TREE => {
            let mut depth = ask.depth;
            if id.is_empty() && depth > MAX_ROOTLESS_DEPTH {
                depth = MAX_ROOTLESS_DEPTH;
                a.hint = Some(format!(
                    "a tree of every root and project goes at most {MAX_ROOTLESS_DEPTH} levels down"
                ));
            }
            a.budget = ask.budget;
            a.tree = Some(pgview::tree(pg, &id, depth, ask.budget)?);
        }
        ASK_RELATED => a.related = Some(pgview::related(pg, &id)?),
        other => anyhow::bail!(
            "no index ask {other:?}: this host's index answers search, {}",
            VIEW_ASKS.join(", ")
        ),
    }
    let out = left_out_ids(pg, &view_ids(&a))?;
    strip_view(&mut a, &out);
    a.cut += cap_view(&mut a, MAX_ITEMS);
    let entity = match (&a.show, &a.tree, &a.related) {
        (Some(s), _, _) => s.entity.id.clone(),
        (_, Some(t), _) => t.root.clone(),
        (_, _, Some(r)) => r.id.clone(),
        _ => String::new(),
    };
    if let Some(project) = view_project(pg, &entity)? {
        a.projects = project_provenance(pg, &[project])?;
    }
    if let Some(s) = &a.show {
        let file = model::file_of(&s.entity.id).to_string();
        if let Some(b) = content_keys(pg, std::slice::from_ref(&file))?.remove(&file) {
            a.blob = b;
        }
    }
    Ok(a)
}

/// Holds each list of an answer to `max` entries, its first ones (the
/// heaviest edges, the most important children, in file order): a shown
/// entity's edges of each kind, symbols, children, labels and dangling
/// references, and each kind of related neighbor. Returns how many went.
pub fn cap_view(a: &mut ViewAnswer, max: usize) -> usize {
    fn cap<T>(v: &mut Vec<T>, max: usize) -> usize {
        let n = v.len().saturating_sub(max);
        v.truncate(max);
        n
    }
    let mut n = 0;
    if let Some(s) = a.show.as_mut() {
        for v in s.edges.values_mut() {
            n += cap(v, max);
        }
        n += cap(&mut s.symbols, max);
        // children_total still counts them: shown as more not listed.
        n += cap(&mut s.children, max);
        n += cap(&mut s.labels, max);
        n += cap(&mut s.dangling, max);
    }
    if let Some(r) = a.related.as_mut() {
        for v in r.groups.values_mut() {
            n += cap(v, max);
        }
    }
    n
}

/// The JSON size of one entry, and the comma before it.
fn entry_size<T: Serialize>(x: &T) -> usize {
    serde_json::to_vec(x).map(|v| v.len()).unwrap_or(0) + 1
}

/// Takes the last entry of an answer's longest list ([`cut_view_to_fit`]),
/// a group left empty going too; its size as JSON, or None with nothing
/// left to take.
fn pop_entry(a: &mut ViewAnswer) -> Option<usize> {
    if let Some(s) = a.show.as_mut() {
        let longest_edges = s
            .edges
            .iter()
            .max_by_key(|(_, v)| v.len())
            .map(|(k, v)| (k.clone(), v.len()))
            .unwrap_or_default();
        let lens = [
            longest_edges.1,
            s.symbols.len(),
            s.children.len(),
            s.labels.len(),
            s.dangling.len(),
        ];
        let most = lens.iter().copied().max().unwrap_or(0);
        return if most == 0 {
            None
        } else if lens[0] == most {
            let v = s.edges.get_mut(&longest_edges.0)?;
            let n = v.pop().map(|e| entry_size(&e));
            if v.is_empty() {
                s.edges.remove(&longest_edges.0);
            }
            n
        } else if lens[1] == most {
            s.symbols.pop().map(|e| entry_size(&e))
        } else if lens[2] == most {
            // children_total still counts it: shown as one more not listed.
            s.children.pop().map(|e| entry_size(&e))
        } else if lens[3] == most {
            s.labels.pop().map(|e| entry_size(&e))
        } else {
            s.dangling.pop().map(|e| entry_size(&e))
        };
    }
    if let Some(t) = a.tree.as_mut() {
        let n = t.lines.pop().map(|l| entry_size(&l));
        if n.is_some() {
            t.left_out += 1;
        }
        return n;
    }
    let r = a.related.as_mut()?;
    let k = r
        .groups
        .iter()
        .max_by_key(|(_, v)| v.len())
        .map(|(k, _)| k.clone())?;
    let v = r.groups.get_mut(&k)?;
    let n = v.pop().map(|e| entry_size(&e));
    if v.is_empty() {
        r.groups.remove(&k);
    }
    n
}

/// Cuts an answer's lists, the longest's last entry first, until it is at
/// most `max` bytes as JSON: a shown entity's edges, symbols, children,
/// labels and dangling references; a tree's last lines (counted as left
/// out); related's groups. The answer is measured whole once a round, and
/// a round takes entries until their own sizes cover what is over, so it
/// is linear in the answer. The provenance goes last, then the hint.
/// Returns how many entries went.
pub fn cut_view_to_fit(a: &mut ViewAnswer, max: usize) -> usize {
    let size = |a: &ViewAnswer| serde_json::to_vec(a).map(|v| v.len()).unwrap_or(0);
    let mut cut = 0;
    loop {
        let total = size(a);
        if total <= max {
            break;
        }
        let mut over = total - max;
        let mut took = false;
        while over > 0 {
            let Some(n) = pop_entry(a) else { break };
            over = over.saturating_sub(n);
            cut += 1;
            took = true;
        }
        if !took {
            break;
        }
    }
    a.cut += cut;
    if size(a) > max {
        while size(a) > max && a.projects.pop().is_some() {}
        if size(a) > max {
            a.hint = None;
        }
    }
    cut
}

/// Whether this host's copy of a hit matches what was indexed there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Drift {
    /// The file here has the blob id indexed there (or a directory or
    /// project is here).
    Same,
    /// The file here differs: lines and contents may be off.
    Differs,
    /// A file is here, but the index there has no content hash of it to
    /// compare (too big to read, or a shallow project's).
    Unchecked,
    /// Nothing at the path here (or the hit isn't on a tree).
    NotHere,
}

impl Drift {
    pub fn word(self) -> &'static str {
        match self {
            Drift::Same => "same here",
            Drift::Differs => "differs here: lines may be off",
            Drift::Unchecked => "here, not compared",
            Drift::NotHere => "not on this host",
        }
    }
}

/// `~` and `~/...` as the home directory.
pub fn expand(p: &str, home: &Path) -> PathBuf {
    if p == "~" {
        home.to_path_buf()
    } else if let Some(rest) = p.strip_prefix("~/") {
        home.join(rest)
    } else {
        PathBuf::from(p)
    }
}

/// Whether a path from another host is plainly relative: only names, no
/// `..`, no root (a joined absolute path would replace the base).
fn plain_relative(p: &str) -> bool {
    !p.is_empty()
        && Path::new(p)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
}

/// A project's directory here, or None when another host's answer names
/// it with a path that isn't plain (`..`, absolute where a relative one
/// belongs). `[remote].projects` names it (absolute, or under its root
/// here, else under its root there, else under the home directory for a
/// project under no root); else its directory under its root here
/// (`[remote].roots`); else its path there.
pub fn local_project(cfg: &Remote, p: &Provenance, home: &Path) -> Option<PathBuf> {
    let root_here = cfg.roots.get(&p.root).map(|r| expand(r, home));
    if let Some(dir) = cfg.projects.get(&p.project) {
        // This host's own configuration: trusted as written.
        let d = expand(dir, home);
        if d.is_absolute() {
            return Some(d);
        }
        let base = root_here.unwrap_or_else(|| {
            if p.root_path.is_empty() {
                home.to_path_buf()
            } else {
                PathBuf::from(&p.root_path)
            }
        });
        return Some(base.join(d));
    }
    match root_here {
        Some(r) if !p.rel.is_empty() => plain_relative(&p.rel).then(|| r.join(&p.rel)),
        _ => Path::new(&p.path)
            .is_absolute()
            .then(|| PathBuf::from(&p.path)),
    }
}

/// A file's git blob id (`git hash-object`, without filters).
pub fn blob_id(path: &Path) -> Option<String> {
    let data = std::fs::read(path).ok()?;
    Some(git_blob(&data))
}

fn git_blob(data: &[u8]) -> String {
    let mut h = sha1_smol::Sha1::new();
    h.update(format!("blob {}\0", data.len()).as_bytes());
    h.update(data);
    h.digest().to_string()
}

/// `git hash-object` of a file in its own checkout here: git's filters
/// (line endings, LFS) applied, as the crawl keyed it there. See
/// [`git_key_in`].
fn git_key(path: &Path) -> anyhow::Result<Option<String>> {
    let Some(dir) = path.parent() else {
        return Ok(None);
    };
    git_key_in(dir, path)
}

/// `git hash-object` of the file at `path` in the checkout holding `dir`:
/// `Ok(None)` outside a checkout or for a file git can't be asked about (it
/// can't be opened), `Err` when git timed out or failed: can't tell.
pub(crate) fn git_key_in(dir: &Path, path: &Path) -> anyhow::Result<Option<String>> {
    let src = match agent_source::GitSource::open(dir) {
        Ok(src) => src,
        Err(e) if agent_source::is_timeout_err(&e) => return Err(e),
        Err(_) => return Ok(None),
    };
    // The checkout's top is a real path: name the file the same way.
    let Ok(real) = std::fs::canonicalize(path) else {
        return Ok(None);
    };
    let Ok(rel) = real.strip_prefix(agent_source::Source::root(&src)) else {
        return Ok(None);
    };
    src.hash_file_with_filters(rel)
}

/// Whether the regular file at `path` has the content `key` names: a git
/// blob id (40 hex digits: a file in a git checkout there, asked of git
/// here when the bytes differ, for its filters) or the crawl's own hash
/// (20: a file outside git). None when it can't be told: no regular file
/// (a symlink isn't followed), one over the crawl's read limit, or a key of
/// another kind.
pub fn same_content(path: &Path, key: &str) -> Option<bool> {
    use std::io::Read;
    if key.len() != 40 && key.len() != 20 {
        return None;
    }
    let md = std::fs::symlink_metadata(path).ok()?;
    if !md.file_type().is_file() || md.len() > crate::files::MAX_CONTENT {
        return None;
    }
    let mut data = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| f.take(crate::files::MAX_CONTENT + 1).read_to_end(&mut data))
        .ok()?;
    if data.len() as u64 > crate::files::MAX_CONTENT {
        return None;
    }
    Some(match key.len() {
        40 if git_blob(&data) == key => true,
        // git couldn't say (a timeout): can't tell, never "differs".
        40 => git_key(path).ok()?.as_deref() == Some(key),
        _ => crate::crawl::hash(&[&data]) == key,
    })
}

/// Where a hit is here, and whether it matches: its file (or directory,
/// or project) under the project's directory here. None for a hit not on
/// a tree (a session, a memory note, friction), a project the answer
/// didn't describe, or a path in the answer that isn't plain.
pub fn locate(
    cfg: &Remote,
    projects: &[Provenance],
    h: &Hit,
    home: &Path,
) -> Option<(PathBuf, Drift)> {
    if !ON_A_TREE.contains(&h.corpus.as_str()) {
        return None;
    }
    locate_id(cfg, projects, &h.project, &h.id, &h.blob, home)
}

/// [`locate`] for an entity on a tree, by its project, its id and the
/// content key of its file there ("" when the index has none to compare).
pub fn locate_id(
    cfg: &Remote,
    projects: &[Provenance],
    project: &str,
    id: &str,
    blob: &str,
    home: &Path,
) -> Option<(PathBuf, Drift)> {
    let p = projects.iter().find(|p| {
        p.project == project
            || (!p.origin_host.is_empty()
                && model::display_project(&p.project, &p.origin_host) == project)
    })?;
    let dir = local_project(cfg, p, home)?;
    let file = model::file_of(id);
    let rel = file.split_once(':').map(|(_, r)| r).unwrap_or("");
    let here = if rel.is_empty() {
        dir
    } else if plain_relative(rel) {
        dir.join(rel)
    } else {
        return None;
    };
    let drift = match std::fs::symlink_metadata(&here) {
        Err(_) => Drift::NotHere,
        // A project or a directory: here, with nothing to compare.
        Ok(md) if md.is_dir() => Drift::Same,
        Ok(_) if blob.is_empty() => Drift::Unchecked,
        Ok(_) => match same_content(&here, blob) {
            Some(true) => Drift::Same,
            Some(false) => Drift::Differs,
            None => Drift::Unchecked,
        },
    };
    Some((here, drift))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::{Group, RerankInfo};

    fn hit(id: &str, corpus: &str) -> Hit {
        Hit {
            rank: 1,
            id: id.into(),
            corpus: corpus.into(),
            kind: "file".into(),
            file_kind: String::new(),
            project: model::project_of_id(id).into(),
            freshness: String::new(),
            path: String::new(),
            line: 0,
            title: String::new(),
            summary: String::new(),
            why: String::new(),
            untracked: false,
            matched: Vec::new(),
            score: 1.0,
            explain: Vec::new(),
            stale: String::new(),
            archived: false,
            blob: String::new(),
            here: String::new(),
            pinned: false,
            rerank: None,
            origin_host: String::new(),
            ..Default::default()
        }
    }

    fn result(hits: Vec<Hit>, top: Option<f64>) -> SearchResult {
        SearchResult {
            query: "q".into(),
            terms: Vec::new(),
            hits,
            mapping: Vec::new(),
            absent: Vec::new(),
            candidates: 0,
            ms: Default::default(),
            config: None,
            rerank: Some(RerankInfo {
                ok: true,
                top,
                ..Default::default()
            }),
            groups: None,
            lexical: None,
            cross: None,
            embedder: None,
        }
    }

    #[test]
    fn miss_signals() {
        assert_eq!(miss(&result(Vec::new(), None)).as_deref(), Some("no hits"));
        let good = result(vec![hit("a:x.rs", "code")], Some(0.97));
        assert_eq!(miss(&good), None);
        let weak = result(vec![hit("a:x.rs", "code")], Some(0.002));
        assert_eq!(
            miss(&weak).as_deref(),
            Some("weak: the reranker's best score is 0.002")
        );
        // A pin (a name defined, a label) is no miss, whatever the reranker
        // thought of the rest; the explain text plays no part.
        let mut pinned = weak.clone();
        pinned.hits[0].pinned = true;
        assert_eq!(miss(&pinned), None);
        let mut prose = weak.clone();
        prose.hits[0].explain = vec!["named \"parse_config\"".into()];
        assert!(miss(&prose).is_some(), "explain prose is not a pin");
        // A pin only in a group (a side corpus) counts too.
        let mut side = weak.clone();
        let mut m = hit("m", "memory");
        m.pinned = true;
        side.groups = Some(vec![group("memory", vec![m])]);
        assert_eq!(miss(&side), None);
        // No reranker, or one that failed on any group: only "no hits".
        let mut off = weak.clone();
        off.rerank = None;
        assert_eq!(miss(&off), None);
        let mut failed = weak.clone();
        failed.rerank.as_mut().unwrap().ok = false;
        assert_eq!(miss(&failed), None);
        // Hits only in a group still count as hits.
        let mut grouped = result(Vec::new(), Some(0.9));
        grouped.groups = Some(vec![group("memory", vec![hit("m", "memory")])]);
        assert_eq!(miss(&grouped), None);
    }

    fn group(corpus: &str, hits: Vec<Hit>) -> Group {
        Group {
            corpus: corpus.into(),
            candidates: hits.len(),
            hits,
            budget: 0,
            note: None,
        }
    }

    #[test]
    fn left_out_never_leaves() {
        let mut r = result(
            vec![hit("a:x.rs", "code"), hit("session:s#pasted", "pasted")],
            Some(0.9),
        );
        r.groups = Some(vec![
            group("code", vec![hit("a:x.rs", "code")]),
            group("pasted", vec![hit("session:s#pasted", "pasted")]),
        ]);
        assert_eq!(strip_left_out(&mut r), 2);
        assert!(all_hits(&r).all(|h| h.corpus != "pasted"));
        assert!(
            r.groups
                .as_ref()
                .unwrap()
                .iter()
                .all(|g| g.corpus != "pasted")
        );
        assert_eq!(all_hits(&r).count(), 2, "the code hit, flat and grouped");
        // Asking for pasted alone leaves nothing to search: the caller
        // must not take "" for every corpus.
        assert_eq!(
            remote_corpora("pasted"),
            (String::new(), vec!["pasted".into()])
        );
    }

    #[test]
    fn corpora_leave_pasted_out() {
        let (all, left) = remote_corpora("");
        assert!(!all.split(',').any(|c| c == "pasted"), "{all}");
        assert!(all.split(',').any(|c| c == "code"), "{all}");
        assert!(left.is_empty(), "nothing named was left out: {left:?}");
        assert_eq!(
            remote_corpora("code, pasted"),
            ("code".into(), vec!["pasted".into()])
        );
        assert_eq!(remote_corpora("prose"), ("prose".into(), Vec::new()));
    }

    #[test]
    fn locate_and_drift() {
        let t = tempfile::tempdir().unwrap();
        let home = t.path().join("home");
        let here = home.join("localdev");
        std::fs::create_dir_all(here.join("proj/src")).unwrap();
        std::fs::create_dir_all(here.join("other_name")).unwrap();
        std::fs::write(here.join("proj/src/a.rs"), "fn a() {}\n").unwrap();
        std::fs::write(here.join("other_name/b.md"), "# B\n").unwrap();
        let prov = |name: &str| Provenance {
            project: name.into(),
            path: format!("/srv/dev/{name}"),
            root: "@dev".into(),
            root_path: "/srv/dev".into(),
            rel: name.into(),
            ..Default::default()
        };
        let projects = vec![prov("proj"), prov("other-name")];
        let mut cfg = Remote::default();
        cfg.roots.insert("@dev".into(), "~/localdev".into());
        cfg.projects
            .insert("other-name".into(), "other_name".into());
        // The same blob: same here (the id git gives "fn a() {}\n").
        let mut h = hit("proj:src/a.rs#a", "code");
        h.blob = blob_id(&here.join("proj/src/a.rs")).unwrap();
        let (p, d) = locate(&cfg, &projects, &h, &home).unwrap();
        assert_eq!(p, here.join("proj/src/a.rs"));
        assert_eq!(d, Drift::Same);
        // Another blob: differs.
        h.blob = "0".repeat(40);
        assert_eq!(
            locate(&cfg, &projects, &h, &home).unwrap().1,
            Drift::Differs
        );
        // A project named differently here.
        let mut b = hit("other-name:b.md", "prose");
        b.blob = blob_id(&here.join("other_name/b.md")).unwrap();
        let (p, d) = locate(&cfg, &projects, &b, &home).unwrap();
        assert_eq!((p, d), (here.join("other_name/b.md"), Drift::Same));
        // A file outside git there: the crawl's own hash.
        let mut plain = hit("proj:src/a.rs", "code");
        plain.blob = crate::crawl::hash(&[b"fn a() {}\n"]);
        assert_eq!(
            locate(&cfg, &projects, &plain, &home).unwrap().1,
            Drift::Same
        );
        plain.blob = crate::crawl::hash(&[b"something else"]);
        assert_eq!(
            locate(&cfg, &projects, &plain, &home).unwrap().1,
            Drift::Differs
        );
        // No key to compare: here, not compared.
        plain.blob.clear();
        assert_eq!(
            locate(&cfg, &projects, &plain, &home).unwrap().1,
            Drift::Unchecked
        );
        // A directory: here.
        let dir = hit("proj:src", "code");
        assert_eq!(locate(&cfg, &projects, &dir, &home).unwrap().1, Drift::Same);
        // Not here.
        let gone = hit("proj:src/gone.rs", "code");
        assert_eq!(
            locate(&cfg, &projects, &gone, &home).unwrap().1,
            Drift::NotHere
        );
        // No [remote] roots: the path there, which isn't here.
        let none = Remote::default();
        let (p, d) = locate(&none, &projects, &h, &home).unwrap();
        assert_eq!(p, PathBuf::from("/srv/dev/proj/src/a.rs"));
        assert_eq!(d, Drift::NotHere);
        // A session or a memory note has no copy to look for.
        assert!(locate(&cfg, &projects, &hit("m", "memory"), &home).is_none());
        // git's own blob id for "fn a() {}\n" (git hash-object --stdin).
        assert_eq!(
            blob_id(&here.join("proj/src/a.rs")).unwrap(),
            "ca05282d78fc4edbdc73e5ec2ce1fe1e16725e42"
        );
        // A path out of the project in another host's answer: not looked for.
        let up = hit("proj:../../etc/passwd", "code");
        assert!(locate(&cfg, &projects, &up, &home).is_none());
        let abs = hit("proj:/etc/passwd", "code");
        assert!(locate(&cfg, &projects, &abs, &home).is_none());
        let mut bad = projects.clone();
        bad[0].rel = "../elsewhere".into();
        assert!(locate(&cfg, &bad, &h, &home).is_none());
        // A symlink isn't followed, and a file over the read limit isn't
        // read: here, not compared.
        std::os::unix::fs::symlink(here.join("proj/src/a.rs"), here.join("proj/src/link.rs"))
            .unwrap();
        let mut link = hit("proj:src/link.rs", "code");
        link.blob = blob_id(&here.join("proj/src/a.rs")).unwrap();
        assert_eq!(
            locate(&cfg, &projects, &link, &home).unwrap().1,
            Drift::Unchecked
        );
        let big = vec![b'a'; (crate::files::MAX_CONTENT + 1) as usize];
        std::fs::write(here.join("proj/src/big.bin"), &big).unwrap();
        let mut b = hit("proj:src/big.bin", "code");
        b.blob = git_blob(&big);
        assert_eq!(
            locate(&cfg, &projects, &b, &home).unwrap().1,
            Drift::Unchecked
        );
        // A key of another kind: not compared.
        let mut odd = hit("proj:src/a.rs", "code");
        odd.blob = "abc".into();
        assert_eq!(
            locate(&cfg, &projects, &odd, &home).unwrap().1,
            Drift::Unchecked
        );
        // A project under no root there, named here relative to home.
        let lone = Provenance {
            project: "lone".into(),
            path: "/srv/lone".into(),
            ..Default::default()
        };
        let mut c2 = cfg.clone();
        c2.projects.insert("lone".into(), "localdev/proj".into());
        assert_eq!(local_project(&c2, &lone, &home), Some(here.join("proj")));
    }

    #[test]
    fn cut_keeps_provenance() {
        let mut hits = Vec::new();
        for i in 0..50 {
            let mut h = hit(&format!("p:f{i}.rs"), "code");
            h.summary = "x".repeat(1000);
            hits.push(h);
        }
        let mut a = Answer {
            indexed: true,
            result: Some(result(hits, Some(0.9))),
            projects: vec![Provenance {
                project: "p".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let n = cut_to_fit(&mut a, 20_000);
        assert!(n > 0);
        assert!(serde_json::to_vec(&a).unwrap().len() <= 20_000);
        assert_eq!(a.projects.len(), 1);
        assert_eq!(a.cut, n);
    }

    #[test]
    fn cut_by_groups_in_step() {
        let mut flat = Vec::new();
        let mut code = Vec::new();
        for i in 0..10 {
            let mut h = hit(&format!("p:f{i}.rs"), "code");
            h.summary = "x".repeat(1000);
            flat.push(h.clone());
            code.push(h);
        }
        let mut memory = hit("m", "memory");
        memory.summary = "y".repeat(100);
        let mut r = result(flat, Some(0.9));
        r.groups = Some(vec![group("code", code), group("memory", vec![memory])]);
        let mut a = Answer {
            indexed: true,
            result: Some(r),
            ..Default::default()
        };
        let n = cut_to_fit(&mut a, 2_000);
        assert!(serde_json::to_vec(&a).unwrap().len() <= 2_000);
        let r = a.result.as_ref().unwrap();
        let gs = r.groups.as_ref().unwrap();
        // What went from the groups went from the flat list too.
        let shown: Vec<&str> = gs
            .iter()
            .flat_map(|g| g.hits.iter().map(|h| h.id.as_str()))
            .collect();
        assert!(
            r.hits.iter().all(|h| shown.contains(&h.id.as_str())),
            "{shown:?}"
        );
        assert_eq!(a.cut, n);
        assert_eq!(n, 11 - shown.len(), "cut counts what was shown");
        // A group cut to nothing says so.
        for g in gs.iter().filter(|g| g.hits.is_empty()) {
            assert_eq!(g.note.as_deref(), Some(CUT_NOTE));
        }
    }

    #[test]
    fn cut_fits_even_a_huge_header() {
        let mut a = Answer {
            indexed: true,
            result: Some(result(vec![hit("p:f.rs", "code")], Some(0.9))),
            projects: (0..500)
                .map(|i| Provenance {
                    project: format!("p{i}"),
                    path: "x".repeat(200),
                    ..Default::default()
                })
                .collect(),
            hint: Some("h".repeat(50_000)),
            miss: Some("no hits".into()),
            ..Default::default()
        };
        cut_to_fit(&mut a, 10_000);
        assert!(serde_json::to_vec(&a).unwrap().len() <= 10_000);
        assert!(a.indexed);
        assert_eq!(a.miss.as_deref(), Some("no hits"));
        assert_eq!(a.cut, 1);
    }

    #[test]
    fn view_ask_on_the_wire() {
        let v = serde_json::to_value(ViewAsk {
            ask: ASK_SHOW.into(),
            id: "a:x.rs".into(),
            ..Default::default()
        })
        .unwrap();
        assert!(v.get("query").is_none(), "{v}");
        assert!(is_view_ask(&v));
        let search = serde_json::to_value(Ask {
            query: "q".into(),
            ..Default::default()
        })
        .unwrap();
        assert!(!is_view_ask(&search));
        assert!(!is_view_ask(
            &serde_json::json!({"query": "q", "ask": "search"})
        ));
    }

    #[test]
    fn view_ask_clamped() {
        let tree = ViewAsk {
            ask: ASK_TREE.into(),
            depth: 50,
            budget: 0,
            ..Default::default()
        };
        let (c, cut) = tree.clamped();
        assert_eq!((c.depth, c.budget), (MAX_DEPTH, MAX_BUDGET));
        assert_eq!(cut.len(), 2, "{cut:?}");
        // The asker's defaults stand.
        let fine = ViewAsk {
            ask: ASK_TREE.into(),
            depth: 2,
            budget: 1500,
            ..Default::default()
        };
        assert_eq!(fine.clamped(), (fine.clone(), Vec::new()));
        // A show has no depth or budget to hold; its id is held.
        let show = ViewAsk {
            ask: ASK_SHOW.into(),
            id: "é".repeat(MAX_QUERY_CHARS + 1),
            ..Default::default()
        };
        let (c, cut) = show.clamped();
        assert_eq!(c.id.chars().count(), MAX_QUERY_CHARS);
        assert_eq!(cut.len(), 1, "{cut:?}");
    }

    fn brief(id: &str) -> crate::view::Brief {
        crate::view::Brief {
            id: id.into(),
            kind: "file".into(),
            file_kind: String::new(),
            name: id.into(),
            title: id.into(),
            summary: "s".repeat(200),
            freshness: "seed".into(),
            importance: 0.0,
            line: 0,
        }
    }

    fn edge(other: &str) -> crate::view::EdgeView {
        crate::view::EdgeView {
            relation: "depends on".into(),
            kind: "depends-on".into(),
            other: other.into(),
            weight: 1.0,
            origin: "code".into(),
            evidence: "e".repeat(200),
        }
    }

    fn shown(children: usize, edges: usize) -> ViewAnswer {
        let s = crate::view::Show {
            entity: model::Entity {
                id: "p:src".into(),
                kind: "dir".into(),
                ..Default::default()
            },
            resolved: crate::view::Resolved {
                id: "p:src".into(),
                alias_of: None,
                nearest_of: None,
            },
            freshness: "seed".into(),
            summary: None,
            breadcrumb: vec![brief("p")],
            children: (0..children)
                .map(|i| brief(&format!("p:src/f{i}.rs")))
                .collect(),
            children_total: children,
            symbols: Vec::new(),
            edges: [(
                "depends on".to_string(),
                (0..edges).map(|i| edge(&format!("p:g{i}.rs"))).collect(),
            )]
            .into(),
            labels: Vec::new(),
            dangling: Vec::new(),
        };
        ViewAnswer {
            ask: ASK_SHOW.into(),
            indexed: true,
            show: Some(s),
            projects: vec![Provenance {
                project: "p".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    /// What stays on the answering host goes from every list, counted.
    #[test]
    fn strip_view_drops_left_out() {
        let mut a = shown(3, 2);
        a.show
            .as_mut()
            .unwrap()
            .children
            .push(brief("session:c:s#pasted"));
        a.show.as_mut().unwrap().children_total += 1;
        a.show
            .as_mut()
            .unwrap()
            .edges
            .insert("touched".into(), vec![edge("session:c:s#pasted")]);
        let out: BTreeSet<String> = ["session:c:s#pasted".to_string()].into();
        assert!(view_ids(&a).contains(&"session:c:s#pasted".to_string()));
        assert_eq!(strip_view(&mut a, &out), 2);
        let s = a.show.as_ref().unwrap();
        assert_eq!((s.children.len(), s.children_total), (3, 3));
        assert!(!s.edges.contains_key("touched"), "{:?}", s.edges.keys());
        assert!(!view_ids(&a).contains(&"session:c:s#pasted".to_string()));

        let mut r = ViewAnswer {
            ask: ASK_RELATED.into(),
            related: Some(crate::view::Related {
                id: "p:a.rs".into(),
                groups: [
                    (
                        "touched by sessions".to_string(),
                        vec![(edge("session:c:s#pasted"), brief("session:c:s#pasted"))],
                    ),
                    (
                        "depends on".to_string(),
                        vec![(edge("p:b.rs"), brief("p:b.rs"))],
                    ),
                ]
                .into(),
            }),
            ..Default::default()
        };
        assert_eq!(
            strip_view(&mut r, &out),
            1,
            "one entry, however it names it"
        );
        let groups = &r.related.as_ref().unwrap().groups;
        assert_eq!(groups.keys().collect::<Vec<_>>(), vec!["depends on"]);

        let mut t = ViewAnswer {
            ask: ASK_TREE.into(),
            tree: Some(crate::view::Tree {
                root: "p".into(),
                lines: ["p:a.rs", "session:c:s#pasted"]
                    .iter()
                    .map(|id| crate::view::TreeLine {
                        depth: 1,
                        id: id.to_string(),
                        kind: "file".into(),
                        name: id.to_string(),
                        title: String::new(),
                        summary: String::new(),
                        children: 0,
                    })
                    .collect(),
                left_out: 0,
                base: 1,
            }),
            ..Default::default()
        };
        strip_view(&mut t, &out);
        assert_eq!(t.tree.as_ref().unwrap().lines.len(), 1);

        // A pasted id's form goes whatever `out` holds (an edge to one whose
        // row is gone); a dotted name that only looks alike stays.
        assert!(is_pasted_id("session:c:gone#pasted"));
        assert!(!is_pasted_id("p:docs/pasted.md"));
        let mut a = shown(1, 1);
        a.show.as_mut().unwrap().edges.insert(
            "touched".into(),
            vec![edge("session:c:gone#pasted"), edge("p:docs/pasted.md")],
        );
        assert_eq!(strip_view(&mut a, &BTreeSet::new()), 1);
        let touched = &a.show.as_ref().unwrap().edges["touched"];
        assert_eq!(touched.len(), 1);
        assert_eq!(touched[0].other, "p:docs/pasted.md");
    }

    fn related(groups: usize, per: usize) -> ViewAnswer {
        ViewAnswer {
            ask: ASK_RELATED.into(),
            related: Some(crate::view::Related {
                id: "p:hub.rs".into(),
                groups: (0..groups)
                    .map(|g| {
                        let v = (0..per)
                            .map(|i| {
                                let id = format!("p:g{g}/f{i}.rs");
                                (edge(&id), brief(&id))
                            })
                            .collect();
                        (format!("kind {g}"), v)
                    })
                    .collect(),
            }),
            ..Default::default()
        }
    }

    /// A hub entity: thousands of edges are held to MAX_ITEMS a list, the
    /// heaviest kept, before anything is measured; then cut to fit, once
    /// measured a round (a cut that measured the whole answer each entry
    /// would serialize megabytes thousands of times).
    #[test]
    fn cap_then_cut_a_hub() {
        let mut a = shown(25, 20_000);
        let capped = cap_view(&mut a, MAX_ITEMS);
        assert_eq!(capped, 20_000 - MAX_ITEMS);
        let s = a.show.as_ref().unwrap();
        assert_eq!(s.edges["depends on"].len(), MAX_ITEMS);
        assert_eq!(s.edges["depends on"][0].other, "p:g0.rs", "the first kept");
        let n = cut_view_to_fit(&mut a, 20_000);
        assert!(n > 0 && serde_json::to_vec(&a).unwrap().len() <= 20_000);

        // Uncapped, the cut still fits it, in a few rounds of measuring.
        let mut big = shown(25, 20_000);
        cut_view_to_fit(&mut big, 20_000);
        assert!(serde_json::to_vec(&big).unwrap().len() <= 20_000);

        // Related: each kind held, then the longest kind cut first.
        let mut r = related(3, 1_000);
        assert_eq!(cap_view(&mut r, MAX_ITEMS), 3 * (1_000 - MAX_ITEMS));
        let n = cut_view_to_fit(&mut r, 30_000);
        assert!(n > 0);
        assert!(serde_json::to_vec(&r).unwrap().len() <= 30_000);
        assert_eq!(r.cut, n);
        let lens: Vec<usize> = r
            .related
            .as_ref()
            .unwrap()
            .groups
            .values()
            .map(Vec::len)
            .collect();
        let (lo, hi) = (lens.iter().min().unwrap(), lens.iter().max().unwrap());
        assert!(hi - lo <= 1, "cut evenly, longest first: {lens:?}");
        // Cut to nothing: the groups go, and it stops.
        let mut r = related(2, 5);
        cut_view_to_fit(&mut r, 10);
        assert!(r.related.as_ref().unwrap().groups.is_empty());
        assert_eq!(r.cut, 10);
    }

    /// A view too big for the bus loses its longest lists' last entries
    /// first, counted; a tree's lines count as left out; the provenance
    /// stays while anything else can go.
    #[test]
    fn cut_view_fits() {
        let mut a = shown(25, 300);
        let n = cut_view_to_fit(&mut a, 20_000);
        assert!(n > 0);
        assert!(serde_json::to_vec(&a).unwrap().len() <= 20_000);
        assert_eq!(a.cut, n);
        assert_eq!(a.projects.len(), 1);
        let s = a.show.as_ref().unwrap();
        assert!(s.edges["depends on"].len() < 300);
        assert_eq!(s.children_total, 25, "still counts every child");

        let mut t = ViewAnswer {
            ask: ASK_TREE.into(),
            tree: Some(crate::view::Tree {
                root: String::new(),
                lines: (0..400)
                    .map(|i| crate::view::TreeLine {
                        depth: 0,
                        id: format!("p{i}"),
                        kind: "project".into(),
                        name: format!("p{i}"),
                        title: String::new(),
                        summary: "w".repeat(100),
                        children: 0,
                    })
                    .collect(),
                left_out: 3,
                base: 0,
            }),
            ..Default::default()
        };
        let n = cut_view_to_fit(&mut t, 10_000);
        assert!(serde_json::to_vec(&t).unwrap().len() <= 10_000);
        let tree = t.tree.as_ref().unwrap();
        assert_eq!(tree.left_out, 3 + n);
        assert_eq!(tree.lines.len(), 400 - n);
    }

    #[test]
    fn ask_clamped() {
        let ask = Ask {
            query: "a | b | c".into(),
            queries: (0..10).map(|i| format!("q{i}")).collect(),
            limit: 10_000,
            ..Default::default()
        };
        let (c, cut) = ask.clamped();
        assert_eq!(c.limit, MAX_LIMIT);
        let (_, parts) = crate::pg::serve::split_query(&c.query, &c.queries);
        assert_eq!(parts, vec!["a", "b", "c", "q0", "q1", "q2", "q3", "q4"]);
        assert_eq!(cut.len(), 2, "{cut:?}");
        // A --query entry full of " | " is one part, and stays one once a
        // clamp fires: never split into hundreds by the search.
        let piped = Ask {
            queries: vec!["w | ".repeat(500)],
            limit: MAX_LIMIT + 1,
            ..Default::default()
        };
        let (c, cut) = piped.clamped();
        assert!(!cut.is_empty());
        let (_, parts) = crate::pg::serve::split_query(&c.query, &c.queries);
        assert!(parts.len() <= MAX_PARTS, "{} parts", parts.len());
        assert_eq!(
            remote_corpora("pasted,pasted").1,
            vec!["pasted".to_string()]
        );
        let long = Ask {
            query: "w ".repeat(3000),
            ..Default::default()
        };
        let (c, cut) = long.clamped();
        assert!(c.query.chars().count() <= MAX_QUERY_CHARS);
        assert_eq!(cut.len(), 1, "{cut:?}");
        let fine = Ask {
            query: "held messages".into(),
            limit: 10,
            ..Default::default()
        };
        assert_eq!(fine.clamped(), (fine.clone(), Vec::new()));
    }
}
