//! Searching across hosts (docs/INDEX-V2.md, "Across hosts"): what a host
//! with an index answers another host over the bus's `index` op, and how
//! the asking host reads that answer: which index it came from and what
//! that index holds of each project, and for each hit, the copy here and
//! whether it matches the one indexed.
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
/// a copy to look for here. The others (sessions, memory, friction) are the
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
    /// lists let a host call only as itself), or, from an older agent on the
    /// legacy key, the claimed one marked `(host not verified)`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub host: String,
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
fn all_hits(r: &SearchResult) -> impl Iterator<Item = &Hit> {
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
    let mut blobs: HashMap<String, String> = HashMap::new();
    if !files.is_empty() {
        // Only a key that hashes the content: not one made from a file's
        // size and time (too big to read, unreadable, a shallow project's).
        for row in pg.query(
            "SELECT e.id, e.content_key FROM entities e JOIN projects p ON p.name = e.project \
             WHERE e.id = ANY($1) AND e.kind = 'file' AND e.no_content = '' \
             AND p.crawled_depth <> 'shallow'",
            &[&files],
        )? {
            blobs.insert(row.get(0), row.get(1));
        }
    }
    for h in hits_mut(r) {
        if let Some(b) = blobs.get(model::file_of(&h.id)) {
            h.blob = b.clone();
        }
    }
    let names: Vec<String> = projects.into_iter().collect();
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
        "SELECT name, path, root, is_git, crawled_commit, crawled_at FROM projects \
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
        let (branch, head) = match is_git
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
        };
        out.push(Provenance {
            project: row.get(0),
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
    let p = projects.iter().find(|p| p.project == h.project)?;
    let dir = local_project(cfg, p, home)?;
    let file = model::file_of(&h.id);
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
        Ok(_) if h.blob.is_empty() => Drift::Unchecked,
        Ok(_) => match same_content(&here, &h.blob) {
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
