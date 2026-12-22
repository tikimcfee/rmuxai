//! Roots and projects: what the index covers (docs/INDEX.md, "What gets
//! indexed"). Opt-in: a root is added by a person; every directory directly
//! under it is a project, a repo or not; a deeper one is added with
//! `project add`.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

use crate::db::{Index, now};

pub const DEPTHS: &[&str] = &["full", "files", "shallow"];

pub fn check_depth(d: &str) -> Result<()> {
    if !DEPTHS.contains(&d) {
        bail!("{d:?} isn't a depth: use full, files or shallow");
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
pub struct Root {
    pub id: String,
    pub path: String,
    pub depth: String,
    pub added_at: String,
    pub projects: i64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Project {
    pub name: String,
    pub path: String,
    pub root: String,
    pub explicit: bool,
    pub depth: String,
    pub is_git: bool,
    pub root_commit: String,
    pub remote: String,
    pub last_commit: String,
    pub last_crawled_at: String,
    pub cochange_commit: String,
    pub cochange_at: String,
    /// The depth its last crawl used ("" before the first): a change means
    /// every file is read again.
    pub crawled_depth: String,
}

const PROJECT_COLS: &str = "name, path, root, explicit, depth, is_git, root_commit, remote, last_commit, last_crawled_at, cochange_commit, cochange_at, crawled_depth";

fn project_row(r: &rusqlite::Row) -> rusqlite::Result<Project> {
    Ok(Project {
        name: r.get(0)?,
        path: r.get(1)?,
        root: r.get(2)?,
        explicit: r.get::<_, i64>(3)? != 0,
        depth: r.get(4)?,
        is_git: r.get::<_, i64>(5)? != 0,
        root_commit: r.get(6)?,
        remote: r.get(7)?,
        last_commit: r.get(8)?,
        last_crawled_at: r.get(9)?,
        cochange_commit: r.get(10)?,
        cochange_at: r.get(11)?,
        crawled_depth: r.get(12)?,
    })
}

/// A directory, canonical, which must exist.
pub fn canonical_dir(dir: &Path) -> Result<PathBuf> {
    let p = std::fs::canonicalize(dir).with_context(|| format!("{}", dir.display()))?;
    if !p.is_dir() {
        bail!("{} isn't a directory", p.display());
    }
    Ok(p)
}

fn s(p: &Path) -> String {
    p.to_string_lossy().into_owned()
}

/// Adds a root; returns it. Refuses one already added, or one inside or
/// around another root.
pub fn add_root(ix: &Index, dir: &Path, depth: &str) -> Result<Root> {
    check_depth(depth)?;
    let p = canonical_dir(dir)?;
    let path = s(&p);
    for r in list_roots(&ix.conn)? {
        if r.path == path {
            bail!("{path} is already a root ({})", r.id);
        }
        if path.starts_with(&format!("{}/", r.path)) || r.path.starts_with(&format!("{path}/")) {
            bail!(
                "{path} overlaps root {} ({}): remove that one first (agent index root remove {})",
                r.id,
                r.path,
                r.path
            );
        }
    }
    let base = p
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "root".into());
    let mut id = format!("@{base}");
    let mut n = 2;
    while ix
        .conn
        .query_row("SELECT 1 FROM roots WHERE id = ?", params![id], |_| Ok(()))
        .optional()?
        .is_some()
    {
        id = format!("@{base}-{n}");
        n += 1;
    }
    ix.conn.execute(
        "INSERT INTO roots (id, path, depth, added_at) VALUES (?, ?, ?, ?)",
        params![id, path, depth, now()],
    )?;
    ix.conn.execute(
        "INSERT OR REPLACE INTO entities (id, kind, name, path, title, crawled_at) VALUES (?, 'root', ?, ?, ?, ?)",
        params![id, base, path, base, now()],
    )?;
    Ok(Root {
        id,
        path,
        depth: depth.to_string(),
        added_at: now(),
        projects: 0,
    })
}

pub fn list_roots(conn: &Connection) -> Result<Vec<Root>> {
    let mut st = conn.prepare(
        "SELECT r.id, r.path, r.depth, r.added_at, (SELECT count(*) FROM projects p WHERE p.root = r.id)
         FROM roots r ORDER BY r.path",
    )?;
    let rows = st.query_map([], |r| {
        Ok(Root {
            id: r.get(0)?,
            path: r.get(1)?,
            depth: r.get(2)?,
            added_at: r.get(3)?,
            projects: r.get(4)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Removes a root (by path or id) and every project it found (not those added
/// with project add); returns the root and the projects removed.
pub fn remove_root(ix: &Index, which: &str) -> Result<(Root, Vec<String>)> {
    let roots = list_roots(&ix.conn)?;
    let canon = std::fs::canonicalize(which).ok().map(|p| s(&p));
    let Some(r) = roots
        .into_iter()
        .find(|r| r.id == which || r.path == which || Some(&r.path) == canon.as_ref())
    else {
        bail!("no root {which}: agent index root list shows them");
    };
    let names: Vec<String> = {
        let mut st = ix
            .conn
            .prepare("SELECT name FROM projects WHERE root = ? AND explicit = 0")?;
        st.query_map(params![r.id], |x| x.get(0))?
            .collect::<rusqlite::Result<_>>()?
    };
    let tx = ix.conn.unchecked_transaction()?;
    for n in &names {
        delete_project(&tx, n)?;
    }
    tx.execute(
        "UPDATE projects SET root = '' WHERE root = ?",
        params![r.id],
    )?;
    tx.execute("DELETE FROM roots WHERE id = ?", params![r.id])?;
    tx.execute("DELETE FROM entities WHERE id = ?", params![r.id])?;
    crate::crawl::delete_search(&tx, &r.id)?;
    tx.execute("DELETE FROM embed_queue WHERE entity_id = ?", params![r.id])?;
    tx.execute("DELETE FROM vectors WHERE entity_id = ?", params![r.id])?;
    tx.commit()?;
    Ok((r, names))
}

/// Deletes a project and everything of it the crawl made. Summaries, model
/// and person edges and labels stay: they are keyed by content, and come back
/// if the project does.
pub fn delete_project(conn: &Connection, name: &str) -> Result<()> {
    // An id of the project: the project itself, or one starting "name:". (Not
    // LIKE: `_` in a name would match any character.)
    let prefix = format!("{name}:");
    let of = |col: &str| format!("({col} = ?1 OR substr({col}, 1, length(?2)) = ?2)");
    // The contentless FTS tables, by the rowids their maps hold.
    for (fts, map) in [
        ("search_full", "search_full_ids"),
        ("search", "search_rowid"),
        ("search_tri", "search_rowid"),
    ] {
        conn.execute(
            &format!(
                "DELETE FROM {fts} WHERE rowid IN (SELECT rid FROM {map} WHERE {})",
                of("id")
            ),
            params![name, prefix],
        )?;
    }
    for (table, col, extra) in [
        ("search_full_ids", "id", ""),
        ("search_rowid", "id", ""),
        ("refs", "doc", ""),
        ("dangling", "doc", ""),
        ("labels", "entity", " AND origin = 'code'"),
        ("embed_queue", "entity_id", ""),
        ("vectors", "entity_id", ""),
    ] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE {}{extra}", of(col)),
            params![name, prefix],
        )?;
    }
    conn.execute("DELETE FROM manifests WHERE project = ?", params![name])?;
    conn.execute(
        &format!(
            "DELETE FROM edges WHERE origin = 'code' AND ({} OR {})",
            of("source"),
            of("target")
        ),
        params![name, prefix],
    )?;
    conn.execute("DELETE FROM entities WHERE project = ?", params![name])?;
    conn.execute("DELETE FROM projects WHERE name = ?", params![name])?;
    Ok(())
}

pub fn list_projects(conn: &Connection) -> Result<Vec<Project>> {
    let mut st = conn.prepare(&format!(
        "SELECT {PROJECT_COLS} FROM projects ORDER BY name"
    ))?;
    let rows = st.query_map([], project_row)?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub fn get_project(conn: &Connection, name: &str) -> Result<Option<Project>> {
    Ok(conn
        .query_row(
            &format!("SELECT {PROJECT_COLS} FROM projects WHERE name = ?"),
            params![name],
            project_row,
        )
        .optional()?)
}

/// What project add did.
#[derive(Debug, Clone, Serialize)]
pub struct ProjectAdded {
    pub name: String,
    pub path: String,
    pub depth: String,
    /// "added", "updated" (depth changed), "unchanged", "renamed from OLD".
    pub outcome: String,
}

/// The tables (and columns) holding entity ids that outlive a project's crawl
/// rows: what [`delete_project`] keeps, and a rename moves.
const KEPT_IDS: [(&str, &str); 6] = [
    ("labels", "entity"),
    ("edges", "source"),
    ("edges", "target"),
    ("summaries", "entity"),
    ("aliases", "old_id"),
    ("aliases", "new_id"),
];

/// Renames project `p` to `name` (and sets its depth): its crawl rows go, as
/// [`delete_project`] drops them, and the next crawl makes them again under the
/// new name. What outlives the crawl rows (summaries, labels, edges, aliases)
/// moves to the new ids, so the summaries and a person's labels follow, and
/// the old name is left with nothing a project taking it later would inherit.
/// Rows a gone project left under the new name are dropped first: the name
/// means this directory now. A name another project holds is refused.
fn rename_project(ix: &Index, p: &Project, name: &str, depth: &str) -> Result<ProjectAdded> {
    check_project_name(name)?;
    // IMMEDIATE: the write lock first (waiting out the watcher's busy
    // timeout), so the checks below hold until the commit.
    let tx =
        rusqlite::Transaction::new_unchecked(&ix.conn, rusqlite::TransactionBehavior::Immediate)?;
    match get_project_by_path(&tx, &p.path)? {
        Some(now) if now.name == p.name => {}
        _ => bail!(
            "{} is no longer project {}: something changed it meanwhile; try again",
            p.path,
            p.name
        ),
    }
    if let Some(other) = get_project(&tx, name)? {
        bail!(
            "project name {name} is taken by {}: rename that one first, or pick another",
            other.path
        );
    }
    delete_project(&tx, &p.name)?;
    // An id of a project: the project itself, or one starting "name:" (not
    // LIKE: `_` in a name would match any character).
    let of = |col: &str| format!("({col} = ?1 OR substr({col}, 1, length(?2)) = ?2)");
    let (new, new_prefix) = (name, format!("{name}:"));
    for (table, col) in KEPT_IDS {
        tx.execute(
            &format!("DELETE FROM {table} WHERE {}", of(col)),
            params![new, new_prefix],
        )?;
    }
    // Each old id becomes the same id under the new name.
    let (old, old_prefix) = (p.name.as_str(), format!("{}:", p.name));
    for (table, col) in KEPT_IDS {
        tx.execute(
            &format!(
                "UPDATE OR REPLACE {table} SET {col} = ?3 || substr({col}, length(?1) + 1) WHERE {}",
                of(col)
            ),
            params![old, old_prefix, name],
        )?;
    }
    let depth = if depth.is_empty() {
        p.depth.as_str()
    } else {
        depth
    };
    tx.execute(
        "INSERT INTO projects (name, path, root, explicit, depth) VALUES (?, ?, ?, 1, ?)",
        params![name, p.path, p.root, depth],
    )?;
    tx.commit()?;
    Ok(ProjectAdded {
        name: name.into(),
        path: p.path.clone(),
        depth: depth.into(),
        outcome: format!("renamed from {}", p.name),
    })
}

/// Adds a directory as a project of its own, changes an existing project's
/// depth, or (given a new `name`) renames it. `name` defaults to the
/// directory's name; a name another project holds is refused. An empty
/// `depth` keeps an existing project's own, and is full for a new one.
pub fn add_project(ix: &Index, dir: &Path, depth: &str, name: &str) -> Result<ProjectAdded> {
    if !depth.is_empty() {
        check_depth(depth)?;
    }
    let p = canonical_dir(dir)?;
    let path = s(&p);
    if let Some(wt) = agent_source::worktree_of(&p)
        .with_context(|| format!("asking git whether {path} is a worktree"))?
    {
        bail!(
            "{path} is a git worktree of {}: a worktree isn't a project of its own; add the main repo",
            wt.display()
        );
    }
    if let Some(existing) = list_projects(&ix.conn)?
        .into_iter()
        .find(|x| x.path == path)
    {
        if !name.is_empty() && name != existing.name {
            return rename_project(ix, &existing, name, depth);
        }
        let depth = if depth.is_empty() {
            existing.depth.as_str()
        } else {
            depth
        };
        let outcome = if existing.depth == depth && existing.explicit {
            "unchanged"
        } else {
            "updated"
        };
        ix.conn.execute(
            "UPDATE projects SET depth = ?, explicit = 1 WHERE name = ?",
            params![depth, existing.name],
        )?;
        return Ok(ProjectAdded {
            name: existing.name,
            path,
            depth: depth.into(),
            outcome: outcome.into(),
        });
    }
    let name = if name.is_empty() {
        p.file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default()
    } else {
        name.to_string()
    };
    check_project_name(&name)?;
    let depth = if depth.is_empty() { "full" } else { depth };
    if let Some(other) = get_project(&ix.conn, &name)? {
        bail!(
            "project name {name} is taken by {}: give this one another with --name",
            other.path
        );
    }
    let root = list_roots(&ix.conn)?
        .into_iter()
        .find(|r| path.starts_with(&format!("{}/", r.path)))
        .map(|r| r.id)
        .unwrap_or_default();
    ix.conn.execute(
        "INSERT INTO projects (name, path, root, explicit, depth) VALUES (?, ?, ?, 1, ?)",
        params![name, path, root, depth],
    )?;
    Ok(ProjectAdded {
        name,
        path,
        depth: depth.into(),
        outcome: "added".into(),
    })
}

/// Validates a hub-local (un-namespaced) project name: strictly `/`-free so
/// remote `<origin_host>/<project>` names can never collide with hub-local names.
pub fn check_project_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.starts_with('@')
        || name.starts_with('.')
        || name.contains([':', '#', '/', ' '])
        || name == "concept"
    {
        bail!("{name:?} can't name a project: no ':', '#', '/', spaces, or a leading '@' or '.'");
    }
    Ok(())
}

/// Validates a namespaced remote project name `<origin_host>/<project>`.
pub fn check_namespaced_project_name(name: &str) -> Result<()> {
    let Some((host, proj)) = name.split_once('/') else {
        bail!("{name:?} isn't a remote project name: expected <origin_host>/<project>");
    };
    if host.is_empty()
        || host.starts_with('@')
        || host.starts_with('.')
        || host.contains([':', '#', '/', ' '])
    {
        bail!("{name:?} has an invalid origin_host in <origin_host>/<project>");
    }
    check_project_name(proj)?;
    Ok(())
}

/// What syncing roots with disk found.
#[derive(Debug, Default, Clone, Serialize)]
pub struct Sync {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    /// Directories not made projects, and why.
    pub skipped: Vec<Skip>,
}

/// A directory a root's sync didn't make a project, and why. The last
/// sync's are kept (table `skipped_dirs`), so `agent index root list` can
/// say what the index can't see.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Skip {
    pub path: String,
    /// `worktree` (its main repo is the project), `name` (no usable name:
    /// taken, or not a name), `unreadable` or `git` (git couldn't say; the
    /// next sync asks again).
    pub kind: String,
    pub why: String,
}

impl std::fmt::Display for Skip {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path, self.why)
    }
}

impl Sync {
    /// Records a skip; a path already skipped keeps its first reason (a
    /// broken repo fails both the worktree and the repo question).
    fn skip(&mut self, path: &str, kind: &str, why: String) {
        if self.skipped.iter().any(|k| k.path == path) {
            return;
        }
        self.skipped.push(Skip {
            path: path.into(),
            kind: kind.into(),
            why,
        });
    }
}

/// The ledger's projects (their name, path and whether each is git: what a
/// search's notes need), read without writing it: opened read-only, with no
/// schema step, so it waits on no crawl's write and changes no older agent's
/// file (every schema has these columns). A busy ledger is waited on briefly.
pub fn read_projects(ledger: &Path) -> Result<Vec<Project>> {
    let conn = Connection::open_with_flags(
        ledger,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .with_context(|| format!("opening {} to read", ledger.display()))?;
    conn.busy_timeout(std::time::Duration::from_millis(500))?;
    let mut st = conn.prepare("SELECT name, path, is_git FROM projects ORDER BY name")?;
    let rows = st.query_map([], |r| {
        Ok(Project {
            name: r.get(0)?,
            path: r.get(1)?,
            is_git: r.get::<_, i64>(2)? != 0,
            ..Default::default()
        })
    })?;
    rows.collect::<rusqlite::Result<_>>()
        .with_context(|| format!("reading the projects in {}", ledger.display()))
}

/// The directories the last root sync skipped (see [`Skip`]), by path.
pub fn skipped_dirs(conn: &Connection) -> Result<Vec<Skip>> {
    let mut st = conn.prepare("SELECT path, kind, why FROM skipped_dirs ORDER BY path")?;
    let rows = st.query_map([], |r| {
        Ok(Skip {
            path: r.get(0)?,
            kind: r.get(1)?,
            why: r.get(2)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn dir_name(p: &Path) -> String {
    p.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Records a directory a root found as a project, unless it is one already,
/// a worktree, or its name can't be used. A name taken by another project is
/// tried as `<container>-<name>` when it sits in a container.
#[allow(clippy::too_many_arguments)]
fn add_found(
    conn: &Connection,
    out: &mut Sync,
    projects: &[Project],
    root: &str,
    dir: &Path,
    name: &str,
    container: &str,
    depth: &str,
) -> Result<()> {
    let path = s(dir);
    if projects.iter().any(|p| p.path == path) || get_project_by_path(conn, &path)?.is_some() {
        return Ok(());
    }
    match agent_source::worktree_of(dir) {
        Ok(None) => {}
        Ok(Some(wt)) => {
            out.skip(
                &path,
                "worktree",
                format!(
                    "a git worktree of {}, not a project of its own",
                    wt.display()
                ),
            );
            return Ok(());
        }
        // Not added this time: the next sync asks again.
        Err(e) => {
            out.skip(
                &path,
                "git",
                format!("git couldn't say whether it is a worktree ({e:#}); tried again next sync"),
            );
            return Ok(());
        }
    }
    let mut name = name.to_string();
    if get_project(conn, &name)?.is_some() && !container.is_empty() {
        name = format!("{container}-{name}");
    }
    if check_project_name(&name).is_err() {
        out.skip(&path, "name", format!("{name:?} can't name a project"));
        return Ok(());
    }
    if let Some(other) = get_project(conn, &name)? {
        out.skip(
            &path,
            "name",
            format!(
                "the name {name} is taken by {} (agent index project add {path} --name OTHER, or rename that one)",
                other.path
            ),
        );
        return Ok(());
    }
    conn.execute(
        "INSERT INTO projects (name, path, root, explicit, depth) VALUES (?, ?, ?, 0, ?)",
        params![name, path, root, depth],
    )?;
    out.added.push(name);
    Ok(())
}

fn get_project_by_path(conn: &Connection, path: &str) -> Result<Option<Project>> {
    Ok(conn
        .query_row(
            &format!("SELECT {PROJECT_COLS} FROM projects WHERE path = ?"),
            params![path],
            project_row,
        )
        .optional()?)
}

/// Makes every directory directly under each root a project (new ones at the
/// root's depth, or shallow when named as kept out of the way), and each git
/// repo directly inside a plain one; drops found projects whose directory is
/// gone.
pub fn sync_roots(conn: &Connection) -> Result<Sync> {
    let mut out = Sync::default();
    let roots = list_roots(conn)?;
    let projects = list_projects(conn)?;
    for r in &roots {
        let Ok(rd) = std::fs::read_dir(&r.path) else {
            out.skip(&r.path, "unreadable", "can't read it".into());
            continue;
        };
        let mut children: Vec<PathBuf> = rd
            .flatten()
            .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
            .map(|e| e.path())
            .collect();
        children.sort();
        for c in children {
            let name = dir_name(&c);
            if name.starts_with('.') || crate::files::skipped(name.as_str()) {
                continue;
            }
            // A directory kept out of the way (`_public`, `archive`, `old`)
            // starts shallow: often a shelf of clones or old copies, many
            // times the size of the live work. project add deepens it.
            let depth = if crate::files::is_out_of_the_way(&name) {
                "shallow"
            } else {
                r.depth.as_str()
            };
            add_found(conn, &mut out, &projects, &r.id, &c, &name, "", depth)?;
            // A plain directory holding repos (a shelf of clones): each repo
            // directly in it is a project of its own, at the container's depth
            // (at least shallow), left out of the container's own crawl. A
            // project's depth may since have been changed by project add.
            match agent_source::is_toplevel(&c) {
                Ok(false) => {}
                Ok(true) => continue,
                // Not looked into this time: the next sync asks again.
                Err(e) => {
                    out.skip(
                        &s(&c),
                        "git",
                        format!("git couldn't say whether it is a repo ({e:#}); the repos inside it are looked for next sync"),
                    );
                    continue;
                }
            }
            // By path: a container renamed by project add keeps its depth.
            let container_depth = get_project_by_path(conn, &s(&c))?
                .map(|p| p.depth)
                .unwrap_or_else(|| depth.to_string());
            let Ok(rd) = std::fs::read_dir(&c) else {
                continue;
            };
            let mut inner: Vec<PathBuf> = rd
                .flatten()
                .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
                .map(|e| e.path())
                .filter(|p| p.join(".git").exists())
                .collect();
            inner.sort();
            for n in inner {
                let nname = dir_name(&n);
                if nname.starts_with('.') {
                    continue;
                }
                match agent_source::is_toplevel(&n) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(e) => {
                        out.skip(
                            &s(&n),
                            "git",
                            format!("git couldn't say whether it is a repo ({e:#}); tried again next sync"),
                        );
                        continue;
                    }
                }
                add_found(
                    conn,
                    &mut out,
                    &projects,
                    &r.id,
                    &n,
                    &nname,
                    &name,
                    &container_depth,
                )?;
            }
        }
    }
    for p in list_projects(conn)? {
        if !Path::new(&p.path).is_dir() {
            delete_project(conn, &p.name)?;
            out.removed.push(p.name);
        }
    }
    // What this sync skipped replaces the last one's.
    conn.execute("DELETE FROM skipped_dirs", [])?;
    for k in &out.skipped {
        conn.execute(
            "INSERT OR REPLACE INTO skipped_dirs (path, kind, why) VALUES (?, ?, ?)",
            params![k.path, k.kind, k.why],
        )?;
    }
    Ok(out)
}
