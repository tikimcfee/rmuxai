//! What the next dream reviews (docs/DREAMING.md, "Gather"). The rules are
//! here and deterministic; what they read (sessions, friction, handoff docs,
//! memory directories, git history) comes through [`Sources`], which the CLI
//! implements over the host and tests implement over fixed lists.
//!
//! The rules:
//!
//! - Dreaming is opt-in by directory ([`Cursor::scope`]): only sessions
//!   run in a scoped directory, or below one, count, and the memory, commits
//!   and handoff docs that go with them. An empty scope gathers nothing. A
//!   project dream's cursor holds its one project; the global dream's, the
//!   whole scope.
//! - Friction is the global dream's ([`gather_global`]): the box is the
//!   host's whatever the scope, and is triaged once.
//! - Nothing last written before the floor counts ([`Cursor::floor`]): the
//!   first dream looks back [`DUE_AFTER`], and later dreams keep its floor.
//! - A session counts, running or not, unless a person untracked it, a
//!   dream agent ran it, or it is a subagent's (it is read with the session
//!   that started it). A standing lead holds one session open for days, so
//!   a running session is read too, and one a dream already read comes back
//!   with a read command for what it added since (`agent logs --since`). At
//!   most [`MAX_SESSIONS`] are taken, oldest first; the rest wait.
//! - An item is new unless a committed dream reviewed it at the fingerprint
//!   it has now: a session written to again, a friction entry voted on, a
//!   handoff doc edited comes back.
//! - Memory directories: each scoped project's own, and those that go with
//!   the sessions taken, changed or not: they are where what the dream
//!   learns is written. Only a changed one counts as new.
//! - Commits in the scoped projects' repos, and in the repos the taken
//!   sessions ran in, since the last committed dream (or the floor, before
//!   any), whether or not a session ended.
//! - The projects' agent-facing docs ([`DocIn`]): new when changed, or when
//!   their repo has moved [`DOC_BEHIND_STEP`] more commits past them.
//! - Handoff docs an agent's state names: in scope, or anywhere when the
//!   agent works in scope.
//! - Nothing new makes the dream quiet, unless the last committed dream is
//!   [`DUE_AFTER`] old (or there has been none): then it runs anyway over the
//!   memory directories of every project with a finished session.
//!
//! The global dream ([`gather_global`]) takes the project dreams committed
//! since the last committed global dream, every scoped project's memory and
//! the machine memory (new only if changed since a global dream reviewed
//! them), the host's friction (open and accepted entries, and a closed one
//! that changed since a dream reviewed it), the scope roots' own sessions
//! and memory (the machine's project: a root such as ~/dev is where
//! machine-wide leads work), the handoff docs and changed agent-facing docs,
//! and, for its evidence, the transcripts of every scoped project's
//! sessions in its window. It is quiet with none of those new, until the
//! last committed global dream is [`DUE_AFTER`] old.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;

use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

/// The most sessions one dream takes.
pub const MAX_SESSIONS: usize = 200;

/// How old the last committed dream may get before a dream runs with nothing
/// new.
pub const DUE_AFTER: TimeDelta = TimeDelta::days(7);

pub const KIND_SESSION: &str = "session";
pub const KIND_FRICTION: &str = "friction";
pub const KIND_HANDOFF: &str = "handoff";
/// A project's agent-facing doc (AGENTS.md, CLAUDE.md, a handoff or lane
/// doc): key its path.
pub const KIND_DOC: &str = "doc";
pub const KIND_MEMORY: &str = "memory";
pub const KIND_COMMIT: &str = "commit";
/// A committed project dream, as the global dream reviews it: key its id.
pub const KIND_DREAM: &str = "dream";

/// The kinds in the order a digest lists them.
pub const KINDS: &[&str] = &[
    KIND_DREAM,
    KIND_SESSION,
    KIND_FRICTION,
    KIND_HANDOFF,
    KIND_DOC,
    KIND_MEMORY,
    KIND_COMMIT,
];

/// How many commits a doc's repo may move on past the doc's own last commit
/// before the doc comes back to a dream unchanged: a doc that stays still
/// while its repo moves is likely to say what is no longer so.
pub const DOC_BEHIND_STEP: usize = 20;

/// A session as discovery sees it.
#[derive(Clone, Debug, Default)]
pub struct SessionIn {
    pub harness: String,
    pub session_id: String,
    /// The transcript; "" when it isn't on disk.
    pub path: String,
    pub size: i64,
    pub mtime: Option<DateTime<Utc>>,
    pub cwd: String,
    /// The main checkout of the git repo cwd is in, when cwd is one of its
    /// worktrees (or the checkout itself); "" when it can't be told (cwd
    /// gone, or not in a repo). A session in a worktree of a scoped repo is
    /// in scope, and its memory is the main checkout's.
    pub root: String,
    pub project: String,
    pub title: String,
    /// The workgroup agent that owns it, "" for none.
    pub agent: String,
    /// Set on a subagent's session.
    pub parent_session: String,
    /// A CLI holds it open now (or might: its state can't be told).
    pub running: bool,
    pub untracked: bool,
}

impl SessionIn {
    pub fn key(&self) -> String {
        format!("{}:{}", self.harness, self.session_id)
    }
}

/// A friction report in the hub task store.
#[derive(Clone, Debug, Default)]
pub struct FrictionIn {
    /// Canonical item id (e.g. `"hub-t301"`).
    pub id: String,
    /// Printed hint form (short `"t301"` on the store's own host, else full id).
    pub display_id: String,
    /// Unique dream cursor/citation key (same as `id` in schema v3).
    pub uid: String,
    pub status: String,
    pub kind: String,
    pub summary: String,
    /// As stored, for the fingerprint.
    pub updated_at: String,
    pub votes: i64,
}

impl FrictionIn {
    /// Short form on the store's own host, falling back to `id` then `uid`.
    pub fn display(&self) -> &str {
        let d = self.display_id.trim();
        if !d.is_empty() {
            d
        } else if !self.id.trim().is_empty() {
            self.id.trim()
        } else {
            self.uid.trim()
        }
    }

    pub fn fingerprint(&self) -> String {
        format!("{}+{}", self.updated_at, self.votes)
    }
}

/// A handoff doc an agent's `handoff` state key names.
#[derive(Clone, Debug, Default)]
pub struct HandoffIn {
    pub agent: String,
    pub path: String,
    /// "" when the file can't be read: it is left out.
    pub fingerprint: String,
    /// The agent's working directory: a doc kept outside the scope still
    /// counts when its agent works in it.
    pub cwd: String,
}

/// An agent-facing doc of a project.
#[derive(Clone, Debug, Default)]
pub struct DocIn {
    pub path: String,
    /// "" when the file can't be read: it is left out.
    pub fingerprint: String,
    /// Commits on its repo's current branch since the doc's own last commit
    /// (0 for a doc git doesn't track).
    pub behind: usize,
}

impl DocIn {
    /// Its fingerprint as gather records it: the file's, and how many steps
    /// of [`DOC_BEHIND_STEP`] commits its repo has moved on past it, so a
    /// doc that stays still while its repo moves comes back.
    pub fn fingerprint(&self) -> String {
        format!("{}+{}", self.fingerprint, self.behind / DOC_BEHIND_STEP)
    }
}

/// A memory directory.
#[derive(Clone, Debug, Default)]
pub struct MemoryIn {
    pub dir: String,
    pub files: usize,
    pub fingerprint: String,
    /// The directory it is the memory of, when it can be told; "" if not.
    pub project: String,
}

/// A commit in a repo a session ran in.
#[derive(Clone, Debug, Default)]
pub struct CommitIn {
    /// The repo's top directory.
    pub repo: String,
    pub hash: String,
    pub subject: String,
}

/// A committed project dream, for the global dream.
#[derive(Clone, Debug, Default)]
pub struct DreamIn {
    pub id: i64,
    /// The scope dir it covered; "" for one from before projects.
    pub project: String,
    pub finished_at: Option<DateTime<Utc>>,
    pub items: i64,
    /// Its diary's first line.
    pub diary: String,
}

impl DreamIn {
    /// A committed dream doesn't change, but a dream id reused by a reset
    /// store would: the time it finished tells them apart.
    pub fn fingerprint(&self) -> String {
        let at = self
            .finished_at
            .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
            .unwrap_or_default();
        format!("committed@{at}")
    }
}

/// Where gather reads from.
pub trait Sources {
    /// Every session this host can see.
    fn sessions(&self) -> Result<Vec<SessionIn>>;
    /// This host's friction entries, whatever their status.
    fn friction(&self) -> Result<Vec<FrictionIn>>;
    /// The handoff docs agents' state names.
    fn handoffs(&self) -> Result<Vec<HandoffIn>>;
    /// The memory directory of the project session belongs to, if it has one.
    fn memory_dir(&self, session: &SessionIn) -> Option<MemoryIn>;
    /// The commits since `since` in the repo `cwd` is in; none if it isn't
    /// in one, or is gone.
    fn commits(&self, cwd: &str, since: DateTime<Utc>) -> Vec<CommitIn>;
    /// The project dreams committed since `since`, oldest first (the global
    /// dream's).
    fn project_dreams(&self, _since: DateTime<Utc>) -> Result<Vec<DreamIn>> {
        Ok(Vec::new())
    }
    /// The memory directory of the project at scope dir `dir`, if it has
    /// one (the global dream's).
    fn project_memory(&self, _dir: &str) -> Option<MemoryIn> {
        None
    }
    /// The machine memory directory, whether or not it exists yet (the
    /// global dream's).
    fn machine_memory(&self) -> Option<MemoryIn> {
        None
    }
    /// The agent-facing docs of the project at scope dir `dir`.
    fn docs(&self, _dir: &str) -> Vec<DocIn> {
        Vec::new()
    }
}

/// What earlier dreams left: the reviewed cursor.
#[derive(Clone, Debug, Default)]
pub struct Cursor {
    /// (kind, key) to the fingerprint a committed dream last reviewed it at.
    pub reviewed: HashMap<(String, String), String>,
    /// Agents that have dreamt: their sessions are never evidence.
    pub dream_agents: HashSet<String>,
    /// When the last committed dream started.
    pub last_committed: Option<DateTime<Utc>>,
    pub now: DateTime<Utc>,
    /// The directories this dream covers (absolute): only sessions run in
    /// one of them or below are evidence, and their memory and commits with
    /// them. Empty: nothing is in scope. A project dream's is its one
    /// project; the global dream's, the whole dream scope.
    pub scope: Vec<String>,
    /// Sessions last written before this are never evidence: the first
    /// dream's look back ([`DUE_AFTER`] before it), kept for later dreams.
    /// None: [`DUE_AFTER`] before now.
    pub floor: Option<DateTime<Utc>>,
    /// The scope's roots (the global dream's): a root itself is the
    /// machine's own project, so sessions run in it are evidence and its
    /// memory is reviewed, though the scope lists only the folders below it.
    pub roots: Vec<String>,
}

impl Cursor {
    fn is_new(&self, kind: &str, key: &str, fingerprint: &str) -> bool {
        self.reviewed
            .get(&(kind.to_string(), key.to_string()))
            .is_none_or(|fp| fp != fingerprint)
    }

    /// The floor in effect: the recorded one, else [`DUE_AFTER`] before now.
    pub fn floor(&self) -> DateTime<Utc> {
        self.floor.unwrap_or(self.now - DUE_AFTER)
    }

    /// Whether path is one of the scope's directories or inside one.
    pub fn in_scope(&self, path: &str) -> bool {
        in_scope(path, &self.scope)
    }

    fn was_reviewed(&self, kind: &str, key: &str) -> bool {
        self.reviewed
            .contains_key(&(kind.to_string(), key.to_string()))
    }

    /// Whether a dream is due with nothing new.
    pub fn due(&self) -> bool {
        self.last_committed
            .is_none_or(|t| self.now.signed_duration_since(t) >= DUE_AFTER)
    }
}

/// One thing for the dream to review.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Item {
    pub kind: String,
    pub key: String,
    pub fingerprint: String,
    /// One line saying what it is.
    pub summary: String,
    /// How to read it: a command or a path.
    pub read: String,
    /// Whether it is new since the last committed dream (a memory directory
    /// can come along unchanged).
    pub new: bool,
}

/// What the next dream would get.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Gathered {
    pub items: Vec<Item>,
    /// Sessions left for a later dream by the cap.
    pub sessions_left: usize,
    /// Changed docs left out of the global dream's list by its cap.
    pub docs_left: usize,
    /// Commits are taken from here on.
    pub since: Option<DateTime<Utc>>,
    /// Nothing new, and not due: no agent is started.
    pub quiet: bool,
    /// The scope is empty: nothing was gathered, and no dream is recorded.
    pub no_scope: bool,
    /// Why it is quiet, or runs with nothing new.
    pub reason: String,
    /// The transcripts of the sessions taken, their subagents' with them:
    /// what the evidence is read from.
    #[serde(skip)]
    pub transcripts: Vec<Transcript>,
    /// What kept tripping agents in the batch (the CLI fills it in).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evidence: Option<crate::evidence::Evidence>,
}

/// A transcript of a session a dream takes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Transcript {
    /// The session it belongs to (a subagent's, its parent's): `harness:id`.
    pub session: String,
    pub harness: String,
    pub path: String,
    /// The scope dir the session ran in (or whose worktree it ran in).
    pub project: String,
}

impl Gathered {
    /// How many items are new.
    pub fn new_count(&self) -> usize {
        self.items.iter().filter(|i| i.new).count()
    }

    /// Items per kind, in [`KINDS`] order, kinds with none left out.
    pub fn counts(&self) -> Vec<(&'static str, usize)> {
        KINDS
            .iter()
            .map(|k| (*k, self.items.iter().filter(|i| i.kind == *k).count()))
            .filter(|(_, n)| *n > 0)
            .collect()
    }
}

fn session_fingerprint(s: &SessionIn) -> String {
    session_fingerprint_of(s.size, s.mtime)
}

/// A session's fingerprint from its transcript's size and last write: what
/// gather records, and what a wander pick records, so the two agree.
pub fn session_fingerprint_of(size: i64, mtime: Option<DateTime<Utc>>) -> String {
    let at = mtime
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
        .unwrap_or_default();
    format!("{size}@{at}")
}

/// How much a running session a dream already read must grow before it is
/// news again, or how long ago that read must be: a lead's transcript
/// changes every minute, and a dream per live project per tick would read
/// a few minutes each.
pub const SESSION_GROWTH: i64 = 64 * 1024;
pub const SESSION_REREAD_AFTER: TimeDelta = TimeDelta::hours(6);

/// Whether session s is news to a dream: never read; ended and written to
/// since it was; or running and grown by SESSION_GROWTH since it was read,
/// or read SESSION_REREAD_AFTER ago and grown at all.
fn session_is_new(s: &SessionIn, cur: &Cursor) -> bool {
    let fp = session_fingerprint(s);
    let Some(old) = cur.reviewed.get(&(KIND_SESSION.to_string(), s.key())) else {
        return true;
    };
    if *old == fp {
        return false;
    }
    if !s.running {
        return true;
    }
    let old_size: i64 = old
        .split_once('@')
        .and_then(|(n, _)| n.parse().ok())
        .unwrap_or(0);
    if s.size - old_size >= SESSION_GROWTH {
        return true;
    }
    fingerprint_time(old).is_none_or(|t| cur.now.signed_duration_since(t) >= SESSION_REREAD_AFTER)
}

/// Sessions that can be evidence at all: tracked, not a dream's, not a
/// subagent's, with a transcript, run in scope (or in a scope root itself,
/// for the global dream). A session still running counts as one that has
/// ended: the standing leads that hold one open for days are where most of
/// the work is, and a dream reads what each added since the last one read
/// it ([`session_item`]).
fn evidence_sessions<'a>(sessions: &'a [SessionIn], cur: &Cursor) -> Vec<&'a SessionIn> {
    let floor = cur.floor();
    sessions
        .iter()
        .filter(|s| {
            !s.untracked
                && !s.path.is_empty()
                && s.parent_session.is_empty()
                && !cur.dream_agents.contains(&s.agent)
                && (cur.in_scope(&s.cwd)
                    || cur.in_scope(&s.root)
                    || cur.roots.iter().any(|r| same_dir(r, &s.cwd)))
                && s.mtime.is_some_and(|t| t >= floor)
        })
        .collect()
}

/// Whether two absolute directories are the same, a trailing slash aside.
fn same_dir(a: &str, b: &str) -> bool {
    !a.is_empty() && a.trim_end_matches('/') == b.trim_end_matches('/')
}

/// The time a session fingerprint says its transcript was last written.
fn fingerprint_time(fp: &str) -> Option<DateTime<Utc>> {
    let (_, at) = fp.split_once('@')?;
    DateTime::parse_from_rfc3339(at)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// Whether path is one of dirs or inside one (by path components, so
/// /srv/app2 isn't inside /srv/app), and not inside a folder the skip list
/// names below it (a session run in a project's build output or cache).
pub fn in_scope(path: &str, dirs: &[String]) -> bool {
    let p = Path::new(path);
    !path.is_empty()
        && p.is_absolute()
        && dirs.iter().any(|d| {
            p.strip_prefix(d).is_ok_and(|rel| {
                !rel.components()
                    .any(|c| crate::skip::contains(&c.as_os_str().to_string_lossy()))
            })
        })
}

/// A session's item. One a committed dream already read (a running lead's,
/// or one written to again) is read from where that dream left it: its
/// read command takes `--since` the time its transcript was written then.
fn session_item(s: &SessionIn, cur: &Cursor) -> Item {
    let mut summary = format!("{} session in {}", s.harness, or_dash(&s.project));
    if !s.agent.is_empty() {
        summary += &format!(" (agent {})", s.agent);
    }
    if s.running {
        summary += " (still running)";
    }
    let read_from = cur
        .reviewed
        .get(&(KIND_SESSION.to_string(), s.key()))
        .and_then(|fp| fingerprint_time(fp));
    if let Some(t) = read_from {
        summary += &format!(
            " (a dream read it up to {}: read what it added since)",
            t.format("%Y-%m-%d %H:%M UTC")
        );
    }
    if !s.title.is_empty() {
        summary += &format!(": {}", one_line(&s.title, 80));
    }
    let mut read = format!("agent logs {}:{} --talk", s.harness, s.session_id);
    if let Some(t) = read_from {
        read += &format!(
            " --since {}",
            t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        );
    }
    Item {
        kind: KIND_SESSION.into(),
        key: s.key(),
        fingerprint: session_fingerprint(s),
        summary,
        read,
        new: true,
    }
}

/// The handoff docs to review: one an agent's state names, in scope, or
/// kept anywhere by an agent working in scope (or in a scope root);
/// changed since a dream reviewed it.
fn handoff_items(src: &dyn Sources, cur: &Cursor) -> Result<Vec<Item>> {
    let mut seen = BTreeSet::new();
    let mut items = Vec::new();
    for h in src.handoffs()? {
        let ours = cur.in_scope(&h.path)
            || cur.in_scope(&h.cwd)
            || cur.roots.iter().any(|r| same_dir(r, &h.cwd));
        if h.fingerprint.is_empty()
            || !ours
            || !seen.insert(h.path.clone())
            || !cur.is_new(KIND_HANDOFF, &h.path, &h.fingerprint)
        {
            continue;
        }
        // One kept outside the scope is read redacted, never raw.
        let read = if cur.in_scope(&h.path) {
            h.path.clone()
        } else {
            format!("agent dream read {}", h.path)
        };
        items.push(Item {
            kind: KIND_HANDOFF.into(),
            key: h.path.clone(),
            fingerprint: h.fingerprint,
            summary: format!("handoff doc of agent {}", h.agent),
            read,
            new: true,
        });
    }
    Ok(items)
}

/// Whether doc d is new: never reviewed, its file changed since it was, or
/// its repo has moved into a later step of [`DOC_BEHIND_STEP`] commits past
/// it (a step back, as when a checkout changes branch, isn't news).
fn doc_is_new(d: &DocIn, cur: &Cursor) -> bool {
    let Some(old) = cur.reviewed.get(&(KIND_DOC.to_string(), d.path.clone())) else {
        return true;
    };
    let (old_file, old_step) = old.rsplit_once('+').unwrap_or((old.as_str(), "0"));
    old_file != d.fingerprint || d.behind / DOC_BEHIND_STEP > old_step.parse::<usize>().unwrap_or(0)
}

/// The most docs the global dream lists (the newest changes first is not
/// known here: the first in scope order); the rest wait, and the digest
/// says how many.
pub const MAX_GLOBAL_DOCS: usize = 40;

/// The agent-facing docs of the projects at dirs. Each is new when it
/// changed since a dream reviewed it, or when its repo has moved on another
/// [`DOC_BEHIND_STEP`] commits past it; `all` keeps the others too, marked
/// unchanged (a project dream lists every doc of its project). A doc never
/// ends a dream's quiet by itself (a project untouched for months would
/// dream for its README): it comes with a dream that has news.
fn doc_items(src: &dyn Sources, cur: &Cursor, dirs: &[String], all: bool) -> Vec<Item> {
    let mut seen = BTreeSet::new();
    let mut items = Vec::new();
    for dir in dirs {
        for d in src.docs(dir) {
            if d.fingerprint.is_empty() || !seen.insert(d.path.clone()) {
                continue;
            }
            let fp = d.fingerprint();
            let new = doc_is_new(&d, cur);
            if !new && !all {
                continue;
            }
            let behind = if d.behind >= DOC_BEHIND_STEP {
                format!(
                    "; its repo has {} commits since the doc's own last one: check what it says against the repo as it is now",
                    d.behind
                )
            } else {
                String::new()
            };
            items.push(Item {
                kind: KIND_DOC.into(),
                key: d.path.clone(),
                fingerprint: fp,
                summary: format!("agent-facing doc of {dir}{behind}"),
                read: d.path,
                new,
            });
        }
    }
    items
}

/// The scope dir a session ran in (or whose worktree it ran in), "" if none.
fn project_of(s: &SessionIn, scope: &[String]) -> String {
    let p = |path: &str| {
        scope
            .iter()
            .filter(|d| in_scope(path, std::slice::from_ref(d)))
            .max_by_key(|d| d.len())
            .cloned()
    };
    p(&s.cwd).or_else(|| p(&s.root)).unwrap_or_default()
}

/// The transcripts evidence is read from: each of the sessions, and its
/// subagents' under its key.
fn transcripts_of(taken: &[&SessionIn], all: &[SessionIn], scope: &[String]) -> Vec<Transcript> {
    let mut out: Vec<Transcript> = Vec::new();
    for s in taken {
        let project = project_of(s, scope);
        out.push(Transcript {
            session: s.key(),
            harness: s.harness.clone(),
            path: s.path.clone(),
            project: project.clone(),
        });
        for sub in all.iter().filter(|c| {
            c.harness == s.harness && c.parent_session == s.session_id && !c.path.is_empty()
        }) {
            out.push(Transcript {
                session: s.key(),
                harness: sub.harness.clone(),
                path: sub.path.clone(),
                project: project.clone(),
            });
        }
    }
    out
}

/// The friction entries to review: open and accepted ones not reviewed as
/// they are, and closed ones that changed since a dream reviewed them.
fn friction_items(src: &dyn Sources, cur: &Cursor) -> Result<Vec<Item>> {
    let mut items = Vec::new();
    for f in src.friction()? {
        let fp = f.fingerprint();
        let open = f.status == "open" || f.status == "accepted";
        let changed = cur.is_new(KIND_FRICTION, &f.uid, &fp);
        if !changed || !(open || cur.was_reviewed(KIND_FRICTION, &f.uid)) {
            continue;
        }
        let status = if f.status == "open" {
            String::new()
        } else {
            format!(" {}", f.status)
        };
        let display = f.display();
        items.push(Item {
            kind: KIND_FRICTION.into(),
            key: f.uid.clone(),
            fingerprint: fp,
            summary: format!(
                "{display}{status} {} +{}: {}",
                f.kind,
                f.votes,
                one_line(&f.summary, 100)
            ),
            read: format!("agent friction show {display}"),
            new: true,
        });
    }
    Ok(items)
}

/// "memory of <dir>", by the directory the memory is of, else `fallback`
/// (the project of the session that brought it in).
fn memory_what(m: &MemoryIn, fallback: &str) -> String {
    let of = if m.project.is_empty() {
        fallback
    } else {
        &m.project
    };
    format!("memory of {}", or_dash(of))
}

fn memory_item(m: MemoryIn, what: &str, cur: &Cursor) -> Item {
    let new = cur.is_new(KIND_MEMORY, &m.dir, &m.fingerprint);
    Item {
        kind: KIND_MEMORY.into(),
        key: m.dir.clone(),
        fingerprint: m.fingerprint,
        summary: format!(
            "{what} ({} file{})",
            m.files,
            if m.files == 1 { "" } else { "s" }
        ),
        read: m.dir,
        new,
    }
}

/// Works out what the global dream reviews. The cursor's scope is the whole
/// dream scope, its `last_committed` the last committed global dream's
/// start, and its memory reviews the global dreams' only (a project dream's
/// write to its memory is news to the global dream).
pub fn gather_global(src: &dyn Sources, cur: &Cursor) -> Result<Gathered> {
    if cur.scope.is_empty() {
        return Ok(Gathered {
            quiet: true,
            no_scope: true,
            reason: "nothing is in scope".into(),
            ..Default::default()
        });
    }
    let since = cur.last_committed.unwrap_or_else(|| cur.floor());
    let mut items: Vec<Item> = Vec::new();
    for d in src.project_dreams(since)? {
        let key = d.id.to_string();
        let fp = d.fingerprint();
        if !cur.is_new(KIND_DREAM, &key, &fp) {
            continue;
        }
        let over = if d.project.is_empty() {
            "the whole scope".to_string()
        } else {
            d.project.clone()
        };
        let mut summary = format!(
            "dream #{} over {over} ({} item{})",
            d.id,
            d.items,
            if d.items == 1 { "" } else { "s" }
        );
        if !d.diary.is_empty() {
            summary += &format!(": {}", one_line(&d.diary, 80));
        }
        items.push(Item {
            kind: KIND_DREAM.into(),
            key: key.clone(),
            fingerprint: fp,
            summary,
            read: format!("agent dream show {key}"),
            new: true,
        });
    }
    items.extend(friction_items(src, cur)?);
    // Sessions run in a scope root itself (a machine-wide lead's): no
    // project dream reads them, so the global dream does.
    let sessions = src.sessions()?;
    let mut root_sessions: Vec<&SessionIn> = evidence_sessions(&sessions, cur)
        .into_iter()
        .filter(|s| cur.roots.iter().any(|r| same_dir(r, &s.cwd)))
        .filter(|s| session_is_new(s, cur))
        .collect();
    root_sessions.sort_by(|a, b| a.mtime.cmp(&b.mtime).then_with(|| a.key().cmp(&b.key())));
    let sessions_left = root_sessions.len().saturating_sub(MAX_SESSIONS);
    root_sessions.truncate(MAX_SESSIONS);
    items.extend(root_sessions.iter().map(|s| session_item(s, cur)));
    items.extend(handoff_items(src, cur)?);
    let news = items.len();
    // Docs come with a dream that has news; they never make one.
    let mut docs = doc_items(src, cur, &cur.scope, false);
    let docs_left = docs.len().saturating_sub(MAX_GLOBAL_DOCS);
    docs.truncate(MAX_GLOBAL_DOCS);
    items.extend(docs);

    for dir in &cur.scope {
        if let Some(m) = src.project_memory(dir) {
            let what = format!("memory of {dir}");
            items.push(memory_item(m, &what, cur));
        }
    }
    for root in &cur.roots {
        if let Some(m) = src.project_memory(root) {
            let what = format!("memory of {root}, the scope root (the machine's own project)");
            items.push(memory_item(m, &what, cur));
        }
    }
    if let Some(m) = src.machine_memory() {
        items.push(memory_item(m, "the machine memory", cur));
    }

    // Evidence: every scoped project's sessions written in the window (a
    // running one's too), newest kept when there are too many.
    let mut pool: Vec<&SessionIn> = evidence_sessions(&sessions, cur)
        .into_iter()
        .filter(|s| s.mtime.is_some_and(|t| t >= since))
        .collect();
    pool.sort_by(|a, b| b.mtime.cmp(&a.mtime).then_with(|| a.key().cmp(&b.key())));
    pool.truncate(MAX_SESSIONS);
    pool.reverse();
    let transcripts = transcripts_of(&pool, &sessions, &cur.scope);

    let mut g = Gathered {
        items,
        since: Some(since),
        transcripts,
        sessions_left,
        docs_left,
        ..Default::default()
    };
    if news == 0 {
        if cur.due() {
            g.reason = match cur.last_committed {
                None => {
                    "no new project dream or friction, but no global dream has committed yet".into()
                }
                Some(t) => format!(
                    "no new project dream or friction, but the last committed global dream is {} days old",
                    cur.now.signed_duration_since(t).num_days()
                ),
            };
        } else {
            g.quiet = true;
            g.reason =
                "no project dream has committed, and no friction, root session or handoff changed since the last global dream"
                    .into();
        }
    }
    Ok(g)
}

/// Works out what the next dream reviews.
pub fn gather(src: &dyn Sources, cur: &Cursor) -> Result<Gathered> {
    if cur.scope.is_empty() {
        return Ok(Gathered {
            quiet: true,
            no_scope: true,
            reason: "nothing is in scope".into(),
            ..Default::default()
        });
    }
    let sessions = src.sessions()?;
    let finished = evidence_sessions(&sessions, cur);

    // New sessions, oldest first, capped.
    let mut fresh: Vec<&SessionIn> = finished
        .iter()
        .copied()
        .filter(|s| session_is_new(s, cur))
        .collect();
    fresh.sort_by(|a, b| a.mtime.cmp(&b.mtime).then_with(|| a.key().cmp(&b.key())));
    let sessions_left = fresh.len().saturating_sub(MAX_SESSIONS);
    fresh.truncate(MAX_SESSIONS);

    let mut items: Vec<Item> = fresh.iter().map(|s| session_item(s, cur)).collect();
    items.extend(handoff_items(src, cur)?);

    // Commits in the scoped projects' repos, whether or not a session there
    // ended (a standing lead's work is committed while its session runs),
    // and in the repos the sessions taken ran in.
    let since = cur.last_committed.unwrap_or_else(|| cur.floor());
    let mut seen_cwds = BTreeSet::new();
    let mut commits: BTreeMap<String, Item> = BTreeMap::new();
    let cwds = cur
        .scope
        .iter()
        .map(String::as_str)
        .chain(fresh.iter().map(|s| s.cwd.as_str()));
    for cwd in cwds {
        if cwd.is_empty() || !seen_cwds.insert(cwd.to_string()) {
            continue;
        }
        for c in src.commits(cwd, since) {
            let key = format!("{}@{}", c.repo, c.hash);
            if commits.contains_key(&key) || !cur.is_new(KIND_COMMIT, &key, &c.hash) {
                continue;
            }
            let short: String = c.hash.chars().take(12).collect();
            let name = Path::new(&c.repo)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| c.repo.clone());
            commits.insert(
                key.clone(),
                Item {
                    kind: KIND_COMMIT.into(),
                    key,
                    fingerprint: c.hash.clone(),
                    summary: format!("{name} {short} {}", one_line(&c.subject, 100)),
                    read: format!("git -C {} show {short}", c.repo),
                    new: true,
                },
            );
        }
    }

    // The projects' agent-facing docs: every one listed, new when changed
    // or left behind by its repo; but a doc alone never makes a dream.
    let docs = doc_items(src, cur, &cur.scope, true);
    let new_count = items.len() + commits.len();
    let due = new_count == 0 && cur.due();
    // Memory: each scoped project's own, and what goes with the sessions
    // taken; a due dream with nothing new takes every finished project's.
    let mut memory: BTreeMap<String, Item> = BTreeMap::new();
    for dir in &cur.scope {
        if let Some(m) = src.project_memory(dir) {
            let what = memory_what(&m, dir);
            memory.insert(m.dir.clone(), memory_item(m, &what, cur));
        }
    }
    let pool: Vec<&SessionIn> = if due { finished.clone() } else { fresh.clone() };
    // Whether a due dream has something to consolidate: a memory dir that
    // goes with a finished session, as before docs and the project's own
    // memory came along with no session.
    let mut consolidate = false;
    let mut with_sessions: BTreeSet<String> = BTreeSet::new();
    for s in pool {
        let Some(m) = src.memory_dir(s) else {
            continue;
        };
        consolidate = true;
        with_sessions.insert(m.dir.clone());
        if memory.contains_key(&m.dir) {
            continue;
        }
        let what = memory_what(&m, &s.project);
        memory.insert(m.dir.clone(), memory_item(m, &what, cur));
    }
    items.extend(docs);
    items.extend(memory.into_values());
    items.extend(commits.into_values());

    let transcripts = transcripts_of(&fresh, &sessions, &cur.scope);

    let mut g = Gathered {
        items,
        sessions_left,
        since: Some(since),
        transcripts,
        ..Default::default()
    };
    // A doc alone is no news (it comes with a dream that has some), nor is
    // the project's own memory brought along with no session (its changes
    // are a dream's own writes, or a lead's, read when it has news).
    let news = g
        .items
        .iter()
        .filter(|i| i.new && i.kind != KIND_DOC)
        .filter(|i| i.kind != KIND_MEMORY || with_sessions.contains(&i.key))
        .count();
    if news == 0 {
        if due && consolidate {
            g.reason = match cur.last_committed {
                None => "nothing new, but no dream has committed yet".into(),
                Some(t) => format!(
                    "nothing new, but the last committed dream is {} days old",
                    cur.now.signed_duration_since(t).num_days()
                ),
            };
        } else {
            g.quiet = true;
            g.reason = if due {
                "nothing new, and nothing to consolidate".into()
            } else {
                "nothing new since the last committed dream".into()
            };
        }
    }
    Ok(g)
}

/// A memory directory's fingerprint, and how many `.md` files it has:
/// `<files>:<bytes>@<newest mtime in ns>` over its top-level `.md` files.
/// None when it isn't a directory. Gather and a dream's own memory writes
/// both use it, so a dream's write is recorded at the fingerprint the next
/// gather sees.
pub fn memory_fingerprint(dir: &Path) -> Option<(usize, String)> {
    let entries = std::fs::read_dir(dir).ok()?;
    let (mut files, mut bytes, mut newest) = (0usize, 0u64, 0i128);
    for e in entries.flatten() {
        if e.path().extension().is_none_or(|x| x != "md") {
            continue;
        }
        let Ok(md) = e.metadata() else { continue };
        if !md.is_file() {
            continue;
        }
        files += 1;
        bytes += md.len();
        let at = md
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as i128)
            .unwrap_or_default();
        newest = newest.max(at);
    }
    Some((files, format!("{files}:{bytes}@{newest}")))
}

fn or_dash(s: &str) -> &str {
    if s.is_empty() { "-" } else { s }
}

/// s on one line, clipped to max characters with "...".
pub fn one_line(s: &str, max: usize) -> String {
    let flat = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max {
        return flat;
    }
    let mut out: String = flat.chars().take(max.saturating_sub(3)).collect();
    out += "...";
    out
}

#[cfg(test)]
#[path = "gather_test.rs"]
mod gather_test;
