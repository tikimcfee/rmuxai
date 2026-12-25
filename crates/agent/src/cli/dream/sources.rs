//! Host data sources adapter ([`HostSources`]) feeding `agent_dream::gather`,
//! plus agent-facing doc discovery, report lookup/listing, and machine memory
//! directory helpers.

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use agent_bus::{TaskAction, TaskItem, TaskKind, TaskListRequest, TaskOutcome, TaskReply, TaskState};
use agent_dream::gather::{
    self, CommitIn, DreamIn, FrictionIn, HandoffIn, MemoryIn, SessionIn, Sources,
};
use agent_fleet::handoff::STATE_KEY_HANDOFF;
use agent_manage::SessionState;
use agent_source::{GitSource, Source as _};
use agent_store::Time;
use agent_store::task_items::{TaskItemFilter, TaskItemRow};
use anyhow::Context as _;
use jiff::Timestamp;

use crate::cli::friction::{
    display_report_id, is_short_task_id, parse_friction_id, report_compat_status, report_kind,
};
use crate::cli::manage;
use crate::cli::root::Ctx;
use crate::cli::task_route::{
    call_task_op, is_store_unreachable, is_task_not_found, local_holds_task_store,
};

use super::scope::{read_roots, read_scope, read_worktrees, root_projects};

// The host as gather reads it.

pub(super) struct HostSources<'a> {
    ctx: &'a Ctx,
    /// git's answers by working directory: the repo's top and its commits.
    repos: RefCell<HashMap<String, Option<String>>>,
    roots: RefCell<HashMap<String, Option<String>>>,
    /// Worktree path prefixes and the repo each belongs to.
    worktrees: std::collections::BTreeMap<String, String>,
    /// The roots' projects by folder name, for a removed worktree named
    /// `<name>-wt-<role>` (the worktrees helpers make here).
    root_names: std::collections::BTreeMap<String, String>,
    commits: RefCell<HashMap<String, Vec<CommitIn>>>,
    /// Discovery's sessions, read once: picking a project gathers each.
    sessions: RefCell<Option<Vec<SessionIn>>>,
    /// The scoped projects and roots (known_dirs), read once.
    dirs: std::cell::OnceCell<Vec<String>>,
}

impl<'a> HostSources<'a> {
    pub(super) fn new(ctx: &'a Ctx) -> Self {
        HostSources {
            ctx,
            repos: RefCell::default(),
            roots: RefCell::default(),
            worktrees: read_worktrees(ctx).unwrap_or_default(),
            root_names: read_roots(ctx)
                .unwrap_or_default()
                .iter()
                .flat_map(|r| root_projects(r))
                .filter_map(|d| {
                    let name = Path::new(&d).file_name()?.to_string_lossy().into_owned();
                    Some((name, d))
                })
                .collect(),
            commits: RefCell::default(),
            sessions: RefCell::default(),
            dirs: std::cell::OnceCell::new(),
        }
    }

    /// The main checkout of the repo cwd is in (for a linked worktree, the
    /// checkout whose .git it shares), cached by cwd.
    fn root_of(&self, cwd: &str) -> Option<String> {
        if let Some(root) = self.roots.borrow().get(cwd) {
            return root.clone();
        }
        let root = if Path::new(cwd).is_dir() {
            GitSource::main_checkout_of(Path::new(cwd), GIT_TIMEOUT)
                .ok()
                .flatten()
                .map(|p| p.to_string_lossy().into_owned())
        } else {
            None
        };
        // A worktree since removed: the prefix it was made under says whose.
        let root = root.or_else(|| {
            self.worktrees
                .iter()
                .find(|(prefix, _)| cwd.starts_with(prefix.as_str()))
                .map(|(_, dir)| dir.clone())
        });
        // Or, for a root's project, its name: a folder named <name>-wt or
        // <name>-wt-<role> (the longest name that fits).
        let root = root.or_else(|| {
            if Path::new(cwd).is_dir() {
                return None;
            }
            Path::new(cwd).components().find_map(|c| {
                let c = c.as_os_str().to_string_lossy();
                self.root_names
                    .iter()
                    .filter(|(name, _)| {
                        c.strip_prefix(name.as_str())
                            .is_some_and(|rest| rest == "-wt" || rest.starts_with("-wt-"))
                    })
                    .max_by_key(|(name, _)| name.len())
                    .map(|(_, dir)| dir.clone())
            })
        });
        self.roots
            .borrow_mut()
            .insert(cwd.to_string(), root.clone());
        root
    }

    /// The scoped projects and the scope roots: the directories a memory
    /// dir can be the memory of.
    fn known_dirs(&self) -> Vec<String> {
        self.dirs
            .get_or_init(|| {
                let mut dirs = read_scope(self.ctx).unwrap_or_default();
                dirs.extend(read_roots(self.ctx).unwrap_or_default());
                dirs
            })
            .clone()
    }

    fn repo_of(&self, cwd: &str) -> Option<String> {
        if let Some(top) = self.repos.borrow().get(cwd) {
            return top.clone();
        }
        let top = if Path::new(cwd).is_dir() {
            source_at(cwd).map(|s| s.root().to_string_lossy().into_owned())
        } else {
            None
        };
        self.repos.borrow_mut().insert(cwd.to_string(), top.clone());
        top
    }
}

/// The repo dir is in, for gather's reads (agent-source: no optional locks,
/// so reading never rewrites another's index, and each call bounded, so a
/// repo on a stuck mount or a huge one never holds a dream's gather); None
/// when dir isn't in one, or git can't tell in time.
pub(super) fn source_at(dir: &str) -> Option<GitSource> {
    GitSource::open_with_timeout(Path::new(dir), GIT_TIMEOUT).ok()
}

/// The longest one git call of gather's may take.
const GIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

/// A file's size and modification time, "" if it can't be read.
fn file_fingerprint(path: &str) -> String {
    let Ok(md) = std::fs::metadata(path) else {
        return String::new();
    };
    if !md.is_file() {
        return String::new();
    }
    format!("{}@{}", md.len(), mtime_nanos(&md))
}

/// The names an agent-facing doc goes by, ignoring case and extension: the
/// standing guide (AGENTS, CLAUDE, and the reference a short CLAUDE.md
/// sends agents to: CLI-REFERENCE, HOSTS), the front page (README), and the
/// docs a lead keeps of what runs and what is next (HANDOFF, LEAD, STATUS,
/// ...).
const DOC_NAMES: &[&str] = &[
    "AGENTS",
    "CLAUDE",
    "CLI-REFERENCE",
    "HOSTS",
    "README",
    "HANDOFF",
    "HANDOVER",
    "LEAD",
    "STATUS",
    "NOTES",
    "TODO",
    "PLAN",
    "BRIEF",
];

/// The most docs one project lists.
const MAX_DOCS: usize = 20;

/// The agent-facing docs of the project at dir: the files named for one of
/// DOC_NAMES (HANDOFF.md, docs/HANDOFF-old.md, AGENTS.md, ...) in dir and in
/// dir/docs, and every markdown file in dir/docs/lanes, sorted, at most
/// MAX_DOCS.
pub(crate) fn docs_of(dir: &Path) -> Vec<PathBuf> {
    let named = |name: &str| {
        let upper = name.to_ascii_uppercase();
        let stem = upper.split('.').next().unwrap_or_default();
        upper.ends_with(".MD")
            && DOC_NAMES.iter().any(|d| {
                stem == *d
                    || stem.starts_with(&format!("{d}-"))
                    || stem.starts_with(&format!("{d}_"))
            })
    };
    let mut out = Vec::new();
    for (sub, all) in [
        (dir.to_path_buf(), false),
        (dir.join("docs"), false),
        (dir.join("docs/lanes"), true),
    ] {
        let Ok(rd) = std::fs::read_dir(&sub) else {
            continue;
        };
        let mut files: Vec<PathBuf> = rd
            .flatten()
            .filter(|e| e.path().is_file())
            .filter(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                if all {
                    name.to_ascii_lowercase().ends_with(".md")
                } else {
                    named(&name)
                }
            })
            .map(|e| e.path())
            .collect();
        files.sort();
        out.extend(files);
    }
    out.truncate(MAX_DOCS);
    out
}

/// How many commits the current branch of dir's repo has had since path
/// was last committed; 0 when git doesn't track it or can't tell.
/// For each of paths (absolute, in the repo at dir), how many commits the
/// current branch has had since the path was last committed; 0 for one git
/// doesn't track, or can't tell. One `git log` for all of them, then one
/// count per distinct last commit.
fn commits_since_touched(dir: &str, paths: &[String]) -> std::collections::HashMap<String, usize> {
    let mut out = std::collections::HashMap::new();
    let Some(src) = source_at(dir) else {
        return out;
    };
    // git names files from the repo's top, by its resolved path: a scope dir
    // inside a repo, or reached through a symlink, still matches.
    let top = src.root();
    let real_top = std::fs::canonicalize(top).unwrap_or_else(|_| top.to_path_buf());
    let mut by_rel: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for p in paths {
        let real = std::fs::canonicalize(p).unwrap_or_else(|_| PathBuf::from(p));
        if let Ok(r) = real.strip_prefix(&real_top) {
            by_rel.insert(r.to_string_lossy().into_owned(), p.clone());
        }
    }
    let rel: Vec<String> = by_rel.keys().cloned().collect();
    if rel.is_empty() {
        return out;
    }
    // The newest commit each path appears in is its last change, within the
    // last 5000 commits: a doc untouched for longer is far behind anyway,
    // and a long history (qmk_firmware's) stays quick.
    // History git couldn't give (a timeout) leaves every path out: unknown.
    let Ok(last) = src.last_revisions_for_paths(&rel, 5000) else {
        return out;
    };
    // A count git couldn't give (a timeout) leaves the path out: unknown,
    // never "0 behind".
    let mut counts: std::collections::HashMap<String, Option<usize>> =
        std::collections::HashMap::new();
    for (r, c) in &last {
        let Some(original) = by_rel.get(r) else {
            continue;
        };
        let n = *counts
            .entry(c.clone())
            .or_insert_with(|| src.revisions_between(c, "HEAD").ok());
        if let Some(n) = n {
            out.insert(original.clone(), n);
        }
    }
    out
}

fn mtime_nanos(md: &std::fs::Metadata) -> i64 {
    md.modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as i64)
        .unwrap_or_default()
}

fn row_to_task_item(r: TaskItemRow) -> TaskItem {
    let state = r.state.parse().unwrap_or(TaskState::Open);
    let outcome = if r.outcome.is_empty() {
        None
    } else {
        r.outcome.parse::<TaskOutcome>().ok()
    };
    TaskItem {
        id: r.id,
        title: r.title,
        body: r.body,
        state,
        source: r.source,
        owner: r.owner,
        created_by: r.created_by,
        created_at: agent_wire::Time::from_timestamp_offset(
            r.created_at.timestamp(),
            r.created_at.offset(),
        ),
        updated_at: agent_wire::Time::from_timestamp_offset(
            r.updated_at.timestamp(),
            r.updated_at.offset(),
        ),
        closed_at: agent_wire::Time::from_timestamp_offset(
            r.closed_at.timestamp(),
            r.closed_at.offset(),
        ),
        version: r.version,
        kind: TaskKind::Report,
        resolution: r.resolution,
        outcome,
        error_signature: r.error_signature,
        origin_host: r.origin_host,
        ..Default::default()
    }
}

/// Lists hub reports (`kind=report`) for dreaming, falling back to local store
/// report rows when the task store is unreachable (e.g. offline/hermetic tests).
pub(crate) fn list_reports_for_dream(ctx: &Ctx, all: bool) -> anyhow::Result<Vec<TaskItem>> {
    match call_task_op(
        ctx,
        "",
        None,
        TaskAction::List(TaskListRequest {
            kind: Some(TaskKind::Report),
            all,
            ..Default::default()
        }),
        None,
    ) {
        Ok(TaskReply::Items(items)) => Ok(items),
        Ok(other) => anyhow::bail!("unexpected task list reply: {other:?}"),
        Err(err) if is_store_unreachable(&err) => {
            let rows = ctx.store()?.list_task_items(&TaskItemFilter {
                kind: "report".to_string(),
                all,
                ..Default::default()
            })?;
            Ok(rows.into_iter().map(row_to_task_item).collect())
        }
        Err(err) => Err(err),
    }
}

/// Looks up one report by report ID (`hub-t1`, `t1`).
pub(crate) fn lookup_report_for_dream(ctx: &Ctx, raw: &str) -> anyhow::Result<Option<TaskItem>> {
    let trimmed = raw.trim();
    let local_expanded = if is_short_task_id(trimmed) && local_holds_task_store(ctx) {
        let local_host = agent_bus::identity_host(ctx.cfg().bus_dir())
            .unwrap_or_else(|| ctx.cfg().host.clone());
        Some(format!("{local_host}-{trimmed}"))
    } else {
        None
    };
    let local_lookup = local_expanded.as_deref().unwrap_or(trimmed);

    // Fast local path: if this host's store already holds the report (hub or
    // offline test), return it without dialing the bus.
    if let Ok(store) = ctx.store()
        && let Some(r) = store.get_task_item(local_lookup)?
        && r.kind == "report"
    {
        return Ok(Some(row_to_task_item(r)));
    }
    let parsed = parse_friction_id(trimmed).unwrap_or_else(|_| trimmed.to_string());
    let wire_id = if is_short_task_id(&parsed) {
        local_expanded.as_deref().unwrap_or(&parsed).to_string()
    } else {
        parsed
    };
    match call_task_op(
        ctx,
        "",
        Some(&wire_id),
        TaskAction::Show {
            id: wire_id.clone(),
        },
        None,
    ) {
        Ok(TaskReply::Detail(d)) if d.item.kind == TaskKind::Report => Ok(Some(d.item)),
        Ok(TaskReply::Detail(_)) => Ok(None),
        Ok(other) => anyhow::bail!("unexpected task show reply: {other:?}"),
        Err(err) if is_task_not_found(&err, &wire_id) => Ok(None),
        Err(err) if is_store_unreachable(&err) => {
            let store = ctx.store()?;
            if let Some(r) = store.get_task_item(&wire_id)?
                && r.kind == "report"
            {
                return Ok(Some(row_to_task_item(r)));
            }
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

/// A report as gather sees it.
pub(super) fn report_in(ctx: &Ctx, f: &TaskItem, votes: i64) -> FrictionIn {
    let updated_at = Time::from_timestamp_offset(f.updated_at.timestamp(), f.updated_at.offset())
        .utc()
        .format_rfc3339_nano();
    FrictionIn {
        id: f.id.clone(),
        display_id: display_report_id(ctx, &f.id),
        uid: f.id.clone(),
        status: report_compat_status(f.state, f.outcome).to_string(),
        kind: report_kind(f, None),
        summary: f.title.clone(),
        updated_at,
        votes,
    }
}

impl Sources for HostSources<'_> {
    fn sessions(&self) -> anyhow::Result<Vec<SessionIn>> {
        if let Some(s) = self.sessions.borrow().as_ref() {
            return Ok(s.clone());
        }
        let rows = manage::all_rows(self.ctx)?;
        let sessions: Vec<SessionIn> = rows
            .into_iter()
            .map(|r| SessionIn {
                running: matches!(r.state, SessionState::Running | SessionState::Unknown),
                mtime: r.mtime.parse::<Timestamp>().ok(),
                harness: r.harness,
                session_id: r.session_id,
                path: r.path,
                size: r.size,
                root: self.root_of(&r.cwd).unwrap_or_default(),
                cwd: r.cwd,
                project: r.project,
                title: r.title,
                agent: r.agent,
                parent_session: r.parent_session,
                untracked: r.untracked,
            })
            .collect();
        *self.sessions.borrow_mut() = Some(sessions.clone());
        Ok(sessions)
    }

    fn project_dreams(&self, since: Timestamp) -> anyhow::Result<Vec<DreamIn>> {
        let dreams = self
            .ctx
            .store()?
            .committed_project_dreams_since(&Time::from_utc(since))?;
        Ok(dreams
            .into_iter()
            .map(|d| DreamIn {
                id: d.id,
                project: d.project,
                finished_at: (!d.finished_at.is_zero()).then(|| d.finished_at.timestamp()),
                items: d.items,
                diary: d.diary.lines().next().unwrap_or_default().to_string(),
            })
            .collect())
    }

    /// Claude Code's memory of the project at dir.
    fn project_memory(&self, dir: &str) -> Option<MemoryIn> {
        let projects = claude_projects_dir(self.ctx)?;
        let mem = Path::new(&projects)
            .join(agent_dream::start_here::project_folder(dir))
            .join("memory");
        let (files, fingerprint) = gather::memory_fingerprint(&mem)?;
        Some(MemoryIn {
            dir: mem.to_string_lossy().into_owned(),
            files,
            fingerprint,
            project: dir.to_string(),
        })
    }

    /// `<data dir>/memory`, as an empty directory before it exists.
    fn machine_memory(&self) -> Option<MemoryIn> {
        let dir = machine_memory_dir(self.ctx);
        let (files, fingerprint) =
            gather::memory_fingerprint(&dir).unwrap_or((0, "0:0@0".to_string()));
        Some(MemoryIn {
            dir: dir.to_string_lossy().into_owned(),
            files,
            fingerprint,
            project: String::new(),
        })
    }

    /// The agent-facing docs of the project at dir (docs_of), with how far
    /// its repo has moved on past each.
    fn docs(&self, dir: &str) -> Vec<gather::DocIn> {
        let paths: Vec<String> = docs_of(Path::new(dir))
            .into_iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        if paths.is_empty() {
            return Vec::new();
        }
        let behind = commits_since_touched(dir, &paths);
        paths
            .into_iter()
            .map(|path| gather::DocIn {
                fingerprint: file_fingerprint(&path),
                behind: behind.get(&path).copied().unwrap_or(0),
                path,
            })
            .collect()
    }

    fn friction(&self) -> anyhow::Result<Vec<FrictionIn>> {
        let all = list_reports_for_dream(self.ctx, true)?;
        let votes = self
            .ctx
            .store()
            .and_then(|s| s.list_report_vote_counts())
            .unwrap_or_default();
        Ok(all
            .iter()
            .map(|f| report_in(self.ctx, f, votes.get(&f.id).copied().unwrap_or(0)))
            .collect())
    }

    fn handoffs(&self) -> anyhow::Result<Vec<HandoffIn>> {
        let store = self.ctx.store()?;
        let mut out = Vec::new();
        for a in store.list_agents()? {
            let Some(e) = store.get_state(&a.name, STATE_KEY_HANDOFF)? else {
                continue;
            };
            if e.value.is_empty() {
                continue;
            }
            out.push(HandoffIn {
                agent: a.name,
                fingerprint: file_fingerprint(&e.value),
                path: e.value,
                cwd: a.cwd,
            });
        }
        Ok(out)
    }

    /// Claude Code's per-project memory: memory/ beside the transcript.
    fn memory_dir(&self, s: &SessionIn) -> Option<MemoryIn> {
        if s.harness != agent_discovery::HARNESS_CLAUDE {
            return None;
        }
        // A worktree's sessions keep their transcripts in the worktree's
        // own project folder, but Claude Code gives them the main
        // checkout's memory.
        let folder = Path::new(&s.path).parent()?;
        let mut dir = folder.join("memory");
        if !s.root.is_empty() && s.root != s.cwd {
            let main = folder
                .parent()?
                .join(agent_dream::start_here::project_folder(&s.root))
                .join("memory");
            if main.is_dir() {
                dir = main;
            }
        }
        let (files, fingerprint) = gather::memory_fingerprint(&dir)?;
        // Whose memory it is, by its folder's name: a session's transcript
        // can sit in another project's folder (one that changed directory),
        // so the session's own project can name the wrong one.
        let folder_name = dir
            .parent()
            .and_then(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let project = self
            .known_dirs()
            .into_iter()
            .find(|d| agent_dream::start_here::project_folder(d) == folder_name)
            .unwrap_or_default();
        Some(MemoryIn {
            dir: dir.to_string_lossy().into_owned(),
            files,
            fingerprint,
            project,
        })
    }

    /// Commits on any local branch of the repo, keyed by its main checkout,
    /// so worktrees of one repo share one list (and a worktree since
    /// removed still has its branch's commits counted).
    fn commits(&self, cwd: &str, since: Timestamp) -> Vec<CommitIn> {
        let Some(top) = self.root_of(cwd).or_else(|| self.repo_of(cwd)) else {
            return Vec::new();
        };
        if let Some(c) = self.commits.borrow().get(&top) {
            return c.clone();
        }
        // History git couldn't give (a timeout) lists no commits here.
        let commits: Vec<CommitIn> = source_at(&top)
            .and_then(|src| src.recent_revisions_since(&since.to_string(), 200).ok())
            .unwrap_or_default()
            .into_iter()
            .map(|r| CommitIn {
                repo: top.clone(),
                hash: r.id,
                subject: r.subject,
            })
            .collect();
        self.commits.borrow_mut().insert(top, commits.clone());
        commits
    }
}

/// Where Claude Code keeps its per-project folders, as spawn finds a
/// project's start-here note; None when the app config turns it off.
pub(super) fn claude_projects_dir(ctx: &Ctx) -> Option<String> {
    agent_dream::start_here::projects_dir(
        ctx.cfg().claude_projects_dir.as_deref(),
        &std::env::var("CLAUDE_CONFIG_DIR").unwrap_or_default(),
        &std::env::var("HOME").unwrap_or_default(),
    )
}

/// The machine memory directory: `<data dir>/memory`, beside the store.
pub(crate) fn machine_memory_dir(ctx: &Ctx) -> std::path::PathBuf {
    Path::new(&ctx.data_dir()).join("memory")
}

/// Creates the machine memory directory, with an empty index, if it isn't
/// there: the first global dream opens over it.
pub(super) fn ensure_machine_memory(ctx: &Ctx) -> anyhow::Result<()> {
    let dir = machine_memory_dir(ctx);
    std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
    let index = dir.join("MEMORY.md");
    if !index.exists() {
        std::fs::write(&index, "").with_context(|| format!("writing {}", index.display()))?;
    }
    Ok(())
}
