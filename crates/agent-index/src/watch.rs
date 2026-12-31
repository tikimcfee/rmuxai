//! `agent index watch` (docs/INDEX-V2.md, "Freshness"): keeps the pg store
//! current as files change, with no one running a crawl.
//!
//! On Linux, `inotify` watches every indexed directory of the full-depth
//! projects (the directories the crawl recorded, and new ones as they appear,
//! never the build output the crawl skips: `target/`, `node_modules/`,
//! `.git/`... or git-ignored directories), so a cargo or npm build makes no
//! kernel events at all. On macOS, CoreServices `FSEvents` (`watch_darwin`)
//! watches project roots recursively in an O(1) stream, drops skipped
//! directories, swap/secret files, and metadata-only flags in the callback
//! before queuing, and filters git-ignored paths at flush time without
//! counting all-ignored bursts as tidy activity.
//! A changed project is flushed once its files have been quiet for
//! `[watch].settle_ms`, or `max_wait_ms` after its first change however busy
//! it stays, and held while git holds `.git/index.lock` (a checkout or rebase
//! under way). A flush is the crawl of those projects (quick: no roots, no
//! cross-project steps), a sync of their rows alone in one transaction, and
//! the embed of the cards it queued; the [`Keeper`] does it. The tidy (a full
//! crawl and sync: edges across projects, importance, word counts, new
//! projects and the side corpora) runs once all has been quiet for
//! `tidy_quiet_s`, at most every `tidy_every_s`, and once at start, which
//! catches up on what changed while nothing watched.
//!
//! A Unix socket takes the same queue's other feed: one JSON line naming
//! changed paths (`agent index touch`, an edit hook, the search's stale
//! check), asking for the status, or saying the roots or the skip list
//! changed (`reload`: `agent index root add|remove` and `skip add|remove`
//! send it). A reload reads the skip list again, runs the tidy (which
//! crawls every root, new ones included), and watches what the projects now
//! hold, dropping the watches of what they no longer do.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufRead, BufReader, Write};
#[cfg(target_os = "linux")]
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_source::GitSource;
use anyhow::{Context, Result, bail};
#[cfg(target_os = "linux")]
use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use serde::{Deserialize, Serialize};

use crate::config::Watch as Settings;

/// A project the watcher keeps: its name, its directory, whether git keeps
/// it, and its indexed directories (absolute).
#[derive(Debug, Clone)]
pub struct Project {
    pub name: String,
    pub path: PathBuf,
    pub git: bool,
    pub dirs: Vec<PathBuf>,
}

/// What the watcher asks of the index: the projects to watch, a flush of
/// some, and the tidy.
pub trait Keeper {
    /// The full-depth projects and their indexed directories (after a flush
    /// or tidy, to watch what is new).
    fn projects(&mut self) -> Result<Vec<Project>>;
    /// Brings these projects' rows up to date; one line saying what it did.
    fn flush(&mut self, projects: &[String]) -> Result<String>;
    /// The full crawl and sync; one line saying what it did.
    fn tidy(&mut self) -> Result<String>;
    /// Brings these work items' rows up to date (their ids in the task
    /// store; [`ALL_WORK`] is every one), leaving every other row as it is;
    /// one line saying what it did.
    fn work(&mut self, ids: &[String]) -> Result<String> {
        let _ = ids;
        Ok("no work corpus here".into())
    }
    /// Cards and chunk windows waiting for the embedder's server (a flush
    /// with it down embeds only a few on the CPU).
    fn texts_waiting(&self) -> usize {
        0
    }
    /// Embeds the waiting windows if the server answers again (no crawl, no
    /// sync); one line when it did something. Asked every
    /// [`CATCH_UP_EVERY`] while windows wait and nothing is due.
    fn catch_up(&mut self) -> Result<Option<String>> {
        Ok(None)
    }
    /// Embeds any newly queued cards/windows immediately (triggered by remote
    /// `index.sync/v1` commits via `Request { embed_catchup: true }`).
    fn embed_catchup(&mut self) -> Result<Option<String>> {
        self.catch_up()
    }
}

/// How often the watcher asks the keeper to catch up on waiting windows.
pub const CATCH_UP_EVERY: Duration = Duration::from_secs(30);

/// Changed projects waiting to be flushed.
#[derive(Debug, Default)]
pub struct Debounce {
    pending: BTreeMap<String, Pending>,
}

#[derive(Debug)]
struct Pending {
    first: Instant,
    last: Instant,
    paths: BTreeSet<PathBuf>,
    events: usize,
}

impl Debounce {
    /// A change in `project` (at `path`, when known) at `now`.
    pub fn note(&mut self, project: &str, path: Option<PathBuf>, now: Instant) {
        let p = self
            .pending
            .entry(project.to_string())
            .or_insert_with(|| Pending {
                first: now,
                last: now,
                paths: BTreeSet::new(),
                events: 0,
            });
        p.last = now;
        p.events += 1;
        if let Some(path) = path {
            p.paths.insert(path);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn len(&self) -> usize {
        self.pending.len()
    }

    /// The projects to flush now, taken out of the queue with their paths
    /// and event counts: quiet for `settle`, or waiting `max_wait` since
    /// their first change. One `locked` (git busy in it) waits on, up to
    /// `max_wait + git_lock`.
    pub fn due(
        &mut self,
        now: Instant,
        s: &Settings,
        locked: impl Fn(&str) -> bool,
    ) -> Vec<(String, Vec<PathBuf>, usize)> {
        let settle = Duration::from_millis(s.settle_ms);
        let max_wait = Duration::from_millis(s.max_wait_ms);
        let cap = max_wait + Duration::from_millis(s.git_lock_ms);
        let ready: Vec<String> = self
            .pending
            .iter()
            .filter(|(name, p)| {
                let quiet = now.duration_since(p.last) >= settle;
                let waited = now.duration_since(p.first);
                (quiet || waited >= max_wait) && (waited >= cap || !locked(name))
            })
            .map(|(n, _)| n.clone())
            .collect();
        ready
            .into_iter()
            .filter_map(|n| {
                let p = self.pending.remove(&n)?;
                Some((n, p.paths.into_iter().collect(), p.events))
            })
            .collect()
    }

    /// How long until the next project could be due (None: nothing waits).
    pub fn next(&self, now: Instant, s: &Settings) -> Option<Duration> {
        let settle = Duration::from_millis(s.settle_ms);
        let max_wait = Duration::from_millis(s.max_wait_ms);
        self.pending
            .values()
            .map(|p| {
                let a = (p.last + settle).saturating_duration_since(now);
                let b = (p.first + max_wait).saturating_duration_since(now);
                a.min(b)
            })
            .min()
    }
}

/// A file or directory name no flush needs: editors' swap and backup files,
/// and directories the crawl never reads.
pub fn ignored_name(name: &str) -> bool {
    crate::files::skipped(name)
        || name.ends_with('~')
        || name.ends_with(".swp")
        || name.ends_with(".swx")
        || name.ends_with(".swo")
        || name == "4913"
        || name.starts_with(".#")
        || (name.starts_with('#') && name.ends_with('#'))
        || name.starts_with(".goutputstream-")
}

/// Whether git is busy in a project (a checkout, rebase or commit holds its
/// index lock).
fn git_busy(dir: &Path) -> bool {
    dir.join(".git/index.lock").exists()
}

/// The paths git ignores among these, in the checkout at `dir`. When git
/// can't say (it timed out or failed), none: nothing is dropped by mistake,
/// and the crawl that follows reads the paths and decides. A tracked file is
/// never ignored.
fn git_ignored(dir: &Path, paths: &[PathBuf]) -> BTreeSet<PathBuf> {
    GitSource::open(dir)
        .and_then(|s| s.check_ignored_batch(paths))
        .unwrap_or_default()
}

/// inotify over the projects' directories: watch descriptor to directory
/// and project.
#[cfg(target_os = "linux")]
struct Watches {
    fd: std::os::fd::OwnedFd,
    by_wd: HashMap<i32, (PathBuf, String)>,
    by_dir: HashMap<PathBuf, i32>,
    /// Directories past the watch limit (fs.inotify.max_user_watches).
    over_limit: usize,
}

#[cfg(target_os = "linux")]
const MASK: WatchFlags = WatchFlags::CLOSE_WRITE
    .union(WatchFlags::MODIFY)
    .union(WatchFlags::CREATE)
    .union(WatchFlags::DELETE)
    .union(WatchFlags::MOVED_FROM)
    .union(WatchFlags::MOVED_TO)
    .union(WatchFlags::DELETE_SELF)
    .union(WatchFlags::DONT_FOLLOW)
    .union(WatchFlags::EXCL_UNLINK);

#[cfg(target_os = "linux")]
impl Watches {
    fn new() -> Result<Watches> {
        let fd = inotify::init(CreateFlags::CLOEXEC).context("starting inotify")?;
        Ok(Watches {
            fd,
            by_wd: HashMap::new(),
            by_dir: HashMap::new(),
            over_limit: 0,
        })
    }

    /// Watches a directory for a project (a directory already watched is
    /// given the deeper project's name).
    fn add(&mut self, dir: &Path, project: &str) {
        match inotify::add_watch(&self.fd, dir, MASK) {
            Ok(wd) => {
                self.by_wd
                    .insert(wd, (dir.to_path_buf(), project.to_string()));
                self.by_dir.insert(dir.to_path_buf(), wd);
            }
            Err(rustix::io::Errno::NOSPC) => self.over_limit += 1,
            Err(_) => {}
        }
    }

    /// Whether `dir` is watched for `project` (a directory watched under a
    /// project's old name, before a rename, isn't: add gives it the new one).
    fn watches(&self, dir: &Path, project: &str) -> bool {
        self.by_dir
            .get(dir)
            .and_then(|wd| self.by_wd.get(wd))
            .is_some_and(|(_, p)| p == project)
    }

    /// Watches a new directory and what is under it (a checkout can make a
    /// tree at once), skipping what the crawl skips; returns what it added.
    fn add_tree(&mut self, dir: &Path, project: &str, git_root: Option<&Path>) -> usize {
        let mut added = 0;
        let src = git_root.and_then(|r| GitSource::open(r).ok());
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            // When git can't say, the directory is watched: an extra watch
            // costs an event or two, a missed one a stale index.
            if let Some(src) = &src
                && src
                    .check_ignored_batch(std::slice::from_ref(&d))
                    .is_ok_and(|ig| ig.contains(&d))
            {
                continue;
            }
            self.add(&d, project);
            added += 1;
            let Ok(rd) = std::fs::read_dir(&d) else {
                continue;
            };
            for e in rd.flatten() {
                let Ok(ft) = e.file_type() else { continue };
                let name = e.file_name();
                if ft.is_dir() && !ignored_name(&name.to_string_lossy()) {
                    stack.push(e.path());
                }
            }
        }
        added
    }

    fn forget(&mut self, wd: i32) {
        if let Some((dir, _)) = self.by_wd.remove(&wd) {
            self.by_dir.remove(&dir);
        }
    }

    /// Watches every directory `projects` hold that isn't watched (as at
    /// startup), and stops watching one only when its project is gone, the
    /// directory is gone, or it is in no project's list and the skip list
    /// now names a folder on its way (a directory add_tree watched that the
    /// ledger doesn't hold yet stays); (added, dropped).
    fn reconcile(&mut self, projects: &[Project]) -> (usize, usize) {
        let want: HashMap<&Path, &str> = projects
            .iter()
            .flat_map(|p| p.dirs.iter().map(move |d| (d.as_path(), p.name.as_str())))
            .collect();
        let by_name: HashMap<&str, &Project> =
            projects.iter().map(|p| (p.name.as_str(), p)).collect();
        let gone: Vec<i32> = self
            .by_wd
            .iter()
            .filter(|(_, (dir, project))| {
                if want.contains_key(dir.as_path()) {
                    return false;
                }
                let Some(p) = by_name.get(project.as_str()) else {
                    return true; // its project is gone
                };
                !dir.is_dir()
                    || dir.strip_prefix(&p.path).is_ok_and(|rel| {
                        rel.components()
                            .any(|c| ignored_name(&c.as_os_str().to_string_lossy()))
                    })
            })
            .map(|(wd, _)| *wd)
            .collect();
        for wd in &gone {
            // A watch already gone (its directory removed) errs, and is
            // forgotten all the same.
            let _ = inotify::remove_watch(&self.fd, *wd);
            self.forget(*wd);
        }
        let mut added = 0;
        for (d, name) in want {
            if !self.watches(d, name) {
                self.add(d, name);
                added += 1;
            }
        }
        (added, gone.len())
    }
}

/// Linux `inotify` platform watcher implementing the watcher seam for `run_with_feed`.
#[cfg(target_os = "linux")]
struct LinuxWatcher {
    watches: Watches,
    wake_wd: Option<i32>,
    tx: Option<mpsc::Sender<Msg>>,
}

#[cfg(target_os = "linux")]
impl LinuxWatcher {
    fn new(tx: mpsc::Sender<Msg>) -> Result<Self> {
        Ok(Self {
            watches: Watches::new()?,
            wake_wd: None,
            tx: Some(tx),
        })
    }

    fn watch_wake_dir(&mut self, dir: &Path, log: &mut impl FnMut(&str)) {
        self.wake_wd = match inotify::add_watch(
            &self.watches.fd,
            dir,
            WatchFlags::CREATE | WatchFlags::MOVED_TO | WatchFlags::MASK_ADD,
        ) {
            Ok(wd) => Some(wd),
            Err(e) => {
                log(&format!(
                    "not watching {} for the bus's sockets ({e}): an ended task feed waits for a tidy",
                    dir.display()
                ));
                None
            }
        };
    }

    fn watch_initial(&mut self, projects: &[Project], log: &mut impl FnMut(&str)) {
        for p in projects {
            for d in &p.dirs {
                self.watches.add(d, &p.name);
            }
        }
        log(&format!(
            "watching {} directories of {} projects{}",
            self.watches.by_wd.len(),
            projects.len(),
            if self.watches.over_limit > 0 {
                format!(
                    "; {} more past the inotify watch limit (raise fs.inotify.max_user_watches)",
                    self.watches.over_limit
                )
            } else {
                String::new()
            }
        ));
    }

    fn start(&mut self) -> Result<()> {
        let fd = self
            .watches
            .fd
            .try_clone()
            .context("sharing the inotify descriptor")?;
        let tx = self.tx.take().context("inotify reader already started")?;
        std::thread::spawn(move || {
            let mut buf = vec![MaybeUninit::<u8>::uninit(); 256 * 1024];
            let mut r = inotify::Reader::new(&fd, &mut buf);
            loop {
                let mut batch = Vec::new();
                match r.next() {
                    Ok(e) => batch.push((
                        e.wd(),
                        e.events(),
                        e.file_name().map(|n| n.to_string_lossy().into_owned()),
                    )),
                    Err(rustix::io::Errno::INTR) => continue,
                    Err(_) => {
                        let _ = tx.send(Msg::FsEnded);
                        return;
                    }
                }
                while !r.is_buffer_empty() {
                    match r.next() {
                        Ok(e) => batch.push((
                            e.wd(),
                            e.events(),
                            e.file_name().map(|n| n.to_string_lossy().into_owned()),
                        )),
                        Err(_) => break,
                    }
                }
                if tx.send(Msg::Fs(batch)).is_err() {
                    return;
                }
            }
        });
        Ok(())
    }

    fn reconcile(&mut self, projects: &[Project], log: &mut impl FnMut(&str)) {
        let (added, dropped) = self.watches.reconcile(projects);
        log(&format!(
            "watching {} directories of {} projects ({added} added, {dropped} dropped)",
            self.watches.by_wd.len(),
            projects.len()
        ));
    }

    fn sync_after_flush(
        &mut self,
        projects: &[Project],
        flushed_names: &[String],
        _log: &mut impl FnMut(&str),
    ) {
        for p in projects {
            if flushed_names.contains(&p.name) {
                for d in &p.dirs {
                    if !self.watches.watches(d, &p.name) {
                        self.watches.add(d, &p.name);
                    }
                }
            }
        }
    }

    fn sync_after_tidy(&mut self, projects: &[Project], _log: &mut impl FnMut(&str)) {
        for p in projects {
            for d in &p.dirs {
                if !self.watches.watches(d, &p.name) {
                    self.watches.add(d, &p.name);
                }
            }
        }
    }

    fn watched_count(&self) -> usize {
        self.watches.by_wd.len()
    }

    fn over_limit(&self) -> usize {
        self.watches.over_limit
    }

    fn ended_message() -> &'static str {
        "inotify's reader stopped"
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_batch(
        &mut self,
        batch: PlatformBatch,
        projects: &[Project],
        now: Instant,
        feed: &mut Option<FeedRunner>,
        status: &Arc<Mutex<Status>>,
        q: &mut Debounce,
        log: &mut impl FnMut(&str),
    ) {
        // The bus's directory: a socket appearing wakes the feed (and
        // is no project's activity).
        let (wakes, batch): (Vec<_>, Vec<_>) = batch
            .into_iter()
            .partition(|(wd, _, _)| self.wake_wd.is_some_and(|w| w == *wd));
        if let Some(f) = feed.as_mut() {
            for (_, _, name) in &wakes {
                if let Some(name) = name {
                    f.wake(name, status);
                }
            }
        }
        if batch.is_empty() {
            return;
        }
        let mut st = status.lock().unwrap();
        st.events += batch.len();
        drop(st);
        for (wd, flags, name) in batch {
            if flags.contains(ReadFlags::QUEUE_OVERFLOW) {
                log("inotify's queue overflowed: flushing every project");
                for p in projects {
                    q.note(&p.name, None, now);
                }
                continue;
            }
            if flags.contains(ReadFlags::IGNORED) {
                self.watches.forget(wd);
                continue;
            }
            let Some((dir, project)) = self.watches.by_wd.get(&wd).cloned() else {
                continue;
            };
            let Some(name) = name else {
                // The directory itself went (DELETE_SELF).
                q.note(&project, Some(dir), now);
                continue;
            };
            if ignored_name(&name) || crate::files::is_secret(&name) {
                continue;
            }
            let path = dir.join(&name);
            if flags.contains(ReadFlags::ISDIR)
                && (flags.contains(ReadFlags::CREATE) || flags.contains(ReadFlags::MOVED_TO))
            {
                let git_root = projects
                    .iter()
                    .find(|p| p.name == project && p.git)
                    .map(|p| p.path.clone());
                self.watches.add_tree(&path, &project, git_root.as_deref());
            }
            q.note(&project, Some(path), now);
        }
    }
}

#[cfg(target_os = "linux")]
type PlatformBatch = Vec<(i32, ReadFlags, Option<String>)>;
#[cfg(target_os = "linux")]
type PlatformWatcher = LinuxWatcher;

#[cfg(target_os = "macos")]
type PlatformBatch = crate::watch_darwin::DarwinBatch;
#[cfg(target_os = "macos")]
type PlatformWatcher = crate::watch_darwin::DarwinWatcher;

/// What the socket is asked: changed paths, or the status.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Request {
    #[serde(default)]
    pub paths: Vec<String>,
    #[serde(default)]
    pub status: bool,
    /// The roots or the skip list changed: read them again.
    #[serde(default)]
    pub reload: bool,
    /// Work items that changed in the task store (their ids; `*` is every
    /// one): their `work` rows are written again ([`Keeper::work`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub work: Vec<String>,
    /// Wake the watcher's embedder to drain `embed_queue` (poked after a remote
    /// `index.sync/v1` per-project commit, `PLAN.md §4.4C`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub embed_catchup: bool,
}

/// What the watcher says back.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Status {
    pub started: String,
    pub projects: usize,
    pub watched_dirs: usize,
    /// Directories left unwatched at the watch limit.
    pub over_limit: usize,
    pub pending: usize,
    pub flushes: usize,
    pub tidies: usize,
    pub events: usize,
    /// Paths named on the socket (hooks, the stale check).
    pub touched: usize,
    /// Of them, outside every watched project.
    pub outside: usize,
    pub last_flush: String,
    pub last_flush_at: String,
    pub last_tidy: String,
    pub last_error: String,
    /// When the last flush's rows were committed (UTC, ms), for measuring.
    pub last_commit_ms: i64,
    /// Paths queued by this request.
    #[serde(default)]
    pub queued: usize,
    /// Cards and chunk windows waiting for the embedder's server
    /// ([watch].cpu_texts).
    #[serde(default)]
    pub texts_waiting: usize,
    /// The catch-up tidy at start is running (nothing is watched yet).
    #[serde(default)]
    pub catching_up: bool,
    /// Reloads asked for (roots or the skip list changed), and when the last
    /// one finished; `reloading` while one runs (its tidy takes a while).
    #[serde(default)]
    pub reloads: usize,
    #[serde(default)]
    pub reloading: bool,
    #[serde(default)]
    pub last_reload: String,
    /// Work-item upserts done (task events and `work` lines), and what the
    /// last one did.
    #[serde(default)]
    pub work_syncs: usize,
    #[serde(default)]
    pub last_work: String,
    /// The task events' feed: `following`, `stopped: <why>`, or "" (none).
    #[serde(default)]
    pub task_events: String,
    /// Remote `index.sync/v1` embed catch-up wakes handled.
    #[serde(default)]
    pub embed_catchups: usize,
}

/// Names changed paths to the watcher at `socket` (or asks its status);
/// an error when no watcher answers.
pub fn ask(socket: &Path, req: &Request, timeout: Duration) -> Result<Status> {
    let mut s = UnixStream::connect(socket)
        .with_context(|| format!("no index watcher at {}", socket.display()))?;
    s.set_read_timeout(Some(timeout))?;
    s.set_write_timeout(Some(timeout))?;
    let mut line = serde_json::to_vec(req)?;
    line.push(b'\n');
    s.write_all(&line)?;
    let mut buf = String::new();
    BufReader::new(&s).read_line(&mut buf)?;
    serde_json::from_str(&buf).context("the index watcher's answer")
}

pub(crate) enum Msg {
    Fs(PlatformBatch),
    Touch(Vec<PathBuf>),
    Reload,
    /// Work items that changed (`*`: every one).
    Work(Vec<String>),
    /// Wake embedder for newly queued rows (e.g. after remote `index.sync/v1` commit).
    EmbedCatchup,
    /// The task events' feed returned (why).
    FeedEnded(String),
    /// The OS filesystem watcher stopped unexpectedly.
    FsEnded,
}

/// The id that stands for every work item in a [`Msg::Work`] (a resync).
pub const ALL_WORK: &str = "*";

/// The task events' side of the watcher's queue: what a [`Feed`] sends.
#[derive(Clone)]
pub struct WorkFeed {
    tx: mpsc::Sender<Msg>,
}

impl WorkFeed {
    /// These work items changed; false once the watcher is gone (the feed
    /// should return).
    pub fn ids(&self, ids: Vec<String>) -> bool {
        ids.is_empty() || self.tx.send(Msg::Work(ids)).is_ok()
    }

    /// Any of them may have changed (a feed that just subscribed, or
    /// reconnected, or an event naming none): every one is read again.
    pub fn all(&self) -> bool {
        self.ids(vec![ALL_WORK.to_string()])
    }
}

/// The task events' subscriber (the CLI's: control.sock's event
/// subscription, else bus.sock): run on its own thread, it sends what
/// changed until its transport ends, or the descriptor it is given becomes
/// readable (the watcher is stopping: it must return then).
pub type Feed = Arc<dyn Fn(&WorkFeed, RawFd) -> Result<()> + Send + Sync>;

/// A [`Feed`], and what wakes it again once it ended: a file named in
/// `wake_names` appearing in `wake_dir` (the bus's sockets, made again by a
/// bus that restarted or started after the watcher). A tidy starts it again
/// too.
#[derive(Clone)]
pub struct FeedSpec {
    pub run: Feed,
    pub wake_dir: PathBuf,
    pub wake_names: Vec<String>,
}

/// The feed's thread while the watcher runs: started, ended, started again;
/// dropped, it tells the feed to stop and joins it.
pub(crate) struct FeedRunner {
    spec: FeedSpec,
    tx: mpsc::Sender<Msg>,
    /// The feed's stop signal: dropping the writer makes the reader readable.
    stop_rd: UnixStream,
    stop_wr: Option<UnixStream>,
    handle: Option<std::thread::JoinHandle<()>>,
    on: bool,
    /// A wake file appeared while the feed was on: when it ends, it starts
    /// again at once (the bus came back before its old link broke).
    woken: bool,
}

impl FeedRunner {
    fn new(spec: FeedSpec, tx: mpsc::Sender<Msg>) -> Result<FeedRunner> {
        let (stop_rd, stop_wr) = UnixStream::pair().context("making the feed's stop signal")?;
        Ok(FeedRunner {
            spec,
            tx,
            stop_rd,
            stop_wr: Some(stop_wr),
            handle: None,
            on: false,
            woken: false,
        })
    }

    /// Starts the feed on its thread, when it isn't running.
    fn start(&mut self, status: &Arc<Mutex<Status>>) {
        if self.on {
            return;
        }
        // The last run has sent its end; its thread is done or about to be.
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        self.on = true;
        self.woken = false;
        status.lock().unwrap().task_events = "following".into();
        let run = Arc::clone(&self.spec.run);
        let wf = WorkFeed {
            tx: self.tx.clone(),
        };
        let stop = self.stop_rd.as_raw_fd();
        self.handle = Some(std::thread::spawn(move || {
            let why = match run(&wf, stop) {
                Ok(()) => "its transport ended".to_string(),
                Err(e) => format!("{e:#}"),
            };
            let _ = wf.tx.send(Msg::FeedEnded(why));
        }));
    }

    /// The feed returned: started again at once if the bus was made again
    /// meanwhile, else at the next wake file or tidy.
    fn ended(&mut self, why: &str, status: &Arc<Mutex<Status>>, log: &mut impl FnMut(&str)) {
        self.on = false;
        status.lock().unwrap().task_events = format!("stopped: {why}");
        if self.woken {
            log(&format!(
                "task events stopped ({why}); the bus was made again: subscribing again"
            ));
            self.start(status);
        } else {
            log(&format!(
                "task events stopped ({why}); subscribing again when the bus's socket appears, or at the next tidy"
            ));
        }
    }

    /// A file appeared in the wake directory.
    pub(crate) fn wake(&mut self, name: &str, status: &Arc<Mutex<Status>>) {
        if !self.spec.wake_names.iter().any(|n| n == name) {
            return;
        }
        if self.on {
            self.woken = true;
        } else {
            self.start(status);
        }
    }
}

impl Drop for FeedRunner {
    fn drop(&mut self) {
        // The reader reads EOF from now on: the feed's poll (or its cancel
        // thread) wakes and it returns.
        self.stop_wr.take();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Handles the feed's ends already queued (taken off the channel behind
/// another message), keeping the rest, in order, for later.
fn take_feed_ends(
    rx: &mpsc::Receiver<Msg>,
    backlog: &mut std::collections::VecDeque<Msg>,
    feed: &mut Option<FeedRunner>,
    status: &Arc<Mutex<Status>>,
    log: &mut impl FnMut(&str),
) {
    while let Ok(m) = rx.try_recv() {
        match (m, feed.as_mut()) {
            (Msg::FeedEnded(why), Some(f)) => f.ended(&why, status, log),
            (m, _) => backlog.push_back(m),
        }
    }
}

fn now_rfc3339() -> String {
    jiff::Timestamp::now()
        .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

/// Runs the watcher until the process ends: the tidy first (catching up),
/// then watches and flushes. `log` gets one line per flush, tidy or
/// problem.
pub fn run(
    keeper: &mut dyn Keeper,
    s: &Settings,
    socket: &Path,
    log: impl FnMut(&str),
) -> Result<()> {
    run_with_feed(keeper, s, socket, None, log)
}

/// [`run`], with the task events' [`Feed`] sending changed work items into
/// the same queue as the socket's `work` lines.
pub fn run_with_feed(
    keeper: &mut dyn Keeper,
    s: &Settings,
    socket: &Path,
    feed: Option<FeedSpec>,
    mut log: impl FnMut(&str),
) -> Result<()> {
    // The socket first, so a second watcher is refused before any work.
    if socket.exists() {
        if UnixStream::connect(socket).is_ok() {
            bail!("an index watcher already answers on {}", socket.display());
        }
        std::fs::remove_file(socket)
            .with_context(|| format!("removing the stale socket {}", socket.display()))?;
    }
    let listener =
        UnixListener::bind(socket).with_context(|| format!("listening on {}", socket.display()))?;
    let status = Arc::new(Mutex::new(Status {
        started: now_rfc3339(),
        catching_up: true,
        ..Default::default()
    }));
    let (tx, rx) = mpsc::channel::<Msg>();

    // The socket: paths into the queue; the status out. Served from the
    // start, so the status answers (and touches queue up) while the
    // catch-up tidy runs.
    {
        let tx = tx.clone();
        let status = Arc::clone(&status);
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { continue };
                let _ = conn.set_read_timeout(Some(Duration::from_secs(5)));
                let mut line = String::new();
                if BufReader::new(&conn).read_line(&mut line).is_err() {
                    continue;
                }
                let req: Request = serde_json::from_str(&line).unwrap_or_default();
                let queued = req.paths.len();
                if queued > 0 {
                    let paths = req.paths.iter().map(PathBuf::from).collect();
                    if tx.send(Msg::Touch(paths)).is_err() {
                        return;
                    }
                }
                if req.reload && tx.send(Msg::Reload).is_err() {
                    return;
                }
                if !req.work.is_empty() && tx.send(Msg::Work(req.work.clone())).is_err() {
                    return;
                }
                if req.embed_catchup && tx.send(Msg::EmbedCatchup).is_err() {
                    return;
                }
                let mut st = status.lock().map(|s| s.clone()).unwrap_or_default();
                st.queued = queued;
                let mut out = serde_json::to_vec(&st).unwrap_or_default();
                out.push(b'\n');
                let mut c = &conn;
                let _ = c.write_all(&out);
            }
        });
    }

    let mut w = PlatformWatcher::new(tx.clone())?;
    // The bus's directory, for its sockets appearing (a bus that restarted,
    // or started after the watcher): what starts an ended feed again.
    if let Some(f) = feed.as_ref() {
        w.watch_wake_dir(&f.wake_dir, &mut log);
    }
    // The task events, subscribed before the catch-up reads the store, so
    // nothing that changes meanwhile is missed (it queues behind the tidy).
    // Dropped (the watcher returning, an error below), it stops the feed
    // and joins it.
    let mut feed = match feed {
        Some(spec) => Some(FeedRunner::new(spec, tx.clone())?),
        None => None,
    };
    if let Some(f) = feed.as_mut() {
        f.start(&status);
    }

    // Catch up on what changed while nothing watched.
    let caught = keeper.tidy();
    {
        let mut st = status.lock().unwrap();
        st.catching_up = false;
        match caught {
            Ok(line) => {
                log(&format!("caught up: {line}"));
                st.tidies += 1;
                st.last_tidy = now_rfc3339();
            }
            Err(e) => log(&format!("catching up failed ({e:#}); watching anyway")),
        }
    }
    let mut last_tidy = Instant::now();
    // Messages taken off the channel while draining (reloads, the feed's
    // ends), handled next.
    let mut backlog: std::collections::VecDeque<Msg> = std::collections::VecDeque::new();
    // A feed that ended while the catch-up ran: started again now that the
    // tidy has caught up.
    take_feed_ends(&rx, &mut backlog, &mut feed, &status, &mut log);
    if let Some(f) = feed.as_mut() {
        f.start(&status);
    }

    let mut projects: Vec<Project> = keeper.projects()?;
    w.watch_initial(&projects, &mut log);
    {
        let mut st = status.lock().unwrap();
        st.projects = projects.len();
        st.watched_dirs = w.watched_count();
        st.over_limit = w.over_limit();
    }

    w.start()?;
    drop(tx);

    let mut q = Debounce::default();
    let mut activity = false;
    let mut last_activity = Instant::now();
    let tidy_quiet = Duration::from_secs(s.tidy_quiet_s);
    let tidy_every = Duration::from_secs(s.tidy_every_s);
    let mut last_catch_up = Instant::now();
    loop {
        let now = Instant::now();
        let mut wait = q.next(now, s).unwrap_or(Duration::from_secs(60));
        // Windows waiting for the embedder's server: asked again now and
        // then, with nothing else due.
        if keeper.texts_waiting() > 0 {
            if q.is_empty() && now.duration_since(last_catch_up) >= CATCH_UP_EVERY {
                last_catch_up = now;
                match keeper.catch_up() {
                    Ok(Some(line)) => log(&format!("caught up on waiting windows: {line}")),
                    Ok(None) => {}
                    Err(e) => log(&format!("catching up on waiting windows failed: {e:#}")),
                }
                status.lock().unwrap().texts_waiting = keeper.texts_waiting();
            }
            wait = wait.min(CATCH_UP_EVERY);
        }
        if activity {
            let t = (last_activity + tidy_quiet)
                .max(last_tidy + tidy_every)
                .saturating_duration_since(now);
            wait = wait.min(t);
        }
        // Held projects (git busy) are looked at again within the second.
        if !q.is_empty() {
            wait = wait.min(Duration::from_millis(250));
        }
        let next = match backlog.pop_front() {
            Some(m) => Ok(m),
            None => rx.recv_timeout(wait.max(Duration::from_millis(10))),
        };
        match next {
            Ok(Msg::Fs(batch)) => {
                let now = Instant::now();
                w.handle_batch(batch, &projects, now, &mut feed, &status, &mut q, &mut log);
            }
            Ok(Msg::Touch(paths)) => {
                let now = Instant::now();
                let mut outside = 0;
                for p in &paths {
                    // The deepest project holding the path.
                    let owner = projects
                        .iter()
                        .filter(|pr| p.starts_with(&pr.path))
                        .max_by_key(|pr| pr.path.as_os_str().len());
                    match owner {
                        Some(pr) => q.note(&pr.name, Some(p.clone()), now),
                        None => outside += 1,
                    }
                }
                let mut st = status.lock().unwrap();
                st.touched += paths.len();
                st.outside += outside;
                drop(st);
                if outside > 0 {
                    activity = true;
                    last_activity = now;
                }
            }
            Ok(Msg::Reload) => {
                // Two edits in a row cost one tidy: what else is queued is
                // kept, and further reloads go with this one.
                while let Ok(m) = rx.try_recv() {
                    match (m, feed.as_mut()) {
                        (Msg::Reload, _) => {}
                        (Msg::FeedEnded(why), Some(f)) => f.ended(&why, &status, &mut log),
                        (m, _) => backlog.push_back(m),
                    }
                }
                status.lock().unwrap().reloading = true;
                let skip = crate::files::reload_skip();
                let t = Instant::now();
                match keeper.tidy() {
                    Ok(line) => log(&format!(
                        "reloaded ({} skipped names) and tidied in {} ms: {line}",
                        skip.len(),
                        t.elapsed().as_millis()
                    )),
                    Err(e) => log(&format!(
                        "reloading: the tidy failed ({e:#}); watching what it has"
                    )),
                }
                last_tidy = Instant::now();
                match keeper.projects() {
                    Ok(ps) => {
                        projects = ps;
                        w.reconcile(&projects, &mut log);
                    }
                    Err(e) => log(&format!("reloading: listing the projects failed: {e:#}")),
                }
                let mut st = status.lock().unwrap();
                st.reloading = false;
                st.reloads += 1;
                st.last_reload = now_rfc3339();
                st.tidies += 1;
                st.last_tidy = st.last_reload.clone();
                st.projects = projects.len();
                st.watched_dirs = w.watched_count();
                st.over_limit = w.over_limit();
                st.texts_waiting = keeper.texts_waiting();
                drop(st);
                // The tidy caught up: a feed that ended (before it, or while
                // it ran) starts again.
                take_feed_ends(&rx, &mut backlog, &mut feed, &status, &mut log);
                if let Some(f) = feed.as_mut() {
                    f.start(&status);
                }
            }
            Ok(Msg::Work(ids)) => {
                // What else is queued for the same rows goes with these; the
                // rest is kept, in order.
                let mut set: BTreeSet<String> = ids.into_iter().collect();
                while let Ok(m) = rx.try_recv() {
                    match m {
                        Msg::Work(more) => set.extend(more),
                        other => backlog.push_back(other),
                    }
                }
                let ids: Vec<String> = if set.contains(ALL_WORK) {
                    vec![ALL_WORK.to_string()]
                } else {
                    set.into_iter().collect()
                };
                let t = Instant::now();
                let res = keeper.work(&ids);
                let ms = t.elapsed().as_millis();
                let what = if ids.len() > 5 {
                    format!("{} work items", ids.len())
                } else {
                    ids.join(", ")
                };
                let mut st = status.lock().unwrap();
                match res {
                    Ok(line) => {
                        st.work_syncs += 1;
                        st.last_work = format!("{} ({what}): {line}", now_rfc3339());
                        st.texts_waiting = keeper.texts_waiting();
                        log(&format!("work ({what}) in {ms} ms: {line}"));
                    }
                    Err(e) => {
                        st.last_error = format!("{e:#}");
                        log(&format!("work ({what}) failed: {e:#}"));
                    }
                }
            }
            Ok(Msg::EmbedCatchup) => {
                // Coalesce repeated embed_catchup pokes.
                while let Ok(m) = rx.try_recv() {
                    match m {
                        Msg::EmbedCatchup => {}
                        other => backlog.push_back(other),
                    }
                }
                let t = Instant::now();
                match keeper.embed_catchup() {
                    Ok(Some(line)) => {
                        let mut st = status.lock().unwrap();
                        st.embed_catchups += 1;
                        st.texts_waiting = keeper.texts_waiting();
                        log(&format!(
                            "embed catch-up in {} ms: {line}",
                            t.elapsed().as_millis()
                        ));
                    }
                    Ok(None) => {
                        let mut st = status.lock().unwrap();
                        st.embed_catchups += 1;
                        st.texts_waiting = keeper.texts_waiting();
                    }
                    Err(e) => {
                        status.lock().unwrap().last_error = format!("{e:#}");
                        log(&format!("embed catch-up failed: {e:#}"));
                    }
                }
            }
            Ok(Msg::FeedEnded(why)) => {
                if let Some(f) = feed.as_mut() {
                    f.ended(&why, &status, &mut log);
                }
            }
            Ok(Msg::FsEnded) => bail!("{}", PlatformWatcher::ended_message()),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => bail!("the watcher's readers stopped"),
        }

        // Flush what is due, all in one go.
        let now = Instant::now();
        let by_name: HashMap<&str, &Project> =
            projects.iter().map(|p| (p.name.as_str(), p)).collect();
        let due = q.due(now, s, |name| {
            by_name
                .get(name)
                .is_some_and(|p| p.git && git_busy(&p.path))
        });
        if !due.is_empty() {
            // Drop a project whose every changed path git ignores (a log,
            // a build file in a source dir): nothing of it is indexed.
            let mut names = Vec::new();
            let mut events = 0;
            for (name, paths, n) in &due {
                events += n;
                let Some(p) = by_name.get(name.as_str()) else {
                    continue;
                };
                if p.git && !paths.is_empty() {
                    let ig = git_ignored(&p.path, paths);
                    if paths.iter().all(|x| ig.contains(x)) {
                        continue;
                    }
                }
                names.push(name.clone());
            }
            if !names.is_empty() {
                activity = true;
                let t = Instant::now();
                let res = keeper.flush(&names);
                let ms = t.elapsed().as_millis();
                let mut st = status.lock().unwrap();
                match &res {
                    Ok(line) => {
                        st.flushes += 1;
                        st.texts_waiting = keeper.texts_waiting();
                        st.last_flush = format!("{} ({events} events): {line}", names.join(", "));
                        st.last_flush_at = now_rfc3339();
                        st.last_commit_ms = jiff::Timestamp::now().as_millisecond();
                        log(&format!(
                            "flushed {} ({events} events) in {ms} ms: {line}",
                            names.join(", ")
                        ));
                    }
                    Err(e) => {
                        st.last_error = format!("{e:#}");
                        log(&format!("flushing {} failed: {e:#}", names.join(", ")));
                    }
                }
                drop(st);
                // New directories the crawl now knows, and the projects' list.
                if let Ok(ps) = keeper.projects() {
                    projects = ps;
                    w.sync_after_flush(&projects, &names, &mut log);
                    let mut st = status.lock().unwrap();
                    st.projects = projects.len();
                    st.watched_dirs = w.watched_count();
                    st.over_limit = w.over_limit();
                }
                last_activity = Instant::now();
            }
        }
        st_pending(&status, q.len());

        // The tidy, once all is quiet.
        let now = Instant::now();
        if activity
            && q.is_empty()
            && now.duration_since(last_activity) >= tidy_quiet
            && now.duration_since(last_tidy) >= tidy_every
        {
            let t = Instant::now();
            match keeper.tidy() {
                Ok(line) => {
                    log(&format!("tidied in {} ms: {line}", t.elapsed().as_millis()));
                    let mut st = status.lock().unwrap();
                    st.tidies += 1;
                    st.last_tidy = now_rfc3339();
                    st.texts_waiting = keeper.texts_waiting();
                }
                Err(e) => log(&format!("the tidy failed: {e:#}")),
            }
            last_tidy = Instant::now();
            activity = false;
            take_feed_ends(&rx, &mut backlog, &mut feed, &status, &mut log);
            if let Some(f) = feed.as_mut() {
                f.start(&status);
            }
            if let Ok(ps) = keeper.projects() {
                w.sync_after_tidy(&ps, &mut log);
                projects = ps;
                let mut st = status.lock().unwrap();
                st.projects = projects.len();
                st.watched_dirs = w.watched_count();
                st.over_limit = w.over_limit();
            }
        }
    }
}

fn st_pending(status: &Arc<Mutex<Status>>, n: usize) {
    if let Ok(mut st) = status.lock() {
        st.pending = n;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> Settings {
        Settings {
            settle_ms: 1000,
            max_wait_ms: 10_000,
            git_lock_ms: 60_000,
            ..Default::default()
        }
    }

    /// A burst is one flush, after it settles; a busy project goes at the
    /// max wait; git's lock holds it, up to its own cap.
    #[test]
    fn debounce() {
        let s = settings();
        let t0 = Instant::now();
        let ms = |n: u64| t0 + Duration::from_millis(n);
        let mut q = Debounce::default();
        // A checkout's burst: 500 events over 800 ms.
        for i in 0..500u64 {
            q.note(
                "alpha",
                Some(PathBuf::from(format!("/a/f{i}"))),
                ms(i * 8 / 5),
            );
        }
        assert!(q.due(ms(900), &s, |_| false).is_empty(), "still settling");
        // The last event was at 798 ms: due 1 s after it.
        assert_eq!(q.next(ms(900), &s), Some(Duration::from_millis(898)));
        let d = q.due(ms(1800), &s, |_| false);
        assert_eq!(d.len(), 1);
        assert_eq!((d[0].0.as_str(), d[0].1.len(), d[0].2), ("alpha", 500, 500));
        assert!(q.is_empty());

        // A build writing every 500 ms never settles: it goes at 10 s.
        for i in 0..30u64 {
            q.note("beta", None, ms(10_000 + i * 500));
            let due = q.due(ms(10_000 + i * 500), &s, |_| false);
            if i * 500 >= 10_000 {
                assert_eq!(due.len(), 1, "at {i}");
                break;
            }
            assert!(due.is_empty(), "at {i}");
        }

        // Held while git's lock is there; let go at max_wait + git_lock.
        let mut q = Debounce::default();
        q.note("gamma", None, ms(0));
        assert!(q.due(ms(5_000), &s, |_| true).is_empty());
        assert!(q.due(ms(69_999), &s, |_| true).is_empty());
        assert_eq!(q.due(ms(70_000), &s, |_| true).len(), 1);
        // Two projects: each on its own clock.
        q.note("a", None, ms(0));
        q.note("b", None, ms(900));
        let d = q.due(ms(1_000), &s, |_| false);
        assert_eq!(d.iter().map(|x| x.0.as_str()).collect::<Vec<_>>(), ["a"]);
        assert_eq!(q.len(), 1);
    }

    /// A keeper that records the flushes it is asked for.
    struct Fake {
        project: Project,
        flushes: Arc<Mutex<Vec<Vec<String>>>>,
    }

    impl Keeper for Fake {
        fn projects(&mut self) -> Result<Vec<Project>> {
            Ok(vec![self.project.clone()])
        }
        fn flush(&mut self, projects: &[String]) -> Result<String> {
            self.flushes.lock().unwrap().push(projects.to_vec());
            Ok("ok".into())
        }
        fn tidy(&mut self) -> Result<String> {
            Ok("tidy".into())
        }
    }

    /// Real inotify on a temp tree: a burst is one flush; build output
    /// (target/) makes none; a delete flushes; a new directory is watched
    /// from then on; a path named on the socket flushes its project.
    #[test]
    fn watcher_end_to_end() {
        let t = tempfile::Builder::new().prefix("aiw-").tempdir().unwrap();
        let sock = t.path().join("w.sock");
        assert!(
            sock.as_os_str().len() <= 103,
            "socket path {} is {} bytes, over the 103-byte sun_path limit",
            sock.display(),
            sock.as_os_str().len()
        );
        let p = t.path().join("p");
        std::fs::create_dir_all(p.join("src")).unwrap();
        std::fs::create_dir_all(p.join("target/debug")).unwrap();
        std::fs::write(p.join("src/keep.rs"), "fn a() {}\n").unwrap();
        let flushes = Arc::new(Mutex::new(Vec::new()));
        let socket = t.path().join("w.sock");
        {
            let project = Project {
                name: "p".into(),
                path: p.clone(),
                git: false,
                dirs: vec![p.clone(), p.join("src")],
            };
            let flushes = Arc::clone(&flushes);
            let socket = socket.clone();
            std::thread::spawn(move || {
                let s = Settings {
                    settle_ms: 150,
                    max_wait_ms: 3000,
                    tidy_quiet_s: 3600,
                    ..Default::default()
                };
                let mut k = Fake { project, flushes };
                let _ = run(&mut k, &s, &socket, |_| {});
            });
        }
        let ask_status = || {
            ask(
                &socket,
                &Request {
                    status: true,
                    ..Default::default()
                },
                Duration::from_secs(2),
            )
        };
        let until = |n: usize| {
            let t0 = Instant::now();
            while flushes.lock().unwrap().len() < n && t0.elapsed() < Duration::from_secs(5) {
                std::thread::sleep(Duration::from_millis(20));
            }
            flushes.lock().unwrap().len()
        };
        let t0 = Instant::now();
        let min_watched = if cfg!(target_os = "macos") { 1 } else { 2 };
        while ask_status().map(|s| s.watched_dirs).unwrap_or(0) < min_watched {
            assert!(
                t0.elapsed() < Duration::from_secs(5),
                "the watcher didn't start"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        // A burst: 50 files over about 100 ms.
        for i in 0..50 {
            std::fs::write(p.join(format!("src/f{i}.rs")), "fn x() {}\n").unwrap();
            if i % 10 == 0 {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        assert_eq!(until(1), 1);
        std::thread::sleep(Duration::from_millis(400));
        assert_eq!(flushes.lock().unwrap().len(), 1, "one flush for the burst");
        assert_eq!(flushes.lock().unwrap()[0], ["p"]);
        // Build output: nothing.
        for i in 0..100 {
            std::fs::write(p.join(format!("target/debug/o{i}")), "x").unwrap();
        }
        std::fs::create_dir_all(p.join("target/release")).unwrap();
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(flushes.lock().unwrap().len(), 1, "target/ makes no flush");
        // A delete.
        std::fs::remove_file(p.join("src/f0.rs")).unwrap();
        assert_eq!(until(2), 2);
        // A new directory, then a file in it.
        std::fs::create_dir_all(p.join("src/new")).unwrap();
        assert_eq!(until(3), 3);
        std::fs::write(p.join("src/new/n.rs"), "fn n() {}\n").unwrap();
        assert_eq!(until(4), 4, "the new directory is watched");
        // A path named on the socket (a hook).
        let st = ask(
            &socket,
            &Request {
                paths: vec![p.join("src/keep.rs").to_string_lossy().into_owned()],
                ..Default::default()
            },
            Duration::from_secs(2),
        )
        .unwrap();
        assert_eq!(st.queued, 1);
        assert_eq!(until(5), 5);
        let st = ask_status().unwrap();
        assert_eq!((st.flushes, st.touched, st.outside), (5, 1, 0), "{st:?}");
    }

    /// A keeper whose projects a test changes, as root add and remove do.
    struct Moving {
        projects: Arc<Mutex<Vec<Project>>>,
        flushes: Arc<Mutex<Vec<Vec<String>>>>,
        tidies: Arc<Mutex<usize>>,
    }

    impl Keeper for Moving {
        fn projects(&mut self) -> Result<Vec<Project>> {
            Ok(self.projects.lock().unwrap().clone())
        }
        fn flush(&mut self, projects: &[String]) -> Result<String> {
            self.flushes.lock().unwrap().push(projects.to_vec());
            Ok("ok".into())
        }
        fn tidy(&mut self) -> Result<String> {
            *self.tidies.lock().unwrap() += 1;
            Ok("tidy".into())
        }
    }

    /// A project renamed in place (project add --name) keeps its watches,
    /// under the new name: an edit there flushes the new name, not the old.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_renamed_project_is_watched_under_its_new_name() {
        let t = tempfile::Builder::new().prefix("aiw-").tempdir().unwrap();
        let p = t.path().join("shelf");
        std::fs::create_dir_all(p.join("src")).unwrap();
        let proj = |name: &str| Project {
            name: name.into(),
            path: p.clone(),
            git: false,
            dirs: vec![p.clone(), p.join("src")],
        };
        let mut w = Watches::new().unwrap();
        assert_eq!(w.reconcile(&[proj("old")]), (2, 0));
        assert!(w.watches(&p.join("src"), "old"));
        let (_, dropped) = w.reconcile(&[proj("new")]);
        assert_eq!(dropped, 0);
        assert_eq!(w.by_wd.len(), 2);
        for d in [p.clone(), p.join("src")] {
            assert!(
                w.watches(&d, "new") && !w.watches(&d, "old"),
                "{}",
                d.display()
            );
        }
    }

    /// A reload (roots or the skip list changed) tidies, watches a new
    /// root's project, and drops the watches of one no longer indexed.
    #[test]
    fn a_reload_watches_new_roots_and_drops_old_ones() {
        let t = tempfile::Builder::new().prefix("air-").tempdir().unwrap();
        let sock = t.path().join("w.sock");
        assert!(
            sock.as_os_str().len() <= 103,
            "socket path {} is {} bytes, over the 103-byte sun_path limit",
            sock.display(),
            sock.as_os_str().len()
        );
        let proj = |name: &str| {
            let p = t.path().join(name);
            std::fs::create_dir_all(p.join("src")).unwrap();
            Project {
                name: name.into(),
                path: p.clone(),
                git: false,
                dirs: vec![p.clone(), p.join("src")],
            }
        };
        let (a, b) = (proj("a"), proj("b"));
        let projects = Arc::new(Mutex::new(vec![a.clone()]));
        let flushes = Arc::new(Mutex::new(Vec::new()));
        let tidies = Arc::new(Mutex::new(0));
        let socket = t.path().join("w.sock");
        {
            let mut k = Moving {
                projects: Arc::clone(&projects),
                flushes: Arc::clone(&flushes),
                tidies: Arc::clone(&tidies),
            };
            let socket = socket.clone();
            std::thread::spawn(move || {
                let s = Settings {
                    settle_ms: 100,
                    max_wait_ms: 3000,
                    tidy_quiet_s: 3600,
                    ..Default::default()
                };
                let _ = run(&mut k, &s, &socket, |_| {});
            });
        }
        let req = |reload: bool| {
            ask(
                &socket,
                &Request {
                    status: true,
                    reload,
                    ..Default::default()
                },
                Duration::from_secs(2),
            )
        };
        let wait = |f: &dyn Fn(&Status) -> bool| {
            let t0 = Instant::now();
            loop {
                if let Ok(st) = req(false)
                    && f(&st)
                {
                    return st;
                }
                assert!(t0.elapsed() < Duration::from_secs(5), "{:?}", req(false));
                std::thread::sleep(Duration::from_millis(20));
            }
        };
        let initial_watched = if cfg!(target_os = "macos") { 1 } else { 2 };
        wait(&|st| st.watched_dirs == initial_watched);
        // Root b added, a removed: one reload.
        *projects.lock().unwrap() = vec![b.clone()];
        req(true).unwrap();
        let st = wait(&|st| st.reloads == 1);
        assert_eq!(
            (st.projects, st.watched_dirs),
            (1, initial_watched),
            "{st:?}"
        );
        assert_eq!(*tidies.lock().unwrap(), 2, "the catch-up and the reload's");
        std::fs::write(b.path.join("src/x.rs"), "fn x() {}\n").unwrap();
        let t0 = Instant::now();
        while flushes.lock().unwrap().is_empty() && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(flushes.lock().unwrap().clone(), vec![vec!["b".to_string()]]);
        std::fs::write(a.path.join("src/y.rs"), "fn y() {}\n").unwrap();
        std::thread::sleep(Duration::from_millis(400));
        assert_eq!(flushes.lock().unwrap().len(), 1, "a is no longer watched");
        // A directory made since (watched by add_tree, not in the ledger's
        // list yet) stays watched across a reload.
        std::fs::create_dir_all(b.path.join("src/new")).unwrap();
        let t0 = Instant::now();
        while flushes.lock().unwrap().len() < 2 && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(20));
        }
        req(true).unwrap();
        let st = wait(&|st| st.reloads == 2 && !st.reloading);
        let after_new_dir = if cfg!(target_os = "macos") { 1 } else { 3 };
        assert_eq!(st.watched_dirs, after_new_dir, "{st:?}");
        std::fs::write(b.path.join("src/new/n.rs"), "fn n() {}\n").unwrap();
        let t0 = Instant::now();
        while flushes.lock().unwrap().len() < 3 && t0.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            flushes.lock().unwrap().len(),
            3,
            "the new directory is still watched"
        );
    }

    /// A keeper that says when each tidy ends and what work it is asked.
    struct WorkFake {
        tidied: mpsc::Sender<()>,
        works: mpsc::Sender<Vec<String>>,
    }

    impl Keeper for WorkFake {
        fn projects(&mut self) -> Result<Vec<Project>> {
            Ok(Vec::new())
        }
        fn flush(&mut self, _: &[String]) -> Result<String> {
            Ok("ok".into())
        }
        fn tidy(&mut self) -> Result<String> {
            let _ = self.tidied.send(());
            Ok("tidy".into())
        }
        fn work(&mut self, ids: &[String]) -> Result<String> {
            let _ = self.works.send(ids.to_vec());
            Ok(format!("{} rows", ids.len()))
        }
    }

    /// Runs the watcher with a fake keeper and `feed` (waking on `wake_dir`'s
    /// `control.sock`) on a thread; its socket, tidies, work asked, and log.
    fn run_fed(
        feed: Feed,
        wake_dir: &Path,
    ) -> (
        tempfile::TempDir,
        PathBuf,
        mpsc::Receiver<()>,
        mpsc::Receiver<Vec<String>>,
        mpsc::Receiver<String>,
    ) {
        let t = tempfile::Builder::new().prefix("aiw-").tempdir().unwrap();
        let socket = t.path().join("w.sock");
        let (tidied_tx, tidied) = mpsc::channel();
        let (works_tx, works) = mpsc::channel();
        let (log_tx, logs) = mpsc::channel();
        let spec = FeedSpec {
            run: feed,
            wake_dir: wake_dir.to_path_buf(),
            wake_names: vec!["control.sock".into()],
        };
        let sock = socket.clone();
        std::thread::spawn(move || {
            let s = Settings {
                tidy_quiet_s: 3600,
                ..Default::default()
            };
            let mut k = WorkFake {
                tidied: tidied_tx,
                works: works_tx,
            };
            let _ = run_with_feed(&mut k, &s, &sock, Some(spec), |line| {
                let _ = log_tx.send(line.to_string());
            });
        });
        (t, socket, tidied, works, logs)
    }

    /// Waits for a log line containing `what` (the watcher's own report).
    fn wait_log(logs: &mpsc::Receiver<String>, what: &str) {
        loop {
            let line = logs
                .recv_timeout(Duration::from_secs(20))
                .unwrap_or_else(|_| panic!("no log line with {what:?}"));
            if line.contains(what) {
                return;
            }
        }
    }

    /// The work feed: a `{"work":[...]}` line on the socket makes the keeper
    /// upsert those ids; the task events' feed is the same queue; a feed that
    /// ended starts again after the next tidy (a reload's). Every wait is on
    /// the watcher's own reports (channels, its log), never a sleep.
    #[test]
    fn work_lines_and_the_task_feed_reach_the_keeper() {
        let bus = tempfile::Builder::new().prefix("aib-").tempdir().unwrap();
        // The feed: one item each time it runs, then its transport "ends"
        // when the test says.
        let runs = Arc::new(Mutex::new(0usize));
        let (end_tx, end_rx) = mpsc::channel::<()>();
        let end_rx = Arc::new(Mutex::new(end_rx));
        let feed: Feed = {
            let runs = Arc::clone(&runs);
            Arc::new(move |wf: &WorkFeed, _stop: RawFd| {
                let n = {
                    let mut r = runs.lock().unwrap();
                    *r += 1;
                    *r
                };
                wf.ids(vec![format!("hub-t{n}")]);
                let _ = end_rx.lock().unwrap().recv();
                Ok(())
            })
        };
        let (_t, socket, tidied, works, logs) = run_fed(feed, bus.path());
        let bound = Duration::from_secs(20);
        // The catch-up tidy: the socket is bound and the feed started first.
        tidied.recv_timeout(bound).expect("the catch-up tidy");
        assert_eq!(
            works.recv_timeout(bound).unwrap(),
            ["hub-t1"],
            "the feed's item"
        );
        // A line on the socket.
        let ask_work = |ids: &[&str]| {
            ask(
                &socket,
                &Request {
                    work: ids.iter().map(|s| s.to_string()).collect(),
                    ..Default::default()
                },
                Duration::from_secs(5),
            )
            .unwrap()
        };
        ask_work(&["hub-t9"]);
        assert_eq!(works.recv_timeout(bound).unwrap(), ["hub-t9"]);
        ask_work(&[ALL_WORK]);
        assert_eq!(works.recv_timeout(bound).unwrap(), [ALL_WORK]);
        // The feed ends; status reports it stopped until a reload's tidy starts
        // it again. Query status before triggering reload (the socket thread
        // enqueues Msg::Reload before snapshotting Status, so a reload's own
        // reply can legitimately observe the restarted "following" state).
        end_tx.send(()).unwrap();
        wait_log(&logs, "task events stopped");
        let st = ask(&socket, &Request::default(), Duration::from_secs(5)).unwrap();
        assert!(st.task_events.starts_with("stopped"), "{st:?}");
        ask(
            &socket,
            &Request {
                reload: true,
                ..Default::default()
            },
            Duration::from_secs(5),
        )
        .unwrap();
        tidied.recv_timeout(bound).expect("the reload's tidy");
        assert_eq!(works.recv_timeout(bound).unwrap(), ["hub-t2"], "fed again");
        assert_eq!(*runs.lock().unwrap(), 2);
        let st = ask(&socket, &Request::default(), Duration::from_secs(5)).unwrap();
        assert_eq!(st.task_events, "following", "{st:?}");
    }

    /// A feed that ended because the bus wasn't there (a watcher started
    /// first, a bus restarted) subscribes again when the bus's socket
    /// appears in its directory: no tidy, no file activity, no timer.
    #[test]
    fn an_ended_feed_starts_again_when_the_bus_socket_appears() {
        let bus = tempfile::Builder::new().prefix("aib-").tempdir().unwrap();
        let sock = bus.path().join("control.sock");
        let feed: Feed = {
            let sock = sock.clone();
            Arc::new(move |wf: &WorkFeed, stop: RawFd| {
                if !sock.exists() {
                    anyhow::bail!("no bus here yet");
                }
                wf.ids(vec!["hub-t5".into()]);
                // Subscribed until the watcher stops: reads EOF then.
                let mut byte = [0u8; 1];
                loop {
                    // SAFETY: the watcher keeps `stop` open while the feed runs.
                    let rc = unsafe { libc::read(stop, byte.as_mut_ptr().cast(), 1) };
                    if rc < 0
                        && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
                    {
                        continue;
                    }
                    break;
                }
                Ok(())
            })
        };
        let (_t, _socket, tidied, works, logs) = run_fed(feed, bus.path());
        tidied
            .recv_timeout(Duration::from_secs(20))
            .expect("the catch-up tidy");
        wait_log(&logs, "when the bus's socket appears");
        assert!(works.try_recv().is_err(), "nothing fed without a bus");
        // The bus makes its socket.
        std::fs::write(&sock, "").unwrap();
        assert_eq!(
            works.recv_timeout(Duration::from_secs(20)).unwrap(),
            ["hub-t5"],
            "subscribed again"
        );
    }

    /// Real filesystem activity triggers a quiet-period tidy after its flush,
    /// while a gitignored-only burst (such as build output outside the skip
    /// list) triggers neither a flush nor a spurious tidy.
    #[test]
    fn filesystem_activity_triggers_tidy_and_gitignored_only_does_not() {
        struct ActivityFake {
            project: Project,
            flushed: mpsc::Sender<Vec<String>>,
            tidied: mpsc::Sender<()>,
        }

        impl Keeper for ActivityFake {
            fn projects(&mut self) -> Result<Vec<Project>> {
                Ok(vec![self.project.clone()])
            }
            fn flush(&mut self, projects: &[String]) -> Result<String> {
                let _ = self.flushed.send(projects.to_vec());
                Ok("ok".into())
            }
            fn tidy(&mut self) -> Result<String> {
                let _ = self.tidied.send(());
                Ok("tidy".into())
            }
        }

        let t = tempfile::Builder::new().prefix("ait-").tempdir().unwrap();
        let root = std::fs::canonicalize(t.path()).unwrap();
        let p = root.join("p");
        std::fs::create_dir_all(p.join("src")).unwrap();
        std::fs::create_dir_all(p.join(".ignored_build")).unwrap();
        std::fs::write(p.join(".gitignore"), "*.log\n.ignored_build/\n").unwrap();
        let git_ok = std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(&p)
            .status()
            .expect("git init")
            .success();
        assert!(git_ok, "git init failed");

        let socket = t.path().join("w.sock");
        let (flushed_tx, flushed_rx) = mpsc::channel();
        let (tidied_tx, tidied_rx) = mpsc::channel();
        {
            let project = Project {
                name: "p".into(),
                path: p.clone(),
                git: true,
                dirs: vec![p.clone(), p.join("src")],
            };
            let socket = socket.clone();
            std::thread::spawn(move || {
                let s = Settings {
                    settle_ms: 80,
                    max_wait_ms: 500,
                    tidy_quiet_s: 0,
                    tidy_every_s: 0,
                    ..Default::default()
                };
                let mut k = ActivityFake {
                    project,
                    flushed: flushed_tx,
                    tidied: tidied_tx,
                };
                let _ = run(&mut k, &s, &socket, |_| {});
            });
        }

        let ask_req = |req: Request| ask(&socket, &req, Duration::from_secs(2));
        let wait_status = |pred: &dyn Fn(&Status) -> bool| {
            let t0 = Instant::now();
            loop {
                if let Ok(st) = ask_req(Request {
                    status: true,
                    ..Default::default()
                }) && pred(&st)
                {
                    return st;
                }
                assert!(
                    t0.elapsed() < Duration::from_secs(10),
                    "timed out waiting for status: {:?}",
                    ask_req(Request {
                        status: true,
                        ..Default::default()
                    })
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        };

        // Initial catch-up tidy + watches live.
        tidied_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("catch-up tidy");
        let min_watched = if cfg!(target_os = "macos") { 1 } else { 2 };
        let baseline = wait_status(&|st| st.watched_dirs >= min_watched);

        // 1. Gitignored-only burst: writes into watched `src/` (`*.log`) and an
        // unskipped gitignored directory (`.ignored_build/`).
        std::fs::write(p.join("src/noise.log"), "ignored\n").unwrap();
        std::fs::write(p.join(".ignored_build/out.o"), "ignored\n").unwrap();

        // Confirm the OS watcher delivered the ignored write, then fence through
        // the main loop until the debounce queue drains and the tidy check runs.
        wait_status(&|st| st.events > baseline.events);
        ask_req(Request {
            embed_catchup: true,
            ..Default::default()
        })
        .unwrap();
        wait_status(&|st| st.embed_catchups >= 1);
        wait_status(&|st| st.pending == 0);
        ask_req(Request {
            embed_catchup: true,
            ..Default::default()
        })
        .unwrap();
        wait_status(&|st| st.embed_catchups >= 2);

        assert!(
            flushed_rx.try_recv().is_err(),
            "gitignored-only burst must not flush"
        );
        assert!(
            tidied_rx.try_recv().is_err(),
            "gitignored-only burst must not trigger a tidy"
        );

        // 2. Real non-ignored filesystem edit must flush AND trigger a tidy.
        std::fs::write(p.join("src/real.rs"), "pub fn ok() {}\n").unwrap();
        assert_eq!(
            flushed_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("flush after real edit"),
            vec!["p".to_string()]
        );
        tidied_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("filesystem activity must trigger a quiet-period tidy");
    }

    #[test]
    fn names() {
        for n in [
            "target",
            "node_modules",
            ".git",
            "x.rs~",
            ".x.rs.swp",
            "4913",
            ".#x",
        ] {
            assert!(ignored_name(n), "{n}");
        }
        for n in ["src", "main.rs", "README.md", "build.rs"] {
            assert!(!ignored_name(n), "{n}");
        }
    }
}
