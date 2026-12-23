//! `agent index` and its subcommands (no Go file: new in the Rust build;
//! docs/INDEX.md). The index is agent_index's; this file parses flags and
//! prints. It lives in `index.db`, beside this binary's `rmuxai.db`.
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use agent_index::pg::Pg;
use agent_index::remote;
use agent_index::view::{self, Resolved};
use agent_index::{CrawlOptions, Index, NoSemantic, SearchOptions};
use anyhow::Context as _;
use serde::Serialize;

use super::command::{ArgRule, Def, Doc};
use super::flags;
use super::index_remote::{ViewFlags, ViewTarget, run_remote_view, view_target};
use super::root::Ctx;

// `agent index`

pub const DOC: Doc = Doc {
    use_line: "index",
    short: "Find things across the dev tree: search, show and map its projects",
    long: r#"Index is one queryable map of the trees you add: every project, directory,
file, symbol and doc section gets a stable id (alpha:src/lib.rs,
alpha:src/lib.rs#parse, alpha:docs/X.md#a-heading), its place in the tree,
edges to other entities (depends-on, documented-by, tests, co-changes),
and a short summary. Ask it before grep and find: search ranks entities
and gives their paths, show . says where you are and what is here, and
tree PROJECT --depth 1 prints a project's map.

Opt-in: agent index root add DIR adds a parent tree where every directory
directly under it becomes a project, a repo or not; agent index project add DIR
adds one standalone directory (or nested repo) as a single project without
adding its parent tree. agent index crawl reads them. A crawl is cheap and
incremental: it re-reads only files whose git blob (or, outside git, content
hash) changed, and carries renamed files' summaries and labels over, keeping
the old id as an alias. It never indexes .env*, *.pem, *.key, id_* or *.p12
files, reads no file over 1 MB or binary file (an entity, no content), and
never follows a symlink out of its project.

Summaries in this version are seeds: what the code itself says (a crate's
description and //! doc, a Go package comment, a docstring, a doc's first
paragraph, a README's first paragraph for its directory, doc comments).
Freshness reads seed (only a seed exists), fresh, stale or none.

The index lives in index.db beside this binary's rmuxai.db; everything
but labels a person or a glossary added is rebuilt by crawl --rebuild."#,
    example: r#"  agent index root add ~/dev
  agent index project add ~/dev/alpha
  agent index crawl
  agent index search "word wall"
  agent index show .
  agent index tree alpha --depth 1"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

pub fn def() -> Def {
    Def::group(
        &DOC,
        vec![
            root_def(),
            skip_def(),
            project_def(),
            crawl_def(),
            sync_def(),
            push_def(),
            summarize_def(),
            config_def(),
            serve_def(),
            embed_def(),
            search_def(),
            super::index_brief::brief_def(),
            show_def(),
            tree_def(),
            related_def(),
            stale_def(),
            usage_def(),
            misses_def(),
            gaps_def(),
            index_eval::eval_def(),
            watch_def(),
            touch_def(),
            alias_def(),
            lexicon_def(),
        ],
    )
}

// `agent index watch`

pub const WATCH: Doc = Doc {
    use_line: "watch",
    short: "Keep the pg store current as files change (a file watcher)",
    long: r#"Watch keeps the pg store current with no one running a crawl. It first
catches up (a full crawl, sync and embed), then watches every indexed
directory of the full-depth projects with inotify (never target/,
node_modules/, .git/ or the other build output the crawl skips, so a build
makes no events). A changed project is flushed once its files have been
quiet for [watch].settle_ms (1 s), or [watch].max_wait_ms (10 s) after its
first change however busy it stays, and held while git holds
.git/index.lock: a crawl of that project, a sync of its rows in one
transaction, and the embed of the cards that changed. A changed file shows
its seed until the next summary batch (agent index stale lists it). The
tidy (a full crawl and sync: edges across projects, importance, word
counts, new projects, memory, friction and sessions) runs once all has been
quiet for [watch].tidy_quiet_s, at most every [watch].tidy_every_s.

Its socket ([watch].socket, else index-watch.sock beside the ledger) takes
changed paths from agent index touch (an edit hook) and from search's stale
check. It never summarizes and never uses the GPU. One line per flush goes
to stderr. --status asks a running watcher what it has done."#,
    example: r#"  agent index watch
  agent index watch --status"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct WatchArgs {
    #[arg(long = "status", help = "Ask the running watcher what it has done")]
    pub status: bool,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the status as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn watch_def() -> Def {
    leaf!(WATCH, WatchArgs, run_watch)
}

/// The watcher's side of the index: the ledger, the store and the embedder.
#[cfg(target_os = "linux")]
struct Keep<'a> {
    ctx: &'a Ctx,
    ix: Index,
    pg: Pg,
    /// Each live model (vecs::live) with its encoder: the server first when
    /// [embedder].endpoint names one, else (or when it doesn't answer) the
    /// CPU.
    #[cfg(feature = "embed")]
    models: Vec<(
        agent_index::pg::vecs::Live,
        agent_index::embed_models::Shared,
    )>,
    /// Cards and windows a flush left for the embedder's server
    /// ([watch].cpu_texts).
    #[cfg(feature = "embed")]
    waiting: agent_index::pg::embed_pg::Waiting,
}

/// Gives freed heap back to the system: a tidy's full sync holds the whole
/// ledger (gigabytes at a dev tree's size), a big checkout's flush
/// thousands of rows, and the watcher should idle small between them.
#[cfg(target_os = "linux")]
fn trim() {
    #[cfg(target_env = "gnu")]
    // SAFETY: malloc_trim only releases free heap pages.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(target_os = "linux")]
impl Keep<'_> {
    /// Embeds what the sync changed with every live model (a flush: the
    /// cards it queued and the chunks it cut again; the tidy: everything a
    /// vector is missing for); how many, and by model.
    fn embed(&mut self, full: bool, rechunked: &[String]) -> anyhow::Result<(usize, String)> {
        #[cfg(feature = "embed")]
        if !self.models.is_empty() {
            use agent_index::embed::Encode;
            use agent_index::pg::{embed_pg, vecs};
            let models: Vec<(&vecs::Live, &(dyn Encode + Sync))> = self
                .models
                .iter()
                .map(|(l, e)| (l, e.as_ref() as &(dyn Encode + Sync)))
                .collect();
            let r = embed_pg::keep_up(&self.pg, &models, full, rechunked, &mut self.waiting)?;
            return Ok((r.embedded, r.parts.join("; ")));
        }
        let _ = (full, rechunked);
        Ok((0, String::new()))
    }
}

#[cfg(target_os = "linux")]
impl agent_index::watch::Keeper for Keep<'_> {
    fn projects(&mut self) -> anyhow::Result<Vec<agent_index::watch::Project>> {
        let mut out = Vec::new();
        let mut st = self.ix.conn.prepare(
            "SELECT path FROM entities WHERE project = ?1 AND kind IN ('project', 'dir')",
        )?;
        for p in agent_index::roots::list_projects(&self.ix.conn)? {
            if !matches!(p.crawled_depth.as_str(), "full" | "files") {
                continue;
            }
            let dirs: Vec<PathBuf> = st
                .query_map([&p.name], |r| r.get::<_, String>(0))?
                .filter_map(Result::ok)
                .map(PathBuf::from)
                .collect();
            out.push(agent_index::watch::Project {
                path: PathBuf::from(&p.path),
                git: p.is_git,
                name: p.name,
                dirs,
            });
        }
        Ok(out)
    }

    fn flush(&mut self, projects: &[String]) -> anyhow::Result<String> {
        let c = agent_index::crawl(
            &mut self.ix,
            &CrawlOptions {
                projects: projects.to_vec(),
                quick: true,
                ..Default::default()
            },
        )?;
        let t = std::time::Instant::now();
        let s = agent_index::pg::sync::sync_projects(&self.ix.conn, &self.pg, projects)?;
        let sync_ms = t.elapsed().as_millis();
        let t = std::time::Instant::now();
        let (e, by_model) = self.embed(false, &s.rechunked)?;
        let embed_ms = t.elapsed().as_millis();
        trim();
        let sum = |f: fn(&agent_index::ProjectReport) -> usize| -> usize {
            c.projects.iter().map(f).sum()
        };
        let by_model = if by_model.is_empty() {
            by_model
        } else {
            format!(" [{by_model}]")
        };
        Ok(format!(
            "files {} added, {} changed, {} removed, {} renamed; {} rows written, {} removed, {} files cut into {} chunks; {} embedded{by_model} (crawl {} ms, sync {sync_ms} ms, embed {embed_ms} ms)",
            sum(|p| p.added),
            sum(|p| p.changed),
            sum(|p| p.removed),
            sum(|p| p.renamed),
            s.written,
            s.deleted,
            s.chunked_files,
            s.chunks,
            e,
            c.ms
        ))
    }

    fn tidy(&mut self) -> anyhow::Result<String> {
        let c = agent_index::crawl(
            &mut self.ix,
            &CrawlOptions {
                force_edges: true,
                ..Default::default()
            },
        )?;
        let s = sync_pg(self.ctx, &self.ix, &self.pg, false)?;
        let (e, _) = self.embed(true, &[])?;
        trim();
        let changed: usize = c
            .projects
            .iter()
            .map(|p| p.added + p.changed + p.removed + p.renamed)
            .sum();
        Ok(format!(
            "{changed} files changed in {} projects; {} rows written, {} removed; {e} embedded",
            c.projects.len(),
            s.written,
            s.deleted
        ))
    }

    /// These work items read again from where this host reads them (the
    /// store here, or the hub's), and their `work` rows alone written or
    /// removed; `*` reads every one, and removes the rows of items gone.
    fn work(&mut self, ids: &[String]) -> anyhow::Result<String> {
        use agent_index::pg::{side, sync};
        let Some(source) = work_source(self.ctx, &self.pg.cfg)? else {
            return Ok("the work corpus is off ([friction].off)".into());
        };
        let projects: Vec<(String, String)> = agent_index::roots::list_projects(&self.ix.conn)?
            .into_iter()
            .map(|p| (p.name, p.path))
            .collect();
        // Every item: the corpus becomes exactly these (its rows, and the
        // friction rows before it, read under the sync's lock).
        let (notes, r) = if ids.iter().any(|i| i == agent_index::watch::ALL_WORK) {
            let notes = work_notes(self.ctx, &source, &projects, None)?;
            let r = sync::sync_side_ids(&self.pg, side::WORK, &notes, None)?;
            (notes, r)
        } else {
            let notes = work_notes(self.ctx, &source, &projects, Some(ids))?;
            let (notes, note_ids) = work_upsert_ids(notes, ids);
            let r = sync::sync_side_ids(&self.pg, side::WORK, &notes, Some(&note_ids))?;
            (notes, r)
        };
        let (e, _) = self.embed(false, &r.rechunked)?;
        Ok(format!(
            "{} rows written, {} removed, {} unchanged; {} chunks; {e} embedded",
            r.written,
            r.deleted,
            notes.len().saturating_sub(r.written),
            r.chunks
        ))
    }

    fn texts_waiting(&self) -> usize {
        #[cfg(feature = "embed")]
        return self.waiting.texts();
        #[cfg(not(feature = "embed"))]
        0
    }

    /// Only once the embedder's server answers its /health again: while it's
    /// down (a summary batch stops it for half an hour or more) the waiting
    /// texts wait, rather than the CPU taking a few every 30 s.
    fn catch_up(&mut self) -> anyhow::Result<Option<String>> {
        if self.texts_waiting() == 0 {
            return Ok(None);
        }
        #[cfg(feature = "embed")]
        if self
            .models
            .iter()
            .any(|(_, e)| e.server_back() == Some(false))
        {
            return Ok(None);
        }
        let (e, by_model) = self.embed(false, &[])?;
        Ok((e > 0).then_some(by_model))
    }

    /// Triggered by remote `index.sync/v1` commits (`Request { embed_catchup: true }`):
    /// drains newly queued remote entities in `embed_queue` immediately.
    fn embed_catchup(&mut self) -> anyhow::Result<Option<String>> {
        #[cfg(feature = "embed")]
        if self
            .models
            .iter()
            .any(|(_, e)| e.server_back() == Some(false))
        {
            return Ok(None);
        }
        let (e, by_model) = self.embed(false, &[])?;
        Ok((e > 0).then_some(by_model))
    }
}

#[cfg(target_os = "linux")]
fn run_watch(ctx: &Ctx, a: &WatchArgs) -> anyhow::Result<()> {
    use agent_index::watch;
    let cfg = load_config(&a.config)?.config;
    // bge's cards go on [watch].embed_workers threads, each product on one
    // (light beside the person's work). A larger model on the CPU (Qwen3,
    // when its server is down) goes a text at a time on every core instead:
    // about 3.5 s a window, against 28 on one thread.
    #[cfg(feature = "embed")]
    let small_models = agent_index::pg::vecs::live(&cfg)
        .map(|v| v.iter().all(|l| l.model.legacy_cards))
        .unwrap_or(true);
    #[cfg(feature = "embed")]
    if small_models {
        // SAFETY: before anything starts a thread (loading the
        // configuration starts none; see run_embed).
        unsafe { agent_index::embed::single_threaded_products() };
    }
    let ledger = cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path));
    let socket = cfg.watch_socket(&ledger);
    if a.status {
        // A watcher that just started may not have read its socket yet (or
        // be busy): asked again a few times before saying so.
        let req = watch::Request {
            status: true,
            ..Default::default()
        };
        let mut tries = 0;
        let st = loop {
            match watch::ask(&socket, &req, std::time::Duration::from_secs(5)) {
                Ok(st) => break st,
                Err(_) if tries < 3 && socket.exists() => {
                    tries += 1;
                    std::thread::sleep(std::time::Duration::from_secs(1));
                }
                Err(e) => {
                    return Err(e.context(format!(
                        "the index watcher at {} didn't answer its status in {} tries",
                        socket.display(),
                        tries + 1
                    )));
                }
            }
        };
        if a.json {
            return ctx.print_json(&st);
        }
        if st.catching_up {
            return ctx.write_out(&format!(
                "Catching up since {}: the tidy that starts the watcher is running (a full crawl and sync); nothing is watched until it ends.\n",
                st.started
            ));
        }
        return ctx.write_out(&format!(
            "Watching {} directories of {} projects since {}{}; {} events, {} paths named on the socket ({} outside every project), {} flushes, {} tidies, {} projects waiting.\nLast flush ({}): {}\nLast tidy: {}\n{}{}{}",
            st.watched_dirs,
            st.projects,
            st.started,
            if st.over_limit > 0 {
                format!(" ({} more past the inotify watch limit)", st.over_limit)
            } else {
                String::new()
            },
            st.events,
            st.touched,
            st.outside,
            st.flushes,
            st.tidies,
            st.pending,
            if st.last_flush_at.is_empty() { "none" } else { &st.last_flush_at },
            st.last_flush,
            if st.last_tidy.is_empty() { "none" } else { &st.last_tidy },
            if st.task_events.is_empty() && st.work_syncs == 0 {
                String::new()
            } else {
                format!(
                    "Work items: task events {}; {} upserts{}.\n",
                    if st.task_events.is_empty() { "not followed" } else { &st.task_events },
                    st.work_syncs,
                    if st.last_work.is_empty() {
                        String::new()
                    } else {
                        format!(", the last {}", st.last_work)
                    }
                )
            },
            if st.texts_waiting > 0 {
                format!(
                    "{} cards and chunk windows wait for the embedder's server (the CPU takes [watch].cpu_texts a flush).\n",
                    st.texts_waiting
                )
            } else {
                String::new()
            },
            if st.last_error.is_empty() {
                String::new()
            } else {
                format!("Last error: {}\n", st.last_error)
            }
        ));
    }
    if !cfg.wants_pg("pg")? {
        unreachable!("pg asked");
    }
    let (url, schema) = pg_target(&cfg)?;
    let pg = Pg::connect_with(&url, &schema, cfg.clone())?;
    let ix = Index::open(&ledger)?;
    // Fail now, not at the first flush, when the schema is another
    // ledger's.
    let theirs = agent_index::pg::sync::synced_ledger(&pg)?;
    let mine = std::fs::canonicalize(&ledger)
        .unwrap_or_else(|_| ledger.clone())
        .to_string_lossy()
        .into_owned();
    if !theirs.is_empty() && theirs != mine {
        anyhow::bail!(
            "schema {schema} is synced from the ledger {theirs}, not {mine}: set [ledger].path to it (or move the schema with agent index sync --adopt-ledger)"
        );
    }
    #[cfg(feature = "embed")]
    let models = {
        use agent_index::{embed_models, pg::vecs};
        let load = || -> anyhow::Result<Vec<(vecs::Live, embed_models::Shared)>> {
            check_embedder(&cfg)?;
            vecs::live(&cfg)?
                .into_iter()
                .map(|l| {
                    let workers = if small_models {
                        cfg.watch.embed_workers
                    } else {
                        1
                    };
                    let e = embed_models::load_model(&cfg.embedder, &l.model.name, workers)?;
                    Ok((l, e))
                })
                .collect()
        };
        match load() {
            Ok(m) => m,
            Err(e) => {
                ctx.hint(format!("watching without the embedder: changed cards keep their old vectors until agent index embed ({e:#})"));
                Vec::new()
            }
        }
    };
    #[cfg(not(feature = "embed"))]
    ctx.hint("watching without the embedder (this agent was built without it): changed cards keep their old vectors until agent index embed");
    ctx.notice(format!(
        "Watching for schema {schema} (ledger {}), socket {}; catching up first.",
        ledger.display(),
        socket.display()
    ));
    let mut keep = Keep {
        ctx,
        ix,
        pg,
        #[cfg(feature = "embed")]
        models,
        #[cfg(feature = "embed")]
        waiting: Default::default(),
    };
    // The task events (control.sock's subscription, else bus.sock's) feed
    // the work items that change into the same queue.
    // It starts again when the bus makes its sockets (a restart, or a bus
    // that starts after the watcher).
    let feed: Option<watch::FeedSpec> = match work_source(ctx, &cfg)? {
        None => None,
        Some(_) => {
            let bus_dir = PathBuf::from(ctx.cfg().bus_dir());
            let sock = super::bus_control::control_socket_path(&bus_dir);
            let connector = ctx.bus_connector();
            let run: watch::Feed = std::sync::Arc::new(move |wf: &watch::WorkFeed, stop| {
                super::task_watch::follow_task_changes(&sock, &connector, stop, &mut |c| match c {
                    super::task_watch::TaskChange::Id(id) => wf.ids(vec![id]),
                    super::task_watch::TaskChange::All => wf.all(),
                })
            });
            Some(watch::FeedSpec {
                run,
                wake_dir: bus_dir,
                wake_names: vec![
                    super::bus_control::BUS_CONTROL_SOCKET_FILE.to_string(),
                    agent_bus::BUS_SOCKET_FILE.to_string(),
                ],
            })
        }
    };
    // Register the watcher-owned `index.sync/v1` listener on `<bus_dir>/data.sock`
    // (single Postgres schema writer, `PLAN.md §4.4C`, `J7`). Stays active for the
    // lifetime of the watcher; FD close unregisters immediately (zero TTL timers).
    let _sync_listener = start_index_sync_listener(
        PathBuf::from(ctx.cfg().bus_dir()),
        url.clone(),
        schema.clone(),
        cfg.clone(),
        socket.clone(),
        ctx.cfg().host.clone(),
    );

    watch::run_with_feed(&mut keep, &cfg.watch, &socket, feed, |line| {
        eprintln!(
            "{} {line}",
            jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f")
        );
    })
}

/// Guard owning the watcher's background `<bus_dir>/data.sock` listener for
/// `index.sync/v1`. Dropping it signals shutdown and joins the listener thread
/// (closing the `data.sock` FD immediately unregisters the capability).
#[cfg(target_os = "linux")]
pub(crate) struct IndexSyncListenerGuard {
    stop_wr: Option<std::os::unix::net::UnixStream>,
    handle: Option<std::thread::JoinHandle<()>>,
}

#[cfg(target_os = "linux")]
impl Drop for IndexSyncListenerGuard {
    fn drop(&mut self) {
        self.stop_wr.take();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Maximum concurrent `index.sync/v1` ingest worker threads handled by
/// `agent index watch` (`M8`). Bounded so one stalled peer cannot block others
/// while preventing unbounded thread/connection growth.
#[cfg(target_os = "linux")]
pub(crate) const MAX_CONCURRENT_INGEST: usize = 8;

/// Starts the watcher-owned `index.sync/v1` listener on `<bus_dir>/data.sock`.
#[cfg(target_os = "linux")]
pub(crate) fn start_index_sync_listener(
    bus_dir: PathBuf,
    pg_url: String,
    pg_schema: String,
    cfg: agent_index::config::Config,
    watch_socket: PathBuf,
    hub_host: String,
) -> Option<IndexSyncListenerGuard> {
    let (stop_rd, stop_wr) = std::os::unix::net::UnixStream::pair().ok()?;
    let handle = std::thread::spawn(move || {
        run_index_sync_listener_loop(
            &bus_dir,
            &pg_url,
            &pg_schema,
            &cfg,
            &watch_socket,
            &hub_host,
            &stop_rd,
        );
    });
    Some(IndexSyncListenerGuard {
        stop_wr: Some(stop_wr),
        handle: Some(handle),
    })
}

/// Event-driven `data.sock` listener loop for `index.sync/v1` inside `agent index watch`.
#[cfg(target_os = "linux")]
pub(crate) fn run_index_sync_listener_loop(
    bus_dir: &Path,
    pg_url: &str,
    pg_schema: &str,
    cfg: &agent_index::config::Config,
    watch_socket: &Path,
    hub_host: &str,
    stop_rd: &std::os::unix::net::UnixStream,
) {
    use std::io::{Read as _, Write as _};
    use std::os::fd::AsRawFd as _;
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct IngestSlotGuard(Arc<AtomicUsize>);
    impl Drop for IngestSlotGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::AcqRel);
        }
    }

    let active_ingest = Arc::new(AtomicUsize::new(0));

    let data_sock = agent_bus::dp::data_socket_path(bus_dir);
    let stop_fd = stop_rd.as_raw_fd();

    let stop_requested = || -> bool {
        let mut pfd = libc::pollfd {
            fd: stop_fd,
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            // SAFETY: valid 1-element pollfd with timeout 0 (non-blocking).
            let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
            if rc < 0 {
                if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return true;
            }
            return (pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0;
        }
    };

    let poll_two = |fd_a: i32, fd_b: i32, timeout_ms: i32| -> (libc::c_short, bool) {
        let mut fds = [
            libc::pollfd {
                fd: fd_a,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: fd_b,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        loop {
            // SAFETY: valid 2-element pollfd array.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), 2, timeout_ms) };
            if rc < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return (0, true);
            }
            let b_ready = (fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0;
            return (fds[0].revents, b_ready);
        }
    };

    let mut watcher = super::bus_dir_watch::BusDirWatcher::open_entries(bus_dir, |name| {
        name == agent_bus::dp::DATA_SOCKET_FILE.as_bytes()
    });
    let wait_for_data_sock = |watcher: &mut super::bus_dir_watch::BusDirWatcher,
                              require_event: bool|
     -> bool {
        let mut need_event = require_event;
        loop {
            if stop_requested() {
                return false;
            }
            if !need_event && data_sock.exists() {
                return true;
            }
            if watcher.refresh(bus_dir) {
                if data_sock.exists() {
                    return true;
                }
                continue;
            }
            let Some(wfd) = watcher.raw_fd() else {
                // Without inotify, park cleanly on `stop_fd` rather than busy-spinning.
                let mut pfd = libc::pollfd {
                    fd: stop_fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                loop {
                    // SAFETY: valid 1-element pollfd.
                    let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
                    if rc < 0
                        && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
                    {
                        continue;
                    }
                    return false;
                }
            };
            let (ev_revents, stop) = poll_two(wfd, stop_fd, -1);
            if stop {
                return false;
            }
            if ev_revents != 0 && watcher.drain_relevant(ev_revents) {
                need_event = false;
            }
        }
    };

    loop {
        if stop_requested() {
            return;
        }
        if !data_sock.exists() && !wait_for_data_sock(&mut watcher, false) {
            return;
        }
        if stop_requested() {
            return;
        }
        // Drain pre-connect directory events BEFORE connecting so a concurrent
        // `data.sock` recreation during a failed connect still wakes `wait_for_data_sock`.
        let _ = watcher.refresh(bus_dir);
        watcher.drain_events(libc::POLLIN);

        let Ok(mut listen_sock) = UnixStream::connect(&data_sock) else {
            if !wait_for_data_sock(&mut watcher, true) {
                return;
            }
            continue;
        };
        let _ = listen_sock.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = listen_sock.set_write_timeout(Some(Duration::from_secs(10)));
        let req = serde_json::json!({
            "op": "listen",
            "capability": agent_index::sync_wire::CAPABILITY_INDEX_SYNC_V1,
            "modes": ["reliable_stream"],
            "paired_control": false,
        });
        let mut line = serde_json::to_vec(&req).unwrap_or_default();
        line.push(b'\n');
        if listen_sock.write_all(&line).is_err() {
            if !wait_for_data_sock(&mut watcher, true) {
                return;
            }
            continue;
        }
        // Read 1-line JSON listen ack byte-by-byte while supervising `stop_fd`.
        let mut ack_buf = Vec::with_capacity(256);
        let mut b = [0u8; 1];
        let mut ack_ok = false;
        let ack_deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let rem_ms = ack_deadline
                .saturating_duration_since(std::time::Instant::now())
                .as_millis()
                .min(i32::MAX as u128) as i32;
            if rem_ms == 0 {
                break;
            }
            let (sock_revents, stop) = poll_two(listen_sock.as_raw_fd(), stop_fd, rem_ms);
            if stop {
                return;
            }
            if sock_revents == 0 {
                break;
            }
            match listen_sock.read(&mut b) {
                Ok(0) | Err(_) => break,
                Ok(_) if b[0] == b'\n' => {
                    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&ack_buf) {
                        ack_ok = v.get("ok").and_then(|x| x.as_bool()) == Some(true);
                    }
                    break;
                }
                Ok(_) => {
                    if ack_buf.len() >= 4096 {
                        break;
                    }
                    ack_buf.push(b[0]);
                }
            }
        }
        if !ack_ok {
            drop(listen_sock);
            if !wait_for_data_sock(&mut watcher, true) {
                return;
            }
            continue;
        }
        // Clear read timeout while awaiting accepted channels (poll_two supervises shutdown).
        let _ = listen_sock.set_read_timeout(None);

        let mut notice_buf = [0u8; 4096];
        loop {
            let (sock_revents, stop) = poll_two(listen_sock.as_raw_fd(), stop_fd, -1);
            if stop {
                return;
            }
            if (sock_revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) == 0 {
                continue;
            }
            let (n, mut ch_fd) =
                match agent_bus::dp::recv_one_fd_blocking(&listen_sock, &mut notice_buf) {
                    Ok(pair) => pair,
                    Err(_) => break,
                };
            let notice_line = &notice_buf[..n];
            let notice_trimmed = notice_line
                .iter()
                .position(|&c| c == b'\n')
                .map(|i| &notice_line[..i])
                .unwrap_or(notice_line);
            let Ok(notice) =
                serde_json::from_slice::<agent_bus::dp::ListenerAcceptNotice>(notice_trimmed)
            else {
                continue;
            };
            let acquired = active_ingest.fetch_update(Ordering::AcqRel, Ordering::Acquire, |c| {
                (c < MAX_CONCURRENT_INGEST).then_some(c + 1)
            });
            if acquired.is_err() {
                let _ = ch_fd.set_write_timeout(Some(Duration::from_secs(2)));
                let _ = agent_index::sync_wire::write_msg(
                    &mut ch_fd,
                    &agent_index::sync_wire::SyncMsg::Error(agent_index::sync_wire::SyncError {
                        code: "too_many".into(),
                        message: "hub index ingest concurrency limit reached; retry shortly".into(),
                    }),
                );
                eprintln!(
                    "{} index.sync/v1 from {} refused: max concurrent ingest ({MAX_CONCURRENT_INGEST}) reached",
                    jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f"),
                    notice.caller
                );
                continue;
            }
            let slot_guard = IngestSlotGuard(Arc::clone(&active_ingest));
            let pg_url = pg_url.to_string();
            let pg_schema = pg_schema.to_string();
            let cfg = cfg.clone();
            let watch_socket = watch_socket.to_path_buf();
            let hub_host = hub_host.to_string();
            let caller = notice.caller;
            let spawn_res = std::thread::Builder::new()
                .name(format!("index-ingest-{caller}"))
                .spawn(move || {
                    let _slot = slot_guard;
                    let _ = ch_fd.set_read_timeout(Some(Duration::from_secs(60)));
                    let _ = ch_fd.set_write_timeout(Some(Duration::from_secs(60)));
                    match Pg::connect_with(&pg_url, &pg_schema, cfg) {
                        Ok(pg) => {
                            let res = agent_index::ingest::serve_sync_stream(
                                &pg,
                                &caller,
                                &hub_host,
                                &mut ch_fd,
                                |_proj| {
                                    let req = agent_index::watch::Request {
                                        embed_catchup: true,
                                        ..Default::default()
                                    };
                                    let _ = agent_index::watch::ask(
                                        &watch_socket,
                                        &req,
                                        Duration::from_millis(500),
                                    );
                                },
                            );
                            match res {
                                Ok(sum) => eprintln!(
                                    "{} index.sync/v1 from {}: {} projects committed ({} unchanged), {} entities written, {} deleted, {} chunks, {} blobs, {} donor-reused",
                                    jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f"),
                                    sum.origin_host,
                                    sum.projects_committed,
                                    sum.unchanged_projects,
                                    sum.entities_written,
                                    sum.entities_deleted,
                                    sum.chunks_written,
                                    sum.blobs_written,
                                    sum.donor_reused
                                ),
                                Err(e) => eprintln!(
                                    "{} index.sync/v1 from {} failed: {e:#}",
                                    jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f"),
                                    caller
                                ),
                            }
                        }
                        Err(e) => eprintln!(
                            "{} index.sync/v1 postgres connect failed: {e:#}",
                            jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f")
                        ),
                    }
                });
            if let Err(e) = spawn_res {
                eprintln!(
                    "{} index.sync/v1 thread spawn failed: {e:#}",
                    jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S%.3f")
                );
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn run_watch(_: &Ctx, _: &WatchArgs) -> anyhow::Result<()> {
    anyhow::bail!("agent index watch runs on Linux only (inotify)")
}

// `agent index touch`

pub const TOUCH: Doc = Doc {
    use_line: "touch PATH...",
    short: "Tell the index watcher that files changed (for edit hooks)",
    long: r#"Touch names changed files to the running index watcher (agent index
watch), which flushes them as it does what inotify reports: an editor's or
agent's hook can call it after each write. With no watcher it says so and
succeeds, so a hook never fails an edit."#,
    example: r#"  agent index touch src/lib.rs
  agent index touch /abs/path/one.rs /abs/path/two.md"#,
    args: ArgRule::Min(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct TouchArgs {
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn touch_def() -> Def {
    leaf!(TOUCH, TouchArgs, run_touch)
}

/// The paths, absolute (not resolved: a deleted file has none).
#[cfg(target_os = "linux")]
fn absolute(args: &[String]) -> anyhow::Result<Vec<String>> {
    let here = cwd()?;
    Ok(args
        .iter()
        .map(|a| here.join(a).to_string_lossy().into_owned())
        .collect())
}

#[cfg(target_os = "linux")]
fn run_touch(ctx: &Ctx, a: &TouchArgs) -> anyhow::Result<()> {
    let cfg = load_config(&a.config)?.config;
    let socket =
        cfg.watch_socket(&cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path)));
    let req = agent_index::watch::Request {
        paths: absolute(&a.args)?,
        ..Default::default()
    };
    match agent_index::watch::ask(&socket, &req, std::time::Duration::from_secs(2)) {
        Ok(st) => ctx.write_out(&format!(
            "Queued {} paths for the index watcher.\n",
            st.queued
        )),
        Err(e) => {
            ctx.hint(format!("no index watcher took them: {e:#}"));
            Ok(())
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn run_touch(ctx: &Ctx, _: &TouchArgs) -> anyhow::Result<()> {
    ctx.hint("the index watcher runs on Linux only");
    Ok(())
}

/// Tells the watcher (if one runs) about files a search found changed;
/// quietly, since the answer already said so.
pub(crate) fn nudge_watcher(ctx: &Ctx, cfg: &agent_index::config::Config, paths: &[String]) {
    #[cfg(target_os = "linux")]
    if !paths.is_empty() {
        let socket =
            cfg.watch_socket(&cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path)));
        let req = agent_index::watch::Request {
            paths: paths.to_vec(),
            ..Default::default()
        };
        let _ = agent_index::watch::ask(&socket, &req, std::time::Duration::from_millis(200));
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (ctx, cfg, paths);
}

// `agent index usage`

pub const USAGE: Doc = Doc {
    use_line: "usage",
    short: "Count the logged searches, shows, trees and relateds, by agent and by day",
    long: r#"Usage reads the query log (one JSON line per search, show, tree and
related: when, which agent from AGENT_NAME, the command, query and flags,
the top five paths, the time taken and the configuration's fingerprint),
and counts the calls by agent and command and by day, with each
command's median and 90th percentile time. Probes (the hook's check of a
Claude agent's own rg, grep -r, git grep, fd or find -name beside the
index's answer for the same words; [probe] in the configuration) are
tallied too: how often the answer held a file the search named, how
often it held none (agent index gaps lists those), and hints shown. The log is
~/.local/share/rmuxai/index-queries.jsonl ($XDG_DATA_HOME), or [log].path
in the index configuration; [log].enabled = false stops it."#,
    example: r#"  agent index usage
  agent index usage --since 2026-11-24 --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct UsageArgs {
    #[arg(
        long = "since",
        value_name = "string",
        default_value = "",
        help = "Only calls in the last while (30m, 2h, 3d, 1w) or since a local date or date and time (2026-11-24, \"2026-11-24 09:30\")"
    )]
    pub since: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(
        long = "all",
        help = "Count the eval's own searches too (agent eval; left out by default)"
    )]
    pub all: bool,
    #[arg(long = "json", help = "Print the counts as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn usage_def() -> Def {
    leaf!(USAGE, UsageArgs, run_usage)
}

fn run_usage(ctx: &Ctx, a: &UsageArgs) -> anyhow::Result<()> {
    let cfg = load_config(&a.config)?.config;
    let mut log = cfg.clone();
    log.log.enabled = true;
    let Some(path) = log.log_path() else {
        anyhow::bail!("no query log: HOME isn't set and [log].path is empty");
    };
    let since = log_since(&a.since)?;
    let u = agent_index::qlog::usage(&path, since.as_deref(), a.all)
        .map_err(|e| anyhow::anyhow!("reading the query log {}: {e}", path.display()))?;
    if a.json {
        return ctx
            .print_json(&serde_json::json!({"log": path, "enabled": cfg.log.enabled, "usage": u}));
    }
    let mut o = String::new();
    let counts = |m: &std::collections::BTreeMap<String, usize>| {
        m.iter()
            .map(|(k, n)| format!("{k} {n}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let _ = writeln!(
        o,
        "{} logged calls{} in {}{}.",
        u.entries,
        if u.entries > 0 {
            format!(" from {} to {}", u.first, u.last)
        } else {
            String::new()
        },
        path.display(),
        if u.errors > 0 {
            format!(", {} of them failed", u.errors)
        } else {
            String::new()
        }
    );
    if !cfg.log.enabled {
        let _ = writeln!(o, "The log is off ([log].enabled = false).");
    }
    if !u.by_agent.is_empty() {
        let w = u.by_agent.keys().map(String::len).max().unwrap_or(0);
        let _ = writeln!(o, "By agent:");
        for (agent, m) in &u.by_agent {
            let _ = writeln!(o, "  {agent:<w$}  {}", counts(m));
        }
        let _ = writeln!(o, "By day (UTC):");
        for (day, m) in &u.by_day {
            let _ = writeln!(o, "  {day}  {}", counts(m));
        }
        let lat: Vec<String> = u
            .latency
            .iter()
            .map(|(c, (p50, p90))| format!("{c} {p50:.0} / {p90:.0}"))
            .collect();
        let _ = writeln!(o, "Time, median / 90th percentile ms: {}.", lat.join("; "));
    }
    let pr = &u.probes;
    if pr.probes > 0 {
        let pct = |n: usize, of: usize| (n * 100 + of / 2).checked_div(of).unwrap_or(0);
        let _ = writeln!(
            o,
            "Probes (agents' own text searches beside the index): {} ({}).",
            pr.probes,
            counts(&pr.by_tool)
        );
        let _ = writeln!(
            o,
            "  The index answered {}; of {} that named files, its answer held one of them for {} ({}%) and none for {} (agent index gaps lists them).",
            pr.answered,
            pr.found,
            pr.agreed,
            pct(pr.agreed, pr.found),
            pr.gaps
        );
        let _ = writeln!(
            o,
            "  The index ranked files the search didn't name {} times; hints shown {}{}.",
            pr.index_added,
            pr.hinted,
            if pr.quiet.is_empty() {
                String::new()
            } else {
                format!("; quiet: {}", counts(&pr.quiet))
            }
        );
    }
    if u.unreadable > 0 {
        let _ = writeln!(o, "{} lines weren't entries (skipped).", u.unreadable);
    }
    if u.eval_left_out > 0 {
        let _ = writeln!(
            o,
            "{} calls by the eval (agent eval) left out: --all counts them.",
            u.eval_left_out
        );
    }
    ctx.write_out(&o)
}

// `agent index misses`

pub const MISSES: Doc = Doc {
    use_line: "misses",
    short: "List the searches that found nothing useful, with the host that asked",
    long: r#"Misses lists the searches this host's index answered (for this host, or
for another over the agent bus) that found nothing useful: no hits, or a
weak answer, when the reranker's best score was under 0.5 and nothing was
pinned (a name defined, a rare identifier's files, a label). The
reranker scores how likely a result answers the question: on questions
the index answers its best is 0.88 or more, and on ones about what it
doesn't hold, 0.002 or less, so half splits them. Each line: when, the
host that asked (verified by the bus; historical entries can still carry
"(host not verified)"), the agent that asked (as the asker claims it), why,
and the query. They come from the query log (agent index usage), oldest
first."#,
    example: r#"  agent index misses
  agent index misses --since 2h
  agent index misses --since 2026-12-01 --host laptop
  agent index misses --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct MissesArgs {
    #[arg(
        long = "since",
        value_name = "string",
        default_value = "",
        help = "Only searches in the last while (30m, 2h, 3d, 1w) or since a local date or date and time (2026-12-01, \"2026-12-01 09:30\")"
    )]
    pub since: String,
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Only searches this host asked"
    )]
    pub host: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(
        long = "all",
        help = "List the eval's own searches too (agent eval; left out by default)"
    )]
    pub all: bool,
    #[arg(long = "json", help = "Print the misses as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// Reads `--since` for the query log as `agent sessions` does (a duration
/// back from now, or a local date or date and time), as the log writes its
/// times (UTC, RFC 3339 with milliseconds), so the log's text comparison
/// holds. Empty is no bound.
pub(crate) fn log_since(v: &str) -> anyhow::Result<Option<String>> {
    if v.trim().is_empty() {
        return Ok(None);
    }
    let t = super::sessions::parse_since(v, jiff::ZonedDateTime::now())?;
    Ok(Some(t.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()))
}

fn misses_def() -> Def {
    leaf!(MISSES, MissesArgs, run_misses)
}

fn run_misses(ctx: &Ctx, a: &MissesArgs) -> anyhow::Result<()> {
    let mut cfg = load_config(&a.config)?.config;
    cfg.log.enabled = true;
    let Some(path) = cfg.log_path() else {
        anyhow::bail!("no query log: HOME isn't set and [log].path is empty");
    };
    let since = log_since(&a.since)?;
    let host = (!a.host.is_empty()).then_some(a.host.as_str());
    let misses = agent_index::qlog::misses(&path, since.as_deref(), host, a.all)
        .map_err(|e| anyhow::anyhow!("reading the query log {}: {e}", path.display()))?;
    if a.json {
        return ctx.print_json(&serde_json::json!({"log": path, "misses": misses}));
    }
    let mut o = String::new();
    if misses.is_empty() {
        let _ = writeln!(o, "No misses logged in {}.", path.display());
        return ctx.write_out(&o);
    }
    let _ = writeln!(o, "{} searches found nothing useful:", misses.len());
    // What another host sent is printed one line each, never as terminal
    // control: a control character (an escape, a newline) shows as a space.
    let clean = |s: &str| -> String {
        s.chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect()
    };
    for e in &misses {
        let who = match (e.agent.as_deref(), e.host.as_str()) {
            (Some(ag), "") => ag.to_string(),
            (Some(ag), h) => format!("{ag}@{h}"),
            (None, "") => "(someone)".to_string(),
            (None, h) => format!("(someone)@{h}"),
        };
        let _ = writeln!(
            o,
            "  {}  {}  {}  \"{}\"",
            clean(e.time.get(..16).unwrap_or(&e.time)).replace('T', " "),
            clean(&who),
            clean(e.miss.as_deref().unwrap_or("")),
            clean(&e.query)
        );
    }
    ctx.write_out(&o)
}

// `agent index gaps`

pub const GAPS: Doc = Doc {
    use_line: "gaps",
    short: "List the text searches that found files the index's answer missed",
    long: r#"Gaps lists the probes where an agent's own text search (rg, grep -r, git
grep, fd, find -name) named files and the index's answer for the same
words held none of them: what text search finds that the index doesn't,
the list to tune the index against. A probe is logged by the hook on a
Claude agent's search (agent hook; [probe] in the index configuration):
the words asked, the search's pattern and tool, the first files it named,
and the files the index ranked instead. Many gaps are right for rg (an
exact string in a log, a number, a line of output): read them for the ones
that ask what something is or where it lives. Oldest first."#,
    example: r#"  agent index gaps
  agent index gaps --since 1d
  agent index gaps --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct GapsArgs {
    #[arg(
        long = "since",
        value_name = "string",
        default_value = "",
        help = "Only probes in the last while (30m, 2h, 3d, 1w) or since a local date or date and time (2026-12-01, \"2026-12-01 09:30\")"
    )]
    pub since: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the gaps as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn gaps_def() -> Def {
    leaf!(GAPS, GapsArgs, run_gaps)
}

fn run_gaps(ctx: &Ctx, a: &GapsArgs) -> anyhow::Result<()> {
    let mut cfg = load_config(&a.config)?.config;
    cfg.log.enabled = true;
    let Some(path) = cfg.log_path() else {
        anyhow::bail!("no query log: HOME isn't set and [log].path is empty");
    };
    let since = log_since(&a.since)?;
    let gaps = agent_index::qlog::gaps(&path, since.as_deref())
        .map_err(|e| anyhow::anyhow!("reading the query log {}: {e}", path.display()))?;
    if a.json {
        return ctx.print_json(&serde_json::json!({"log": path, "gaps": gaps}));
    }
    let mut o = String::new();
    if gaps.is_empty() {
        let _ = writeln!(o, "No gaps logged in {}.", path.display());
        return ctx.write_out(&o);
    }
    let _ = writeln!(
        o,
        "{} text searches named files the index's answer missed:",
        gaps.len()
    );
    let clean = |s: &str| -> String {
        s.chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect()
    };
    let home = std::env::var("HOME").unwrap_or_default();
    let short = |p: &str| -> String {
        match p.strip_prefix(&home) {
            Some(rest) if !home.is_empty() && rest.starts_with('/') => format!("~{rest}"),
            _ => p.to_string(),
        }
    };
    for e in &gaps {
        let Some(p) = &e.probe else { continue };
        let who = e.agent.clone().unwrap_or_else(|| "(someone)".into());
        let who = if e.subagent.is_empty() {
            who
        } else {
            format!("{who} ({})", e.subagent)
        };
        let _ = writeln!(
            o,
            "  {}  {}  {} {:?} → \"{}\"",
            clean(e.time.get(..16).unwrap_or(&e.time)).replace('T', " "),
            clean(&who),
            clean(&p.tool),
            clean(&p.pattern),
            clean(&e.query)
        );
        let found: Vec<String> = p.found_sample.iter().take(3).map(|f| short(f)).collect();
        let _ = writeln!(
            o,
            "      search found {}: {}",
            p.found,
            clean(&found.join(", "))
        );
        let ranked: Vec<String> = e.top.iter().take(3).map(|f| short(f)).collect();
        if !ranked.is_empty() {
            let _ = writeln!(o, "      index ranked: {}", clean(&ranked.join(", ")));
        }
    }
    ctx.write_out(&o)
}

/// The index (the pg store's crawl ledger): the one the configuration
/// names (`[ledger].path`, the configuration as Config::load finds it),
/// else index.db beside this binary's rmuxai.db.
fn open(ctx: &Ctx) -> anyhow::Result<Index> {
    open_with(ctx, "")
}

/// [`open`], with `--config`.
fn open_with(ctx: &Ctx, config: &str) -> anyhow::Result<Index> {
    open_cfg(ctx, &load_config(config)?.config)
}

/// [`open`], with a configuration in hand.
fn open_cfg(ctx: &Ctx, cfg: &agent_index::config::Config) -> anyhow::Result<Index> {
    Index::open(&cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path)))
}

/// The pg store's URL and schema (AGENT_INDEX_PG, else `[store].url`), or
/// an error saying how to give one.
fn pg_target(cfg: &agent_index::config::Config) -> anyhow::Result<(String, String)> {
    cfg.pg_target().ok_or_else(|| {
        anyhow::anyhow!(
            "the pg store needs its database URL (postgresql:///DB?host=SOCKET_DIR): AGENT_INDEX_PG, or [store].url in the index configuration"
        )
    })
}

/// The Postgres store, when the command uses it: `--store pg`, else
/// `AGENT_INDEX_STORE=pg`, else `[store].kind = "pg"` in the configuration.
/// Its URL is `AGENT_INDEX_PG`, else `[store].url`; its schema
/// `AGENT_INDEX_PG_SCHEMA`, else `[store].schema`, else idx. None for the
/// SQLite store (the default). With Postgres, index.db is the crawl's
/// ledger only: every query reads Postgres. Its tunables come from the
/// configuration file (`--config`, else AGENT_INDEX_CONFIG, else
/// ~/.config/rmuxai/index.toml; none there means the defaults).
fn pg_store(store: &str, config: &str) -> anyhow::Result<Option<Pg>> {
    let cfg = load_config(config)?.config;
    if !cfg.wants_pg(store)? {
        return Ok(None);
    }
    let (url, schema) = pg_target(&cfg)?;
    Ok(Some(Pg::connect_with(&url, &schema, cfg)?))
}

/// The configuration: `--config` when given, else as Config::load finds it.
pub(crate) fn load_config(config: &str) -> anyhow::Result<agent_index::config::Loaded> {
    let given = (!config.is_empty()).then(|| Path::new(config));
    agent_index::config::Config::load(given)
}

/// After a command changed the ledger outside a crawl (a label, a root
/// removed): with the pg store chosen by AGENT_INDEX_STORE, syncs it.
fn resync(ctx: &Ctx, ix: &Index) -> anyhow::Result<()> {
    if let Some(pg) = pg_store("", "")? {
        sync_pg(ctx, ix, &pg, false)?;
    }
    Ok(())
}

/// Mirrors the ledger into Postgres, with the memory and friction corpora,
/// saying so on stderr.
fn sync_pg(
    ctx: &Ctx,
    ix: &Index,
    pg: &Pg,
    rebuild: bool,
) -> anyhow::Result<agent_index::pg::sync::SyncReport> {
    sync_pg_with(ctx, ix, pg, rebuild, false)
}

fn sync_pg_with(
    ctx: &Ctx,
    ix: &Index,
    pg: &Pg,
    rebuild: bool,
    all_hosts: bool,
) -> anyhow::Result<agent_index::pg::sync::SyncReport> {
    let t0 = std::time::Instant::now();
    let (side, sessions) = side_notes(ctx, ix, pg)?;
    let read_ms = t0.elapsed().as_millis();
    let mut r =
        agent_index::pg::sync::sync_with_all_hosts(&ix.conn, pg, rebuild, all_hosts, Some(&side))?;
    r.phases.insert("read side corpora".into(), read_ms);
    ctx.notice(format!(
        "Synced to Postgres ({}, schema {}): {} entities ({} memory notes, friction entries and sessions, {} edges from them), {} written, {} removed, {} files cut into {} chunks, {} queued for embedding, in {}.",
        pg.url_shown,
        pg.schema,
        r.entities,
        r.side,
        r.side_edges,
        r.written,
        r.deleted,
        r.chunked_files,
        r.chunks,
        r.queued,
        secs(r.ms + read_ms)
    ));
    if let Some(s) = &sessions {
        ctx.notice(format!(
            "Sessions: {} listed, {} read, {} unchanged, {} left out (scripted {}, subagents {}, too large {}), {} unreadable; {} turns in {} chunks; {} secrets redacted, {} pasted blocks kept apart (in {} #pasted entities), {} inserted blocks labelled.",
            s.listed,
            s.read,
            s.kept,
            s.scripted + s.subagents + s.too_large,
            s.scripted,
            s.subagents,
            s.too_large,
            s.failed,
            s.turns,
            s.chunks,
            s.redacted,
            s.pasted_blocks,
            s.pasted_notes,
            s.inserted_blocks
        ));
    }
    r.sessions = sessions;
    Ok(r)
}

/// The memory notes ([memory].dirs), the work items (reports and closed
/// tasks: the task store here, [friction].store opened read only, or the
/// hub's over the bus; [`work_source`]) and this host's Claude and
/// agy sessions (the directories agent sessions scans), as the sync's side
/// notes; a session unchanged since the last sync is kept, not read.
fn side_notes(
    ctx: &Ctx,
    ix: &Index,
    pg: &Pg,
) -> anyhow::Result<(
    Vec<agent_index::pg::sync::SideNote>,
    Option<agent_index::pg::sessions::SessionsReport>,
)> {
    use agent_index::pg::side;
    let cfg = &pg.cfg;
    let projects: Vec<(String, String)> = agent_index::roots::list_projects(&ix.conn)?
        .into_iter()
        .map(|p| (p.name, p.path))
        .collect();
    let data = agent_index::path_beside(&ctx.cfg().database_path)
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_default();
    let dirs = side::expand_dirs(&cfg.memory.dirs, &data);
    let mut notes = side::memory_notes(&dirs, &data, &projects);
    match work_source(ctx, cfg)? {
        None => {}
        Some(WorkSource::Hub) => {
            notes.extend(collect_leaf_work_notes(ctx, &projects, || {
                Ok(pg
                    .query(
                        "SELECT id FROM entities WHERE origin_host = '' AND corpus IN ('work', 'friction')",
                        &[],
                    )?
                    .into_iter()
                    .map(|r| r.get(0))
                    .collect())
            })?);
        }
        Some(source) => notes.extend(work_notes(ctx, &source, &projects, None)?),
    }
    let mut report = None;
    if !cfg.sessions.off {
        use agent_index::pg::sessions;
        let listed = agent_discovery::scan(&super::transcript::session_dirs(ctx));
        let refs: Vec<sessions::SessionRef> = listed
            .into_iter()
            .map(|s| sessions::SessionRef {
                harness: s.harness,
                session_id: s.session_id,
                path: s.path,
                cwd: s.cwd,
                title: s.title,
                size: s.size,
                mtime: s.mtime.map(|t| t.to_string()).unwrap_or_default(),
                parent: s.parent_session.map(|p| p.session_id).unwrap_or_default(),
            })
            .collect();
        let known = sessions::known_keys(pg)?;
        let (more, rep) = sessions::session_notes(&refs, &known, &projects, &cfg.sessions);
        notes.extend(more);
        report = Some(rep);
    }
    Ok((notes, report))
}

/// Where this host reads the work corpus from: a store (`[friction].store`
/// opened read only, or this agent's own when it holds the task store), or
/// the hub's over the bus (`OP_TASKS`).
pub(crate) enum WorkSource<'a> {
    Opened(agent_store::Store),
    Own(&'a agent_store::Store),
    Hub,
}

/// This host's [`WorkSource`] under `cfg` (None: `[friction].off`).
pub(crate) fn work_source<'a>(
    ctx: &'a Ctx,
    cfg: &agent_index::config::Config,
) -> anyhow::Result<Option<WorkSource<'a>>> {
    if cfg.friction.off {
        return Ok(None);
    }
    if !cfg.friction.store.is_empty() {
        let store = agent_store::Store::open_read_only(&cfg.friction.store)?;
        return Ok(Some(WorkSource::Opened(store)));
    }
    // Never opened read-write here (that migrates a live hub's store, or
    // makes one on a leaf): the store this run already has (a test's), else
    // the agent's own file read only.
    let holds = super::task_route::local_holds_task_store(ctx);
    if let Some(local) = ctx.opened_store() {
        if holds || local.has_task_items()? {
            return Ok(Some(WorkSource::Own(local.as_ref())));
        }
        return Ok(Some(WorkSource::Hub));
    }
    let path = &ctx.cfg().database_path;
    if !Path::new(path).exists() {
        return Ok(Some(WorkSource::Hub));
    }
    let store = match agent_store::Store::open_read_only(path) {
        Ok(s) => s,
        // Not a store yet (nothing was ever written to it): nothing here.
        Err(_) if !holds => return Ok(Some(WorkSource::Hub)),
        Err(e) => return Err(e),
    };
    if holds || store.has_task_items()? {
        return Ok(Some(WorkSource::Opened(store)));
    }
    Ok(Some(WorkSource::Hub))
}

/// A stored item as the work corpus reads it, with its human notes and `cwd`.
fn work_item_from_row(
    r: agent_store::task_items::TaskItemRow,
    notes: &[agent_store::task_items::TaskNoteRow],
    meta: Option<&std::collections::BTreeMap<String, serde_json::Value>>,
) -> agent_index::pg::side::WorkItem {
    use agent_index::pg::side::{WorkItem, WorkLink, WorkNote};
    let meta_str = |k: &str| {
        meta.and_then(|m| m.get(k))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("")
            .to_string()
    };
    let kind = if r.kind.is_empty() {
        "task".to_string()
    } else {
        r.kind.clone()
    };
    let body = if kind == "report" {
        super::friction::parse_report_body(&r.body).2.to_string()
    } else {
        r.body.clone()
    };
    WorkItem {
        error: super::friction::parse_attached_command(&r.error_signature)
            .map(|c| c.error)
            .unwrap_or_else(|| r.error_signature.clone()),
        cwd: meta_str("cwd"),
        notes: notes
            .iter()
            .map(|n| WorkNote {
                author: n.author.clone(),
                at: n.created_at.to_string(),
                body: n.body.clone(),
            })
            .collect(),
        links: r
            .links
            .iter()
            .map(|l| WorkLink {
                task_id: l.task_id.clone(),
                report_id: l.report_id.clone(),
                kind: l.kind.clone(),
            })
            .collect(),
        id: r.id,
        kind,
        state: r.state,
        outcome: r.outcome,
        source: r.source,
        title: r.title,
        body,
        resolution: r.resolution,
        landed_rev: r.landed_rev,
        created_by: r.created_by,
        created_at: r.created_at.to_string(),
        version: r.version,
    }
}

/// An item from the hub over the bus as the work corpus reads it: no notes
/// (a list carries none, and the corpus reads no item alone), so the same
/// item reads the same from a list and from a show.
fn work_item_from_wire(item: agent_bus::TaskItem) -> agent_index::pg::side::WorkItem {
    use agent_index::pg::side::{WorkItem, WorkLink};
    let kind = item.kind.as_str().to_string();
    let body = if kind == "report" {
        super::friction::parse_report_body(&item.body).2.to_string()
    } else {
        item.body.clone()
    };
    WorkItem {
        error: super::friction::parse_attached_command(&item.error_signature)
            .map(|c| c.error)
            .unwrap_or_else(|| item.error_signature.clone()),
        links: item
            .links
            .iter()
            .map(|l| WorkLink {
                task_id: l.task_id.clone(),
                report_id: l.report_id.clone(),
                kind: l.kind.as_str().to_string(),
            })
            .collect(),
        state: item.state.as_str().to_string(),
        outcome: item
            .outcome
            .map(|o| o.as_str().to_string())
            .unwrap_or_default(),
        created_at: agent_store::Time::from_timestamp_offset(
            item.created_at.timestamp(),
            item.created_at.offset(),
        )
        .to_string(),
        id: item.id,
        kind,
        source: item.source,
        title: item.title,
        body,
        resolution: item.resolution,
        landed_rev: item.landed_rev,
        created_by: item.created_by,
        version: item.version,
        ..Default::default()
    }
}

/// The work corpus's notes from a store: every report and closed task, or
/// with `ids` those of these items (an item gone, or out of the corpus,
/// gives none).
pub(crate) fn work_notes_from_store(
    store: &agent_store::Store,
    projects: &[(String, String)],
    ids: Option<&[String]>,
) -> anyhow::Result<Vec<agent_index::pg::sync::SideNote>> {
    use agent_index::pg::side;
    let rows = match ids {
        None => store.list_task_items(&agent_store::task_items::TaskItemFilter {
            all: true,
            ..Default::default()
        })?,
        Some(ids) => {
            let mut rows = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(r) = store.get_task_item(id)? {
                    rows.push(r);
                }
            }
            rows
        }
    };
    let rows: Vec<_> = rows
        .into_iter()
        .filter(|r| side::in_work_corpus(&r.kind, &r.state))
        .collect();
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let wanted: Vec<String> = match ids {
        None => Vec::new(),
        Some(_) => rows.iter().map(|r| r.id.clone()).collect(),
    };
    let notes = store.list_task_notes_of_kind(agent_bus::TaskNoteKind::Note.as_str(), &wanted)?;
    let import_meta = store
        .list_report_import_meta_of(&wanted)
        .unwrap_or_default();
    Ok(rows
        .into_iter()
        .map(|r| {
            let n = notes.get(&r.id).map(Vec::as_slice).unwrap_or(&[]);
            let meta = import_meta.get(&r.id);
            side::work_note(&work_item_from_row(r, n, meta), projects)
        })
        .collect())
}

/// The work corpus's notes from the hub over `OP_TASKS`: every report and
/// closed task (one list, all kinds), or with `ids` those of these items
/// (one show each; an item the hub doesn't have gives none).
pub(crate) fn remote_work_notes(
    ctx: &Ctx,
    projects: &[(String, String)],
    ids: Option<&[String]>,
) -> anyhow::Result<Vec<agent_index::pg::sync::SideNote>> {
    use agent_index::pg::side;
    let items = match ids {
        None => match super::task_route::call_task_op(
            ctx,
            "",
            None,
            agent_bus::TaskAction::List(agent_bus::TaskListRequest {
                all: true,
                ..Default::default()
            }),
            None,
        )? {
            agent_bus::TaskReply::Items(items) => items,
            other => {
                anyhow::bail!("unexpected task list reply for the index's work corpus: {other:?}")
            }
        },
        Some(ids) => {
            let mut items = Vec::with_capacity(ids.len());
            for id in ids {
                match super::task_route::call_task_op(
                    ctx,
                    "",
                    Some(id),
                    agent_bus::TaskAction::Show { id: id.clone() },
                    None,
                ) {
                    Ok(agent_bus::TaskReply::Detail(d)) => items.push(d.item),
                    Ok(other) => anyhow::bail!(
                        "unexpected task show reply for the index's work corpus: {other:?}"
                    ),
                    Err(e) if super::task_route::is_task_not_found(&e, id) => {}
                    Err(e) => return Err(e),
                }
            }
            items
        }
    };
    Ok(items
        .into_iter()
        .filter(|i| side::in_work_corpus(i.kind.as_str(), i.state.as_str()))
        .map(|i| side::work_note(&work_item_from_wire(i), projects))
        .collect())
}

/// `keep: true` placeholders for these rows: a sync leaves them as they are.
pub(crate) fn keep_side_notes(
    existing_ids: impl IntoIterator<Item = String>,
) -> Vec<agent_index::pg::sync::SideNote> {
    existing_ids
        .into_iter()
        .map(|id| agent_index::pg::sync::SideNote {
            id,
            keep: true,
            ..Default::default()
        })
        .collect()
}

/// The work corpus's notes on a host that reads them from the hub; when the
/// hub doesn't answer, says so on stderr and keeps the rows the corpus has
/// (`existing_ids`: its `work` rows, and `friction` ones a sync before S2
/// left), so an outage never empties it.
pub(crate) fn collect_leaf_work_notes(
    ctx: &Ctx,
    projects: &[(String, String)],
    existing_ids: impl FnOnce() -> anyhow::Result<Vec<String>>,
) -> anyhow::Result<Vec<agent_index::pg::sync::SideNote>> {
    match remote_work_notes(ctx, projects, None) {
        Ok(fetched) => Ok(fetched),
        Err(err) => {
            let _ = writeln!(
                ctx.err(),
                "index sync: reading work items from the hub task store failed (keeping the work corpus as it is): {err:#}"
            );
            Ok(keep_side_notes(existing_ids()?))
        }
    }
}

/// The notes and note ids of an upsert by item id: the ids as asked (an
/// item gone, or out of the corpus, has its row removed by them) and every
/// note's own (a short id, `t42`, or a legacy ref reads as the item's full
/// id), each once; notes for one item (two ids naming it) once.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn work_upsert_ids(
    notes: Vec<agent_index::pg::sync::SideNote>,
    asked: &[String],
) -> (Vec<agent_index::pg::sync::SideNote>, Vec<String>) {
    let mut seen = std::collections::HashSet::new();
    let notes: Vec<_> = notes
        .into_iter()
        .rev()
        .filter(|n| seen.insert(n.id.clone()))
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    let mut ids: Vec<String> = asked
        .iter()
        .map(|i| agent_index::pg::side::work_id(i))
        .chain(notes.iter().map(|n| n.id.clone()))
        .collect();
    ids.sort();
    ids.dedup();
    (notes, ids)
}

/// The work corpus's notes from `source` (every one, or `ids`'s).
pub(crate) fn work_notes(
    ctx: &Ctx,
    source: &WorkSource<'_>,
    projects: &[(String, String)],
    ids: Option<&[String]>,
) -> anyhow::Result<Vec<agent_index::pg::sync::SideNote>> {
    match source {
        WorkSource::Opened(store) => work_notes_from_store(store, projects, ids),
        WorkSource::Own(store) => work_notes_from_store(store, projects, ids),
        WorkSource::Hub => remote_work_notes(ctx, projects, ids),
    }
}

fn cwd() -> anyhow::Result<PathBuf> {
    std::env::current_dir().context("reading the current directory")
}

/// A path argument against the current directory, canonical.
pub(crate) fn abs_dir(arg: &str) -> anyhow::Result<PathBuf> {
    let p = Path::new(arg);
    let p = if p.is_absolute() {
        p.to_path_buf()
    } else {
        cwd()?.join(p)
    };
    std::fs::canonicalize(&p).with_context(|| p.display().to_string())
}

/// The project the caller works in: the deepest whose directory holds the
/// current directory.
pub(crate) fn caller_project(ix: &Index) -> String {
    let Ok(cwd) = cwd() else { return String::new() };
    let cwd = std::fs::canonicalize(&cwd).unwrap_or(cwd);
    let cwd = cwd.to_string_lossy().into_owned();
    agent_index::roots::list_projects(&ix.conn)
        .unwrap_or_default()
        .into_iter()
        .filter(|p| cwd == p.path || cwd.starts_with(&format!("{}/", p.path)))
        .max_by_key(|p| p.path.len())
        .map(|p| p.name)
        .unwrap_or_default()
}

/// Refuses to read an index nothing has been added to, saying how to start.
fn require_projects(ix: &Index) -> anyhow::Result<()> {
    let n: i64 = ix.conn.query_row(
        "SELECT count(*) FROM entities WHERE kind = 'project'",
        [],
        |r| r.get(0),
    )?;
    if n == 0 {
        anyhow::bail!(
            "nothing is indexed yet: agent index root add DIR adds a tree, then agent index crawl reads it"
        );
    }
    Ok(())
}

fn resolve(ix: &Index, arg: &str) -> anyhow::Result<Resolved> {
    view::resolve(&ix.conn, arg, &cwd()?)
}

pub(crate) fn int_flag(v: i64, name: &str) -> anyhow::Result<usize> {
    if v < 0 {
        anyhow::bail!("--{name} can't be negative: {v}");
    }
    Ok(v as usize)
}

// `agent index root`

pub const ROOT: Doc = Doc {
    use_line: "root",
    short: "Add, remove and list the trees the index covers",
    long: r#"Root holds the trees the index covers. Every directory directly under a
root is a project, a repo or not (hidden directories and build output
aside); a git worktree is skipped, since it is its main repo's. A project
name is its directory's name and must be unique: a clash is skipped and
said, and agent index project add DIR --name OTHER adds it under another
name."#,
    example: r#"  agent index root add ~/dev
  agent index root list
  agent index root remove ~/dev"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

fn root_def() -> Def {
    Def::group(
        &ROOT,
        vec![root_add_def(), root_remove_def(), root_list_def()],
    )
}

pub const ROOT_ADD: Doc = Doc {
    use_line: "add DIR",
    short: "Add a tree: every directory directly under it becomes a project",
    long: r#"Add makes DIR a root. Nothing is read until agent index crawl.
--depth sets how deep its projects go: full (dirs, files, symbols,
sections; the default), files (no symbols), or shallow (the project and
its top directories, from READMEs). agent index project add changes one
project's depth."#,
    example: r#"  agent index root add ~/dev
  agent index root add ~/src/vendor --depth shallow"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RootAddArgs {
    #[arg(
        long = "depth",
        value_name = "string",
        default_value = "full",
        help = "How deep its projects go: full, files or shallow"
    )]
    pub depth: String,
    #[arg(long = "json", help = "Print the root as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn root_add_def() -> Def {
    leaf!(ROOT_ADD, RootAddArgs, run_root_add)
}

fn run_root_add(ctx: &Ctx, a: &RootAddArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    let r = agent_index::roots::add_root(&ix, &abs_dir(&a.args[0])?, &a.depth)?;
    if a.json {
        return ctx.print_json(&r);
    }
    ctx.write_out(&format!(
        "Added root {} ({}), its projects at depth {}.\nNext: agent index crawl reads it.\n",
        r.id, r.path, r.depth
    ))?;
    tell_watcher(ctx)
}

/// Tells a running index watcher the roots or the skip list changed, so it
/// reads them again, crawls and watches what is new (friction #67: a new
/// root went unwatched and unembedded until the watcher was restarted).
/// Says what came of it.
fn tell_watcher(ctx: &Ctx) -> anyhow::Result<()> {
    if reload_watcher(ctx)? {
        ctx.write_out(
            "Told the index watcher: it reads the roots and the skip list again, crawls, and watches what is new.\n",
        )
    } else {
        ctx.hint(
            "no index watcher is running; it reads the roots and the skip list when it starts",
        );
        Ok(())
    }
}

/// Asks a running index watcher to reload, printing nothing; whether one
/// answered.
fn reload_watcher(ctx: &Ctx) -> anyhow::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        let cfg = load_config("")?.config;
        let socket =
            cfg.watch_socket(&cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path)));
        let req = agent_index::watch::Request {
            reload: true,
            ..Default::default()
        };
        Ok(agent_index::watch::ask(&socket, &req, std::time::Duration::from_secs(2)).is_ok())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = ctx;
        Ok(false)
    }
}

pub const ROOT_REMOVE: Doc = Doc {
    use_line: "remove DIR|ID",
    short: "Remove a root and the projects found under it",
    long: r#"Remove drops a root and every project found under it from the index (not
the files: only the index's rows). Projects added with agent index
project add stay. Labels a person or a glossary added stay too, keyed by
id, for when the tree comes back."#,
    example: r#"  agent index root remove ~/dev
  agent index root remove @dev"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RootRemoveArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn root_remove_def() -> Def {
    leaf!(ROOT_REMOVE, RootRemoveArgs, run_root_remove)
}

fn run_root_remove(ctx: &Ctx, a: &RootRemoveArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    let (r, removed) = agent_index::roots::remove_root(&ix, &a.args[0])?;
    resync(ctx, &ix)?;
    let list = if removed.is_empty() {
        "none".to_string()
    } else {
        removed.join(", ")
    };
    ctx.write_out(&format!(
        "Removed root {} ({}) and {} projects found under it: {list}.\n",
        r.id,
        r.path,
        removed.len()
    ))?;
    tell_watcher(ctx)
}

// `agent index skip`

pub const SKIP: Doc = Doc {
    use_line: "skip",
    short: "List, add and remove the directory names no walk goes into",
    long: r#"Skip holds the skip list: directory names that no walk of a project goes
into (build output, caches, VCS internals), for the index's crawl and
watcher and for dreams alike. It is a file a person may edit too, one name
per line, # for comments: ~/.config/rmuxai/skip-dirs.txt
($XDG_CONFIG_HOME/rmuxai/ when set, whatever --config names). It is in
no configuration fingerprint; agent index config prints its source and
hash. With no file, the
list is the defaults (list --defaults prints them); add and remove write
the file, starting from the defaults.

add and remove tell a running index watcher, which reads the list again,
crawls, and stops watching what is now skipped. A dream never changes the
list: it proposes a change, and a person accepts or rejects it (agent
dream proposals)."#,
    example: r#"  agent index skip list
  agent index skip add .next
  agent index skip remove build"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

fn skip_def() -> Def {
    Def::group(
        &SKIP,
        vec![skip_list_def(), skip_add_def(), skip_remove_def()],
    )
}

pub const SKIP_LIST: Doc = Doc {
    use_line: "list",
    short: "Print the skip list in effect, and where it comes from",
    long: r#"List prints the skip list in effect, one name per line, after a line
saying which file it comes from (or that it is the defaults)."#,
    example: r#"  agent index skip list
  agent index skip list --defaults"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SkipListArgs {
    #[arg(long = "defaults", help = "Print the defaults, whatever the file says")]
    pub defaults: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn skip_list_def() -> Def {
    leaf!(SKIP_LIST, SkipListArgs, run_skip_list)
}

fn run_skip_list(ctx: &Ctx, a: &SkipListArgs) -> anyhow::Result<()> {
    use agent_dream::skip;
    let (head, list) = if a.defaults {
        (
            "# The defaults.".to_string(),
            skip::DEFAULT_DIRS.iter().map(|s| s.to_string()).collect(),
        )
    } else {
        let file = skip::default_file();
        let head = match &file {
            Some(f) if f.exists() => format!("# From {}.", f.display()),
            Some(f) => format!("# The defaults ({} isn't there).", f.display()),
            None => "# The defaults (no config directory).".to_string(),
        };
        (head, skip::read(file.as_deref())?)
    };
    ctx.write_out(&format!("{head}\n{}\n", list.join("\n")))
}

pub const SKIP_ADD: Doc = Doc {
    use_line: "add NAME",
    short: "Add a directory name to the skip list",
    long: r#"Add puts NAME (a directory name, not a path) on the skip list, writing
the file from the defaults when there is none, and tells a running index
watcher."#,
    example: r#"  agent index skip add .next"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SkipEditArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn skip_add_def() -> Def {
    leaf!(SKIP_ADD, SkipEditArgs, run_skip_add)
}

fn run_skip_add(ctx: &Ctx, a: &SkipEditArgs) -> anyhow::Result<()> {
    skip_edit(ctx, &a.args[0], true)
}

pub const SKIP_REMOVE: Doc = Doc {
    use_line: "remove NAME",
    short: "Take a directory name off the skip list",
    long: r#"Remove takes NAME off the skip list, writing the file from the defaults
when there is none, and tells a running index watcher. The next crawl
reads what it skipped."#,
    example: r#"  agent index skip remove build"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

fn skip_remove_def() -> Def {
    leaf!(SKIP_REMOVE, SkipEditArgs, run_skip_remove)
}

fn run_skip_remove(ctx: &Ctx, a: &SkipEditArgs) -> anyhow::Result<()> {
    skip_edit(ctx, &a.args[0], false)
}

/// Adds or removes a name, says so, and tells the watcher if it changed.
pub(crate) fn skip_edit(ctx: &Ctx, name: &str, add: bool) -> anyhow::Result<()> {
    use agent_dream::skip::{self, Change};
    let file = skip::default_file().ok_or_else(|| {
        anyhow::anyhow!("no config directory for the skip list: set HOME or XDG_CONFIG_HOME")
    })?;
    let change = if add {
        skip::add(&file, name)?
    } else {
        skip::remove(&file, name)?
    };
    skip::reload();
    match change {
        Change::Unchanged => ctx.write_out(&format!(
            "The skip list already {} {name} ({}).\n",
            if add { "has" } else { "leaves out" },
            file.display()
        )),
        Change::Added | Change::Removed => {
            ctx.write_out(&format!(
                "{} {name} {} the skip list ({}).\n",
                if add { "Added" } else { "Took" },
                if add { "to" } else { "off" },
                file.display()
            ))?;
            tell_watcher(ctx)
        }
    }
}

pub const ROOT_LIST: Doc = Doc {
    use_line: "list",
    short: "List the roots and their projects",
    long: r#"List prints each root, its default depth and how many projects it has,
then every project: its depth, whether it is a git repo, and when it was
last crawled.

Then what the index can't see: a project whose checkout is behind its
upstream branch (the index reads the checkout, so what landed upstream
isn't indexed; a push from any worktree moves the upstream, no fetch
needed), a project git couldn't answer that for, and each directory the
last root sync skipped, and why (a name another project holds, git
failing). Git worktrees are counted: their main checkouts are the
projects."#,
    example: r#"  agent index root list
  agent index root list --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RootListArgs {
    #[arg(
        long = "json",
        help = "Print {\"roots\", \"projects\", \"behind\", \"behind_unknown\", \"skipped\"}"
    )]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn root_list_def() -> Def {
    leaf!(ROOT_LIST, RootListArgs, run_root_list)
}

fn run_root_list(ctx: &Ctx, a: &RootListArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    let roots = agent_index::roots::list_roots(&ix.conn)?;
    let projects = agent_index::roots::list_projects(&ix.conn)?;
    let blind = Blind::read(&ix, &projects)?;
    if a.json {
        #[derive(Serialize)]
        struct Out<'a> {
            index: String,
            roots: &'a [agent_index::roots::Root],
            projects: &'a [agent_index::roots::Project],
            /// Checkouts behind their upstream: what landed there isn't indexed.
            behind: &'a [agent_index::blind::Behind],
            /// Projects git couldn't say that of, and why.
            behind_unknown: &'a [Unknown],
            /// What the last root sync didn't make a project, and why.
            skipped: &'a [agent_index::roots::Skip],
        }
        return ctx.print_json(&Out {
            index: ix.path.display().to_string(),
            roots: &roots,
            projects: &projects,
            behind: &blind.behind,
            behind_unknown: &blind.unknown,
            skipped: &blind.skipped,
        });
    }
    let mut o = String::new();
    if roots.is_empty() && projects.is_empty() {
        o.push_str("The index covers nothing yet.\nNext: agent index root add DIR adds a tree.\n");
        return ctx.write_out(&o);
    }
    let _ = writeln!(o, "Index {}:", ix.path.display());
    for r in &roots {
        let _ = writeln!(
            o,
            "root {}  {}  depth {}, {} projects",
            r.id, r.path, r.depth, r.projects
        );
    }
    for p in &projects {
        let crawled = if p.last_crawled_at.is_empty() {
            "never crawled".to_string()
        } else {
            format!("crawled {}", p.last_crawled_at)
        };
        let kind = if p.last_crawled_at.is_empty() {
            ""
        } else if p.is_git {
            "git, "
        } else {
            "not git, "
        };
        let added = if p.explicit {
            ", added by project add"
        } else {
            ""
        };
        let _ = writeln!(
            o,
            "  {}  {}  {}{}, {crawled}{added}",
            p.name, p.path, kind, p.depth
        );
    }
    blind.write(&mut o);
    ctx.write_out(&o)
}

/// What root list says the index can't see.
struct Blind {
    behind: Vec<agent_index::blind::Behind>,
    unknown: Vec<Unknown>,
    skipped: Vec<agent_index::roots::Skip>,
}

/// A project git couldn't say was behind its upstream or not.
#[derive(Serialize)]
struct Unknown {
    project: String,
    error: String,
}

impl Blind {
    fn read(ix: &Index, projects: &[agent_index::roots::Project]) -> anyhow::Result<Blind> {
        let mut b = Blind {
            behind: Vec::new(),
            unknown: Vec::new(),
            skipped: agent_index::roots::skipped_dirs(&ix.conn)?,
        };
        for p in projects {
            match agent_index::blind::behind(p) {
                Ok(Some(x)) => b.behind.push(x),
                Ok(None) => {}
                Err(e) => b.unknown.push(Unknown {
                    project: p.name.clone(),
                    error: format!("{e:#}"),
                }),
            }
        }
        Ok(b)
    }

    fn write(&self, o: &mut String) {
        let worktrees = self.skipped.iter().filter(|k| k.kind == "worktree").count();
        let others: Vec<_> = self
            .skipped
            .iter()
            .filter(|k| k.kind != "worktree")
            .collect();
        if self.behind.is_empty() && self.unknown.is_empty() && others.is_empty() && worktrees == 0
        {
            return;
        }
        let _ = writeln!(o, "Not seen by the index:");
        for b in &self.behind {
            let _ = writeln!(o, "  {}", b.line());
        }
        for u in &self.unknown {
            let _ = writeln!(
                o,
                "  {}: git couldn't say whether its checkout is behind its upstream ({})",
                u.project, u.error
            );
        }
        for k in others {
            let _ = writeln!(o, "  {k}");
        }
        if worktrees > 0 {
            let _ = writeln!(
                o,
                "  {worktrees} git worktrees, which aren't projects of their own: their main checkouts are (agent index root list --json lists them)"
            );
        }
    }
}

// `agent index project`

pub const PROJECT: Doc = Doc {
    use_line: "project",
    short: "Make a deeper directory a project, or change a project's depth",
    long: r#"Project add makes any directory a project of its own (a deeper one than
a root's children; a root's own children are projects already), or
changes an existing project's depth."#,
    example: r#"  agent index project add ~/dev/big/vendor/lib --depth files"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

fn project_def() -> Def {
    Def::group(&PROJECT, vec![project_add_def()])
}

pub const PROJECT_ADD: Doc = Doc {
    use_line: "add DIR",
    short: "Add a directory as a project, or set a project's depth",
    long: r#"Add makes DIR a project (named after it, or --name), or sets the depth
of the project DIR already is: full (dirs, files, symbols, sections),
files (no symbols) or shallow (the project and its top directories). A
project inside another is left out of the outer one's crawl.

Given a --name other than its own, add renames the project DIR already
is (to free its name for another directory, say): its ids move to the new
name at its next crawl, and its summaries, aliases and a person's labels
follow. A name another project holds is refused.

A running index watcher is told: it crawls, mirrors the change into the
pg store, and watches the project under its new name."#,
    example: r#"  agent index project add ~/dev/alpha/vendor/lib --depth files
  agent index project add ~/notes --name notes
  agent index project add ~/dev/shelf/alpha --name shelf-alpha --depth shallow"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ProjectAddArgs {
    #[arg(
        long = "depth",
        value_name = "string",
        default_value = "",
        help = "full, files or shallow (default: full, or the project's own depth when DIR is one)"
    )]
    pub depth: String,
    #[arg(
        long = "name",
        value_name = "string",
        default_value = "",
        help = "The project's name (default: the directory's)"
    )]
    pub name: String,
    #[arg(long = "json", help = "Print what was done as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn project_add_def() -> Def {
    leaf!(PROJECT_ADD, ProjectAddArgs, run_project_add)
}

fn run_project_add(ctx: &Ctx, a: &ProjectAddArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    let r = agent_index::roots::add_project(&ix, &abs_dir(&a.args[0])?, &a.depth, &a.name)?;
    if a.json {
        if r.outcome != "unchanged" {
            reload_watcher(ctx)?;
        }
        return ctx.print_json(&r);
    }
    if let Some(old) = r.outcome.strip_prefix("renamed from ") {
        ctx.write_out(&format!(
            "Renamed project {old} to {} ({}), depth {}.\nWith no watcher: agent index crawl --project {} reads it under the new name; agent index sync drops {old} from the pg store.\n",
            r.name, r.path, r.depth, r.name
        ))?;
    } else {
        let what = match r.outcome.as_str() {
            "added" => "Added project",
            "updated" => "Updated project",
            _ => "Project",
        };
        ctx.write_out(&format!(
            "{what} {} ({}), depth {}.\nNext: agent index crawl --project {} reads it.\n",
            r.name, r.path, r.depth, r.name
        ))?;
        if r.outcome == "unchanged" {
            return Ok(());
        }
    }
    tell_watcher(ctx)
}

// `agent index embed`

pub const EMBED: Doc = Doc {
    use_line: "embed",
    short: "Embed the index's entities, so search ranks by meaning as well as words",
    long: r#"Embed gives every project, directory, file, doc section and concept a
vector of its card: its path, title, summary or seed, why, and symbol
names. Search then adds a third ranked list, the entities whose cards are
nearest the query's meaning, to the two word lists (names and summaries,
and files' full text), fused by rank. Symbols and fixture files get no
vector.

The model is bge-small-en-v1.5, run on the CPU (no GPU, no server), from
the Hugging Face cache (~/.cache/huggingface/hub) or --model-dir, which
holds config.json, tokenizer.json and model.safetensors. Only entities
whose card text changed since their vector was made are embedded, so after
the first run it takes seconds. The first run over a large tree takes a
while (about 60 cards a second on 16 cores); --limit N stops after N, and
the next run goes on from there.

This agent embeds only when built with the cargo feature embed; without
it, search ranks by words alone."#,
    example: r#"  agent index crawl
  agent index embed
  agent index embed --limit 2000"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct EmbedArgs {
    #[arg(
        long = "limit",
        value_name = "int",
        default_value_t = 0,
        help = "Stop after this many entities (0: all)"
    )]
    pub limit: i64,
    #[arg(
        long = "model-dir",
        value_name = "string",
        default_value = "",
        help = "The model's directory (default: the Hugging Face cache's bge-small-en-v1.5)"
    )]
    pub model_dir: String,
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
        long = "model",
        value_name = "string",
        default_value = "",
        help = "Only this model's vectors (pg store; default: every model the configuration names)"
    )]
    pub model: String,
    #[arg(
        long = "endpoint",
        value_name = "string",
        default_value = "",
        help = "Embed with this OpenAI-compatible server (a GPU's /v1/embeddings) instead of the CPU; with --model"
    )]
    pub endpoint: String,
    #[arg(
        long = "served",
        value_name = "string",
        default_value = "",
        help = "The model's name on --endpoint (default: the model's)"
    )]
    pub served: String,
    #[arg(
        long = "bulk",
        help = "Build the vector indexes after the rows instead of into them (a first pass)"
    )]
    pub bulk: bool,
    #[arg(
        long = "workers",
        value_name = "int",
        default_value_t = 0,
        help = "The CPU embedder's threads (0: half the logical CPUs)"
    )]
    pub workers: i64,
    #[arg(
        long = "copy-from",
        value_name = "string",
        default_value = "",
        help = "First copy the model's vectors from this schema of the same database, where they still match (pg store; with --model)"
    )]
    pub copy_from: String,
    #[arg(
        long = "dry-run",
        help = "Count what would be copied, embedded and removed; write nothing (pg store)"
    )]
    pub dry_run: bool,
    #[arg(
        long = "refit-long",
        help = "Embed again the windows longer than the model reads, whose vectors a server cut by its own rule (pg store)"
    )]
    pub refit_long: bool,
    #[arg(long = "json", help = "Print the report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn embed_def() -> Def {
    leaf!(EMBED, EmbedArgs, run_embed)
}

#[cfg(feature = "embed")]
fn run_embed(ctx: &Ctx, a: &EmbedArgs) -> anyhow::Result<()> {
    use agent_index::embed;
    // SAFETY: first thing in the command, before anything starts a thread
    // (main goes straight to the command); the workers each run their matrix
    // products on one thread (see embed::single_threaded_products).
    unsafe { embed::single_threaded_products() };
    let pg = pg_store(&a.store, &a.config)?;
    let mut ix = open_with(ctx, &a.config)?;
    match &pg {
        Some(pg) => {
            if agent_index::pg::view::project_count(pg)? == 0 {
                anyhow::bail!(
                    "nothing is in the pg store yet: agent index crawl --store pg fills it"
                );
            }
        }
        None => require_projects(&ix)?,
    }
    if let Some(pg) = &pg {
        check_embedder(&pg.cfg)?;
        if !a.model.is_empty() {
            agent_index::pg::vecs::spec(&a.model)?;
        }
        if !a.endpoint.is_empty() && a.model.is_empty() {
            anyhow::bail!("--endpoint serves one model: name it with --model");
        }
        if !a.copy_from.is_empty() && a.model.is_empty() {
            anyhow::bail!("--copy-from copies one model's vectors: name it with --model");
        }
        // Only bge's cards, as before: the report as it was.
        let e = &pg.cfg.embedder;
        let bge_only = e.model == "bge-small-en-v1.5"
            && e.corpus.values().all(|m| m == "bge-small-en-v1.5")
            && !e.chunks.enabled
            && e.backend != "http";
        if !bge_only
            || !e.keep.is_empty()
            || !a.model.is_empty()
            || !a.endpoint.is_empty()
            || a.dry_run
        {
            let workers = usize::try_from(a.workers.max(0)).unwrap_or(0);
            return embed_models_pg(ctx, a, pg, workers);
        }
    } else if !a.model.is_empty() || !a.endpoint.is_empty() || !a.copy_from.is_empty() || a.dry_run
    {
        anyhow::bail!(
            "--model, --endpoint, --copy-from and --dry-run need the pg store (--store pg)"
        );
    }
    // --model-dir, else the pg store's configured one, else the cache's.
    let mut given = (!a.model_dir.is_empty()).then(|| PathBuf::from(&a.model_dir));
    if let Some(pg) = &pg
        && given.is_none()
        && !pg.cfg.embedder.model_dir.is_empty()
    {
        given = Some(PathBuf::from(&pg.cfg.embedder.model_dir));
    }
    let dir = embed::model_dir(given.as_deref())?;
    let emb = embed::Embedder::load(&dir)?;
    let mut last = 0;
    let progress = |done: usize, total: usize| {
        if done >= last + 1000 && done < total {
            last = done;
            eprintln!("embedded {done} of {total}");
        }
    };
    let r = match &pg {
        Some(pg) => {
            agent_index::pg::embed_pg::drain(pg, &emb, int_flag(a.limit, "limit")?, progress)?
        }
        None => embed::drain(&mut ix.conn, &emb, int_flag(a.limit, "limit")?, progress)?,
    };
    if a.json {
        return ctx.print_json(&serde_json::json!({
            "model": embed::MODEL_ID,
            "embedded": r.embedded,
            "removed": r.removed,
            "settled": r.settled,
            "remaining": r.remaining,
            "secs": r.secs,
        }));
    }
    let mut o = format!(
        "Embedded {} entities in {:.1}s with {}",
        r.embedded,
        r.secs,
        embed::MODEL_ID
    );
    if r.removed > 0 {
        let _ = write!(o, "; dropped {} vectors of entities gone", r.removed);
    }
    o.push_str(".\n");
    if r.remaining > 0 {
        let _ = writeln!(
            o,
            "{} left: agent index embed goes on from there.",
            r.remaining
        );
    }
    ctx.write_out(&o)
}

/// A dry run's encoder: it is never asked.
#[cfg(feature = "embed")]
struct NoEncoder;

#[cfg(feature = "embed")]
impl agent_index::embed::Encode for NoEncoder {
    fn dim(&self) -> usize {
        0
    }
    fn embed(&self, _: &[String], _: bool) -> anyhow::Result<Vec<Vec<f32>>> {
        anyhow::bail!("a dry run embeds nothing")
    }
}

/// `agent index embed` on the pg store: every live model (vecs::live):
/// bge's card vectors (when bge serves a corpus or is kept), then each
/// other model's cards and chunk windows ([embedder.chunks]), for the
/// corpora each serves.
#[cfg(feature = "embed")]
fn embed_models_pg(
    ctx: &Ctx,
    a: &EmbedArgs,
    pg: &agent_index::pg::Pg,
    workers: usize,
) -> anyhow::Result<()> {
    use agent_index::embed_models;
    use agent_index::pg::{embed_pg, vecs};
    let plan = vecs::live(&pg.cfg)?;
    let wanted = |name: &str| a.model.is_empty() || a.model == name;
    let mut reports: Vec<serde_json::Value> = Vec::new();
    let mut o = String::new();
    let mut ecfg = pg.cfg.embedder.clone();
    if !a.model_dir.is_empty() {
        ecfg.model_dir = a.model_dir.clone();
    }
    if !a.endpoint.is_empty() {
        ecfg.backend = "http".into();
        ecfg.endpoint = a
            .endpoint
            .trim_end_matches('/')
            .trim_end_matches("/v1")
            .to_string();
        ecfg.served = if a.served.is_empty() {
            a.model.clone()
        } else {
            a.served.clone()
        };
    }
    if !a.model.is_empty() && !plan.iter().any(|l| l.model.name == a.model) {
        anyhow::bail!(
            "the configuration doesn't embed with {} ([embedder].model, [embedder.corpus] or [embedder].keep)",
            a.model
        );
    }
    let dry = a.dry_run;
    for l in &plan {
        let (m, served) = (&l.model, &l.corpora);
        if !wanted(&m.name) {
            continue;
        }
        if !a.copy_from.is_empty() {
            if dry {
                let _ = writeln!(
                    o,
                    "{}: compared with schema {}'s vectors (a copy from it leaves what follows to do)",
                    m.name, a.copy_from
                );
            } else {
                let c = embed_pg::copy_from(pg, m, &a.copy_from)?;
                let _ = writeln!(
                    o,
                    "{}: copied from {} {} card vectors ({} left there: entity gone or card changed) and {} window vectors ({} left there: entity gone or no chunks now)",
                    m.name, c.from, c.cards, c.cards_left, c.windows, c.windows_left
                );
                reports.push(serde_json::to_value(&c)?);
            }
        }
        // A dry run loads no model.
        let enc: embed_models::Shared = if dry {
            std::sync::Arc::new(NoEncoder)
        } else {
            embed_models::load_model(&ecfg, &m.name, workers)?
        };
        if m.legacy_cards {
            if dry {
                let n: i64 = pg.query(
                    "SELECT count(*) FROM entities WHERE embed AND vec_key <> text_key",
                    &[],
                )?[0]
                    .get(0);
                let _ = writeln!(o, "{}: {n} card vectors to embed (dry run)", m.name);
                reports.push(
                    serde_json::json!({"model": m.name, "key": m.key, "cards": n, "dry_run": true}),
                );
            } else {
                let mut last = 0;
                let r = embed_pg::drain(
                    pg,
                    enc.as_ref(),
                    int_flag(a.limit, "limit")?,
                    |done, total| {
                        if done >= last + 1000 && done < total {
                            last = done;
                            eprintln!("{}: cards {done} of {total}", m.name);
                        }
                    },
                )?;
                let _ = writeln!(
                    o,
                    "{}: {} card vectors in {:.1}s ({} left)",
                    m.name, r.embedded, r.secs, r.remaining
                );
                reports.push(
                    serde_json::json!({"model": m.name, "key": m.key, "cards": r.embedded,
                    "removed": r.removed, "remaining": r.remaining, "secs": r.secs}),
                );
            }
            if !l.chunks {
                continue;
            }
        }
        let over = if a.refit_long && l.chunks {
            Some(embed_models::over_cut(&ecfg, &m.name)?)
        } else {
            None
        };
        let refit = over.as_ref().map(|f| f as &dyn Fn(&str) -> bool);
        let r = embed_pg::drain_model(
            pg,
            enc.as_ref(),
            m,
            &embed_pg::Pass {
                corpora: served.clone(),
                chunks: l.chunks.then_some(&pg.cfg.embedder.chunks),
                bulk: a.bulk || !a.copy_from.is_empty(),
                dry_run: dry,
                have_from: (dry && !a.copy_from.is_empty()).then_some(a.copy_from.as_str()),
                refit,
                ..Default::default()
            },
            &mut |line| eprintln!("{line}"),
        )?;
        let _ = writeln!(
            o,
            "{} ({}): {} card vectors, {} window vectors of {} windows{}{}, {} lines moved, {} dropped, in {:.1}s",
            m.name,
            served.join(", "),
            r.cards,
            r.windows,
            r.windows_seen,
            if dry { " to embed (dry run)" } else { "" },
            if a.refit_long {
                format!(" ({} of them over the token cut, again)", r.refit)
            } else {
                String::new()
            },
            r.moved,
            r.removed,
            r.secs
        );
        reports.push(serde_json::to_value(&r)?);
    }
    if a.json {
        return ctx.print_json(&serde_json::json!({ "models": reports }));
    }
    ctx.write_out(&o)
}

#[cfg(not(feature = "embed"))]
fn run_embed(_: &Ctx, _: &EmbedArgs) -> anyhow::Result<()> {
    anyhow::bail!(
        "this agent was built without the embedder: build it with the cargo feature embed (cargo build --features embed)"
    )
}

/// The semantic list, when this agent has the embedder and the index has
/// vectors. A broken store or a missing model is said, and search goes on
/// with the word lists alone.
#[cfg(feature = "embed")]
fn semantic(ctx: &Ctx, ix: &Index) -> Option<Box<dyn agent_index::Semantic>> {
    use agent_index::embed;
    let dir = match embed::model_dir(None) {
        Ok(d) => d,
        Err(e) => {
            let has: bool = ix
                .conn
                .query_row("SELECT EXISTS (SELECT 1 FROM vectors)", [], |r| r.get(0))
                .unwrap_or(false);
            if has {
                ctx.hint(format!(
                    "searching by words only: the embedding model isn't here ({e:#})"
                ));
            }
            return None;
        }
    };
    match embed::VectorSemantic::open(&ix.conn, &dir) {
        Ok(Some(s)) => Some(Box::new(s)),
        Ok(None) => None,
        Err(e) => {
            ctx.hint(format!(
                "searching by words only: the vectors couldn't be used ({e:#})"
            ));
            None
        }
    }
}

#[cfg(not(feature = "embed"))]
fn semantic(_: &Ctx, _: &Index) -> Option<Box<dyn agent_index::Semantic>> {
    None
}

// `agent index crawl`

pub const CRAWL: Doc = Doc {
    use_line: "crawl",
    short: "Bring the index up to date with the files on disk",
    long: r#"Crawl reads every project (or --project's): in a git repo the tracked
files and the untracked ones git doesn't ignore, keyed by blob id; outside
git a walk that honors .gitignore files, keyed by a content hash. Only
files whose key changed are read again: their kind and language, seed
summary, symbols (Rust, Go, TS/JS, Python, Swift, shell, Make), Markdown
sections and backticked references. A file renamed since the last crawl
keeps its summaries and labels, and its old id answers as an alias.

Then, across every project: depends-on edges from Cargo.toml, go.mod,
package.json and pyproject.toml; documented-by edges from backticked paths
in Markdown (a reference that resolves nowhere is listed by agent index
stale); tests edges by file naming; co-changes from git history (every
100 commits or a week); and importance (fan-in and co-change degree).
Changed entities are queued for embedding.

--rebuild reads every file again; --dry-run works it all out and writes
nothing."#,
    example: r#"  agent index crawl
  agent index crawl --project alpha
  agent index crawl --rebuild --dry-run"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct CrawlArgs {
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Only this project"
    )]
    pub project: String,
    #[arg(
        long = "rebuild",
        help = "Read every file again, not only what changed"
    )]
    pub rebuild: bool,
    #[arg(
        long = "dry-run",
        help = "Work out what would change, and write nothing"
    )]
    pub dry_run: bool,
    #[arg(
        long = "store",
        value_name = "string",
        default_value = "",
        help = "sqlite or pg (default: AGENT_INDEX_STORE, else [store].kind in the index configuration, else sqlite); pg syncs the crawl into Postgres"
    )]
    pub store: String,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the crawl's report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn crawl_def() -> Def {
    leaf!(CRAWL, CrawlArgs, run_crawl)
}

// `agent index config`

pub const CONFIG: Doc = Doc {
    use_line: "config",
    short: "Print the index configuration in effect, and its fingerprint",
    long: r#"Config prints the configuration the pg store's commands run with, every
key resolved (a key the file leaves out has its default), as TOML, with
where it came from and its fingerprint (a hash of the values: search
--json reports it, and syncs, embeds and logged queries record it).

The file is --config FILE, else AGENT_INDEX_CONFIG, else
~/.config/rmuxai/index.toml ($XDG_CONFIG_HOME/rmuxai/index.toml); with
no file there, the built-in defaults apply. A file named by --config or
the environment must exist, and an unknown key is an error. Print the
defaults into a file to start one: agent index config > index.toml. See
docs/INDEX-V2.md, "Configuration", for what each section tunes."#,
    example: r#"  agent index config
  agent index config --config tune/rrf30.toml --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ConfigArgs {
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print {\"path\", \"fingerprint\", \"config\"}")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn config_def() -> Def {
    leaf!(CONFIG, ConfigArgs, run_config)
}

fn run_config(ctx: &Ctx, a: &ConfigArgs) -> anyhow::Result<()> {
    let l = load_config(&a.config)?;
    let path = l.path.as_ref().map(|p| p.display().to_string());
    let fp = l.config.fingerprint();
    // The skip list is its own file (agent index skip), not in the
    // fingerprint above: its source and hash, so a run can record it.
    let skip_file = agent_dream::skip::default_file();
    let skip = agent_dream::skip::read(skip_file.as_deref())?;
    let skip_fp = agent_dream::skip::fingerprint(&skip);
    let skip_from = match &skip_file {
        Some(f) if f.exists() => f.display().to_string(),
        _ => "the defaults".to_string(),
    };
    if a.json {
        return ctx.print_json(&serde_json::json!({
            "path": path,
            "fingerprint": fp,
            "config": l.config,
            "skip": {"from": skip_from, "fingerprint": skip_fp, "dirs": skip},
        }));
    }
    let from = match &path {
        Some(p) => format!("from {p}"),
        None => "the built-in defaults (no configuration file)".to_string(),
    };
    ctx.write_out(&format!(
        "# The index configuration in effect: {from}.\n# Fingerprint {fp}.\n# Skip list: {skip_from}, fingerprint {skip_fp} (agent index skip list).\n\n{}",
        l.config.to_toml()
    ))
}

// `agent index sync`

pub const SYNC: Doc = Doc {
    use_line: "sync",
    short: "Mirror the crawl's index.db into Postgres (the pg store)",
    long: r#"Sync writes what the last crawl found into the Postgres store
(AGENT_INDEX_PG; schema AGENT_INDEX_PG_SCHEMA, default idx): every entity
whose row changed, its labels, the chunks of files whose content changed
(read from disk again), edges and projects, in one transaction. Entities
whose card text changed are queued for agent index embed. crawl --store pg
runs it after crawling; run it alone after a crawl with the sqlite store.

--rebuild empties the schema's tables and writes everything again (card
vectors whose text is unchanged are kept); the rows are the same an
incremental sync reaches.

A schema is synced from one ledger (the index.db [ledger].path names,
else the one beside this binary): its first sync records it, and a sync
from any other is refused, since another ledger's crawl would re-key and
remove rows. --adopt-ledger moves the schema to this ledger on purpose
(a copy put at a fixed path)."#,
    example: r#"  AGENT_INDEX_PG='postgresql:///devindex?host=/run/pg' agent index sync
  agent index sync --rebuild --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SyncArgs {
    #[arg(
        long = "rebuild",
        help = "Empty the hub-local Postgres tables and write everything again (preserves remote-origin hosts unless --all-hosts is set)"
    )]
    pub rebuild: bool,
    #[arg(
        long = "all-hosts",
        help = "With --rebuild: also wipe rows synced from remote hosts"
    )]
    pub all_hosts: bool,
    #[arg(
        long = "adopt-ledger",
        help = "Make this ledger the one the schema is synced from (a schema refuses a sync from any other ledger than its own)"
    )]
    pub adopt_ledger: bool,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the sync's report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn sync_def() -> Def {
    leaf!(SYNC, SyncArgs, run_sync)
}

fn run_sync(ctx: &Ctx, a: &SyncArgs) -> anyhow::Result<()> {
    let ix = open_with(ctx, &a.config)?;
    let Some(pg) = pg_store("pg", &a.config)? else {
        unreachable!("pg asked")
    };
    if a.adopt_ledger {
        let was = agent_index::pg::sync::synced_ledger(&pg)?;
        let now = agent_index::pg::sync::adopt_ledger(&ix.conn, &pg)?;
        ctx.notice(format!(
            "Schema {} is synced from the ledger {now} now{}.",
            pg.schema,
            if was.is_empty() || was == now {
                String::new()
            } else {
                format!(" (it was {was})")
            }
        ));
    }
    let r = sync_pg_with(ctx, &ix, &pg, a.rebuild, a.all_hosts)?;
    if a.json {
        return ctx.print_json(&r);
    }
    let phases: Vec<String> = r
        .phases
        .iter()
        .map(|(k, v)| format!("{k} {}", secs(*v)))
        .collect();
    ctx.write_out(&format!(
        "Synced {} entities into {} (schema {}) in {}: {} written, {} removed, {} labels, {} files cut into {} chunks, {} queued for embedding{}{}.\nPhases: {}.\n",
        r.entities,
        pg.url_shown,
        pg.schema,
        secs(r.ms),
        r.written,
        r.deleted,
        r.labels,
        r.chunked_files,
        r.chunks,
        r.queued,
        if r.edges_replaced { format!("; edges rewritten ({})", r.edges) } else { String::new() },
        if r.tables_replaced.is_empty() { String::new() } else { format!("; {} rewritten", r.tables_replaced.join(", ")) },
        phases.join(", ")
    ))
}

// `agent index push`

pub const PUSH: Doc = Doc {
    use_line: "push",
    short: "Crawl locally and push indexed projects to the hub over the data plane (index.sync/v1)",
    long: r#"Push runs the local regex crawl across this host's registered projects
(added via agent index root add DIR or agent index project add DIR, reusing
.gitignore, skip-dirs.txt, and optional per-repo opt-out via
[sync].skip_projects or a .rmuxai-no-index file) and streams hygiene-filtered
metadata, chunks and content-addressed blobs over <bus_dir>/data.sock
(capability index.sync/v1, reliable_stream, Priority -10) into the hub's
Postgres index watcher.

Two scopes:
- Whole-host push (no --project): pushes every discovered non-opted-out project,
  prunes remote projects on the hub that were removed locally, and uploads
  redacted memory notes and session transcripts (controlled by
  [sync].include_memory and [sync].include_sessions).
- Single-project push (--project NAME): pushes only that one repo; skips local
  memory/session scanning and upload, and does not prune other remote projects.

Use --dry-run to preview what would be pushed, skipped, or pruned against the
hub (including wanted blobs/chunks, donor hits, and memory/session counts)
without sending blobs or modifying hub state (add --no-crawl to also skip the
local crawl).

Mandatory pre-wire edge hygiene runs before serialization: .env*, SSH keys,
*.pem/*.key/*.p12/*.pfx/*.keystore/*.jks, ignored files, symlink escapes,
binaries and files over 1 MB are never sent; memory notes and sessions are
redacted and #pasted blocks are hard-dropped. Unchanged projects short-circuit
in 1 RTT by SHA-256 tree_digest, fleet-wide donors avoid re-sending shared
content, and interrupted transfers resume via checkpointed resume_sync_id."#,
    example: r#"  agent index push --dry-run
  agent index push
  agent index push --hub hub --project alpha --dry-run
  agent index push --hub hub --project alpha
  agent index push --bandwidth-cap 4194304 --json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct PushArgs {
    #[arg(
        long = "hub",
        value_name = "string",
        default_value = "",
        help = "Target hub host to push to (default: [sync].hub, else the bus host serving an index)"
    )]
    pub hub: String,
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Push only this single project (skips memory/session upload and remote project pruning; default: whole-host push)"
    )]
    pub project: String,
    #[arg(
        long = "dry-run",
        help = "Preview projects, blobs/chunks, memories/sessions, and remote prunes without sending blobs or modifying hub state"
    )]
    pub dry_run: bool,
    #[arg(
        long = "bandwidth-cap",
        value_name = "int",
        value_parser = flags::parse_int,
        help = "Bandwidth cap in bytes/sec for blob streaming (default: 4194304 = 4 MiB/s; 0: uncapped)"
    )]
    pub bandwidth_cap: Option<i64>,
    #[arg(
        long = "no-crawl",
        help = "Skip running a local crawl first and push the current ledger state"
    )]
    pub no_crawl: bool,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(long = "json", help = "Print the push report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn push_def() -> Def {
    leaf!(PUSH, PushArgs, run_push)
}

fn resolve_push_hub(
    ctx: &Ctx,
    asked: &str,
    cfg: &agent_index::config::Config,
) -> anyhow::Result<String> {
    if !asked.trim().is_empty() {
        agent_bus::validate_host(asked)?;
        return Ok(super::remote::canonical_host(ctx, asked));
    }
    if !cfg.sync.hub.trim().is_empty() {
        agent_bus::validate_host(&cfg.sync.hub)?;
        return Ok(super::remote::canonical_host(ctx, &cfg.sync.hub));
    }
    if let Ok(nc) = ctx.bus_connect() {
        let hosts = super::index_remote::discover_index_hosts(ctx, &nc);
        nc.close();
        if let Ok(hs) = hosts
            && hs.len() == 1
        {
            return Ok(hs[0].clone());
        }
    }
    let peers = super::remote::trusted_hosts(ctx);
    if peers.len() == 1 {
        return Ok(peers[0].clone());
    }
    anyhow::bail!("no target hub specified: pass --hub HOST (or set [sync].hub in index.toml)")
}

fn run_push(ctx: &Ctx, a: &PushArgs) -> anyhow::Result<()> {
    let cfg = load_config(&a.config)?.config;
    let hub = resolve_push_hub(ctx, &a.hub, &cfg)?;
    let bw_cap: u64 = match a.bandwidth_cap {
        Some(n) if n < 0 => anyhow::bail!("--bandwidth-cap must be >= 0"),
        Some(n) => n as u64,
        None => cfg.sync.bandwidth_cap_bps,
    };

    let ledger_path = cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path));
    let mut ix = Index::open(&ledger_path)?;
    let data_dir = agent_index::path_beside(&ctx.cfg().database_path)
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_default();
    let checkpoint_path = ledger_path
        .parent()
        .unwrap_or(Path::new("."))
        .join("index-push-checkpoint.json");

    let whole_host = a.project.is_empty();
    let memory_dirs = if whole_host && cfg.sync.include_memory {
        agent_index::pg::side::expand_dirs(&cfg.memory.dirs, &data_dir)
    } else {
        Vec::new()
    };
    let sessions = if whole_host && cfg.sync.include_sessions && !cfg.sessions.off {
        agent_discovery::scan(&super::transcript::session_dirs(ctx))
            .into_iter()
            .map(|s| agent_index::pg::sessions::SessionRef {
                harness: s.harness,
                session_id: s.session_id,
                path: s.path,
                cwd: s.cwd,
                title: s.title,
                size: s.size,
                mtime: s.mtime.map(|t| t.to_string()).unwrap_or_default(),
                parent: s.parent_session.map(|p| p.session_id).unwrap_or_default(),
            })
            .collect()
    } else {
        Vec::new()
    };

    let data_sock = agent_bus::dp::data_socket_path(Path::new(&ctx.cfg().bus_dir()));
    let mut stream = agent_index::sync_wire::open_data_sock_sync_channel(
        &data_sock,
        &hub,
        Some(bw_cap),
        std::time::Duration::from_secs(60),
    )?;

    let opts = agent_index::push::PushOptions {
        hub_host: hub.clone(),
        project: (!whole_host).then(|| a.project.clone()),
        bandwidth_cap_bps: bw_cap,
        codec: agent_index::sync_wire::Codec::Lz4,
        run_crawl: !a.no_crawl,
        dry_run: a.dry_run,
        checkpoint_path: Some(checkpoint_path),
        memory_dirs,
        data_dir,
        sessions,
    };
    let rep = agent_index::push::push_over_stream(&mut ix, &cfg, &opts, &mut stream)?;
    if a.json {
        return ctx.print_json(&rep);
    }
    if rep.dry_run {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "Dry run (no blobs sent, no hub state changed) -> {hub}:"
        );
        if whole_host {
            let _ = writeln!(
                out,
                "  mode: whole-host (all projects + remote pruning + memories/sessions)"
            );
        } else {
            let _ = writeln!(
                out,
                "  mode: single-project ({}; skips memories/sessions and remote pruning)",
                a.project
            );
        }
        let _ = writeln!(
            out,
            "  projects: {} total ({} unchanged, {} to push, {} to prune)",
            rep.projects_total,
            rep.projects_unchanged,
            rep.dry_run_projects_to_push.len(),
            rep.dry_run_projects_to_prune.len()
        );
        for p in &rep.dry_run_projects_to_push {
            let short_dig: String = p.tree_digest.chars().take(12).collect();
            let _ = writeln!(
                out,
                "    push {}  digest={}  entities={}  blobs={}  chunks={}  donor_hits={}",
                p.name, short_dig, p.entities, p.blobs_wanted, p.chunks_wanted, p.donor_hits
            );
        }
        if !rep.dry_run_projects_unchanged.is_empty() {
            let _ = writeln!(
                out,
                "    unchanged: {}",
                rep.dry_run_projects_unchanged.join(", ")
            );
        }
        if !rep.dry_run_projects_to_prune.is_empty() {
            let _ = writeln!(
                out,
                "    prune: {}",
                rep.dry_run_projects_to_prune.join(", ")
            );
        }
        if whole_host {
            let mem_state = if rep.dry_run_memory_changed {
                if rep.dry_run_memory_entities == 0 {
                    "changed (would prune remote memory rows)"
                } else {
                    "changed"
                }
            } else {
                "unchanged"
            };
            let sess_state = if rep.dry_run_sessions_changed {
                if rep.dry_run_session_entities == 0 {
                    "changed (would prune remote session rows)"
                } else {
                    "changed"
                }
            } else {
                "unchanged"
            };
            let _ = writeln!(
                out,
                "  memories: {} entities ({mem_state})",
                rep.dry_run_memory_entities
            );
            let _ = writeln!(
                out,
                "  sessions: {} entities ({sess_state})",
                rep.dry_run_session_entities
            );
            if rep.dry_run_side_chunks_wanted > 0 {
                let _ = writeln!(
                    out,
                    "  side chunks wanted: {}",
                    rep.dry_run_side_chunks_wanted
                );
            }
        }
        let _ = writeln!(
            out,
            "  totals: {} blobs wanted, {} chunks wanted, {} donor hits ({} secret files blocked, {} pasted blocks dropped)",
            rep.dry_run_blobs_wanted,
            rep.dry_run_chunks_wanted,
            rep.donor_hits,
            rep.secret_files_blocked,
            rep.pasted_blocks_dropped
        );
        return ctx.write_out(&out);
    }
    if rep.already_committed {
        return ctx.write_out(&format!(
            "Push to {hub} already committed (sync_id {}, 1-RTT recovery).\n",
            rep.sync_id
        ));
    }
    ctx.write_out(&format!(
        "Pushed to {hub}: {} projects ({} unchanged, {} pushed), {} entities written, {} deleted, {} blobs, {} chunks, {} donor hits, {} bytes on wire.\n",
        rep.projects_total,
        rep.projects_unchanged,
        rep.projects_pushed,
        rep.entities_written,
        rep.entities_deleted,
        rep.blobs_sent,
        rep.chunks_sent,
        rep.donor_hits,
        rep.wire_bytes_sent
    ))
}

// `agent index summarize`

pub const SUMMARIZE: Doc = Doc {
    use_line: "summarize",
    short: "Write file summaries and asks with a local model (the pg store)",
    long: r#"Summarize asks a local OpenAI-compatible model server ([llm.summaries]
endpoint in the index configuration; agent never starts one) for a summary,
a why and three to five plain asks for each file of the full-depth projects
that gets one, checks each answer in code, and keeps it in Postgres keyed
by the file's content key and the run's fingerprint (the model and its
snapshot, the server, the prompt, sampling, clipping, filters, checks and
this build). A sync then shows a summary over the file's seed while the
file is unchanged and queues the changed cards for agent index embed.

Skipped, before any read: sensitive names, files with no content, fixture,
data and asset kinds, vendored code, program output directories (outputs,
results, snapshots, runs, logs), directories of 50+ numbered files, lock and
checksum files, licenses and ignore files, JSON that isn't a manifest or a
small hand-written file; after reading: trivial files and generated ones.
--coverage prints what would be summarized and what is skipped and why, by
project and kind, and the 20 directories with the most skipped, without
calling the model.

A run resumes: files already summarized (or failed) under the same
fingerprint are skipped; files the server didn't answer in time (5xx,
timeouts, past --file-timeout) get no row, so a resume asks again. It
stops cleanly and exits 1 when the server stops answering (8 connection
errors in a row, or /health failing), when no file finished for --stall,
after --max-time, or when over --max-error-rate of the last --error-window
files failed; its stats (done, remaining, skipped, errors, rate, ETA) are
saved in its runs row and --stats FILE as it goes. --skip-project leaves a
project out; --own-files PROJECT=FILE keeps only a fork's own files."#,
    example: r#"  agent index summarize --coverage --project rmuxai
  agent index summarize --project rmuxai --limit 100 --stats run.json
  agent index summarize --prefix 'lab:research/' --limit 50
  agent index summarize --skip-project vendor-fork --max-time 4h --stats status.json"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct SummarizeArgs {
    #[arg(
        long = "project",
        value_name = "stringArray",
        help = "Only this project (repeatable); default every full-depth project"
    )]
    pub project: Vec<String>,
    #[arg(
        long = "corpus",
        value_name = "stringArray",
        help = "Files of this corpus (code, prose; repeatable); default code"
    )]
    pub corpus: Vec<String>,
    #[arg(
        long = "prefix",
        value_name = "stringArray",
        help = "Only files whose id starts so, as project:dir/ (repeatable)"
    )]
    pub prefix: Vec<String>,
    #[arg(
        long = "limit",
        value_name = "int",
        default_value_t = 0,
        help = "At most this many files per project (or prefix), sampled evenly; 0 is all"
    )]
    pub limit: i64,
    #[arg(
        long = "coverage",
        help = "Print what would be summarized and what is skipped, and why; call no model"
    )]
    pub coverage: bool,
    #[arg(
        long = "dirs",
        help = "The bottom-up pass: summarize the directories holding the selected files, deepest first, then their projects, from their README, listing and children's summaries (run it after the files); --limit N samples N of them"
    )]
    pub dirs: bool,
    #[arg(
        long = "out",
        value_name = "string",
        default_value = "",
        help = "Write the coverage report (or the run's stats) as JSON here"
    )]
    pub out: String,
    #[arg(
        long = "stats",
        value_name = "string",
        default_value = "",
        help = "Rewrite the run's stats here as it goes (with --dirs: the whole pass's status)"
    )]
    pub stats: String,
    #[arg(
        long = "skip-project",
        value_name = "stringArray",
        help = "Leave this project out (repeatable); its files count as skipped"
    )]
    pub skip_project: Vec<String>,
    #[arg(
        long = "skip-prefix",
        value_name = "stringArray",
        help = "Leave files whose id starts so out, as project:dir/ (repeatable); they count as skipped"
    )]
    pub skip_prefix: Vec<String>,
    #[arg(
        long = "own-files",
        value_name = "stringArray",
        help = "PROJECT=FILE: summarize only the files FILE lists (paths in the project, one a line) of that fork; its others count as upstream (repeatable)"
    )]
    pub own_files: Vec<String>,
    #[arg(
        long = "file-timeout",
        value_name = "duration",
        default_value = "10m",
        help = "One file's deadline, all its requests and retries together; past it the file gets no row, so a resume asks again"
    )]
    pub file_timeout: String,
    #[arg(
        long = "stall",
        value_name = "duration",
        default_value = "10m",
        help = "Stop the run when no file finished for this long (0: never; with --dirs, over the whole pass)"
    )]
    pub stall: String,
    #[arg(
        long = "max-time",
        value_name = "duration",
        default_value = "0",
        help = "Stop the run cleanly after this long (0: no cap; with --dirs, counted from the pass's start)"
    )]
    pub max_time: String,
    #[arg(
        long = "error-window",
        value_name = "int",
        default_value_t = 200,
        help = "Stop the run when over --max-error-rate of this many latest files failed (0: never)"
    )]
    pub error_window: i64,
    #[arg(
        long = "max-error-rate",
        value_name = "string",
        default_value = "0.2",
        help = "The failed share of --error-window files that stops the run"
    )]
    pub max_error_rate: String,
    #[arg(
        long = "retry-failed",
        help = "Ask again for files that failed under this fingerprint"
    )]
    pub retry_failed: bool,
    #[arg(
        long = "no-sync",
        help = "Don't sync afterwards (the summaries show after the next sync)"
    )]
    pub no_sync: bool,
    #[arg(
        long = "config",
        value_name = "string",
        default_value = "",
        help = "The index configuration (TOML; default: AGENT_INDEX_CONFIG, else ~/.config/rmuxai/index.toml, else built-in defaults)"
    )]
    pub config: String,
    #[arg(
        long = "json",
        help = "Print the coverage report or the run's stats as JSON"
    )]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn summarize_def() -> Def {
    leaf!(SUMMARIZE, SummarizeArgs, run_summarize)
}

fn coverage_text(c: &agent_index::pg::summ::Coverage) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "{} files in full-depth projects: {} to summarize, {} skipped ({} selected after --limit).",
        c.files, c.summarize, c.skipped, c.selected
    );
    let _ = writeln!(
        s,
        "A bottom-up pass over them: {} directories, {} projects.",
        c.bottom_up_dirs, c.bottom_up_projects
    );
    let mut reasons: Vec<_> = c.by_reason.iter().collect();
    reasons.sort_by(|a, b| b.1.cmp(a.1));
    let _ = writeln!(s, "\nSkipped, by reason:");
    for (r, n) in reasons {
        let _ = writeln!(s, "  {n:>7}  {r}");
    }
    for (title, groups) in [("project", &c.by_project), ("kind", &c.by_kind)] {
        let _ = writeln!(s, "\nBy {title} (summarize / skipped: top reasons):");
        for (k, g) in groups {
            let mut rs: Vec<_> = g.skipped.iter().collect();
            rs.sort_by(|a, b| b.1.cmp(a.1));
            let top: Vec<String> = rs.iter().take(4).map(|(r, n)| format!("{r} {n}")).collect();
            let _ = writeln!(
                s,
                "  {k:<28} {:>6} / {:>6}  {}",
                g.summarize,
                g.skipped.values().sum::<usize>(),
                top.join(", ")
            );
        }
    }
    if c.copied_files > 0 {
        let _ = writeln!(
            s,
            "\nIn crates copied from elsewhere (their manifest names another repository; summarized, marked): {} files in {} crates:",
            c.copied_files,
            c.copied.len()
        );
        let mut cs: Vec<_> = c.copied.iter().collect();
        cs.sort_by(|a, b| b.1.files.cmp(&a.1.files).then(a.0.cmp(b.0)));
        for (d, x) in cs.iter().take(25) {
            let _ = writeln!(s, "  {:>6}  {d}  ({})", x.files, x.repository);
        }
    }
    let _ = writeln!(s, "\nDirectories with the most skipped files:");
    for (d, n, r) in &c.top_skipped_dirs {
        let _ = writeln!(s, "  {n:>6}  {d}  ({r})");
    }
    s
}

/// `--own-files PROJECT=FILE`: each project's list of its own files.
fn own_files(
    args: &[String],
) -> anyhow::Result<std::collections::BTreeMap<String, std::collections::HashSet<String>>> {
    let mut out = std::collections::BTreeMap::new();
    for a in args {
        let Some((project, file)) = a.split_once('=') else {
            anyhow::bail!("--own-files takes PROJECT=FILE, not {a:?}");
        };
        let text = std::fs::read_to_string(file).with_context(|| format!("reading {file}"))?;
        let set: std::collections::HashSet<String> = text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect();
        out.insert(project.to_string(), set);
    }
    Ok(out)
}

/// A duration flag; "0" or empty is none.
fn dur(s: &str, name: &str) -> anyhow::Result<Option<std::time::Duration>> {
    if s.is_empty() || s == "0" {
        return Ok(None);
    }
    let d = super::flags::parse_duration(s).map_err(|e| anyhow::anyhow!("--{name}: {e}"))?;
    Ok((!d.is_zero()).then_some(d))
}

/// `summarize --dirs`: the bottom-up pass over the directories holding
/// `files` (the selection after the filters), or its coverage.
fn run_dirs(
    ctx: &Ctx,
    a: &SummarizeArgs,
    pg: &agent_index::pg::Pg,
    o: &agent_index::pg::summ::Options,
    files: Vec<agent_index::summarize::Candidate>,
) -> anyhow::Result<()> {
    use agent_index::pg::dirsum;
    // The scope is the whole selection's, a sample's too: a sampled
    // parent whose children weren't sampled is written provisional.
    let scope = dirsum::scope(&files);
    let units = dirsum::sample(dirsum::units(pg, &files, o)?, o.limit);
    if units.is_empty() {
        anyhow::bail!(
            "no directories hold a selected file (check --project, --prefix and --skip-prefix)"
        );
    }
    if a.coverage {
        let cov = dirsum::coverage(pg, &units, &scope, o)?;
        if !a.out.is_empty() {
            let v = serde_json::json!({"coverage": cov, "units": units});
            std::fs::write(&a.out, serde_json::to_string_pretty(&v)?)
                .with_context(|| format!("writing {}", a.out))?;
        }
        if a.json {
            return ctx.print_json(&cov);
        }
        let depths: Vec<String> = cov
            .by_depth
            .iter()
            .rev()
            .map(|(d, n)| format!("{d}: {n}"))
            .collect();
        return ctx.write_out(&format!(
            "{} units ({} projects) over {} selected files; by depth (0: projects) {}.\n{} large enough to be cut into parts ({} parts); {} with no child summarized yet (seeds only); composed input {:.1}M characters.\n",
            cov.units,
            cov.projects,
            files.len(),
            depths.join(", "),
            cov.large,
            cov.parts,
            cov.seeds_only,
            cov.chars as f64 / 1e6
        ));
    }
    let cfg = &pg.cfg.llm.summaries;
    ctx.notice(format!(
        "Summarizing {} directories and projects, deepest first, with {} at {}, {} at a time.",
        units.len(),
        if cfg.model.is_empty() {
            "the server's model"
        } else {
            cfg.model.as_str()
        },
        cfg.endpoint,
        cfg.concurrency
    ));
    let res = dirsum::run(pg, units, &scope, o, &mut |label, s| {
        let failed: usize = s.failed.values().sum();
        ctx.notice(format!(
            "  {label}: {} written, {} failed, {} not answered of {} in {:.0}s: {:.2} units/s, {:.0} prefill tok/s",
            s.written, failed, s.not_answered, s.todo, s.wall_s, s.files_per_s, s.prefill_tok_s
        ));
    });
    if !a.no_sync {
        let ix = open_cfg(ctx, &pg.cfg)?;
        sync_pg(ctx, &ix, pg, false)?;
    }
    let runs = res?;
    if !a.out.is_empty() {
        let v: Vec<_> = runs
            .iter()
            .map(|(l, s)| serde_json::json!({"wave": l, "stats": s}))
            .collect();
        std::fs::write(&a.out, serde_json::to_string_pretty(&v)?)
            .with_context(|| format!("writing {}", a.out))?;
    }
    if a.json {
        let v: Vec<_> = runs
            .iter()
            .map(|(l, s)| serde_json::json!({"wave": l, "stats": s}))
            .collect();
        return ctx.print_json(&v);
    }
    let mut out = String::new();
    let (mut w, mut f, mut d) = (0, 0, 0);
    for (l, s) in &runs {
        let failed: usize = s.failed.values().sum();
        w += s.written;
        f += failed;
        d += s.done_before;
        out.push_str(&format!(
            "  {l}: run {}, {} selected, {} done before, {} written, {} failed, {:.0}s\n",
            s.run_id, s.selected, s.done_before, s.written, failed, s.wall_s
        ));
    }
    ctx.write_out(&format!(
        "Bottom-up pass: {} runs, {w} written, {f} failed, {d} done before.\n{out}",
        runs.len()
    ))
}

fn run_summarize(ctx: &Ctx, a: &SummarizeArgs) -> anyhow::Result<()> {
    let Some(pg) = pg_store("pg", &a.config)? else {
        unreachable!("pg asked")
    };
    let o = agent_index::pg::summ::Options {
        projects: a.project.clone(),
        corpora: a.corpus.clone(),
        prefixes: a.prefix.clone(),
        limit: int_flag(a.limit, "limit")?,
        retry_failed: a.retry_failed,
        code: agent_buildinfo::id(),
        stats_path: (!a.stats.is_empty()).then(|| PathBuf::from(&a.stats)),
        skip_projects: a.skip_project.clone(),
        skip_prefixes: a.skip_prefix.clone(),
        dirs: false,
        own_files: own_files(&a.own_files)?,
        file_timeout: dur(&a.file_timeout, "file-timeout")?,
        stall: dur(&a.stall, "stall")?,
        max_wall: dur(&a.max_time, "max-time")?,
        error_window: int_flag(a.error_window, "error-window")?,
        max_error_rate: a
            .max_error_rate
            .parse::<f64>()
            .ok()
            .filter(|r| (0.0..=1.0).contains(r))
            .context("--max-error-rate takes a number from 0 to 1")?,
        ..Default::default()
    };
    let cfg = pg.cfg.llm.summaries.clone();
    let cands = agent_index::pg::summ::candidates(&pg, &o)?;
    if cands.is_empty() {
        anyhow::bail!(
            "no files of a full-depth project match (check --project and --prefix, and that a crawl and sync ran)"
        );
    }
    let (files, mut cov) = agent_index::pg::summ::select_with(&cands, &cfg, &o);
    if a.dirs {
        return run_dirs(ctx, a, &pg, &o, files);
    }
    let files = agent_index::pg::summ::sample(files, &o);
    cov.selected = files.len();
    (cov.bottom_up_dirs, cov.bottom_up_projects) = agent_index::pg::summ::bottom_up(&files);
    if a.coverage {
        if !a.out.is_empty() {
            let mut cov = cov.clone();
            cov.kept = files.iter().map(|c| c.id.clone()).collect();
            std::fs::write(&a.out, serde_json::to_string_pretty(&cov)?)
                .with_context(|| format!("writing {}", a.out))?;
        }
        if a.json {
            return ctx.print_json(&cov);
        }
        return ctx.write_out(&coverage_text(&cov));
    }
    ctx.notice(format!(
        "Summarizing {} files ({} skipped by the filters) with {} at {}, {} at a time.",
        files.len(),
        cov.skipped,
        if cfg.model.is_empty() {
            "the server's model"
        } else {
            cfg.model.as_str()
        },
        cfg.endpoint,
        cfg.concurrency
    ));
    let res = agent_index::pg::summ::run(&pg, files, &o, &cov, &mut |s| {
        let failed: usize = s.failed.values().sum();
        ctx.notice(format!(
            "  {} written, {} failed, {} not answered of {} in {:.0}s: {:.2} files/s, {:.0} prefill tok/s, ETA {:.0} min",
            s.written, failed, s.not_answered, s.todo, s.wall_s, s.files_per_s, s.prefill_tok_s, s.eta_s / 60.0
        ));
    });
    // What was written shows after a sync, whether or not the run finished.
    if !a.no_sync {
        let ix = open_cfg(ctx, &pg.cfg)?;
        sync_pg(ctx, &ix, &pg, false)?;
    }
    let stats = res?;
    if !a.out.is_empty() {
        std::fs::write(&a.out, serde_json::to_string_pretty(&stats)?)
            .with_context(|| format!("writing {}", a.out))?;
    }
    if a.json {
        return ctx.print_json(&stats);
    }
    let failed: Vec<String> = stats
        .failed
        .iter()
        .map(|(r, n)| format!("{r} {n}"))
        .collect();
    ctx.write_out(&format!(
        "Run {} (fingerprint {}, {}): {} selected, {} done before, {} copied, {} written, {} failed{}; {} clipped, {} salvaged, {} second attempts, {} asks stripped, {} repeated asks dropped; {:.0}s, {:.2} files/s, {:.0} prefill tok/s.\n",
        stats.run_id,
        stats.fingerprint,
        stats.writer,
        stats.selected,
        stats.done_before,
        stats.copied,
        stats.written,
        stats.failed.values().sum::<usize>(),
        if failed.is_empty() { String::new() } else { format!(" ({})", failed.join(", ")) },
        stats.clipped,
        stats.salvaged,
        stats.second_attempts,
        stats.asks_stripped,
        stats.asks_repeated_dropped,
        stats.wall_s,
        stats.files_per_s,
        stats.prefill_tok_s
    ))
}

fn secs(ms: u128) -> String {
    format!("{:.2}s", ms as f64 / 1000.0)
}

fn run_crawl(ctx: &Ctx, a: &CrawlArgs) -> anyhow::Result<()> {
    let mut ix = open_with(ctx, &a.config)?;
    let opts = CrawlOptions {
        project: (!a.project.is_empty()).then(|| a.project.clone()),
        rebuild: a.rebuild,
        dry_run: a.dry_run,
        ..Default::default()
    };
    let pg = pg_store(&a.store, &a.config)?;
    let r = agent_index::crawl(&mut ix, &opts)?;
    let synced = match &pg {
        Some(pg) if !a.dry_run => Some(sync_pg(ctx, &ix, pg, a.rebuild)?),
        _ => None,
    };
    if a.json {
        let mut v = serde_json::to_value(&r)?;
        if let (Some(s), Some(m)) = (&synced, v.as_object_mut()) {
            m.insert("sync".into(), serde_json::to_value(s)?);
        }
        return ctx.print_json(&v);
    }
    let mut o = String::new();
    if r.projects.is_empty() {
        o.push_str("The index covers nothing yet.\nNext: agent index root add DIR adds a tree.\n");
        return ctx.write_out(&o);
    }
    let _ = writeln!(
        o,
        "Crawled {} projects in {}{}",
        r.projects.len(),
        secs(r.ms),
        if r.dry_run {
            " (dry run: nothing written)"
        } else {
            ""
        }
    );
    for p in &r.projects {
        if !p.error.is_empty() {
            let _ = writeln!(
                o,
                "  {}  left as it was, tried again next crawl: {}",
                p.name,
                p.error.replace(['\n', '\r'], " ")
            );
            continue;
        }
        let git = if p.git { "git" } else { "not git" };
        let mut changes = format!(
            "{} added, {} changed, {} removed, {} renamed",
            p.added, p.changed, p.removed, p.renamed
        );
        if p.commits_since > 0 {
            changes = format!(
                "{changes}; {} commits since the last crawl",
                p.commits_since
            );
        }
        let _ = writeln!(
            o,
            "  {}  {git}, {}: {} files, {} dirs ({changes}), {} symbols and {} sections read, {}",
            p.name,
            p.depth,
            p.files,
            p.dirs,
            p.symbols,
            p.sections,
            secs(p.ms)
        );
        let mut notes = Vec::new();
        if p.secret_skipped > 0 {
            notes.push(format!(
                "{} secret-looking files never indexed",
                p.secret_skipped
            ));
        }
        if p.truncated {
            notes.push(format!(
                "its walk stopped at {} files: the deepest directories are left out",
                agent_index::walk::MAX_FILES
            ));
        }
        if p.capped {
            notes.push(format!(
                "over {} files, so crawled shallow: its top directories only (agent index project add {} --depth files|full asks for more)",
                agent_index::crawl::LARGE_PROJECT,
                p.path
            ));
        }
        if p.no_content > 0 {
            notes.push(format!(
                "{} files without content read (large, binary or symlinks)",
                p.no_content
            ));
        }
        if p.cochange {
            notes.push("co-change recomputed".to_string());
        }
        if p.history_missing {
            notes.push(
                "a partial clone without the history it needed (never fetched): renames read as removed and added, co-change kept as it was"
                    .to_string(),
            );
        }
        if !notes.is_empty() {
            let _ = writeln!(o, "    {}", notes.join("; "));
        }
    }
    let edges: Vec<String> = r.edges.iter().map(|(k, n)| format!("{k} {n}")).collect();
    let _ = writeln!(o, "Edges: {}.", edges.join(", "));
    if r.dangling > 0 {
        let _ = writeln!(
            o,
            "{} backticked references in docs resolve nowhere (agent index stale lists them).",
            r.dangling
        );
    }
    let _ = writeln!(
        o,
        "Search rows rewritten: {}; queued for embedding: {}.",
        r.search_rows, r.queued
    );
    for s in &r.sync.added {
        let _ = writeln!(o, "New project: {s}.");
    }
    for s in &r.sync.removed {
        let _ = writeln!(o, "Removed project (its directory is gone): {s}.");
    }
    for s in &r.sync.skipped {
        let _ = writeln!(o, "Skipped {s}.");
    }
    ctx.write_out(&o)
}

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

fn search_def() -> Def {
    leaf!(SEARCH, SearchArgs, run_search)
}

/// A query embedder: (model, text) to a unit vector, shareable between
/// threads.
type QueryEmbedder = agent_index::pg::serve::Embed;

/// The models a configuration embeds with: `[embedder].model` and each
/// `[embedder.corpus]` choice, each once.
fn embedder_models(cfg: &agent_index::config::Config) -> Vec<String> {
    let mut out = vec![cfg.embedder.model.clone()];
    for m in cfg.embedder.corpus.values() {
        if !out.contains(m) {
            out.push(m.clone());
        }
    }
    out
}

/// The query embedder for the pg store: each model loads on the first query
/// that needs it (only for models whose vectors the store has). None
/// without the embedder or a model it names.
#[cfg(feature = "embed")]
fn query_embedder(ctx: &Ctx, cfg: &agent_index::config::Config) -> Option<QueryEmbedder> {
    use agent_index::embed_models;
    if let Err(e) = check_embedder(cfg) {
        ctx.hint(format!("searching without the semantic list: {e:#}"));
        return None;
    }
    if cfg.embedder.backend != "http" {
        for m in embedder_models(cfg) {
            let Ok(spec) = embed_models::spec(&m) else {
                continue;
            };
            let given = (m == cfg.embedder.model && !cfg.embedder.model_dir.is_empty())
                .then(|| PathBuf::from(&cfg.embedder.model_dir));
            if let Err(e) = embed_models::model_dir(spec.repo, given.as_deref()) {
                ctx.hint(format!(
                    "searching without the semantic list: the embedding model {m} isn't here ({e:#})"
                ));
                return None;
            }
        }
    }
    let ecfg = cfg.embedder.clone();
    type Loaded = Result<embed_models::Shared, String>;
    let cells: std::sync::Mutex<std::collections::HashMap<String, Loaded>> = Default::default();
    Some(std::sync::Arc::new(move |model: &str, q: &str| {
        let enc = {
            let mut c = cells
                .lock()
                .map_err(|_| anyhow::anyhow!("the embedder's lock"))?;
            c.entry(model.to_string())
                .or_insert_with(|| {
                    embed_models::load_model(&ecfg, model, 1).map_err(|e| format!("{e:#}"))
                })
                .clone()
                .map_err(|e| anyhow::anyhow!("loading the embedding model {model}: {e}"))?
        };
        Ok(enc.embed(&[q.to_string()], true)?.remove(0))
    }))
}

#[cfg(not(feature = "embed"))]
fn query_embedder(_: &Ctx, _: &agent_index::config::Config) -> Option<QueryEmbedder> {
    None
}

/// Every model the configuration names must be one this build embeds
/// with: another is refused rather than silently replaced.
#[cfg_attr(not(feature = "embed"), allow(dead_code))]
fn check_embedder(cfg: &agent_index::config::Config) -> anyhow::Result<()> {
    for m in embedder_models(cfg) {
        agent_index::pg::vecs::spec(&m)?;
    }
    Ok(())
}

/// The current directory, canonical, as a string.
pub(crate) fn cwd_string() -> String {
    let Ok(cwd) = cwd() else { return String::new() };
    std::fs::canonicalize(&cwd)
        .unwrap_or(cwd)
        .to_string_lossy()
        .into_owned()
}

/// Logs one read command to the query log ([log]; agent_index::qlog):
/// how long it took, its top paths or its error. Never fails.
fn log_call(
    cfg: &agent_index::config::Config,
    mut e: agent_index::qlog::Entry,
    t0: std::time::Instant,
    pg: bool,
    res: &anyhow::Result<Vec<String>>,
) {
    let Some(path) = cfg.log_path() else {
        return;
    };
    e.ms = (t0.elapsed().as_secs_f64() * 1e4).round() / 10.0;
    e.fingerprint = cfg.fingerprint();
    e.store = if pg { "pg" } else { "sqlite" }.to_string();
    match res {
        Ok(top) => e.top = top.iter().take(5).cloned().collect(),
        Err(err) => e.error = Some(format!("{err:#}")),
    }
    agent_index::qlog::append(&path, &e);
}

/// The first paths of a search's answer (its flat list).
pub(crate) fn top_paths(r: &agent_index::SearchResult) -> Vec<String> {
    r.hits
        .iter()
        .take(5)
        .map(|h| {
            if h.line > 0 {
                format!("{}:{}", h.path, h.line)
            } else {
                h.path.clone()
            }
        })
        .collect()
}

/// A grouped answer's first hit per side corpus (work, session, memory,
/// pasted): its id, which the flat list's paths can't show.
pub(crate) fn corpus_tops(
    r: &agent_index::SearchResult,
) -> std::collections::BTreeMap<String, String> {
    r.groups
        .iter()
        .flatten()
        .filter(|g| !matches!(g.corpus.as_str(), "code" | "prose"))
        .filter_map(|g| g.hits.first().map(|h| (g.corpus.clone(), h.id.clone())))
        .collect()
}

/// The flags every read command shares, for the log.
fn log_common(e: &mut agent_index::qlog::Entry, store: &str, config: &str, json: bool) {
    e.flag("store", store, store.is_empty());
    e.flag("config", config, config.is_empty());
    e.flag("json", json, !json);
}

/// The warm process's socket: [serve].socket, else index.sock in the data
/// directory.
pub(crate) fn serve_socket(ctx: &Ctx, cfg: &agent_index::config::Config) -> PathBuf {
    if cfg.serve.socket.is_empty() {
        agent_index::pg::serve::default_socket(&agent_index::path_beside(&ctx.cfg().database_path))
    } else {
        PathBuf::from(&cfg.serve.socket)
    }
}

fn run_search(ctx: &Ctx, a: &SearchArgs) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let cfg = load_config(&a.config)?.config;
    // Another host's index: --host names one, or this host has none.
    if super::index_remote::wants_remote(ctx, a, &cfg)? {
        return super::index_remote::run_remote_search(ctx, a, &cfg);
    }
    let pg = cfg.wants_pg(&a.store)?;
    let mut embed_on = None;
    let mut miss = None;
    let mut corpus_top = Default::default();
    let res = if pg {
        run_search_pg(ctx, a).map(|(top, on, m, ct)| {
            embed_on = on;
            miss = m;
            corpus_top = ct;
            top
        })
    } else {
        run_search_sqlite(ctx, a).map(|(top, m)| {
            miss = m;
            top
        })
    };
    let mut e = agent_index::qlog::Entry::new(
        "search",
        &super::index_remote::logged_query(&a.args.join(" "), &a.queries),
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
fn run_search_sqlite(ctx: &Ctx, a: &SearchArgs) -> anyhow::Result<(Vec<String>, Option<String>)> {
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
    };
    let o = SearchOptions {
        query: agent_index::pg::serve::split_query(&o.query, &a.queries).0,
        ..o
    };
    let r = match semantic(ctx, &ix) {
        Some(sem) => agent_index::search(&ix.conn, &o, sem.as_ref())?,
        None => agent_index::search(&ix.conn, &o, &NoSemantic)?,
    };
    let top = (top_paths(&r), agent_index::remote::miss(&r));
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
        search_notes(ctx, &projects, &r, top.1.as_deref());
        return Ok(top);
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
    search_notes(ctx, &projects, &r, top.1.as_deref());
    // The project searched, else the one you are in.
    let project = if a.project.is_empty() {
        &caller
    } else {
        &a.project
    };
    behind_hint(ctx, &ix, project);
    Ok(top)
}

/// Search on the pg store: the same options, output and `--json` shape as
/// the sqlite store's, every list read from Postgres. The warm process
/// answers when it is up (and runs this build under this configuration);
/// otherwise the search runs cold, through the same code. The answer's top
/// paths.
/// Search on the pg store; the answer's top paths, where its query vector
/// was made (gpu or cpu) when the embedder has a server, and why it found
/// nothing useful when it didn't (`agent_index::remote::miss`).
/// A pg search's top paths, where its query was embedded, why it missed,
/// and its side corpora's first hits (for the log).
type PgSearched = (
    Vec<String>,
    Option<String>,
    Option<String>,
    std::collections::BTreeMap<String, String>,
);

fn run_search_pg(ctx: &Ctx, a: &SearchArgs) -> anyhow::Result<PgSearched> {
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
    };
    let resp = pg_answer(ctx, &loaded.config, &req, a.cold)?;
    nudge_watcher(ctx, &loaded.config, &resp.stale);
    let Some(r) = resp.result else {
        anyhow::bail!("the search gave no result");
    };
    let on = r.embedder.as_ref().map(|e| e.on.clone());
    let top = (
        top_paths(&r),
        on,
        agent_index::remote::miss(&r),
        corpus_tops(&r),
    );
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
        search_notes(ctx, &projects(), &r, top.2.as_deref());
        return Ok(top);
    }
    // The query embedded on the CPU because the server didn't answer: one
    // line on stderr (--json has it in "embedder").
    if let Some(e) = r.embedder.as_ref().filter(|e| e.on == "cpu") {
        ctx.notice(format!("Query embedded on the CPU: {}.", e.note));
    }
    ctx.write_out(&answer_text(&r, resp.limit, a)?)?;
    search_notes(ctx, &projects(), &r, top.2.as_deref());
    if let Some(h) = resp.hint {
        ctx.hint(h);
    }
    Ok(top)
}

/// Says, on stderr (with --json too: stdout stays the answer), what the
/// answer can't show: a hit's project whose checkout is behind its
/// upstream, and, for a query of exact names no hit names, that rg finds
/// exact text (`agent_index::blind`). Nothing under --quiet, and no git
/// read for it.
pub(crate) fn search_notes(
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

/// A pg search, by the warm process when it is up (and runs this build
/// under this configuration), else cold in this process, through the same
/// code.
/// How many work items intake shows under "Seen before:".
pub(crate) const SEEN_BEFORE: usize = 3;

/// How long intake waits for the index server's answer (a bound on a
/// command a person is waiting for, not a liveness wait).
const SEEN_BEFORE_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// A work item intake found like the one being filed: its id, its state
/// label (`DONE:commit`) and its seed (problem and fix).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SeenBefore {
    pub id: String,
    pub state: String,
    pub seed: String,
}

/// Up to [`SEEN_BEFORE`] work items like `title` (and `error`, a failed
/// command's error), `exclude` (the item just filed) left out, from this
/// host's index server (`agent index serve`), given [`SEEN_BEFORE_WAIT`]
/// to answer. An error when no server runs here, or it fails or is slow.
pub(crate) fn seen_before(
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
                    super::task_route::clean_line(&s.id),
                    super::task_route::clean_line(&s.state),
                    agent_index::extract::clip(&super::task_route::clean_line(&s.seed), 160)
                );
            }
            let _ = ctx.write_out(&out);
        }
        Err(e) => {
            let _ = writeln!(
                ctx.err(),
                "Seen before: not searched ({}).",
                super::task_route::clean_line(&format!("{e:#}"))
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
    match super::task_route::call_task_op(
        ctx,
        "",
        Some(task_id),
        agent_bus::TaskAction::Show {
            id: task_id.to_string(),
        },
        None,
    ) {
        Ok(agent_bus::TaskReply::Detail(d)) => {
            let error = super::friction::parse_attached_command(&d.item.error_signature)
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
                super::task_route::clean_line(&format!("{e:#}"))
            );
        }
    }
}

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
            None if a.explain => {
                let _ = writeln!(
                    out,
                    "Reranked {} candidates with {} in {:.0} ms.",
                    ri.scored, ri.model, ri.ms
                );
            }
            None => {}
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
    if let Some(ri) = &r.rerank
        && let Some(e) = &ri.error
    {
        let _ = writeln!(
            out,
            "The reranker didn't answer ({e}): this is the fused order."
        );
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

fn serve_def() -> Def {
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

// `agent index show`

pub const SHOW: Doc = Doc {
    use_line: "show [ID|PATH]",
    short: "Show one entity: where it sits, its summary, children, edges and symbols",
    long: r#"Show prints an entity (an id, an old id, or a path; default ".", where you
are): its id, kind and freshness, its absolute path, a breadcrumb up to
the root with each ancestor's title and summary, its summary, its labels,
a file's symbols and sections, its children by importance, and its edges
by kind (depends on, used by, documented by, documents, tests, tested by,
changes with). A path is canonicalized: one that leads out of every
indexed project (a symlink, say) is refused.

ID@HOST, or --host, reads HOST's index over the agent bus (search's ids
are its index's: it says which host answered). HOST after an @ is this
host, a peer its bus trusts, or a host serving an index; any other word
is part of the id (vendor/react@18). With no index here, every host that
serves one is asked. Another host's index takes an id or an old id,
never a path; it says what it holds of the entity's project, and whether
this host's copy of its file matches (same here, differs here, not on
this host). It sends at most 200 of each list."#,
    example: r#"  agent index show .
  agent index show alpha:src/lib.rs
  agent index show src/lib.rs --json
  agent index show alpha:src/lib.rs@workstation"#,
    args: ArgRule::Max(1),
    ..Doc::DEFAULT
};

/// `--host` for show, tree and related.
const VIEW_HOST_HELP: &str = "Read this host's index over the agent bus (default: ID@HOST's host, else this host's own index; with none here, every host on the bus that has one)";

#[derive(clap::Args, Debug, Clone)]
pub struct ShowArgs {
    #[arg(long = "host", value_name = "string", default_value = "", help = VIEW_HOST_HELP)]
    pub host: String,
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
    #[arg(long = "json", help = "Print the entity and its neighborhood as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn show_def() -> Def {
    leaf!(SHOW, ShowArgs, run_show)
}

/// The pg store with something in it, or None for the sqlite store.
fn pg_read(store: &str, config: &str) -> anyhow::Result<Option<Pg>> {
    let Some(pg) = pg_store(store, config)? else {
        return Ok(None);
    };
    if agent_index::pg::view::project_count(&pg)? == 0 {
        anyhow::bail!(
            "nothing is in the pg store yet: agent index root add DIR, then agent index crawl --store pg"
        );
    }
    Ok(Some(pg))
}

fn run_show(ctx: &Ctx, a: &ShowArgs) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let cfg = load_config(&a.config)?.config;
    let arg = a.args.first().map(String::as_str).unwrap_or(".");
    let arg = match view_target(ctx, &cfg, &a.store, &a.host, arg)? {
        ViewTarget::Here(arg) => arg,
        ViewTarget::There { host, id } => {
            let f = ViewFlags {
                depth: 0,
                budget: 0,
                json: a.json,
            };
            return run_remote_view(ctx, &cfg, remote::ASK_SHOW, &host, &id, &f);
        }
    };
    let arg = arg.as_str();
    let res = show(ctx, a, arg);
    let mut e = agent_index::qlog::Entry::new("show", arg);
    log_common(&mut e, &a.store, &a.config, a.json);
    log_call(&cfg, e, t0, cfg.wants_pg(&a.store)?, &res);
    res.map(|_| ())
}

/// Show; the entity's path.
fn show(ctx: &Ctx, a: &ShowArgs, arg: &str) -> anyhow::Result<Vec<String>> {
    let s = if let Some(pg) = pg_read(&a.store, &a.config)? {
        agent_index::pg::view::show(&pg, agent_index::pg::view::resolve(&pg, arg, &cwd()?)?)?
    } else {
        let ix = open_with(ctx, &a.config)?;
        require_projects(&ix)?;
        view::show(&ix.conn, resolve(&ix, arg)?)?
    };
    if a.json {
        ctx.print_json(&s)?;
    } else {
        ctx.write_out(&view::render_show(&s))?;
    }
    Ok(vec![s.entity.path.clone()])
}

// `agent index tree`

pub const TREE: Doc = Doc {
    use_line: "tree [ID|PATH]",
    short: "Print a map of a project or directory, with one-line summaries",
    long: r#"Tree prints the entities under an id or path (default: the project you
are in, or every root and project when you are in none) to --depth, one
line each with its title and summary's first sentence, the most
important first, and a directory's count of children in brackets. It is
fitted to --budget tokens (default 1500), saying how many were left out.

ID@HOST, or --host, reads HOST's index over the agent bus, as show does;
with no index here, every host that serves one is asked. With no ID
there, the tree is of the project you are in, by the name that index
knows it by ([remote] in the index configuration), when it has one, else
every root and project. Another host holds --depth to 10 (3 for every
root and project) and --budget to 20000."#,
    example: r#"  agent index tree
  agent index tree alpha --depth 1
  agent index tree . --depth 3 --budget 3000
  agent index tree alpha@workstation --depth 1"#,
    args: ArgRule::Max(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct TreeArgs {
    #[arg(long = "host", value_name = "string", default_value = "", help = VIEW_HOST_HELP)]
    pub host: String,
    #[arg(long = "depth", value_name = "int", default_value = "2", value_parser = flags::parse_int, help = "How many levels down")]
    pub depth: i64,
    #[arg(long = "budget", value_name = "int", default_value = "1500", value_parser = flags::parse_int, help = "Fit to this many tokens (0: no limit)")]
    pub budget: i64,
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
    #[arg(long = "json", help = "Print the tree as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn tree_def() -> Def {
    leaf!(TREE, TreeArgs, run_tree)
}

fn run_tree(ctx: &Ctx, a: &TreeArgs) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let cfg = load_config(&a.config)?.config;
    let given = a.args.first().map(String::as_str).unwrap_or("");
    let arg = match view_target(ctx, &cfg, &a.store, &a.host, given)? {
        ViewTarget::Here(arg) => arg,
        ViewTarget::There { host, id } => {
            let f = ViewFlags {
                depth: a.depth,
                budget: a.budget,
                json: a.json,
            };
            return run_remote_view(ctx, &cfg, remote::ASK_TREE, &host, &id, &f);
        }
    };
    let res = tree(ctx, a, (!arg.is_empty()).then_some(arg.as_str()));
    let mut e = agent_index::qlog::Entry::new("tree", &arg);
    e.flag("depth", a.depth, a.depth == 2);
    e.flag("budget", a.budget, a.budget == 1500);
    log_common(&mut e, &a.store, &a.config, a.json);
    log_call(&cfg, e, t0, cfg.wants_pg(&a.store)?, &res);
    res.map(|_| ())
}

/// Tree; the path it maps.
fn tree(ctx: &Ctx, a: &TreeArgs, arg: Option<&str>) -> anyhow::Result<Vec<String>> {
    let (depth, budget) = (int_flag(a.depth, "depth")?, int_flag(a.budget, "budget")?);
    let (t, head) = if let Some(pg) = pg_read(&a.store, &a.config)? {
        use agent_index::pg::view as pgview;
        let id = match arg {
            Some(arg) => pgview::resolve(&pg, arg, &cwd()?)?.id,
            None => pgview::project_at(&pg, &cwd_string())?,
        };
        let t = pgview::tree(&pg, &id, depth, budget)?;
        let head = if id.is_empty() {
            None
        } else {
            pgview::get(&pg, &id)?
        };
        (t, head)
    } else {
        let ix = open_with(ctx, &a.config)?;
        require_projects(&ix)?;
        let id = match arg {
            Some(arg) => resolve(&ix, arg)?.id,
            None => caller_project(&ix),
        };
        let t = view::tree(&ix.conn, &id, depth, budget)?;
        let head = match agent_index::model::get(&ix.conn, &id)? {
            Some(e) if !id.is_empty() => Some((e, agent_index::model::summary(&ix.conn, &id)?)),
            _ => None,
        };
        (t, head)
    };
    let top: Vec<String> = head.iter().map(|(e, _)| e.path.clone()).collect();
    if a.json {
        ctx.print_json(&t)?;
        return Ok(top);
    }
    let mut o = String::new();
    if let Some((e, s)) = head {
        let mut head = format!("{}  {}", e.id, e.display_title());
        if let Some(s) = s {
            head = format!("{head}: {}", agent_index::extract::first_sentence(&s.text));
        }
        let _ = writeln!(o, "{}", agent_index::extract::clip(&head, 160));
    }
    o.push_str(&view::render_tree(&t));
    if t.left_out > 0 {
        let _ = writeln!(
            o,
            "{} more entries left out to fit --budget {}: a larger --budget or a smaller --depth.",
            t.left_out, a.budget
        );
    }
    ctx.write_out(&o)?;
    Ok(top)
}

// `agent index related`

pub const RELATED: Doc = Doc {
    use_line: "related ID|PATH",
    short: "List an entity's neighbors by edge: dependencies, docs, tests, co-changes",
    long: r#"Related lists what an entity is tied to, grouped by how the edge reads from
it (depends on, used by, documented by, documents, tests, tested by,
changes with), each group by weight, with each neighbor's summary.

ID@HOST, or --host, reads HOST's index over the agent bus, as show does;
with no index here, every host that serves one is asked."#,
    example: r#"  agent index related alpha:src/lib.rs
  agent index related src/lib.rs --json
  agent index related alpha:src/lib.rs@workstation"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct RelatedArgs {
    #[arg(long = "host", value_name = "string", default_value = "", help = VIEW_HOST_HELP)]
    pub host: String,
    #[arg(long = "budget", value_name = "int", default_value = "1500", value_parser = flags::parse_int, help = "Fit to this many tokens (0: no limit)")]
    pub budget: i64,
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
    #[arg(long = "json", help = "Print the neighbors as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn related_def() -> Def {
    leaf!(RELATED, RelatedArgs, run_related)
}

fn run_related(ctx: &Ctx, a: &RelatedArgs) -> anyhow::Result<()> {
    let t0 = std::time::Instant::now();
    let cfg = load_config(&a.config)?.config;
    let arg = match view_target(ctx, &cfg, &a.store, &a.host, &a.args[0])? {
        ViewTarget::Here(arg) => arg,
        ViewTarget::There { host, id } => {
            let f = ViewFlags {
                depth: 0,
                budget: a.budget,
                json: a.json,
            };
            return run_remote_view(ctx, &cfg, remote::ASK_RELATED, &host, &id, &f);
        }
    };
    let res = related(ctx, a, &arg);
    let mut e = agent_index::qlog::Entry::new("related", &arg);
    e.flag("budget", a.budget, a.budget == 1500);
    log_common(&mut e, &a.store, &a.config, a.json);
    log_call(&cfg, e, t0, cfg.wants_pg(&a.store)?, &res);
    res.map(|_| ())
}

/// Related; its neighbors' ids, heaviest edges first.
fn related(ctx: &Ctx, a: &RelatedArgs, arg: &str) -> anyhow::Result<Vec<String>> {
    let r = if let Some(pg) = pg_read(&a.store, &a.config)? {
        let res = agent_index::pg::view::resolve(&pg, arg, &cwd()?)?;
        agent_index::pg::view::related(&pg, &res.id)?
    } else {
        let ix = open_with(ctx, &a.config)?;
        require_projects(&ix)?;
        let res = resolve(&ix, arg)?;
        view::related(&ix.conn, &res.id)?
    };
    let mut near: Vec<(f64, String)> = r
        .groups
        .values()
        .flatten()
        .map(|(edge, b)| (edge.weight, b.id.clone()))
        .collect();
    near.sort_by(|x, y| y.0.total_cmp(&x.0));
    let top: Vec<String> = near.into_iter().map(|(_, p)| p).take(5).collect();
    if a.json {
        ctx.print_json(&r)?;
        return Ok(top);
    }
    ctx.write_out(&related_text(&r, a.budget)?)?;
    Ok(top)
}

/// Related's text, fitted to `budget` tokens (0: no limit).
pub(crate) fn related_text(r: &view::Related, budget: i64) -> anyhow::Result<String> {
    let (text, left) = view::render_related(r, int_flag(budget, "budget")?);
    let mut o = format!("Related to {}:\n", r.id);
    if r.groups.is_empty() {
        o.push_str(
            "No edges yet: nothing depends on it, documents it, tests it or changes with it.\n",
        );
    }
    o.push_str(&text);
    if left > 0 {
        let _ = writeln!(o, "{left} more left out to fit --budget {budget}.");
    }
    Ok(o)
}

// `agent index stale`

pub const STALE: Doc = Doc {
    use_line: "stale",
    short: "List what needs a summary, by importance, and doc references that resolve nowhere",
    long: r#"Stale counts the projects, directories and files of the index (or of
--project) by freshness (fresh, seed, stale, none), lists those that are
stale or have no summary at all, most important first, and the
backticked references in docs that resolve to no indexed path (doc
drift)."#,
    example: r#"  agent index stale
  agent index stale --project alpha --limit 20"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct StaleArgs {
    #[arg(
        long = "project",
        value_name = "string",
        default_value = "",
        help = "Only this project"
    )]
    pub project: String,
    #[arg(long = "limit", value_name = "int", default_value = "50", value_parser = flags::parse_int, help = "At most this many of each list")]
    pub limit: i64,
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
    #[arg(long = "json", help = "Print the counts and lists as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn stale_def() -> Def {
    leaf!(STALE, StaleArgs, run_stale)
}

fn run_stale(ctx: &Ctx, a: &StaleArgs) -> anyhow::Result<()> {
    let limit = int_flag(a.limit, "limit")?;
    // The pg store holds the summaries a batch wrote there; the ledger doesn't.
    let s = if let Some(pg) = pg_read(&a.store, &a.config)? {
        agent_index::pg::view::stale(&pg, &a.project, limit)?
    } else {
        let ix = open(ctx)?;
        require_projects(&ix)?;
        view::stale(&ix.conn, &a.project, limit)?
    };
    if a.json {
        return ctx.print_json(&s);
    }
    let mut o = String::new();
    let counts: Vec<String> = s.counts.iter().map(|(k, n)| format!("{k} {n}")).collect();
    let scope = if a.project.is_empty() {
        "the index".to_string()
    } else {
        a.project.clone()
    };
    let _ = writeln!(
        o,
        "Freshness in {scope} (projects, dirs and files): {}.",
        counts.join(", ")
    );
    if s.entities.is_empty() {
        let _ = writeln!(o, "Nothing is stale or without a summary.");
    } else {
        let _ = writeln!(o, "Stale or without a summary, most important first:");
        for b in &s.entities {
            let _ = writeln!(o, "  {}  {}  {}", b.id, b.kind, b.freshness);
        }
    }
    if !s.dangling.is_empty() {
        let _ = writeln!(o, "References in docs that resolve nowhere:");
        for d in &s.dangling {
            let _ = writeln!(o, "  {} line {}: `{}`", d.doc, d.line, d.reference);
        }
    }
    ctx.write_out(&o)
}

// `agent index alias`

pub const ALIAS: Doc = Doc {
    use_line: "alias",
    short: "Add a person's label to an entity",
    long: r#"Alias add gives an entity a name people use for it ("the word wall"), so
search finds it by that name first. Labels survive crawls and renames."#,
    example: r#"  agent index alias add alpha:word-wall "the word wall""#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

fn alias_def() -> Def {
    Def::group(&ALIAS, vec![alias_add_def()])
}

pub const ALIAS_ADD: Doc = Doc {
    use_line: "add ID|PATH LABEL",
    short: "Give an entity a label search answers to",
    long: r#"Add labels an entity (an id, an old id or a path) with LABEL, as a
person's alternative label: a search whose words are the label, or
contain it, puts the entity first and prints the mapping."#,
    example: r#"  agent index alias add alpha:word-wall "the word wall"
  agent index alias add src/deliver.rs "the part that types into busy agents""#,
    args: ArgRule::Exact(2),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct AliasAddArgs {
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn alias_add_def() -> Def {
    leaf!(ALIAS_ADD, AliasAddArgs, run_alias_add)
}

fn run_alias_add(ctx: &Ctx, a: &AliasAddArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    require_projects(&ix)?;
    let res = resolve(&ix, &a.args[0])?;
    let id = agent_index::labels::alias_add(&ix.conn, &res.id, &a.args[1])?;
    resync(ctx, &ix)?;
    ctx.write_out(&format!(
        "Labeled {id} \"{}\".\nNext: agent index search {:?} finds it first.\n",
        a.args[1].trim(),
        a.args[1].trim()
    ))
}

// `agent index lexicon`

pub const LEXICON: Doc = Doc {
    use_line: "lexicon",
    short: "Import an existing glossary as labels",
    long: r#"Lexicon import reads a project's glossary into labels, so search answers
to the words people use."#,
    example: r#"  agent index lexicon import docs/lexicon.jsonl"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

fn lexicon_def() -> Def {
    Def::group(&LEXICON, vec![lexicon_import_def()])
}

pub const LEXICON_IMPORT: Doc = Doc {
    use_line: "import FILE",
    short: "Import a JSONL glossary: lay phrasings, canonical names, provenance",
    long: r#"Import reads FILE, one JSON object a line: {"term", "canonical",
"definition", "confusables", "provenance": ["path:line", ...],
"lay_phrasings": [...]}. Each row's provenance names the entities it is
about (a path relative to the file's directory or a project, an absolute
path, or an id; the line is dropped); a row without one goes to the
entities its canonical name already labels. Its lay phrasings become ask
labels and its term and canonical name alternative labels, with the
definition and confusables kept as the labels' evidence. Rows that
resolve to no entity are skipped and counted."#,
    example: r#"  agent index lexicon import docs/lexicon.jsonl
  agent index lexicon import lexicon.jsonl --json"#,
    args: ArgRule::Exact(1),
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct LexiconImportArgs {
    #[arg(long = "json", help = "Print the import's report as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

fn lexicon_import_def() -> Def {
    leaf!(LEXICON_IMPORT, LexiconImportArgs, run_lexicon_import)
}

fn run_lexicon_import(ctx: &Ctx, a: &LexiconImportArgs) -> anyhow::Result<()> {
    let ix = open(ctx)?;
    require_projects(&ix)?;
    let file = {
        let p = Path::new(&a.args[0]);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            cwd()?.join(p)
        }
    };
    let r = agent_index::labels::lexicon_import(&ix.conn, &file)?;
    resync(ctx, &ix)?;
    if a.json {
        return ctx.print_json(&r);
    }
    let mut o = format!(
        "Imported {} of {} rows from {}: {} labels.\n",
        r.imported, r.rows, r.file, r.labels
    );
    if r.unresolved > 0 {
        let terms: BTreeSet<&String> = r.unresolved_terms.iter().collect();
        let _ = writeln!(
            o,
            "Skipped {} rows that resolve to no entity (their provenance names no indexed path): {}.",
            r.unresolved,
            terms
                .into_iter()
                .map(|t| format!("{t:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    if r.unreadable > 0 {
        let _ = writeln!(
            o,
            "Skipped {} lines that aren't JSON objects.",
            r.unreadable
        );
    }
    ctx.write_out(&o)
}

#[path = "index_eval.rs"]
mod index_eval;

#[cfg(test)]
#[path = "index_test.rs"]
mod index_test;
