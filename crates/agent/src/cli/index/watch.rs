//! `agent index watch`, `agent index touch`, and watcher-socket nudges/reloads.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::path::PathBuf;

#[cfg(any(target_os = "linux", target_os = "macos"))]
use agent_index::{CrawlOptions, Index, pg::Pg};

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::cwd;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::load_config;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::pg_target;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::side_work::{sync_pg, work_notes, work_source, work_upsert_ids};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use super::sync_listener::start_index_sync_listener;

// `agent index watch`

pub const WATCH: Doc = Doc {
    use_line: "watch",
    short: "Keep the pg store current as files change (a file watcher)",
    long: r#"Watch keeps the pg store current with no one running a crawl. It first
catches up (a full crawl, sync and embed), then watches the full-depth
projects with the OS file watcher (inotify on Linux, FSEvents on macOS;
ignoring target/, node_modules/, .git/ and the other build output the crawl
skips). A changed project is flushed once its files have been quiet for
[watch].settle_ms (1 s), or [watch].max_wait_ms (10 s) after its first
change however busy it stays, and held while git holds .git/index.lock: a
crawl of that project, a sync of its rows in one transaction, and the embed
of the cards that changed. A changed file shows its seed until the next
summary batch (agent index stale lists it). The tidy (a full crawl and
sync: edges across projects, importance, word counts, new projects, memory,
friction and sessions) runs once all has been quiet for
[watch].tidy_quiet_s, at most every [watch].tidy_every_s.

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

pub(super) fn watch_def() -> Def {
    leaf!(WATCH, WatchArgs, run_watch)
}

/// The watcher's side of the index: the ledger, the store and the embedder.
#[cfg(any(target_os = "linux", target_os = "macos"))]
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
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn trim() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: malloc_trim only releases free heap pages.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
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

#[cfg(any(target_os = "linux", target_os = "macos"))]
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

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn run_watch_status(ctx: &Ctx, a: &WatchArgs, socket: &std::path::Path) -> anyhow::Result<()> {
    use agent_index::watch;
    // A watcher that just started may not have read its socket yet (or
    // be busy): asked again a few times before saying so.
    let req = watch::Request {
        status: true,
        ..Default::default()
    };
    let mut tries = 0;
    let st = loop {
        match watch::ask(socket, &req, std::time::Duration::from_secs(5)) {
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
    let watched_unit = if cfg!(target_os = "macos") {
        "project roots via FSEvents"
    } else {
        "directories"
    };
    ctx.write_out(&format!(
        "Watching {} {watched_unit} of {} projects since {}{}; {} events, {} paths named on the socket ({} outside every project), {} flushes, {} tidies, {} projects waiting.\nLast flush ({}): {}\nLast tidy: {}\n{}{}{}",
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
        if st.last_flush_at.is_empty() {
            "none"
        } else {
            &st.last_flush_at
        },
        st.last_flush,
        if st.last_tidy.is_empty() {
            "none"
        } else {
            &st.last_tidy
        },
        if st.task_events.is_empty() && st.work_syncs == 0 {
            String::new()
        } else {
            format!(
                "Work items: task events {}; {} upserts{}.\n",
                if st.task_events.is_empty() {
                    "not followed"
                } else {
                    &st.task_events
                },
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
    ))
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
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
        return run_watch_status(ctx, a, &socket);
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
            super::embed::check_embedder(&cfg)?;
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
                ctx.hint(format!(
                    "watching without the embedder: changed cards keep their old vectors until agent index embed ({e:#})"
                ));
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
            let sock = crate::cli::bus_control::control_socket_path(&bus_dir);
            let connector = ctx.bus_connector();
            let run: watch::Feed = std::sync::Arc::new(move |wf: &watch::WorkFeed, stop| {
                crate::cli::task_watch::follow_task_changes(&sock, &connector, stop, &mut |c| {
                    match c {
                        crate::cli::task_watch::TaskChange::Id(id) => wf.ids(vec![id]),
                        crate::cli::task_watch::TaskChange::All => wf.all(),
                    }
                })
            });
            Some(watch::FeedSpec {
                run,
                wake_dir: bus_dir,
                wake_names: vec![
                    crate::cli::bus_control::BUS_CONTROL_SOCKET_FILE.to_string(),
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

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn run_watch(_: &Ctx, _: &WatchArgs) -> anyhow::Result<()> {
    anyhow::bail!("agent index watch runs on Linux and macOS only")
}

// `agent index touch`

pub const TOUCH: Doc = Doc {
    use_line: "touch PATH...",
    short: "Tell the index watcher that files changed (for edit hooks)",
    long: r#"Touch names changed files to the running index watcher (agent index
watch), which flushes them as it does what the OS file watcher reports: an
editor's or agent's hook can call it after each write. With no watcher it
says so and succeeds, so a hook never fails an edit."#,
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

pub(super) fn touch_def() -> Def {
    leaf!(TOUCH, TouchArgs, run_touch)
}

/// The paths, absolute (not resolved: a deleted file has none).
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn absolute(args: &[String]) -> anyhow::Result<Vec<String>> {
    let here = cwd()?;
    Ok(args
        .iter()
        .map(|a| here.join(a).to_string_lossy().into_owned())
        .collect())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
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

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn run_touch(ctx: &Ctx, _: &TouchArgs) -> anyhow::Result<()> {
    ctx.hint("the index watcher runs on Linux and macOS only");
    Ok(())
}

/// Tells the watcher (if one runs) about files a search found changed;
/// quietly, since the answer already said so.
pub(crate) fn nudge_watcher(ctx: &Ctx, cfg: &agent_index::config::Config, paths: &[String]) {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if !paths.is_empty() {
        let socket =
            cfg.watch_socket(&cfg.ledger_path(agent_index::path_beside(&ctx.cfg().database_path)));
        let req = agent_index::watch::Request {
            paths: paths.to_vec(),
            ..Default::default()
        };
        let _ = agent_index::watch::ask(&socket, &req, std::time::Duration::from_millis(200));
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let _ = (ctx, cfg, paths);
}

/// Tells a running index watcher the roots or the skip list changed, so it
/// reads them again, crawls and watches what is new (friction #67: a new
/// root went unwatched and unembedded until the watcher was restarted).
/// Says what came of it.
pub(super) fn tell_watcher(ctx: &Ctx) -> anyhow::Result<()> {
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
pub(super) fn reload_watcher(ctx: &Ctx) -> anyhow::Result<bool> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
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
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = ctx;
        Ok(false)
    }
}
