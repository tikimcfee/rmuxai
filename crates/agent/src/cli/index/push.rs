//! `agent index push` — local crawl and data-plane sync push (`index.sync/v1`).

use std::fmt::Write as _;
use std::path::Path;

use agent_index::Index;

use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::flags;
use crate::cli::root::Ctx;

use super::load_config;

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

pub(super) fn push_def() -> Def {
    leaf!(PUSH, PushArgs, run_push)
}

fn resolve_push_hub(
    ctx: &Ctx,
    asked: &str,
    cfg: &agent_index::config::Config,
) -> anyhow::Result<String> {
    if !asked.trim().is_empty() {
        agent_bus::validate_host(asked)?;
        return Ok(crate::cli::remote::canonical_host(ctx, asked));
    }
    if !cfg.sync.hub.trim().is_empty() {
        agent_bus::validate_host(&cfg.sync.hub)?;
        return Ok(crate::cli::remote::canonical_host(ctx, &cfg.sync.hub));
    }
    if let Ok(nc) = ctx.bus_connect() {
        let hosts = crate::cli::index_remote::discover_index_hosts(ctx, &nc);
        nc.close();
        if let Ok(hs) = hosts
            && hs.len() == 1
        {
            return Ok(hs[0].clone());
        }
    }
    let peers = crate::cli::remote::trusted_hosts(ctx);
    if peers.len() == 1 {
        return Ok(peers[0].clone());
    }
    anyhow::bail!("no target hub specified: pass --hub HOST (or set [sync].hub in index.toml)")
}

fn format_push_dry_run(
    hub: &str,
    project: &str,
    whole_host: bool,
    rep: &agent_index::push::PushReport,
) -> String {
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
            "  mode: single-project ({project}; skips memories/sessions and remote pruning)"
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
    out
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
        agent_discovery::scan(&crate::cli::transcript::session_dirs(ctx))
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

    let io_timeout = std::time::Duration::from_secs(60);
    let data_sock = agent_bus::dp::data_socket_path(Path::new(&ctx.cfg().bus_dir()));
    let mut stream = agent_index::sync_wire::open_data_sock_sync_channel(
        &data_sock,
        &hub,
        Some(bw_cap),
        io_timeout,
    )?;
    // Bound post-handshake stream I/O so a wedged hub ingest fails cleanly
    // instead of blocking indefinitely while QUIC keep-alives hold the link up.
    let _ = stream.set_read_timeout(Some(io_timeout));
    let _ = stream.set_write_timeout(Some(io_timeout));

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
        return ctx.write_out(&format_push_dry_run(&hub, &a.project, whole_host, &rep));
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
