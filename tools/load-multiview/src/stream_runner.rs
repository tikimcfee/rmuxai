//! Stage 1.5 (`t167`) single-host load run over `<host>/bus/stream.sock` and `g3d-termd` 1.10.
//!
//! Two focused phases:
//! 1. **Proxy sever storm:** sever every leaf proxy at once (RST), wait event-driven for all
//!    `watch_links` down + stream EOF (zero frames while down), restore + `probe(wake)`, and
//!    measure per-handle `watch_links up -> dial ok -> WELCOME -> EVENT state -> REPAINT`.
//! 2. **One live `g3d upgrade`** on `leaf-1/ld-wall`: measure `Op::Upgrade -> ERROR restart ->
//!    stream EOF -> watch_links/redial -> WELCOME (G+1) -> EVENT state -> REPAINT`.
//!
//! Followed by post-settle idle wake-ups for `agent bus run`, `agent-busd`, `g3d-termd`, and
//! `stream-viewer`, clean close, zero-leak verification, and one Markdown (+ optional JSON) report.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use g3d_wire::{Op, StatusFollow, StatusFollowReply, Upgrade};
use serde::Serialize;

use crate::metrics::{
    ClusterSnapshot, IdleWindowReport, LatencyStats, PeakSampler, ProcRole, TrackedProc,
    measure_idle_window, take_snapshot,
};
use crate::pty_worker;
use crate::runner::{RunConfig, read_git_provenance, read_nofile_limits};
use crate::stream_viewer::{
    HostStreamCounts, NamespaceTargetSpec, StormHandleSample, StreamViewerProc, TermTargetSpec,
    UpgradeHandleSample, ViewerStatsSummary, delta_ms, monotonic_ns,
};
use crate::topology::{ClusterConfig, NS_AGENTS, NS_WALL, ScratchCluster, wait_status_condition};

const WAIT: Duration = Duration::from_secs(25);

/// Full report structure for `--transport stream` (Stage 1.5).
#[derive(Clone, Debug, Serialize)]
pub struct StreamLoadReport {
    pub timestamp_utc: String,
    pub command: String,
    pub git_sha: String,
    pub git_branch: String,
    pub git_dirty: bool,
    pub os_info: String,
    pub cpu_count: usize,
    pub nofile_soft: u64,
    pub nofile_hard: u64,
    pub agent_bin: String,
    pub busd_bin: String,
    pub g3d_bin: String,
    pub g3d_termd_bin: String,
    pub termd_version: String,
    pub g3d_termd_sha256: String,
    pub g3d_sha256: String,
    pub preset: String,
    pub total_hosts: usize,
    pub leaves: usize,
    pub total_terminals: usize,
    pub total_streams: usize,
    pub total_handles: usize,
    pub cap_per_host: usize,
    pub cap_per_caller: usize,
    pub loaded_stream_counts: Vec<HostStreamCounts>,
    pub post_close_stream_counts: Vec<HostStreamCounts>,
    pub cap_hits: Vec<String>,

    pub passed: bool,
    pub failures: Vec<String>,

    // Phase 1: Proxy sever storm latencies (ms)
    pub storm_restore_to_watch_up: LatencyStats,
    pub storm_watch_up_to_dial_ok: LatencyStats,
    pub storm_dial_ok_to_welcome: LatencyStats,
    pub storm_welcome_to_state: LatencyStats,
    pub storm_state_to_repaint: LatencyStats,
    pub storm_watch_up_to_repaint: LatencyStats,
    pub storm_restore_to_repaint: LatencyStats,
    pub storm_frames_while_down: u64,

    // Phase 2: Live `g3d upgrade` latencies (ms)
    pub upgrade_target: String,
    pub upgrade_brain_ready_ms: f64,
    pub upgrade_to_error_restart: LatencyStats,
    pub upgrade_error_restart_to_eof: LatencyStats,
    pub upgrade_eof_to_dial_ok: LatencyStats,
    pub upgrade_dial_ok_to_welcome: LatencyStats,
    pub upgrade_welcome_to_state: LatencyStats,
    pub upgrade_state_to_repaint: LatencyStats,
    pub upgrade_to_repaint: LatencyStats,
    pub upgrade_missing_error_restart: u64,
    pub upgrade_wrong_generation: u64,

    // Aggregated viewer validation totals
    pub frames_checked: u64,
    pub repaints_checked: u64,
    pub markers_checked: u64,
    pub torn_frames: u64,
    pub state_events_checked: u64,
    pub state_events_applied: u64,
    pub order_violations: u64,
    pub legacy_events_seen: u64,
    pub leaked_subscribers: usize,
    pub viewer_defects: Vec<String>,

    // Resource footprints & idle wake-ups
    pub snap_before: ClusterSnapshot,
    pub snap_loaded: ClusterSnapshot,
    pub snap_after_storm: ClusterSnapshot,
    pub snap_peak: ClusterSnapshot,
    pub snap_after_close: ClusterSnapshot,
    pub idle_connected: IdleWindowReport,
    pub idle_after_close: IdleWindowReport,
}

pub fn run_stream(cfg: RunConfig) -> anyhow::Result<StreamLoadReport> {
    let cancel = Arc::new(AtomicBool::new(false));
    let mut failures: Vec<String> = Vec::new();

    eprintln!(
        "[load-stream] starting scratch cluster: preset={} hosts={} (1 hub + {} leaves), terminals/host={}",
        cfg.preset,
        1 + cfg.leaves,
        cfg.leaves,
        cfg.terminals_per_serving_host,
    );

    let mut cluster = ScratchCluster::start(ClusterConfig {
        root: cfg.scratch_root.clone(),
        leaves: cfg.leaves,
        hub_serves: cfg.hub_serves,
        terminals_per_host: cfg.terminals_per_serving_host,
        worker_interval_ms: cfg.worker_interval_ms,
        agent_bin: cfg.agent_bin.clone(),
        busd_bin: cfg.busd_bin.clone(),
        g3d_bin: cfg.g3d_bin.clone(),
        g3d_termd_bin: cfg.g3d_termd_bin.clone(),
    })?;

    let host_names: Vec<String> = cluster.hosts.iter().map(|h| h.name.clone()).collect();
    let serving_hosts: Vec<String> = cluster
        .hosts
        .iter()
        .filter(|h| cfg.hub_serves || !h.is_hub)
        .map(|h| h.name.clone())
        .collect();
    let total_terminals: usize = serving_hosts
        .iter()
        .map(|name| cluster.host(name).terminals.len())
        .sum();

    // Spawn one idle `--stream-viewer` process per host BEFORE dialing so we capture
    // clean `before` RSS/FD for every bus, termd, AND viewer process.
    let self_bin = pty_worker::current_binary()?;
    let mut viewers: Vec<StreamViewerProc> = Vec::with_capacity(host_names.len());
    for h_name in &host_names {
        let sock = cluster.host(h_name).bus.stream_sock.clone();
        let v = StreamViewerProc::spawn(&self_bin, h_name, &sock)?;
        viewers.push(v);
    }

    let viewer_procs = |vs: &[StreamViewerProc]| -> Vec<TrackedProc> {
        vs.iter()
            .map(|v| TrackedProc {
                role: ProcRole::StreamViewer,
                name: v.viewer_host.clone(),
                pid: v.pid,
            })
            .collect()
    };

    // Baseline snapshot (before any streams are dialed).
    let snap_before = take_snapshot("before", &cluster.tracked_procs(&viewer_procs(&viewers)));
    let sampler = PeakSampler::start(
        cluster.tracked_procs(&viewer_procs(&viewers)),
        Duration::from_millis(100),
    );

    // Build per-viewer `(target_host, ns)` stream plans:
    // One stream per `(target_host, ns)` carrying all terminals of that namespace as handles.
    let mut total_streams = 0usize;
    let mut total_handles = 0usize;
    let mut cap_hits: Vec<String> = Vec::new();
    let mut start_failed = false;

    for v in &mut viewers {
        let mut targets: Vec<NamespaceTargetSpec> = Vec::new();
        for srv in &serving_hosts {
            if srv == &v.viewer_host {
                continue;
            }
            let srv_host = cluster.host(srv);
            for ns in [NS_AGENTS, NS_WALL] {
                let ns_terms: Vec<TermTargetSpec> = srv_host
                    .terminals
                    .iter()
                    .filter(|t| t.ns == ns)
                    .enumerate()
                    .map(|(idx, t)| {
                        let role = if !cfg.all_attach && !t.is_mouse && idx >= 6 {
                            "watch"
                        } else {
                            "attach"
                        };
                        TermTargetSpec {
                            id: t.id.clone(),
                            role: role.to_string(),
                            is_mouse: t.is_mouse,
                        }
                    })
                    .collect();
                if !ns_terms.is_empty() {
                    total_streams += 1;
                    total_handles += ns_terms.len();
                    targets.push(NamespaceTargetSpec {
                        host: srv.clone(),
                        ns: ns.to_string(),
                        terms: ns_terms,
                    });
                }
            }
        }
        let rep = v.start_targets(targets)?;
        if let Some(arr) = rep["cap_hits"].as_array() {
            for hit in arr {
                if let Some(s) = hit.as_str() {
                    cap_hits.push(s.to_string());
                }
            }
        }
        if rep["ok"] != true {
            start_failed = true;
            let err = rep["error"].as_str().unwrap_or("unknown start failure");
            failures.push(format!("viewer {} start failed: {err}", v.viewer_host));
        }
    }

    // Query live `agent bus status --json` stream counts on every host while loaded.
    let loaded_stream_counts = query_all_stream_counts(&cluster)?;
    let snap_loaded = take_snapshot("loaded", &cluster.tracked_procs(&viewer_procs(&viewers)));

    eprintln!(
        "[load-stream] loaded: {total_streams} streams, {total_handles} handles across {} viewers (cap_hits={})",
        viewers.len(),
        cap_hits.len()
    );

    // -------------------------------------------------------------------------
    // Phase 1: Proxy sever storm (sever every leaf proxy at once with RST)
    // -------------------------------------------------------------------------
    let mut storm_samples: Vec<StormHandleSample> = Vec::new();
    let mut storm_frames_while_down = 0u64;
    let mut t_restore_ns = 0u64;

    if !start_failed {
        eprintln!("[load-stream] phase 1: severing all leaf proxies simultaneously (RST)");
        for h in &cluster.hosts {
            if let Some(ref p) = h.proxy {
                p.sever_rst();
            }
        }

        // Wait event-driven for every viewer to observe `watch_links` down AND stream EOF
        // for every remote host affected by severing all leaf proxies.
        for v in &mut viewers {
            let affected: Vec<String> = serving_hosts
                .iter()
                .filter(|s| *s != &v.viewer_host)
                .cloned()
                .collect();
            let fwd = v.wait_down(affected, WAIT)?;
            storm_frames_while_down += fwd;
        }

        // Verify zero frames arrive on any handle while proxies remain severed.
        let down_frames_before: u64 = viewers
            .iter_mut()
            .map(|v| v.stats().map(|s| s.frames_checked).unwrap_or(0))
            .sum();

        // Restore every leaf proxy simultaneously and send `probe("wake")` to every host.
        eprintln!("[load-stream] phase 1: restoring all leaf proxies + probe(wake)");
        t_restore_ns = monotonic_ns();
        for h in &cluster.hosts {
            if let Some(ref p) = h.proxy {
                p.restore();
            }
        }

        // Check frames didn't tick while down right up to restore.
        let down_frames_at_restore: u64 = viewers
            .iter_mut()
            .map(|v| v.stats().map(|s| s.frames_checked).unwrap_or(0))
            .sum();
        if down_frames_at_restore > down_frames_before {
            let extra = down_frames_at_restore - down_frames_before;
            storm_frames_while_down += extra;
            failures.push(format!(
                "storm: {extra} frame(s) arrived while all leaf proxies were severed"
            ));
        }

        // Send `probe("wake")` to each host's `stream.sock` in parallel so Zenoh reconnects immediately.
        std::thread::scope(|sc| {
            let mut joins = Vec::new();
            for h in &cluster.hosts {
                let sock = h.bus.stream_sock.clone();
                joins
                    .push(sc.spawn(move || crate::stream_viewer::send_stream_probe(&sock, "wake")));
            }
            for j in joins {
                if let Ok(Err(e)) = j.join() {
                    eprintln!("[load-stream] warning: probe(wake) returned error: {e:#}");
                }
            }
        });

        // Wait event-driven for every affected handle to complete:
        // watch_links up -> dial ok -> WELCOME -> EVENT state -> REPAINT.
        for v in &mut viewers {
            let affected: Vec<String> = serving_hosts
                .iter()
                .filter(|s| *s != &v.viewer_host)
                .cloned()
                .collect();
            let samples = match v.wait_recovered(affected, WAIT) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[load-stream] DIAG on wait_recovered failure ({e:#}):");
                    for h in &cluster.hosts {
                        if let Some(conn) = h.alive.conn() {
                            let al = conn
                                .alive_now("rmux/*/alive", Duration::from_secs(3))
                                .unwrap_or_default();
                            let sv = conn
                                .alive_now("rmux/*/serves/stream", Duration::from_secs(3))
                                .unwrap_or_default();
                            eprintln!(
                                "  host={} alive_now={al:?} serves_stream_now={sv:?}",
                                h.name
                            );
                        }
                        if let Ok(log) = std::fs::read_to_string(h.dir_bus_log()) {
                            let tail: Vec<&str> = log.lines().rev().take(12).collect();
                            eprintln!("  --- {} bus.log tail ---", h.name);
                            for l in tail.into_iter().rev() {
                                eprintln!("    {l}");
                            }
                        }
                    }
                    return Err(e);
                }
            };
            storm_samples.extend(samples);
        }
        eprintln!(
            "[load-stream] phase 1 complete: {} handles recovered",
            storm_samples.len()
        );
    }

    let snap_after_storm = take_snapshot(
        "after_storm",
        &cluster.tracked_procs(&viewer_procs(&viewers)),
    );

    // -------------------------------------------------------------------------
    // Phase 2: One live `g3d upgrade` on `leaf-1/ld-wall`
    // -------------------------------------------------------------------------
    let upgrade_host = "leaf-1";
    let upgrade_ns = NS_WALL;
    let upgrade_target = format!("{upgrade_host}/{upgrade_ns}");
    let mut upgrade_brain_ready_ms = 0.0f64;
    let mut upgrade_samples: Vec<UpgradeHandleSample> = Vec::new();
    let mut t_upgrade_ns = 0u64;

    if !start_failed {
        let old_gen = cluster.host(upgrade_host).termd_wall.generation;
        let want_gen = old_gen + 1;
        eprintln!(
            "[load-stream] phase 2: live g3d upgrade on {upgrade_target} (gen {old_gen} -> {want_gen})"
        );

        for v in &mut viewers {
            if v.viewer_host != upgrade_host {
                v.arm_upgrade(upgrade_host, upgrade_ns, old_gen, want_gen)?;
            }
        }

        t_upgrade_ns = monotonic_ns();
        let t_upg_inst = Instant::now();
        {
            let mut c = cluster
                .host(upgrade_host)
                .termd_wall
                .dial("load-stream-upgrade")?;
            let _: serde_json::Value = c.request(Op::Upgrade(Upgrade {
                binary: None,
                holder: None,
            }))?;
        }
        let got_gen = cluster
            .host(upgrade_host)
            .termd_wall
            .wait_for_generation(want_gen, WAIT)?;
        upgrade_brain_ready_ms = t_upg_inst.elapsed().as_secs_f64() * 1000.0;
        if got_gen < want_gen {
            failures.push(format!(
                "live upgrade brain generation {got_gen} < expected {want_gen}"
            ));
        }
        cluster.host_mut(upgrade_host).termd_wall.refresh_pids()?;
        sampler.update_procs(cluster.tracked_procs(&viewer_procs(&viewers)));

        for v in &mut viewers {
            if v.viewer_host != upgrade_host {
                let s = v.wait_upgraded(upgrade_host, upgrade_ns, WAIT)?;
                upgrade_samples.extend(s);
            }
        }
        eprintln!(
            "[load-stream] phase 2 complete: {} handles upgraded (brain ready in {:.2} ms)",
            upgrade_samples.len(),
            upgrade_brain_ready_ms
        );
    }

    // -------------------------------------------------------------------------
    // Phase 3: Quiet settle -> idle wake-ups -> clean close -> zero-leak check
    // -------------------------------------------------------------------------
    if !start_failed && cfg.idle_window_secs > 0 {
        eprintln!("[load-stream] sending CMD:QUIET to all steady PTYs for idle wake-up check");
        quiet_all_steady_ptys(&cluster)?;
        for v in &mut viewers {
            v.wait_quiet(WAIT)?;
        }
    }

    let idle_connected = if cfg.idle_window_secs > 0 {
        eprintln!(
            "[load-stream] measuring connected-quiet idle wake-ups ({} s window)",
            cfg.idle_window_secs
        );
        measure_idle_window(
            "connected_quiet",
            &cluster.tracked_procs(&viewer_procs(&viewers)),
            Duration::from_secs(cfg.idle_window_secs),
            &cancel,
        )
    } else {
        IdleWindowReport::default()
    };

    // Collect viewer stats before closing.
    let mut stats_all: Vec<ViewerStatsSummary> = Vec::with_capacity(viewers.len());
    for v in &mut viewers {
        stats_all.push(v.stats()?);
    }

    // Close all viewers cleanly.
    for v in &mut viewers {
        v.close();
    }
    viewers.clear();

    // Wait event-driven for all `load-stream/*` subscribers to be reaped on every scratch termd.
    let leaked_subscribers = wait_all_stream_subscribers_reaped(&cluster, WAIT)?;
    if leaked_subscribers > 0 {
        failures.push(format!(
            "{leaked_subscribers} load-stream/* subscriber(s) remained on termd after close"
        ));
    }

    // Wait event-driven / verify post-close stream counts drop to 0 in / 0 out.
    let post_close_stream_counts = query_all_stream_counts(&cluster)?;
    for sc in &post_close_stream_counts {
        if sc.incoming > 0 || sc.outgoing > 0 {
            failures.push(format!(
                "host {} still has {} incoming / {} outgoing streams after viewer close",
                sc.host, sc.incoming, sc.outgoing
            ));
        }
    }

    let snap_after_close = take_snapshot("after_close", &cluster.tracked_procs(&[]));
    let snap_peak = sampler.peaks();
    drop(sampler);

    let idle_after_close = if cfg.idle_window_secs > 0 {
        eprintln!(
            "[load-stream] measuring post-close idle wake-ups ({} s window)",
            cfg.idle_window_secs
        );
        measure_idle_window(
            "after_close",
            &cluster.tracked_procs(&[]),
            Duration::from_secs(cfg.idle_window_secs),
            &cancel,
        )
    } else {
        IdleWindowReport::default()
    };

    // Aggregate latencies.
    let storm_restore_to_watch_up = stats_from_ms(
        storm_samples
            .iter()
            .map(|s| delta_ms(t_restore_ns, s.t_watch_up_ns)),
    );
    let storm_watch_up_to_dial_ok = stats_from_ms(
        storm_samples
            .iter()
            .map(|s| delta_ms(s.t_watch_up_ns, s.t_dial_ok_ns)),
    );
    let storm_dial_ok_to_welcome = stats_from_ms(
        storm_samples
            .iter()
            .map(|s| delta_ms(s.t_dial_ok_ns, s.t_welcome_ns)),
    );
    let storm_welcome_to_state = stats_from_ms(
        storm_samples
            .iter()
            .map(|s| delta_ms(s.t_welcome_ns, s.t_state_ns)),
    );
    let storm_state_to_repaint = stats_from_ms(
        storm_samples
            .iter()
            .map(|s| delta_ms(s.t_state_ns, s.t_repaint_ns)),
    );
    let storm_watch_up_to_repaint = stats_from_ms(
        storm_samples
            .iter()
            .map(|s| delta_ms(s.t_watch_up_ns, s.t_repaint_ns)),
    );
    let storm_restore_to_repaint = stats_from_ms(
        storm_samples
            .iter()
            .map(|s| delta_ms(t_restore_ns, s.t_repaint_ns)),
    );

    let upgrade_to_error_restart = stats_from_ms(
        upgrade_samples
            .iter()
            .map(|s| delta_ms(t_upgrade_ns, s.t_error_restart_ns)),
    );
    let upgrade_error_restart_to_eof = stats_from_ms(
        upgrade_samples
            .iter()
            .map(|s| delta_ms(s.t_error_restart_ns, s.t_eof_ns)),
    );
    let upgrade_eof_to_dial_ok = stats_from_ms(
        upgrade_samples
            .iter()
            .map(|s| delta_ms(s.t_eof_ns, s.t_dial_ok_ns)),
    );
    let upgrade_dial_ok_to_welcome = stats_from_ms(
        upgrade_samples
            .iter()
            .map(|s| delta_ms(s.t_dial_ok_ns, s.t_welcome_ns)),
    );
    let upgrade_welcome_to_state = stats_from_ms(
        upgrade_samples
            .iter()
            .map(|s| delta_ms(s.t_welcome_ns, s.t_state_ns)),
    );
    let upgrade_state_to_repaint = stats_from_ms(
        upgrade_samples
            .iter()
            .map(|s| delta_ms(s.t_state_ns, s.t_repaint_ns)),
    );
    let upgrade_to_repaint = stats_from_ms(
        upgrade_samples
            .iter()
            .map(|s| delta_ms(t_upgrade_ns, s.t_repaint_ns)),
    );

    let upgrade_missing_error_restart = upgrade_samples
        .iter()
        .filter(|s| !s.saw_error_restart)
        .count() as u64;
    let upgrade_wrong_generation = upgrade_samples
        .iter()
        .filter(|s| s.new_generation <= s.old_generation)
        .count() as u64;

    // Aggregate viewer validation totals.
    let mut frames_checked = 0u64;
    let mut repaints_checked = 0u64;
    let mut markers_checked = 0u64;
    let mut torn_frames = 0u64;
    let mut state_events_checked = 0u64;
    let mut state_events_applied = 0u64;
    let mut order_violations = 0u64;
    let mut legacy_events_seen = 0u64;
    let mut viewer_defects: Vec<String> = Vec::new();
    for st in &stats_all {
        frames_checked += st.frames_checked;
        repaints_checked += st.repaints_checked;
        markers_checked += st.markers_checked;
        torn_frames += st.torn_frames;
        state_events_checked += st.state_events_checked;
        state_events_applied += st.state_events_applied;
        order_violations += st.order_violations;
        legacy_events_seen += st.legacy_events_seen;
        storm_frames_while_down += st.frames_while_down;
        viewer_defects.extend(st.defects.clone());
        for hit in &st.cap_hits {
            if !cap_hits.contains(hit) {
                cap_hits.push(hit.clone());
            }
        }
    }

    if !cap_hits.is_empty() {
        failures.push(format!(
            "stream cap hit ({} event(s)): {}",
            cap_hits.len(),
            cap_hits[0]
        ));
    }
    if storm_frames_while_down > 0 {
        failures.push(format!("frames_while_down={storm_frames_while_down} (> 0)"));
    }
    if torn_frames > 0 {
        failures.push(format!("torn_frames={torn_frames} (> 0)"));
    }
    if order_violations > 0 {
        failures.push(format!("order_violations={order_violations} (> 0)"));
    }
    if legacy_events_seen > 0 {
        failures.push(format!("legacy_events_seen={legacy_events_seen} (> 0)"));
    }
    if upgrade_missing_error_restart > 0 {
        failures.push(format!(
            "upgrade_missing_error_restart={upgrade_missing_error_restart} (> 0)"
        ));
    }
    if upgrade_wrong_generation > 0 {
        failures.push(format!(
            "upgrade_wrong_generation={upgrade_wrong_generation} (> 0)"
        ));
    }
    if !viewer_defects.is_empty() {
        failures.push(format!(
            "{} viewer defect(s): {}",
            viewer_defects.len(),
            viewer_defects[0]
        ));
    }

    let (git_sha, git_branch, git_dirty) = read_git_provenance();
    let (nofile_soft, nofile_hard) = read_nofile_limits();
    let g3d_termd_sha256 = sha256_file(&cfg.g3d_termd_bin).unwrap_or_else(|_| "unknown".into());
    let g3d_sha256 = sha256_file(&cfg.g3d_bin).unwrap_or_else(|_| "unknown".into());
    let termd_version = cfg
        .termd_version
        .clone()
        .unwrap_or_else(|| "e09c492 (proto 1.10)".into());

    let report = StreamLoadReport {
        timestamp_utc: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        command: cfg.command_line,
        git_sha,
        git_branch,
        git_dirty,
        os_info: collect_os_info(),
        cpu_count: std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
        nofile_soft,
        nofile_hard,
        agent_bin: cfg.agent_bin.display().to_string(),
        busd_bin: cfg.busd_bin.display().to_string(),
        g3d_bin: cfg.g3d_bin.display().to_string(),
        g3d_termd_bin: cfg.g3d_termd_bin.display().to_string(),
        termd_version,
        g3d_termd_sha256,
        g3d_sha256,
        preset: cfg.preset,
        total_hosts: cluster.hosts.len(),
        leaves: cfg.leaves,
        total_terminals,
        total_streams,
        total_handles,
        cap_per_host: agent_bus::MAX_STREAMS_PER_HOST,
        cap_per_caller: agent_bus::MAX_STREAMS_PER_CALLER,
        loaded_stream_counts,
        post_close_stream_counts,
        cap_hits,
        passed: failures.is_empty(),
        failures,
        storm_restore_to_watch_up,
        storm_watch_up_to_dial_ok,
        storm_dial_ok_to_welcome,
        storm_welcome_to_state,
        storm_state_to_repaint,
        storm_watch_up_to_repaint,
        storm_restore_to_repaint,
        storm_frames_while_down,
        upgrade_target,
        upgrade_brain_ready_ms,
        upgrade_to_error_restart,
        upgrade_error_restart_to_eof,
        upgrade_eof_to_dial_ok,
        upgrade_dial_ok_to_welcome,
        upgrade_welcome_to_state,
        upgrade_state_to_repaint,
        upgrade_to_repaint,
        upgrade_missing_error_restart,
        upgrade_wrong_generation,
        frames_checked,
        repaints_checked,
        markers_checked,
        torn_frames,
        state_events_checked,
        state_events_applied,
        order_violations,
        legacy_events_seen,
        leaked_subscribers,
        viewer_defects,
        snap_before,
        snap_loaded,
        snap_after_storm,
        snap_peak,
        snap_after_close,
        idle_connected,
        idle_after_close,
    };

    if let Some(ref p) = cfg.report_path {
        write_file_atomic(p, report.render_markdown().as_bytes())?;
        eprintln!("[load-stream] wrote Markdown report to {}", p.display());
    }
    if let Some(ref p) = cfg.json_report_path {
        let j = serde_json::to_vec_pretty(&report)?;
        write_file_atomic(p, &j)?;
        eprintln!("[load-stream] wrote JSON report to {}", p.display());
    }

    Ok(report)
}

fn stats_from_ms(iter: impl Iterator<Item = f64>) -> LatencyStats {
    let durs: Vec<Duration> = iter
        .map(|ms| Duration::from_secs_f64((ms.max(0.0)) / 1000.0))
        .collect();
    LatencyStats::from_durations(&durs)
}

fn sha256_file(path: &Path) -> anyhow::Result<String> {
    use sha2::{Digest, Sha256};
    let bytes = std::fs::read(path)?;
    let hash = Sha256::digest(&bytes);
    let mut s = String::with_capacity(64);
    for b in hash {
        let _ = write!(s, "{b:02x}");
    }
    Ok(s)
}

fn query_all_stream_counts(cluster: &ScratchCluster) -> anyhow::Result<Vec<HostStreamCounts>> {
    let mut out = Vec::with_capacity(cluster.hosts.len());
    for h in &cluster.hosts {
        let res = Command::new(&cluster.agent_bin)
            .env_remove("CLAUDECODE")
            .env_remove("AI_AGENT")
            .env_remove("AGENT_NAME")
            .env("HOME", &h.home_dir)
            .env("AGENT_HOST", &h.name)
            .env("G3D_TERMD_DIR", &h.termd_dir)
            .env(agent_termd::TEST_SERVER_ENV, &h.termd_dir)
            .arg("--backend-config")
            .arg(&h.cfg_path)
            .arg("bus")
            .arg("status")
            .arg("--json")
            .output()
            .with_context(|| format!("running agent bus status --json for {}", h.name))?;
        if !res.status.success() {
            bail!(
                "agent bus status --json for {} failed ({}): {}",
                h.name,
                res.status,
                String::from_utf8_lossy(&res.stderr)
            );
        }
        let val: serde_json::Value = serde_json::from_slice(&res.stdout)?;
        let sc = &val["stream_counts"];
        let incoming = sc["incoming"].as_u64().unwrap_or(0) as usize;
        let outgoing = sc["outgoing"].as_u64().unwrap_or(0) as usize;
        let by_caller: BTreeMap<String, usize> = sc
            .get("by_caller")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let by_host: BTreeMap<String, usize> = sc
            .get("by_host")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        out.push(HostStreamCounts {
            host: h.name.clone(),
            incoming,
            outgoing,
            by_caller,
            by_host,
        });
    }
    Ok(out)
}

fn quiet_all_steady_ptys(cluster: &ScratchCluster) -> anyhow::Result<()> {
    for h in &cluster.hosts {
        for (ns, termd) in [(NS_AGENTS, &h.termd_ag), (NS_WALL, &h.termd_wall)] {
            let steady_ids: Vec<&str> = h
                .terminals
                .iter()
                .filter(|t| t.ns == ns && !t.is_mouse)
                .map(|t| t.id.as_str())
                .collect();
            if steady_ids.is_empty() {
                continue;
            }
            let mut client = termd.dial("load-quiet")?;
            for tid in steady_ids {
                let sub: g3d_wire::SubscribeReply =
                    client.request(Op::Subscribe(g3d_wire::Subscribe {
                        id: tid.to_string(),
                        mode: g3d_wire::Mode::None,
                        role: g3d_wire::Role::Attach,
                        history_rows: None,
                        flow: None,
                        cols: None,
                        rows: None,
                        if_vacant: None,
                        transient: None,
                        lease: None,
                        viewport: None,
                        state_events: None,
                        suspended: None,
                        last_created_at: None,
                    }))?;
                client.input(sub.handle, b"CMD:QUIET\n")?;
                let _: g3d_wire::SyncReply =
                    client.request(Op::Sync(g3d_wire::HandleOnly { handle: sub.handle }))?;
                let _: serde_json::Value =
                    client.request(Op::Unsubscribe(g3d_wire::HandleOnly { handle: sub.handle }))?;
            }
        }
    }
    Ok(())
}

fn wait_all_stream_subscribers_reaped(
    cluster: &ScratchCluster,
    timeout: Duration,
) -> anyhow::Result<usize> {
    let mut remaining = 0usize;
    for h in &cluster.hosts {
        for termd in [&h.termd_ag, &h.termd_wall] {
            let mut follow = termd.dial("load-reap-stream")?;
            let _: StatusFollowReply = follow.request(Op::StatusFollow(StatusFollow {
                interval_ms: Some(1),
            }))?;
            let st = wait_status_condition(&mut follow, timeout, |st| {
                st.terminals.iter().all(|t| {
                    !t.subscribers
                        .iter()
                        .any(|s| s.client.starts_with("load-stream/"))
                })
            });
            if st.is_err() {
                let cur = termd.status()?;
                let n: usize = cur
                    .terminals
                    .iter()
                    .flat_map(|t| t.subscribers.iter())
                    .filter(|s| s.client.starts_with("load-stream/"))
                    .count();
                remaining += n;
            }
        }
    }
    Ok(remaining)
}

impl StreamLoadReport {
    pub fn render_markdown(&self) -> String {
        let mut s = String::with_capacity(8192);
        let verdict = if self.passed { "PASS" } else { "FAIL" };
        let _ = writeln!(
            s,
            "# Stage 1.5 Load Report (`--transport stream`, `{}`) — **{verdict}**\n",
            self.preset
        );

        let _ = writeln!(s, "## Run Metadata & Versions\n");
        let _ = writeln!(s, "- **Timestamp (UTC):** {}", self.timestamp_utc);
        let _ = writeln!(s, "- **Command:** `{}`", self.command);
        let _ = writeln!(
            s,
            "- **Scope:** Single-host scratch cluster (`stream.sock` + `g3d-termd` 1.10)"
        );
        let _ = writeln!(
            s,
            "- **rmuxai:** `{}` (branch `{}`{})",
            self.git_sha,
            self.git_branch,
            if self.git_dirty { ", dirty" } else { "" }
        );
        let _ = writeln!(
            s,
            "- **g3d-termd:** `{}` (`{}`, sha256 `{}`)",
            self.termd_version, self.g3d_termd_bin, self.g3d_termd_sha256
        );
        let _ = writeln!(
            s,
            "- **g3d:** `{}` (sha256 `{}`)",
            self.g3d_bin, self.g3d_sha256
        );
        let _ = writeln!(
            s,
            "- **Host:** {} | CPUs: {} | `RLIMIT_NOFILE`: soft={}, hard={}",
            self.os_info, self.cpu_count, self.nofile_soft, self.nofile_hard
        );
        let _ = writeln!(
            s,
            "- **Topology:** {} hosts (1 hub + {} leaves), {} terminals, {} `stream.sock` streams carrying {} multiplexed `termd` 1.10 handles (`state_events: true`)\n",
            self.total_hosts,
            self.leaves,
            self.total_terminals,
            self.total_streams,
            self.total_handles
        );

        if !self.failures.is_empty() {
            let _ = writeln!(s, "## Failures / Findings\n");
            for f in &self.failures {
                let _ = writeln!(s, "- {f}");
            }
            let _ = writeln!(s);
        }

        // Streams vs Caps
        let _ = writeln!(s, "## Streams Per Host vs. Caps\n");
        let _ = writeln!(
            s,
            "Configured bus stream caps: **`MAX_STREAMS_PER_HOST = {}`**, **`MAX_STREAMS_PER_CALLER = {}`**.\n",
            self.cap_per_host, self.cap_per_caller
        );
        let _ = writeln!(
            s,
            "| Host | Incoming (cap {}) | Max Per Caller (cap {}) | Outgoing | Per-Caller Breakdown | Post-Close (in/out) |",
            self.cap_per_host, self.cap_per_caller
        );
        let _ = writeln!(s, "|---|---:|---:|---:|---|---:|");
        for sc in &self.loaded_stream_counts {
            let max_caller = sc.by_caller.values().copied().max().unwrap_or(0);
            let breakdown = if sc.by_caller.is_empty() {
                "-".to_string()
            } else {
                sc.by_caller
                    .iter()
                    .map(|(k, v)| format!("{k}:{v}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let post = self
                .post_close_stream_counts
                .iter()
                .find(|p| p.host == sc.host)
                .map_or_else(
                    || "n/a".into(),
                    |p| format!("{}/{}", p.incoming, p.outgoing),
                );
            let _ = writeln!(
                s,
                "| {} | {} / {} | {} / {} | {} | {} | {} |",
                sc.host,
                sc.incoming,
                self.cap_per_host,
                max_caller,
                self.cap_per_caller,
                sc.outgoing,
                breakdown,
                post
            );
        }
        if !self.cap_hits.is_empty() {
            let _ = writeln!(s, "\n**Cap hits observed:**");
            for h in &self.cap_hits {
                let _ = writeln!(s, "- {h}");
            }
        }
        let _ = writeln!(s);

        // Phase 1: Proxy Sever Storm
        let _ = writeln!(s, "## Phase 1: Proxy Sever Storm Latency (ms)\n");
        let _ = writeln!(s, "| Stage | n | p50 | p95 | p99 | max |");
        let _ = writeln!(s, "|---|---:|---:|---:|---:|---:|");
        write_lat_row(
            &mut s,
            "Restore + `probe(wake)` -> `watch_links` up",
            &self.storm_restore_to_watch_up,
        );
        write_lat_row(
            &mut s,
            "`watch_links` up -> `dial` ok",
            &self.storm_watch_up_to_dial_ok,
        );
        write_lat_row(
            &mut s,
            "`dial` ok -> `WELCOME`",
            &self.storm_dial_ok_to_welcome,
        );
        write_lat_row(
            &mut s,
            "`WELCOME` -> `EVENT state`",
            &self.storm_welcome_to_state,
        );
        write_lat_row(
            &mut s,
            "`EVENT state` -> `REPAINT`",
            &self.storm_state_to_repaint,
        );
        write_lat_row(
            &mut s,
            "**Total: `watch_links` up -> `REPAINT`**",
            &self.storm_watch_up_to_repaint,
        );
        write_lat_row(
            &mut s,
            "**Total: Restore + `probe(wake)` -> `REPAINT`**",
            &self.storm_restore_to_repaint,
        );
        let _ = writeln!(
            s,
            "\n- Frames arriving while down: **{}**\n",
            self.storm_frames_while_down
        );

        // Phase 2: Live g3d upgrade
        let _ = writeln!(
            s,
            "## Phase 2: Live `g3d upgrade` Latency (`{}`, ms)\n",
            self.upgrade_target
        );
        let _ = writeln!(
            s,
            "- Local `g3d-termd` brain `G+1` ready: **{:.2} ms**\n",
            self.upgrade_brain_ready_ms
        );
        let _ = writeln!(s, "| Stage | n | p50 | p95 | p99 | max |");
        let _ = writeln!(s, "|---|---:|---:|---:|---:|---:|");
        write_lat_row(
            &mut s,
            "`Op::Upgrade` -> `ERROR restart`",
            &self.upgrade_to_error_restart,
        );
        write_lat_row(
            &mut s,
            "`ERROR restart` -> stream EOF",
            &self.upgrade_error_restart_to_eof,
        );
        write_lat_row(
            &mut s,
            "stream EOF -> `watch_links`/redial `dial` ok",
            &self.upgrade_eof_to_dial_ok,
        );
        write_lat_row(
            &mut s,
            "`dial` ok -> `WELCOME` (G+1)",
            &self.upgrade_dial_ok_to_welcome,
        );
        write_lat_row(
            &mut s,
            "`WELCOME` (G+1) -> `EVENT state` (G+1)",
            &self.upgrade_welcome_to_state,
        );
        write_lat_row(
            &mut s,
            "`EVENT state` (G+1) -> `REPAINT`",
            &self.upgrade_state_to_repaint,
        );
        write_lat_row(
            &mut s,
            "**Total: `Op::Upgrade` -> `REPAINT` (G+1)**",
            &self.upgrade_to_repaint,
        );
        let _ = writeln!(
            s,
            "\n- Missing `ERROR restart`: **{}** | Wrong generation: **{}**\n",
            self.upgrade_missing_error_restart, self.upgrade_wrong_generation
        );

        // Defects & Invariants
        let _ = writeln!(s, "## Defects & Ordering Invariants\n");
        let _ = writeln!(s, "| Check | Defects | Evidence / Checked |");
        let _ = writeln!(s, "|---|---:|---|");
        let _ = writeln!(
            s,
            "| `EVENT state` ordering (monotonic, apply-if-newer, before `REPAINT`/`OUTPUT`) | {} | {} `EVENT state` checked ({} applied), {} legacy events |",
            self.order_violations,
            self.state_events_checked,
            self.state_events_applied,
            self.legacy_events_seen
        );
        let _ = writeln!(
            s,
            "| Torn / corrupted VT frames (`REPAINT` preamble, UTF-8, DEC 2026, CRC32) | {} | {} frames, {} repaints, {} CRC markers |",
            self.torn_frames, self.frames_checked, self.repaints_checked, self.markers_checked
        );
        let _ = writeln!(
            s,
            "| Frames while down (proxy sever storm) | {} | all streams hit EOF before restore |",
            self.storm_frames_while_down
        );
        let _ = writeln!(
            s,
            "| Live upgrade `ERROR restart` + `G+1` generation | {} | missing_restart={}, wrong_gen={} |",
            self.upgrade_missing_error_restart + self.upgrade_wrong_generation,
            self.upgrade_missing_error_restart,
            self.upgrade_wrong_generation
        );
        let _ = writeln!(
            s,
            "| Leaked `load-stream/*` subscribers after close | {} | verified via `status_follow` on all hosts |",
            self.leaked_subscribers
        );
        if !self.viewer_defects.is_empty() {
            let _ = writeln!(s, "\n### Defect Evidence\n");
            for d in self.viewer_defects.iter().take(25) {
                let _ = writeln!(s, "- `{d}`");
            }
        }
        let _ = writeln!(s);

        // Resource Footprint
        let _ = writeln!(s, "## Resource Footprint (RSS & Open FDs)\n");
        let _ = writeln!(
            s,
            "| Process Role | Procs | RSS Before (MiB) | RSS Loaded (MiB) | RSS After Storm (MiB) | Peak HWM (MiB) | RSS After Close (MiB) | FDs Before (max) | FDs Loaded (max) | FDs After Storm (max) | FDs Peak (max) | FDs After Close (max) |"
        );
        let _ = writeln!(
            s,
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
        );
        for role in [
            ProcRole::TermdHolder,
            ProcRole::TermdBrain,
            ProcRole::AgentBusd,
            ProcRole::AgentBusRun,
            ProcRole::StreamViewer,
        ] {
            let b = self.snap_before.roles.get(&role);
            let l = self.snap_loaded.roles.get(&role);
            let a = self.snap_after_storm.roles.get(&role);
            let pk = self.snap_peak.roles.get(&role);
            let c = self.snap_after_close.roles.get(&role);
            let procs = l.or(b).map_or(0, |r| r.procs);
            if procs == 0 {
                continue;
            }
            let fmt_rss = |o: Option<&crate::metrics::RoleSnapshot>| {
                o.map_or_else(|| "n/a".into(), |r| format_mib(r.max_rss_bytes))
            };
            let fmt_hwm = |o: Option<&crate::metrics::RoleSnapshot>| {
                o.map_or_else(|| "n/a".into(), |r| format_mib(r.max_hwm_bytes))
            };
            let fmt_fd = |o: Option<&crate::metrics::RoleSnapshot>| {
                o.map_or_else(|| "n/a".into(), |r| r.max_fds.to_string())
            };
            let _ = writeln!(
                s,
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
                role.label(),
                procs,
                fmt_rss(b),
                fmt_rss(l),
                fmt_rss(a),
                fmt_hwm(pk),
                fmt_rss(c),
                fmt_fd(b),
                fmt_fd(l),
                fmt_fd(a),
                fmt_fd(pk),
                fmt_fd(c),
            );
        }
        let _ = writeln!(s);

        // Idle wake-ups
        let _ = writeln!(s, "## Post-Settle Idle Wake-ups\n");
        write_idle_section(
            &mut s,
            "Connected Quiet (viewers open, PTYs idle)",
            &self.idle_connected,
        );
        write_idle_section(
            &mut s,
            "Post-Close Idle (all viewers closed)",
            &self.idle_after_close,
        );

        s
    }
}

fn write_lat_row(out: &mut String, label: &str, st: &LatencyStats) {
    if st.n == 0 {
        let _ = writeln!(out, "| {label} | 0 | n/a | n/a | n/a | n/a |");
    } else {
        let _ = writeln!(
            out,
            "| {label} | {} | {:.2} | {:.2} | {:.2} | {:.2} |",
            st.n, st.p50_ms, st.p95_ms, st.p99_ms, st.max_ms
        );
    }
}

fn write_idle_section(out: &mut String, title: &str, rep: &IdleWindowReport) {
    let _ = writeln!(out, "### {title} ({:.1} s window)\n", rep.window_secs);
    if rep.roles.is_empty() {
        let _ = writeln!(out, "_Skipped (`--idle-window-secs 0`)._\n");
        return;
    }
    let _ = writeln!(
        out,
        "| Process Role | Procs | Mean CPU % | Max CPU % | Vol ctxt/s | Nonvol ctxt/s |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|");
    for role in [
        ProcRole::TermdHolder,
        ProcRole::TermdBrain,
        ProcRole::AgentBusd,
        ProcRole::AgentBusRun,
        ProcRole::StreamViewer,
    ] {
        if let Some(r) = rep.roles.get(&role) {
            let _ = writeln!(
                out,
                "| {} | {} | {:.3}% | {:.3}% | {:.1} | {:.1} |",
                role.label(),
                r.procs,
                r.mean_cpu_pct,
                r.max_cpu_pct,
                r.vol_ctxt_per_sec,
                r.nonvol_ctxt_per_sec
            );
        }
    }
    if !rep.thread_breakdown.is_empty() {
        let _ = writeln!(
            out,
            "\n#### Per-Thread Wake-up Attribution (`/proc/<pid>/task/*/status`, summed across processes in role)\n"
        );
        let _ = writeln!(
            out,
            "| Process Role | Thread `comm` | Threads | Sum CPU % | Sum Vol ctxt/s | Per-Thread Vol/s | Sum Nonvol ctxt/s |"
        );
        let _ = writeln!(out, "|---|---|---:|---:|---:|---:|---:|");
        for (role, rows) in &rep.thread_breakdown {
            for t in rows {
                if t.total_vol_ctxt_per_sec < 0.05
                    && t.total_nonvol_ctxt_per_sec < 0.05
                    && t.total_cpu_pct < 0.005
                {
                    continue;
                }
                let per_th = t.total_vol_ctxt_per_sec / (t.threads.max(1) as f64);
                let _ = writeln!(
                    out,
                    "| {} | `{}` | {} | {:.3}% | {:.1} | {:.1} | {:.1} |",
                    role.label(),
                    t.comm,
                    t.threads,
                    t.total_cpu_pct,
                    t.total_vol_ctxt_per_sec,
                    per_th,
                    t.total_nonvol_ctxt_per_sec
                );
            }
        }
    }
    let _ = writeln!(out);
}

fn collect_os_info() -> String {
    format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH)
}

fn format_mib(bytes: u64) -> String {
    format!("{:.1}", (bytes as f64) / (1024.0 * 1024.0))
}

fn write_file_atomic(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}
