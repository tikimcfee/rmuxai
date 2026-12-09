//! Orchestrates all P2-load-1 load-test phases:
//! 0. Scratch cluster setup (1 hub + N leaves, isolated termds & buses) + baseline snapshot
//! 1. Multi-viewer steady load, input dedupe, take/release/resize/viewport/view,
//!    DirectSyncClient (incl. streaming paste), mouse_grab, CLI `agent attach` PTYs,
//!    remote transient-lease EOF/recall, and single-host isolation bounce
//! 2. Live-host `g3d upgrade` (`G -> G+1`) generation-change latency & lease invalidation
//! 3. Simultaneous leaf-link storm (`proxy` or `sigstop`) + offline exits + offline upgrade
//!    + simultaneous wake `probe` & reconnect-storm latency measurement
//! 4. Post-settle quiet idle CPU, clean close, zero-leak proof (`Op::Status` + cap re-probe
//!    + FD delta), and report emission.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use agent_bus::{Context as BusContext, InputItem, RpcClient};
use anyhow::bail;
use g3d_wire::{Op, StatusFollow, StatusFollowReply, Upgrade};
use serde_json::json;

use crate::metrics::{
    LatencyStats, PeakSampler, ProcRole, TrackedProc, measure_idle_window, take_snapshot,
};
use crate::pty_worker::{self, read_mouse_report, read_steady_report};
use crate::report::LoadReport;
use crate::topology::{
    ClusterConfig, NS_AGENTS, NS_WALL, ScratchCluster, TermSpec, wait_status_condition,
};
use crate::viewer::{MuxViewer, PtyAttachViewer, run_direct_sync_barrier_check};
use crate::vt::LinkPhase;
use crate::wall_viewer::WallViewerClient;

const WAIT: Duration = Duration::from_secs(25);
const SIGSTOP_WAIT: Duration = Duration::from_secs(30);

/// Run configuration assembled from CLI flags and presets.
#[derive(Clone, Debug)]
pub struct RunConfig {
    pub preset: String,
    pub command_line: String,
    pub leaves: usize,
    pub hub_serves: bool,
    pub terminals_per_serving_host: usize,
    pub viewers_per_serving_host: usize,
    pub cycles: usize,
    pub all_attach: bool,
    pub storm_mode: String,
    pub worker_interval_ms: u64,
    pub idle_window_secs: u64,
    pub scratch_root: PathBuf,
    pub agent_bin: PathBuf,
    pub busd_bin: PathBuf,
    pub g3d_bin: PathBuf,
    pub g3d_termd_bin: PathBuf,
    pub wall_viewer_cmd: Option<PathBuf>,
    pub wall_viewer_version: Option<String>,
    pub termd_version: Option<String>,
    pub use_mock_wall_viewer: bool,
    pub report_path: Option<PathBuf>,
    pub json_report_path: Option<PathBuf>,
}

/// Mapping from a subscribed handle to its owning viewer and target terminal.
#[derive(Clone)]
struct SubEntry {
    viewer_idx: usize,
    viewer_host: String,
    handle: u32,
    role: String,
    term: TermSpec,
}

pub fn run(cfg: RunConfig) -> anyhow::Result<LoadReport> {
    let cancel = Arc::new(AtomicBool::new(false));
    let mut failures: Vec<String> = Vec::new();

    eprintln!(
        "[load] starting scratch cluster: preset={} hosts={} (1 hub + {} leaves), terminals/host={}, storm={}",
        cfg.preset,
        1 + cfg.leaves,
        cfg.leaves,
        cfg.terminals_per_serving_host,
        cfg.storm_mode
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

    // Determine which hosts serve remote streams in the viewer matrix.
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
    let streams_per_serving_host = cfg.viewers_per_serving_host * cfg.terminals_per_serving_host;

    // -------------------------------------------------------------------------
    // Phase 0: Baseline resource snapshot (before any viewer connects)
    // -------------------------------------------------------------------------
    let snap_before = take_snapshot("before", &cluster.tracked_procs(&[]));
    let sampler = PeakSampler::start(cluster.tracked_procs(&[]), Duration::from_millis(100));

    // -------------------------------------------------------------------------
    // Phase 1: Connect multi-host viewers & subscribe to the full matrix
    // -------------------------------------------------------------------------
    // Build viewer connections on hosts' `bus/mux.sock`:
    // - On `spec` (hub_serves=true, 4 hosts, viewers_per_serving_host=3): each host
    //   opens 1 MuxViewer connection watching the other 3 hosts -> 3 viewers/host * 16 = 48 streams/host.
    // - On `small` (hub_serves=false, 2 leaves, viewers_per_serving_host=2): hub opens
    //   1 MuxViewer watching both leaves, and each leaf opens 1 MuxViewer watching the other leaf
    //   -> 2 remote viewers per serving leaf * 4 = 8 streams/leaf (scaling cleanly with flags).
    let mut viewers: Vec<Arc<MuxViewer>> = Vec::new();
    let mut subs: Vec<SubEntry> = Vec::new();

    // Create one MuxViewer per host (plus extra viewer connections on `hub` if
    // `viewers_per_serving_host` exceeds `total_hosts - 1`).
    let host_names: Vec<String> = cluster.hosts.iter().map(|h| h.name.clone()).collect();
    let mut host_viewer_indices: HashMap<String, Vec<usize>> = HashMap::new();
    for h_name in &host_names {
        let mux_sock = cluster.host(h_name).bus.mux_sock.clone();
        let v = Arc::new(MuxViewer::connect(
            &format!("v-{h_name}-0"),
            h_name,
            &mux_sock,
        )?);
        let idx = viewers.len();
        viewers.push(v);
        host_viewer_indices
            .entry(h_name.clone())
            .or_default()
            .push(idx);
    }
    let extra_on_hub = cfg
        .viewers_per_serving_host
        .saturating_sub(host_names.len().saturating_sub(1));
    for k in 0..extra_on_hub {
        let mux_sock = cluster.host("hub").bus.mux_sock.clone();
        let v = Arc::new(MuxViewer::connect(
            &format!("v-hub-extra-{}", k + 1),
            "hub",
            &mux_sock,
        )?);
        let idx = viewers.len();
        viewers.push(v);
        host_viewer_indices
            .entry("hub".into())
            .or_default()
            .push(idx);
    }

    // Pick surviving wall-viewer panel targets across every leaf (plus `leaf-1/ld-wall/w1`
    // when available so the wall viewer also rides Phase 2's live `g3d upgrade`).
    let wall_active = cfg.wall_viewer_cmd.is_some() || cfg.use_mock_wall_viewer;
    let mut wall_targets: Vec<TermSpec> = Vec::new();
    if wall_active {
        for leaf_i in 1..=cfg.leaves {
            let lname = format!("leaf-{leaf_i}");
            if let Some(ag0) = cluster
                .host(&lname)
                .terminals
                .iter()
                .find(|t| t.ns == NS_AGENTS && t.id == "agent-ag0")
            {
                wall_targets.push(ag0.clone());
            }
        }
        if let Some(w1) = cluster
            .host("leaf-1")
            .terminals
            .iter()
            .find(|t| t.ns == NS_WALL && t.id == "w1" && !t.is_mouse)
        {
            // Only add w1 when leaf-1 has another non-w0 steady shell to exit offline in Phase 3.
            let extra_steady = cluster
                .host("leaf-1")
                .terminals
                .iter()
                .filter(|t| t.ns == NS_WALL && !t.is_mouse && t.id != "w0")
                .count();
            if extra_steady >= 2 {
                wall_targets.push(w1.clone());
            }
        }
    }
    let wall_target_set: HashSet<(String, String, String)> = wall_targets
        .iter()
        .map(|t| (t.host.clone(), t.ns.clone(), t.id.clone()))
        .collect();

    // Subscribe viewers to every serving host's terminals.
    // When the matrix sits at `MAX_SCREEN_STREAMS`, reserve the last viewer slot on every
    // wall-owned target so each serving host holds exactly `MAX_SCREEN_STREAMS` (48) without
    // tripping `too_many` once the wall viewer subscribes.
    let wall_takes_slot = wall_active && streams_per_serving_host >= agent_bus::MAX_SCREEN_STREAMS;
    for srv in &serving_hosts {
        let terms = cluster.host(srv).terminals.clone();
        // Pick `viewers_per_serving_host` viewer connections hosted on OTHER hosts.
        let mut chosen_viewers: Vec<usize> = Vec::new();
        for other in &host_names {
            if other == srv {
                continue;
            }
            if let Some(idxs) = host_viewer_indices.get(other) {
                for &idx in idxs {
                    if chosen_viewers.len() < cfg.viewers_per_serving_host {
                        chosen_viewers.push(idx);
                    }
                }
            }
        }
        // Subscribe concurrently per viewer so large matrices connect fast.
        for (slot, &v_idx) in chosen_viewers.iter().enumerate() {
            let v = Arc::clone(&viewers[v_idx]);
            for (t_pos, term) in terms.iter().enumerate() {
                if wall_takes_slot
                    && slot == chosen_viewers.len() - 1
                    && wall_target_set.contains(&(
                        term.host.clone(),
                        term.ns.clone(),
                        term.id.clone(),
                    ))
                {
                    continue;
                }
                // On the last viewer slot (when >= 3 viewers and !all_attach), make the
                // tail steady terminals `watch` to exercise both `attach` and `watch` roles
                // while keeping all interactive/mouse terminals `attach`.
                let role = if !cfg.all_attach
                    && chosen_viewers.len() >= 3
                    && slot == chosen_viewers.len() - 1
                    && !term.is_mouse
                    && t_pos >= 4
                {
                    "watch"
                } else {
                    "attach"
                };
                let (handle, _rep) = v.subscribe(&term.mux_id, role)?;
                subs.push(SubEntry {
                    viewer_idx: v_idx,
                    viewer_host: v.viewer_host.clone(),
                    handle,
                    role: role.to_string(),
                    term: term.clone(),
                });
            }
        }
    }

    // Optional wall-viewer subprocess seam (`--wall-viewer-cmd` or `--mock-wall-viewer`).
    let mut wall_viewer: Option<WallViewerClient> = None;
    let wall_viewer_mode = if let Some(ref bin) = cfg.wall_viewer_cmd {
        let hub = cluster.host("hub");
        let wv = WallViewerClient::spawn(bin, &[], "wall-0", &hub.bus.mux_sock, &hub.termd_dir)?;
        wall_viewer = Some(wv);
        format!("external ({})", bin.display())
    } else if cfg.use_mock_wall_viewer {
        let self_bin = pty_worker::current_binary()?;
        let hub = cluster.host("hub");
        let wv = WallViewerClient::spawn(
            &self_bin,
            &["--mock-wall-viewer"],
            "mock-wall-0",
            &hub.bus.mux_sock,
            &hub.termd_dir,
        )?;
        wall_viewer = Some(wv);
        "built-in --mock-wall-viewer (JSONL v1 seam verified)".into()
    } else {
        "built-in MuxViewer (JSONL v1 seam ready; --wall-viewer-cmd not set)".into()
    };

    // Subscribe the wall-viewer subprocess to all designated leaf targets as `attach`
    // using canonical `<host>/<ns>/<terminal>` ids (as expected by `term-session::Sessions::attach_remote`).
    if let Some(ref wv) = wall_viewer {
        for target in &wall_targets {
            let wid = target.canonical_id();
            let rep = wv.send_and_wait_reply(
                &json!({"cmd": "subscribe", "id": wid, "role": "attach"}),
                WAIT,
            )?;
            if rep["ok"] != true {
                bail!("wall-viewer subscribe {wid} failed: {rep}");
            }
            wv.wait_panel(&wid, WAIT, |p| {
                (p.state == "live" && p.repaints >= 1).then_some(())
            })?;
        }
    }

    let extra_procs: Vec<TrackedProc> = wall_viewer
        .iter()
        .map(|w| TrackedProc {
            role: ProcRole::WallViewer,
            name: w.viewer_id.clone(),
            pid: w.pid,
        })
        .collect();
    sampler.update_procs(cluster.tracked_procs(&extra_procs));
    let snap_loaded = take_snapshot("loaded", &cluster.tracked_procs(&extra_procs));

    eprintln!(
        "[load] matrix subscribed: {} remote handles across {} viewers ({} streams/serving-host)",
        subs.len(),
        viewers.len(),
        streams_per_serving_host
    );

    // Wait for every mouse-probe terminal to emit `MOUSE_READY` before sending mouse events.
    for s in subs
        .iter()
        .filter(|s| s.term.is_mouse && s.role == "attach")
    {
        viewers[s.viewer_idx].wait_output_contains(s.handle, "MOUSE_READY", WAIT)?;
    }

    // -------------------------------------------------------------------------
    // Phase 1a: Concurrent multi-viewer tagged input + bus-level dedupe check
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 1a: concurrent multi-viewer typing + bus dedupe");
    {
        let mut threads = Vec::new();
        for (v_idx, v) in viewers.iter().enumerate() {
            let v_cl = Arc::clone(v);
            let my_handles: Vec<(u32, String)> = subs
                .iter()
                .filter(|s| s.viewer_idx == v_idx && s.role == "attach" && !s.term.is_mouse)
                .map(|s| (s.handle, s.term.id.clone()))
                .collect();
            threads.push(std::thread::spawn(move || -> anyhow::Result<()> {
                let tag = format!("v{v_idx}");
                let rounds = 4u64;
                for seq in 1..=rounds {
                    for &(h, _) in &my_handles {
                        let line = format!("IN:{tag}:{seq}:load\n");
                        if seq % 3 == 0 {
                            let rep = v_cl.paste(h, &line)?;
                            if rep["ok"] != true {
                                bail!("paste failed on handle {h}: {rep}");
                            }
                            let rk = v_cl.key(h, "Enter", "Enter")?;
                            if rk["ok"] != true {
                                bail!("key Enter failed on handle {h}: {rk}");
                            }
                        } else {
                            v_cl.send_input(h, line.as_bytes())?;
                        }
                    }
                }
                // Wait event-driven for the last sequence ACK on every typed handle.
                let want = format!("ACK|{tag}|{rounds}");
                for &(h, _) in &my_handles {
                    v_cl.wait_output_contains(h, &want, WAIT)?;
                }
                Ok(())
            }));
        }
        for t in threads {
            t.join().expect("typing worker panicked")?;
        }
    }

    // Explicit bus-level duplicate-`seq` dedupe check on `leaf-1/ld-wall/w0`.
    let bus_dedupe_verified = with_borrowed_leaf1_slot(
        &cluster,
        &viewers,
        &mut subs,
        streams_per_serving_host >= agent_bus::MAX_INPUT_SESSIONS && cfg.all_attach,
        || {
            let hub_conn = cluster.host("hub").alive.conn().expect("hub conn").clone();
            let rpc = RpcClient::new(hub_conn, Duration::from_secs(10));
            let (ctx, _cancel) =
                BusContext::with_timeout(&BusContext::background(), Duration::from_secs(10));
            let opened =
                rpc.input_open_terminal(&ctx, "leaf-1", NS_WALL, "w0", "load-dedupe@hub", "")?;
            let items = vec![InputItem::of_bytes(b"IN:dedupe:1:once\n")];
            let s1 = rpc.input_send(&ctx, "leaf-1", &opened.session, 1, items.clone())?;
            let s2 = rpc.input_send(&ctx, "leaf-1", &opened.session, 1, items)?;
            let _ = rpc.input_close(&ctx, "leaf-1", &opened.session);
            Ok(!s1.duplicate && s2.duplicate)
        },
    )?;
    if !bus_dedupe_verified {
        failures.push("bus-level duplicate-seq input dedupe check failed".into());
    }

    // -------------------------------------------------------------------------
    // Phase 1b: Concurrent take / if_vacant / resize / release / viewport / view
    //           + EVENT owner strictly before EVENT size
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 1b: ownership churn (take/if_vacant/transient/resize/release/view)");
    let leaf1_w0_subs: Vec<SubEntry> = subs
        .iter()
        .filter(|s| {
            s.term.host == "leaf-1"
                && s.term.ns == NS_WALL
                && s.term.id == "w0"
                && s.role == "attach"
        })
        .cloned()
        .collect();
    if leaf1_w0_subs.len() < 2 {
        bail!("need >= 2 attach viewers on leaf-1/ld-wall/w0 for ownership tests");
    }
    let s_a = &leaf1_w0_subs[0];
    let s_b = &leaf1_w0_subs[1];
    let v_a = &viewers[s_a.viewer_idx];
    let v_b = &viewers[s_b.viewer_idx];

    // Verify `watch` role refusals if any watch handle exists.
    if let Some(ws) = subs.iter().find(|s| s.role == "watch") {
        let vw = &viewers[ws.viewer_idx];
        let r_tk = vw.take(ws.handle, None, None, false, false, None, false)?;
        if r_tk["error"]["code"] != "read_only" {
            failures.push(format!("watch take expected read_only, got {r_tk}"));
        }
        let r_rel = vw.release(ws.handle, None)?;
        if r_rel["error"]["code"] != "not_owner" {
            failures.push(format!("watch release expected not_owner, got {r_rel}"));
        }
    }

    // Advisory viewport + durable take by v_a at 110x34.
    let rep_vp = v_a.viewport(s_a.handle, 100, 30)?;
    if rep_vp["ok"] != true {
        failures.push(format!("viewport failed: {rep_vp}"));
    }
    v_b.arm_owner_before_size(s_b.handle);
    let rep_dur = v_a.take(s_a.handle, Some(110), Some(34), true, false, None, false)?;
    if rep_dur["ok"] != true {
        bail!("durable take failed: {rep_dur}");
    }
    v_b.wait_handle(s_b.handle, WAIT, |h| {
        (h.cols == 110 && h.rows == 34).then_some(())
    })?;

    // v_b tries `if_vacant: true` -> must be refused `owned` without touching PTY size!
    let rep_owned = v_b.take(s_b.handle, Some(90), Some(26), true, true, None, false)?;
    if rep_owned["ok"] != false || rep_owned["error"]["code"] != "owned" {
        failures.push(format!(
            "if_vacant take should refuse owned, got {rep_owned}"
        ));
    }
    let st_check = cluster.host("leaf-1").termd_wall.status()?;
    let w0_dims = st_check
        .terminals
        .iter()
        .find(|t| t.id == "w0")
        .map(|t| (t.cols, t.rows));
    if w0_dims != Some((110, 34)) {
        failures.push(format!("if_vacant refusal touched PTY size: {w0_dims:?}"));
    }

    // v_b takes transient 90x26 displacing v_a; verify EVENT owner before EVENT size
    // AND t137 idle role-push (v_a receives EVENT role {role:"attach"} with no input from v_a).
    let mut role_push_checked = 0u64;
    let mut role_push_violations = 0u64;
    let va_roles_before_take = v_a
        .handle_snapshot(s_a.handle, |h| h.role_events.len())
        .unwrap_or(0);
    v_a.arm_owner_before_size(s_a.handle);
    let rep_tr = v_b.take(s_b.handle, Some(90), Some(26), false, true, None, false)?;
    if rep_tr["ok"] != true || rep_tr["lease"].as_str().unwrap_or("").is_empty() {
        bail!("transient take failed: {rep_tr}");
    }
    v_a.wait_handle(s_a.handle, WAIT, |h| {
        (h.cols == 90 && h.rows == 26).then_some(())
    })?;
    role_push_checked += 1;
    if v_a
        .wait_handle(s_a.handle, WAIT, |h| {
            (h.role_events.len() > va_roles_before_take && h.role == "attach").then_some(())
        })
        .is_err()
    {
        role_push_violations += 1;
        failures.push(
            "t137 role-push: idle displaced owner v_a did not receive EVENT role(attach) on foreign take"
                .into(),
        );
    }

    // v_b self-resizes while transient -> must preserve pre_lease_size (110x34).
    let rep_rz = v_b.resize(s_b.handle, 84, 24)?;
    if rep_rz["ok"] != true {
        failures.push(format!("transient self-resize failed: {rep_rz}"));
    }
    v_a.wait_handle(s_a.handle, WAIT, |h| {
        (h.cols == 84 && h.rows == 24).then_some(())
    })?;

    // v_b releases -> restores 110x34 and reinstates durable owner v_a (t137 pushes EVENT role(own))!
    let va_roles_before_rel = v_a
        .handle_snapshot(s_a.handle, |h| h.role_events.len())
        .unwrap_or(0);
    v_a.arm_owner_before_size(s_a.handle);
    let rep_rel = v_b.release(s_b.handle, None)?;
    if rep_rel["ok"] != true || rep_rel["cols"] != 110 || rep_rel["rows"] != 34 {
        failures.push(format!(
            "transient release did not restore 110x34: {rep_rel}"
        ));
    }
    v_a.wait_handle(s_a.handle, WAIT, |h| {
        (h.cols == 110 && h.rows == 34).then_some(())
    })?;
    role_push_checked += 1;
    if v_a
        .wait_handle(s_a.handle, WAIT, |h| {
            (h.role_events.len() > va_roles_before_rel && h.role == "own").then_some(())
        })
        .is_err()
    {
        role_push_violations += 1;
        failures.push(
            "t137 role-push: idle reinstated owner v_a did not receive EVENT role(own) on foreign release"
                .into(),
        );
    }
    // Restore w0 back to clean 120x36 vacant baseline.
    let rep_rel_a = v_a.release(s_a.handle, Some((120, 36)))?;
    if rep_rel_a["ok"] != true {
        failures.push(format!(
            "durable release(restore 120x36) failed: {rep_rel_a}"
        ));
    }
    v_b.wait_handle(s_b.handle, WAIT, |h| {
        (h.cols == 120 && h.rows == 36).then_some(())
    })?;

    // t142 coalesced per-handle `repaint` check: concurrent repaint requests on the same
    // handle must coalesce and never answer `busy` or drop the link.
    let mut coalesced_repaints_checked = 0u64;
    let mut coalesced_repaint_busy_errors = 0u64;
    {
        let mut rthreads = Vec::new();
        for _ in 0..4 {
            let v_cl = Arc::clone(v_a);
            let h = s_a.handle;
            rthreads.push(std::thread::spawn(move || v_cl.repaint(h)));
        }
        for rt in rthreads {
            let rep = rt.join().expect("repaint worker panicked")?;
            coalesced_repaints_checked += 1;
            if rep["ok"] != true {
                if rep["error"]["code"] == "busy" {
                    coalesced_repaint_busy_errors += 1;
                }
                failures.push(format!("t142 coalesced repaint failed: {rep}"));
            }
        }
        let still_live = v_a
            .handle_snapshot(s_a.handle, |h| matches!(h.link, LinkPhase::Live { .. }))
            .unwrap_or(false);
        if !still_live {
            failures.push("t142 repaint changed handle link state from Live".into());
        }
    }

    // Exercise the real (or mock) wall viewer interactively: input, transient take, resize,
    // panel_visibility hide (releases transient lease -> restores 120x36) + show (repaints).
    if let (Some(wv), Some(wt)) = (&wall_viewer, wall_targets.last()) {
        let wid = wt.canonical_id();
        eprintln!("[load] phase 1b (wall-viewer): input/take/resize/hide/show on {wid}");
        let obs = subs
            .iter()
            .find(|s| {
                s.term.host == wt.host
                    && s.term.ns == wt.ns
                    && s.term.id == wt.id
                    && s.role == "attach"
            })
            .cloned();
        let rep_in = wv.send_and_wait_reply(
            &json!({"cmd": "input", "id": wid, "text": "IN:wall:1:ok\n"}),
            WAIT,
        )?;
        if rep_in["ok"] != true {
            failures.push(format!("wall-viewer input failed on {wid}: {rep_in}"));
        } else if let Some(ref o) = obs {
            viewers[o.viewer_idx].wait_output_contains(o.handle, "ACK|wall|1", WAIT)?;
        }

        let rep_tk = wv.send_and_wait_reply(
            &json!({
                "cmd": "take",
                "id": wid,
                "cols": 92,
                "rows": 28,
                "transient": true,
                "if_vacant": false
            }),
            WAIT,
        )?;
        if rep_tk["ok"] != true {
            failures.push(format!("wall-viewer take failed on {wid}: {rep_tk}"));
        } else {
            if let Some(ref o) = obs {
                viewers[o.viewer_idx].wait_handle(o.handle, WAIT, |h| {
                    (h.cols == 92 && h.rows == 28).then_some(())
                })?;
            }
            let rep_rz = wv.send_and_wait_reply(
                &json!({"cmd": "resize", "id": wid, "cols": 88, "rows": 26}),
                WAIT,
            )?;
            if rep_rz["ok"] != true {
                failures.push(format!("wall-viewer resize failed on {wid}: {rep_rz}"));
            } else if let Some(ref o) = obs {
                viewers[o.viewer_idx].wait_handle(o.handle, WAIT, |h| {
                    (h.cols == 88 && h.rows == 26).then_some(())
                })?;
            }

            // Hiding panel releases transient lease -> PTY restores to 120x36!
            let rep_hide = wv.send_and_wait_reply(
                &json!({"cmd": "panel_visibility", "id": wid, "visible": false}),
                WAIT,
            )?;
            if rep_hide["ok"] != true {
                failures.push(format!(
                    "wall-viewer panel_visibility(false) failed on {wid}: {rep_hide}"
                ));
            }
            if let Some(ref o) = obs {
                viewers[o.viewer_idx].wait_handle(o.handle, WAIT, |h| {
                    (h.cols == 120 && h.rows == 36).then_some(())
                })?;
            }
            let repaints_before_show = wv.panel_snapshot(&wid).map_or(0, |p| p.repaints);
            let rep_show = wv.send_and_wait_reply(
                &json!({"cmd": "panel_visibility", "id": wid, "visible": true}),
                WAIT,
            )?;
            if rep_show["ok"] != true {
                failures.push(format!(
                    "wall-viewer panel_visibility(true) failed on {wid}: {rep_show}"
                ));
            }
            wv.wait_panel(&wid, WAIT, |p| {
                (p.state == "live" && p.repaints > repaints_before_show).then_some(())
            })?;
        }
    }

    // Ensure scrollback has >= 5 rows before testing `view` scrollback.
    v_a.send_input(s_a.handle, b"CMD:BURST:50\n")?;
    v_a.wait_output_contains(s_a.handle, "BURST_OK", WAIT)?;

    // Scrollback `view` check (delta + live) -> must trigger valid REPAINT.
    let before_repaints = v_a
        .handle_snapshot(s_a.handle, |h| h.repaint_count)
        .unwrap_or(0);
    let rep_v1 = v_a.request(json!({"op": "view", "handle": s_a.handle, "delta": 2}))?;
    if rep_v1["ok"] != true || rep_v1["offset"].as_u64().unwrap_or(0) == 0 {
        failures.push(format!("view delta failed: {rep_v1}"));
    }
    v_a.wait_handle(s_a.handle, WAIT, |h| {
        (h.repaint_count > before_repaints).then_some(())
    })?;
    let after_delta_repaints = v_a
        .handle_snapshot(s_a.handle, |h| h.repaint_count)
        .unwrap_or(0);
    let rep_v2 = v_a.request(json!({"op": "view", "handle": s_a.handle, "live": true}))?;
    if rep_v2["ok"] != true || rep_v2["offset"] != 0 {
        failures.push(format!("view live failed: {rep_v2}"));
    }
    v_a.wait_handle(s_a.handle, WAIT, |h| {
        (h.repaint_count > after_delta_repaints).then_some(())
    })?;

    // -------------------------------------------------------------------------
    // Phase 1c: Direct `Op::Sync` barrier checks (including behind streaming paste)
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 1c: DirectSyncClient Op::Sync barriers");
    let direct_sync = run_direct_sync_barrier_check(
        &cluster.host("leaf-1").termd_wall.sock_path,
        "w0",
        "dsync",
        16,
    )?;
    if direct_sync.misordered > 0 {
        failures.push(format!(
            "DirectSyncClient misordered={}: {:?}",
            direct_sync.misordered, direct_sync.first_error
        ));
    }

    // -------------------------------------------------------------------------
    // Phase 1d: `mouse_grab` stress (release, cross-viewer takeover, viewer EOF)
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 1d: mouse_grab stress");
    let leaf1_m0_subs: Vec<SubEntry> = subs
        .iter()
        .filter(|s| {
            s.term.host == "leaf-1"
                && s.term.ns == NS_WALL
                && s.term.id == "m0"
                && s.term.is_mouse
                && s.role == "attach"
        })
        .cloned()
        .collect();
    if leaf1_m0_subs.len() >= 2 {
        let ma = &leaf1_m0_subs[0];
        let mb = &leaf1_m0_subs[1];
        let vma = &viewers[ma.viewer_idx];
        let vmb = &viewers[mb.viewer_idx];

        // 1. Explicit press + release.
        let r = vma.mouse(ma.handle, "press", "left", 3.0, 2.0)?;
        if r["ok"] != true {
            failures.push(format!("mouse press failed: {r}"));
        }
        vma.wait_output_contains(ma.handle, "MEV|P|0|4|3|H=1", WAIT)?;
        let r = vma.mouse(ma.handle, "release", "left", 3.0, 2.0)?;
        if r["ok"] != true {
            failures.push(format!("mouse release failed: {r}"));
        }
        vma.wait_output_contains(ma.handle, "MEV|R|0|4|3|H=0", WAIT)?;

        // 2. Cross-connection press takeover (termd synthesizes release for vma before vmb).
        let r = vma.mouse(ma.handle, "press", "left", 5.0, 4.0)?;
        if r["ok"] != true {
            failures.push(format!("mouse takeover press 1 failed: {r}"));
        }
        vma.wait_output_contains(ma.handle, "MEV|P|0|6|5|H=1", WAIT)?;
        let r = vmb.mouse(mb.handle, "press", "left", 6.0, 4.0)?;
        if r["ok"] != true {
            failures.push(format!("mouse takeover press 2 failed: {r}"));
        }
        vma.wait_output_contains(ma.handle, "MEV|P|0|7|5|H=1", WAIT)?;
        let r = vmb.mouse(mb.handle, "release", "left", 6.0, 4.0)?;
        if r["ok"] != true {
            failures.push(format!("mouse takeover release failed: {r}"));
        }
        vma.wait_output_contains(ma.handle, "MEV|R|0|7|5|H=0", WAIT)?;

        // 3. Abrupt viewer EOF while holding mouse_grab -> synthesized release!
        with_borrowed_leaf1_slot(
            &cluster,
            &viewers,
            &mut subs,
            streams_per_serving_host >= agent_bus::MAX_SCREEN_STREAMS,
            || {
                let mut v_drop =
                    MuxViewer::connect("v-mouse-drop", "hub", &cluster.host("hub").bus.mux_sock)?;
                let (h_drop, _) = v_drop.subscribe(&ma.term.mux_id, "attach")?;
                let r = v_drop.mouse(h_drop, "press", "left", 7.0, 5.0)?;
                if r["ok"] != true {
                    bail!("mouse drop press failed: {r}");
                }
                vma.wait_output_contains(ma.handle, "MEV|P|0|8|6|H=1", WAIT)?;
                v_drop.close_abrupt();
                vma.wait_output_contains(ma.handle, "MEV|R|0|8|6|H=0", WAIT)?;
                Ok(())
            },
        )?;
    }

    // -------------------------------------------------------------------------
    // Phase 1e: CLI `agent attach --restore` on real PTYs (owned, detach, SIGKILL)
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 1e: CLI agent attach PTYs (owned exit 4, detach restore, SIGKILL)");
    let mut transient_sigkill_cycles = 0u64;
    let mut leaked_transient_sizes = 0u64;
    {
        let ag0_sub = subs
            .iter()
            .find(|s| {
                s.term.host == "leaf-1"
                    && s.term.ns == NS_AGENTS
                    && s.term.id == "agent-ag0"
                    && s.role == "attach"
            })
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing attach handle on leaf-1 agent-ag0"))?;
        let v_ag = &viewers[ag0_sub.viewer_idx];
        let rep = v_ag.take(
            ag0_sub.handle,
            Some(112),
            Some(32),
            false,
            false,
            None,
            false,
        )?;
        if rep["ok"] != true {
            bail!("durable take on ag0 failed: {rep}");
        }
        v_ag.wait_handle(ag0_sub.handle, WAIT, |h| {
            (h.cols == 112 && h.rows == 32).then_some(())
        })?;

        let leaf1 = cluster.host("leaf-1");

        // 1. Owned default `agent attach ag0` -> exits 4, PTY size untouched.
        let pty_owned = PtyAttachViewer::spawn(
            &cluster.agent_bin,
            &cluster.g3d_bin,
            &cluster.g3d_termd_bin,
            &leaf1.cfg_path,
            &leaf1.termd_dir,
            &leaf1.home_dir,
            &leaf1.name,
            &["ag0"],
            52,
            22,
        )?;
        let st_owned = pty_owned.wait_exit()?;
        if st_owned.code() != Some(4) {
            failures.push(format!(
                "default agent attach on owned ag0 expected exit 4, got {st_owned:?}"
            ));
        }

        // 2. `agent attach --force ag0` on narrow 52x22 PTY -> clean detach restores 112x32!
        let mut pty_clean = PtyAttachViewer::spawn(
            &cluster.agent_bin,
            &cluster.g3d_bin,
            &cluster.g3d_termd_bin,
            &leaf1.cfg_path,
            &leaf1.termd_dir,
            &leaf1.home_dir,
            &leaf1.name,
            &["--force", "ag0"],
            52,
            22,
        )?;
        pty_clean.wait_ready(WAIT)?;
        v_ag.wait_handle(ag0_sub.handle, WAIT, |h| {
            (h.cols == 52 && h.rows == 22).then_some(())
        })?;
        pty_clean.write_all(b"IN:cli-clean:1:pty\n")?;
        v_ag.wait_output_contains(ag0_sub.handle, "ACK|cli-clean|1", WAIT)?;
        let st_clean = pty_clean.detach_and_wait()?;
        if !st_clean.success() {
            failures.push(format!(
                "agent attach --force clean detach failed: {st_clean:?}"
            ));
        }
        transient_sigkill_cycles += 1;
        if v_ag
            .wait_handle(ag0_sub.handle, WAIT, |h| {
                (h.cols == 112 && h.rows == 32).then_some(())
            })
            .is_err()
        {
            leaked_transient_sizes += 1;
            failures.push("CLI clean detach did not restore 112x32".into());
        }

        // 3. `agent attach --force ag0` on narrow 48x24 PTY -> SIGKILL restores 112x32 immediately!
        let pty_kill = PtyAttachViewer::spawn(
            &cluster.agent_bin,
            &cluster.g3d_bin,
            &cluster.g3d_termd_bin,
            &leaf1.cfg_path,
            &leaf1.termd_dir,
            &leaf1.home_dir,
            &leaf1.name,
            &["--force", "ag0"],
            48,
            24,
        )?;
        pty_kill.wait_ready(WAIT)?;
        v_ag.wait_handle(ag0_sub.handle, WAIT, |h| {
            (h.cols == 48 && h.rows == 24).then_some(())
        })?;
        let _ = pty_kill.sigkill_and_wait()?;
        transient_sigkill_cycles += 1;
        if v_ag
            .wait_handle(ag0_sub.handle, WAIT, |h| {
                (h.cols == 112 && h.rows == 32).then_some(())
            })
            .is_err()
        {
            leaked_transient_sizes += 1;
            failures.push("CLI SIGKILL did not restore 112x32 immediately".into());
        }

        // Release ag0 back to 120x36 vacant.
        let _ = v_ag.release(ag0_sub.handle, Some((120, 36)))?;
        v_ag.wait_handle(ag0_sub.handle, WAIT, |h| {
            (h.cols == 120 && h.rows == 36).then_some(())
        })?;
    }

    // -------------------------------------------------------------------------
    // Phase 1f: Remote transient lease abrupt EOF + same-generation `recall: true`
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 1f: remote transient lease EOF + same-generation recall");
    with_borrowed_leaf1_slot(
        &cluster,
        &viewers,
        &mut subs,
        streams_per_serving_host >= agent_bus::MAX_SCREEN_STREAMS,
        || {
            let hub_mux = cluster.host("hub").bus.mux_sock.clone();
            let (w0_sc0, w0_in0) =
                count_remote_subs_on_term(&cluster.host("leaf-1").termd_wall.status()?, "w0");
            let mut follow = cluster.host("leaf-1").termd_wall.dial("load-tr-follow")?;
            let _: StatusFollowReply = follow.request(Op::StatusFollow(StatusFollow {
                interval_ms: Some(1),
            }))?;

            let mut v_tr = MuxViewer::connect("v-tr-eof", "hub", &hub_mux)?;
            let (h_tr, _) = v_tr.subscribe("leaf-1/ld-wall/w0", "attach")?;
            let rep = v_tr.take(h_tr, Some(60), Some(24), false, true, None, false)?;
            let tok = rep["lease"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("transient take missing lease: {rep}"))?
                .to_string();
            wait_status_condition(&mut follow, WAIT, |st| {
                st.terminals
                    .iter()
                    .any(|t| t.id == "w0" && t.cols == 60 && t.rows == 24)
            })?;
            v_tr.close_abrupt();
            transient_sigkill_cycles += 1;
            if wait_status_condition(&mut follow, WAIT, |st| {
                st.terminals
                    .iter()
                    .any(|t| t.id == "w0" && t.cols == 120 && t.rows == 36)
            })
            .is_err()
            {
                leaked_transient_sizes += 1;
                failures.push("remote transient lease abrupt EOF did not restore 120x36".into());
            }
            wait_status_condition(&mut follow, WAIT, |st| {
                let (sc, inp) = count_remote_subs_on_term(st, "w0");
                sc <= w0_sc0 && inp <= w0_in0
            })?;

            // Same-generation recall with `recall: true` succeeds with exact token!
            let mut v_tr2 = MuxViewer::connect("v-tr-recall", "hub", &hub_mux)?;
            let (h_tr2, _) = v_tr2.subscribe("leaf-1/ld-wall/w0", "attach")?;
            let rep2 = v_tr2.take(h_tr2, Some(60), Some(24), true, true, Some(&tok), true)?;
            if rep2["ok"] != true || rep2["lease"].as_str() != Some(tok.as_str()) {
                failures.push(format!("same-generation recall failed: {rep2}"));
            }
            v_tr2.close_abrupt();
            transient_sigkill_cycles += 1;
            if wait_status_condition(&mut follow, WAIT, |st| {
                st.terminals
                    .iter()
                    .any(|t| t.id == "w0" && t.cols == 120 && t.rows == 36)
            })
            .is_err()
            {
                leaked_transient_sizes += 1;
                failures.push("remote recalled lease EOF did not restore 120x36".into());
            }
            wait_status_condition(&mut follow, WAIT, |st| {
                let (sc, inp) = count_remote_subs_on_term(st, "w0");
                sc <= w0_sc0 && inp <= w0_in0
            })?;

            // Another viewer takes and releases -> invalidates `last_lease` -> `recall: true` refuses `no_lease`!
            let _ = v_a.take(s_a.handle, Some(116), Some(34), true, false, None, false)?;
            let _ = v_a.release(s_a.handle, Some((120, 36)))?;
            let mut v_tr3 = MuxViewer::connect("v-tr-stale", "hub", &hub_mux)?;
            let (h_tr3, _) = v_tr3.subscribe("leaf-1/ld-wall/w0", "attach")?;
            let rep3 = v_tr3.take(h_tr3, Some(60), Some(24), true, true, Some(&tok), true)?;
            if rep3["error"]["code"] != "no_lease" {
                failures.push(format!(
                    "stale lease recall after explicit take should fail no_lease, got {rep3}"
                ));
            }
            v_tr3.close_abrupt();
            Ok(())
        },
    )?;

    // -------------------------------------------------------------------------
    // Phase 1g: Single-host isolation bounce (bounce only last leaf)
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 1g: single-host isolation bounce");
    let mut single_host_isolation_interruptions = 0u64;
    if cfg.leaves >= 2 {
        let iso_host = format!("leaf-{}", cfg.leaves);
        let other_host = "leaf-1";
        let hub_iso_subs: Vec<SubEntry> = subs
            .iter()
            .filter(|s| s.viewer_host == "hub" && s.term.host == iso_host)
            .cloned()
            .collect();
        let hub_other_subs: Vec<SubEntry> = subs
            .iter()
            .filter(|s| s.viewer_host == "hub" && s.term.host == other_host)
            .cloned()
            .collect();

        let seq_before = cluster.host("hub").alive.seq_of(&iso_host);
        cluster
            .host(&iso_host)
            .proxy
            .as_ref()
            .expect("leaf proxy")
            .sever_rst();
        cluster
            .host("hub")
            .alive
            .wait_peer(&iso_host, false, seq_before, WAIT)?;

        for s in &hub_iso_subs {
            viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |h| {
                matches!(h.link, LinkPhase::Reconnecting { .. }).then_some(())
            })?;
        }
        // Verify unaffected leaf-1 handles on hub are still Live and responsive!
        for s in &hub_other_subs {
            let live = viewers[s.viewer_idx]
                .handle_snapshot(s.handle, |h| matches!(h.link, LinkPhase::Live { .. }))
                .unwrap_or(false);
            if !live {
                single_host_isolation_interruptions += 1;
            }
        }
        if let Some(s) = hub_other_subs
            .iter()
            .find(|s| s.role == "attach" && !s.term.is_mouse)
        {
            viewers[s.viewer_idx].send_input(s.handle, b"IN:iso:1:ok\n")?;
            viewers[s.viewer_idx].wait_output_contains(s.handle, "ACK|iso|1", WAIT)?;
        }

        // Restore iso_host and probe.
        let seq_down = cluster.host("hub").alive.seq_of(&iso_host);
        cluster
            .host(&iso_host)
            .proxy
            .as_ref()
            .expect("leaf proxy")
            .restore();
        for v in &viewers {
            let _ = v.probe("wake");
        }
        cluster
            .host("hub")
            .alive
            .wait_peer(&iso_host, true, seq_down, WAIT)?;
        for s in subs
            .iter()
            .filter(|s| s.term.host == iso_host || s.viewer_host == iso_host)
        {
            viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |h| {
                (matches!(h.link, LinkPhase::Live { .. }) && h.first_repaint_after_live.is_some())
                    .then_some(())
            })?;
        }
    }
    if single_host_isolation_interruptions > 0 {
        failures.push(format!(
            "single-host isolation had {single_host_isolation_interruptions} unaffected handles interrupted"
        ));
    }

    // -------------------------------------------------------------------------
    // Phase 2: Live-host `g3d upgrade` (`G -> G+1`) — generation-change latency
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 2: live-host g3d upgrade on leaf-1/ld-wall");
    let mut upgrade_to_live_samples: Vec<Duration> = Vec::new();
    let mut upgrade_to_repaint_samples: Vec<Duration> = Vec::new();
    let mut wall_upgrade_to_repaint_samples: Vec<Duration> = Vec::new();
    let mut upgrade_intervening_reconnecting = 0u64;
    let upgrade_brain_ready_ms: Option<f64>;
    let upgrade_lease_invalidated: bool;
    {
        let gen_before = cluster.host("leaf-1").termd_wall.generation;
        let gen_want = gen_before + 1;

        // Arm a transient lease on leaf-1/ld-wall/w0 + an active mouse_grab on leaf-1/ld-wall/m0.
        let rep_pre = v_a.take(s_a.handle, Some(70), Some(25), false, true, None, false)?;
        let old_lease_tok = rep_pre["lease"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("pre-upgrade transient take missing lease: {rep_pre}"))?
            .to_string();
        if let Some(ma) = leaf1_m0_subs.first() {
            let _ = viewers[ma.viewer_idx].mouse(ma.handle, "press", "left", 4.0, 4.0)?;
            viewers[ma.viewer_idx].wait_output_contains(ma.handle, "MEV|P|0|5|5|H=1", WAIT)?;
        }

        let affected: Vec<SubEntry> = subs
            .iter()
            .filter(|s| s.term.host == "leaf-1" && s.term.ns == NS_WALL)
            .cloned()
            .collect();

        // Trigger `Op::Upgrade` on leaf-1/ld-wall and time both local brain readiness and
        // every remote viewer receiving `EVENT link live (G+1)` + `REPAINT`.
        let t_upgrade = Instant::now();
        {
            let mut up_conn = cluster.host("leaf-1").termd_wall.dial("load-upgrade")?;
            let _: serde_json::Value = up_conn.request(Op::Upgrade(Upgrade {
                binary: None,
                holder: None,
            }))?;
        }

        // Wait for local brain G+1 (blocks on old-brain EOF then holder until new brain answers WELCOME).
        let got_gen = cluster
            .host("leaf-1")
            .termd_wall
            .wait_for_generation(gen_want, WAIT)?;
        let t_brain = Instant::now();
        if got_gen != gen_want {
            failures.push(format!(
                "leaf-1/ld-wall generation after upgrade was {got_gen}, expected {gen_want}",
            ));
        }
        upgrade_brain_ready_ms = Some(t_brain.duration_since(t_upgrade).as_secs_f64() * 1000.0);
        cluster.host_mut("leaf-1").termd_wall.refresh_pids()?;
        sampler.update_procs(cluster.tracked_procs(&extra_procs));

        for s in &affected {
            let v = &viewers[s.viewer_idx];
            let (t_live, t_rep) = v.wait_handle(s.handle, WAIT, |h| {
                if let LinkPhase::Live { generation, .. } = h.link
                    && generation >= gen_want
                    && let (Some(tl), Some(tr)) = (h.last_live_at, h.first_repaint_after_live)
                {
                    return Some((tl, tr));
                }
                if matches!(h.link, LinkPhase::Reconnecting { .. }) {
                    // Track below if any handle ever entered Reconnecting.
                }
                None
            })?;
            upgrade_to_live_samples.push(t_live.saturating_duration_since(t_upgrade));
            upgrade_to_repaint_samples.push(t_rep.saturating_duration_since(t_upgrade));
        }
        if let Some(ref wv) = wall_viewer {
            for wt in wall_targets
                .iter()
                .filter(|t| t.host == "leaf-1" && t.ns == NS_WALL)
            {
                let wid = wt.canonical_id();
                let t_rep = wv.wait_panel(&wid, WAIT, |p| {
                    if p.state == "live"
                        && p.generation >= gen_want
                        && let Some(tr) = p.first_repaint_after_live
                    {
                        Some(tr)
                    } else {
                        None
                    }
                })?;
                wall_upgrade_to_repaint_samples.push(t_rep.saturating_duration_since(t_upgrade));
            }
        }

        // Check lessee received `EVENT role { attach, reason: "upgrade" }` before new REPAINT
        // (accepting either before link live (G+1) [t137] or between link live (G+1) and REPAINT).
        let lessee_saw_role = v_a
            .handle_snapshot(s_a.handle, |h| h.order.saw_upgrade_role_before_repaint)
            .unwrap_or(false);
        if !lessee_saw_role {
            failures.push(
                "transient lessee did not receive EVENT role(attach, upgrade) before REPAINT"
                    .into(),
            );
        }
        // Check PTY size restored to 120x36 at upgrade cut.
        let st_up = cluster.host("leaf-1").termd_wall.status()?;
        let w0_after = st_up
            .terminals
            .iter()
            .find(|t| t.id == "w0")
            .map(|t| (t.cols, t.rows));
        if w0_after != Some((120, 36)) {
            leaked_transient_sizes += 1;
            failures.push(format!(
                "leaf-1/ld-wall/w0 size after upgrade was {w0_after:?}, expected (120, 36)"
            ));
        }
        // Check prior-generation `lease` is invalidated (`recall: true` -> `no_lease`).
        let rep_old = v_a.take(
            s_a.handle,
            Some(70),
            Some(25),
            true,
            true,
            Some(&old_lease_tok),
            true,
        )?;
        upgrade_lease_invalidated = rep_old["error"]["code"] == "no_lease";
        if !upgrade_lease_invalidated {
            failures.push(format!(
                "prior-generation lease recall after live upgrade should fail no_lease, got {rep_old}"
            ));
        }
        // Check mouse_grab on leaf-1/ld-wall/m0 was released at upgrade cut!
        if let Some(ma) = leaf1_m0_subs.first() {
            viewers[ma.viewer_idx].wait_output_contains(ma.handle, "MEV|R|0|5|5|H=0", WAIT)?;
        }
        // Verify none of the upgraded handles recorded a spurious reconnecting state.
        for s in &affected {
            if let Some(LinkPhase::Reconnecting { .. }) =
                viewers[s.viewer_idx].handle_snapshot(s.handle, |h| h.link.clone())
            {
                upgrade_intervening_reconnecting += 1;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Phase 3: Simultaneous Wake-Reconnect Storm
    // -------------------------------------------------------------------------
    eprintln!(
        "[load] phase 3: simultaneous wake-reconnect storm (mode={})",
        cfg.storm_mode
    );
    let mut recon_alive_to_live: Vec<Duration> = Vec::new();
    let mut recon_alive_to_repaint: Vec<Duration> = Vec::new();
    let mut recon_restore_to_repaint: Vec<Duration> = Vec::new();
    let mut recon_alive_to_ended_exact: Vec<Duration> = Vec::new();
    let mut recon_alive_to_ended_approx: Vec<Duration> = Vec::new();
    let mut recon_restore_to_ended: Vec<Duration> = Vec::new();
    let mut wall_recon_to_repaint: Vec<Duration> = Vec::new();
    let same_gen_storm_lease_recalled: bool;
    let offline_upgrade_lease_not_recalled: bool;
    let snap_during_storm;
    let offline_exit_set: HashSet<(String, String, String)>;

    {
        // Arm pre-storm state:
        // 1. Transient lease on `leaf-1/ld-wall/w0` (66x24): survives same-gen -> auto-recalled!
        let r_l1 = v_a.take(s_a.handle, Some(66), Some(24), false, true, None, false)?;
        if r_l1["ok"] != true {
            bail!("pre-storm transient take on leaf-1/w0 failed: {r_l1}");
        }
        // 2. Transient lease on `leaf-2/ld-wall/w0` (68x24): leaf-2/ld-wall upgrades offline
        //    to G+1 -> must NOT recall on reconnect, restored to 120x36!
        let leaf2_w0_sub = subs
            .iter()
            .find(|s| {
                s.viewer_host == "hub"
                    && s.term.host == "leaf-2"
                    && s.term.ns == NS_WALL
                    && s.term.id == "w0"
                    && s.role == "attach"
            })
            .cloned();
        if let Some(ref s2) = leaf2_w0_sub {
            let r_l2 = viewers[s2.viewer_idx].take(
                s2.handle,
                Some(68),
                Some(24),
                false,
                true,
                None,
                false,
            )?;
            if r_l2["ok"] != true {
                bail!("pre-storm transient take on leaf-2/w0 failed: {r_l2}");
            }
        }
        // 3. Active mouse_grab on leaf-1/ld-wall/m0 (released on link drop -> 0 stuck grabs!).
        if let Some(ma) = leaf1_m0_subs.first() {
            let _ = viewers[ma.viewer_idx].mouse(ma.handle, "press", "left", 9.0, 6.0)?;
            viewers[ma.viewer_idx].wait_output_contains(ma.handle, "MEV|P|0|10|7|H=1", WAIT)?;
        }

        // Choose offline-exiting terminals:
        // - Exact agent exit (`ld-ag`): `agent-ag1` on leaf-1 (if present, else `agent-ag0`).
        // - Approx plain-shell exit (`ld-wall`): `w1` on leaf-2 (if present), else `m0` on leaf-2.
        let mut offline_exits: Vec<(String, String, String, Option<String>)> = Vec::new();
        for leaf_i in 1..=cfg.leaves {
            let lname = format!("leaf-{leaf_i}");
            let h = cluster.host(&lname);
            // Kill the highest-index `ld-ag` agent (leaving `ag0` alive).
            if let Some(ag) = h
                .terminals
                .iter()
                .rev()
                .find(|t| t.ns == NS_AGENTS && t.id != "agent-ag0")
            {
                offline_exits.push((
                    lname.clone(),
                    NS_AGENTS.into(),
                    ag.id.clone(),
                    ag.agent_name.clone(),
                ));
            }
            // Kill a non-w0 steady `ld-wall` shell if available (leaving `w0` and `m0` alive).
            if let Some(sh) = h
                .terminals
                .iter()
                .rev()
                .find(|t| t.ns == NS_WALL && !t.is_mouse && t.id != "w0")
            {
                offline_exits.push((lname.clone(), NS_WALL.into(), sh.id.clone(), None));
            } else if leaf_i == 2
                && let Some(sh) = h.terminals.iter().find(|t| t.ns == NS_WALL && t.is_mouse)
            {
                // On small (4/host: ag0, ag1, w0, m0), kill leaf-2's `m0` as the plain-shell offline exit!
                offline_exits.push((lname.clone(), NS_WALL.into(), sh.id.clone(), None));
            }
        }
        offline_exit_set = offline_exits
            .iter()
            .map(|(h, ns, id, _)| (h.clone(), ns.clone(), id.clone()))
            .collect();

        // Snapshot pre-sever Alive seqs on every host.
        let mut pre_sever_seq: HashMap<(String, String), u64> = HashMap::new();
        for vh in &host_names {
            for th in &host_names {
                if vh != th {
                    pre_sever_seq
                        .insert((vh.clone(), th.clone()), cluster.host(vh).alive.seq_of(th));
                }
            }
        }

        let leaf_names: Vec<String> = (1..=cfg.leaves).map(|i| format!("leaf-{i}")).collect();
        let (sigstop_leaves, proxy_leaves): (Vec<String>, Vec<String>) =
            match cfg.storm_mode.as_str() {
                "sigstop" => (leaf_names.clone(), Vec::new()),
                "both" => {
                    let mut ss = Vec::new();
                    let mut px = Vec::new();
                    for (idx, lname) in leaf_names.iter().enumerate() {
                        if idx == 0 {
                            ss.push(lname.clone());
                        } else {
                            px.push(lname.clone());
                        }
                    }
                    (ss, px)
                }
                _ => (Vec::new(), leaf_names.clone()),
            };
        let sigstop_set: HashSet<String> = sigstop_leaves.iter().cloned().collect();

        // Simultaneously sever all leaf links (proxy RST, SIGSTOP, or mixed `both`)!
        for lname in &sigstop_leaves {
            cluster.host(lname).bus.sigstop_pair()?;
        }
        for lname in &proxy_leaves {
            cluster
                .host(lname)
                .proxy
                .as_ref()
                .expect("leaf proxy")
                .sever_rst();
        }
        // Wait for every non-sigstopped host to observe its severed peers go offline.
        let down_wait = if sigstop_leaves.is_empty() {
            WAIT
        } else {
            SIGSTOP_WAIT
        };
        for vh in &host_names {
            if sigstop_set.contains(vh) {
                continue;
            }
            for th in &host_names {
                if vh != th {
                    let s0 = pre_sever_seq[&(vh.clone(), th.clone())];
                    cluster.host(vh).alive.wait_peer(th, false, s0, down_wait)?;
                }
            }
        }

        // Wait for all affected handles on live hosts to enter Reconnecting.
        let storm_subs: Vec<SubEntry> = subs
            .iter()
            .filter(|s| !sigstop_set.contains(&s.viewer_host) && s.viewer_host != s.term.host)
            .cloned()
            .collect();
        for s in &storm_subs {
            viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |h| {
                matches!(h.link, LinkPhase::Reconnecting { .. }).then_some(())
            })?;
        }
        if let Some(ref wv) = wall_viewer {
            for wt in &wall_targets {
                let wid = wt.canonical_id();
                wv.wait_panel(&wid, WAIT, |p| (p.state == "reconnecting").then_some(()))?;
            }
        }

        // While offline: kill designated terminals & record expected agent ended_at_ms
        // for hosts whose `agent bus run` is not SIGSTOP'd.
        let mut expected_agent_ended_ms: HashMap<(String, String), u64> = HashMap::new();
        for (h, ns, id, ag_name) in &offline_exits {
            cluster.kill_terminal_and_wait(h, ns, id, WAIT)?;
            if let Some(ag) = ag_name
                && !sigstop_set.contains(h)
            {
                let ms = cluster.wait_agent_recorded_ended(h, ag, WAIT)?;
                expected_agent_ended_ms.insert((h.clone(), id.clone()), ms);
            }
        }

        // While offline: upgrade `leaf-2/ld-wall` (G -> G+1).
        if cfg.leaves >= 2 {
            let gen_want = cluster.host("leaf-2").termd_wall.generation + 1;
            let mut up = cluster.host("leaf-2").termd_wall.dial("load-off-up")?;
            let _: serde_json::Value = up.request(Op::Upgrade(Upgrade {
                binary: None,
                holder: None,
            }))?;
            drop(up);
            let _ = cluster
                .host("leaf-2")
                .termd_wall
                .wait_for_generation(gen_want, WAIT)?;
            cluster.host_mut("leaf-2").termd_wall.refresh_pids()?;
            sampler.update_procs(cluster.tracked_procs(&extra_procs));
        }

        snap_during_storm = take_snapshot("during_storm", &cluster.tracked_procs(&extra_procs));

        // Record down seqs right before restoring links.
        let mut down_seq: HashMap<(String, String), u64> = HashMap::new();
        for vh in &host_names {
            for th in &host_names {
                if vh != th {
                    down_seq.insert((vh.clone(), th.clone()), cluster.host(vh).alive.seq_of(th));
                }
            }
        }

        // Simultaneous restore (`SIGCONT` + proxy restore) + wake `probe`!
        let t_restore = Instant::now();
        for lname in &sigstop_leaves {
            cluster.host(lname).bus.sigcont_pair()?;
        }
        for lname in &proxy_leaves {
            cluster
                .host(lname)
                .proxy
                .as_ref()
                .expect("leaf proxy")
                .restore();
        }
        // Trigger simultaneous `probe("wake")` across every viewer (and wall-viewer).
        for v in &viewers {
            let _ = v.probe("wake");
        }
        if let Some(ref wv) = wall_viewer {
            let _ = wv.send_cmd(&json!({"cmd": "probe", "reason": "wake"}));
        }

        // Wait for Alive(up: true) across all non-sigstopped hosts and capture exact T_alive_up!
        let mut alive_up_ts: HashMap<(String, String), Instant> = HashMap::new();
        let pairs_to_wait: Vec<(String, String)> = host_names
            .iter()
            .filter(|vh| !sigstop_set.contains(*vh))
            .flat_map(|vh| {
                host_names
                    .iter()
                    .filter(move |th| *th != vh)
                    .map(move |th| (vh.clone(), th.clone()))
            })
            .collect();
        for (vh, th) in pairs_to_wait {
            let s_down = down_seq[&(vh.clone(), th.clone())];
            let ts = cluster
                .host(&vh)
                .alive
                .wait_peer(&th, true, s_down, SIGSTOP_WAIT)?;
            alive_up_ts.insert((vh, th), ts);
        }

        // Wait for every storm handle to reach Live+REPAINT or Ended!
        for s in &storm_subs {
            let v = &viewers[s.viewer_idx];
            let key = (s.term.host.clone(), s.term.ns.clone(), s.term.id.clone());
            let t_alive = alive_up_ts
                .get(&(s.viewer_host.clone(), s.term.host.clone()))
                .copied()
                .or_else(|| cluster.host(&s.viewer_host).alive.last_up_ts(&s.term.host))
                .unwrap_or(t_restore);

            if offline_exit_set.contains(&key) {
                let (t_end, ended_ms, approx) = v.wait_handle(s.handle, WAIT, |h| {
                    if let LinkPhase::Ended {
                        ended_at_ms,
                        ended_at_approx,
                    } = h.link
                    {
                        h.last_link_at.map(|t| (t, ended_at_ms, ended_at_approx))
                    } else {
                        None
                    }
                })?;
                let d_alive = t_end.saturating_duration_since(t_alive);
                let d_restore = t_end.saturating_duration_since(t_restore);
                recon_restore_to_ended.push(d_restore);
                if s.term.ns == NS_AGENTS {
                    recon_alive_to_ended_exact.push(d_alive);
                    if !sigstop_set.contains(&s.term.host) {
                        if approx {
                            failures.push(format!(
                                "agent {} ended_at_approx was true (expected false)",
                                s.term.mux_id
                            ));
                        }
                        if let Some(&want_ms) =
                            expected_agent_ended_ms.get(&(s.term.host.clone(), s.term.id.clone()))
                            && ended_ms != Some(want_ms)
                        {
                            failures.push(format!(
                                "agent {} ended_at_ms={ended_ms:?} != recorded {want_ms}",
                                s.term.mux_id
                            ));
                        }
                    }
                } else {
                    recon_alive_to_ended_approx.push(d_alive);
                    if !approx || ended_ms.unwrap_or(0) == 0 {
                        failures.push(format!(
                            "plain shell {} ended event expected approx=true and ms>0, got approx={approx} ms={ended_ms:?}",
                            s.term.mux_id
                        ));
                    }
                }
            } else {
                let (t_live, t_rep) = v.wait_handle(s.handle, WAIT, |h| {
                    if matches!(h.link, LinkPhase::Live { .. })
                        && let (Some(tl), Some(tr)) = (h.last_live_at, h.first_repaint_after_live)
                        && tl >= t_restore
                    {
                        return Some((tl, tr));
                    }
                    None
                })?;
                recon_alive_to_live.push(t_live.saturating_duration_since(t_alive));
                recon_alive_to_repaint.push(t_rep.saturating_duration_since(t_alive));
                recon_restore_to_repaint.push(t_rep.saturating_duration_since(t_restore));
            }
        }

        // Verify every wall-viewer panel recovered cleanly and cleared cells on drop!
        if let Some(ref wv) = wall_viewer {
            for wt in &wall_targets {
                let wid = wt.canonical_id();
                let t_alive = alive_up_ts
                    .get(&("hub".to_string(), wt.host.clone()))
                    .copied()
                    .or_else(|| cluster.host("hub").alive.last_up_ts(&wt.host))
                    .unwrap_or(t_restore);
                let (cleared, t_rep) = wv.wait_panel(&wid, WAIT, |p| {
                    if p.state == "live"
                        && let Some(tr) = p.first_repaint_after_live
                        && tr >= t_restore
                    {
                        Some((p.cells_cleared_on_drop, tr))
                    } else {
                        None
                    }
                })?;
                if !cleared {
                    failures.push(format!(
                        "wall-viewer panel {wid} did not report cells_cleared=true on drop"
                    ));
                }
                wall_recon_to_repaint.push(t_rep.saturating_duration_since(t_alive));
            }
        }

        // Verify same-gen transient lease on `leaf-1/ld-wall/w0` auto-recalled to 66x24!
        let st_l1 = cluster.host("leaf-1").termd_wall.status()?;
        let l1_w0 = st_l1.terminals.iter().find(|t| t.id == "w0");
        same_gen_storm_lease_recalled = l1_w0.is_some_and(|t| {
            t.cols == 66 && t.rows == 24 && t.owner.as_ref().is_some_and(|o| o.transient)
        });
        if !same_gen_storm_lease_recalled {
            failures.push(format!(
                "leaf-1/w0 same-gen transient lease not auto-recalled across storm: {:?}",
                l1_w0.map(|t| (t.cols, t.rows, &t.owner))
            ));
        } else {
            // Release cleanly back to 120x36.
            let _ = v_a.release(s_a.handle, None)?;
            v_a.wait_handle(s_a.handle, WAIT, |h| {
                (h.cols == 120 && h.rows == 36).then_some(())
            })?;
        }

        // Verify offline-upgraded `leaf-2/ld-wall/w0` (G+1) did NOT recall and stayed 120x36!
        offline_upgrade_lease_not_recalled = if cfg.leaves >= 2 {
            let st_l2 = cluster.host("leaf-2").termd_wall.status()?;
            let l2_w0 = st_l2.terminals.iter().find(|t| t.id == "w0");
            let ok = l2_w0.is_some_and(|t| {
                t.cols == 120 && t.rows == 36 && t.owner.as_ref().is_none_or(|o| !o.transient)
            });
            if !ok {
                leaked_transient_sizes += 1;
                failures.push(format!(
                    "leaf-2/w0 offline-upgraded lease should not recall: {:?}",
                    l2_w0.map(|t| (t.cols, t.rows, &t.owner))
                ));
            }
            ok
        } else {
            true
        };

        // For any SIGSTOP'd leaves (`sigstop` or `both`), ensure their viewer handles have
        // settled back to `Live` (or `Ended` for offline-exited terminals).
        if !sigstop_set.is_empty() {
            for s in subs.iter().filter(|s| sigstop_set.contains(&s.viewer_host)) {
                let key = (s.term.host.clone(), s.term.ns.clone(), s.term.id.clone());
                let v = &viewers[s.viewer_idx];
                if offline_exit_set.contains(&key) {
                    v.wait_handle(s.handle, SIGSTOP_WAIT, |h| {
                        matches!(h.link, LinkPhase::Ended { .. }).then_some(())
                    })?;
                } else {
                    v.wait_handle(s.handle, SIGSTOP_WAIT, |h| {
                        (matches!(h.link, LinkPhase::Live { .. })
                            && h.first_repaint_after_live.is_some())
                        .then_some(())
                    })?;
                }
            }
        }
    }

    // Quick half-open proxy + stream-0 `probe("wake")` -> `waking` latency check on a proxy leaf!
    let half_open_wake_probe_ms = if cfg.storm_mode != "sigstop" {
        let probe_host = if cfg.storm_mode == "both" && cfg.leaves >= 2 {
            "leaf-2"
        } else {
            "leaf-1"
        };
        let leaf_sub = subs
            .iter()
            .find(|s| s.viewer_host == "hub" && s.term.host == probe_host && s.term.id == "w0")
            .cloned();
        if let Some(s) = leaf_sub {
            let seq_before = cluster.host("hub").alive.seq_of(probe_host);
            cluster
                .host(probe_host)
                .proxy
                .as_ref()
                .expect("probe host proxy")
                .sever_half_open();
            let t_probe = Instant::now();
            let _ = viewers[s.viewer_idx].probe("wake");
            let reason = viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |h| {
                if let LinkPhase::Reconnecting { reason } = &h.link {
                    Some(reason.clone())
                } else {
                    None
                }
            })?;
            let dt_ms = t_probe.elapsed().as_secs_f64() * 1000.0;
            let _ = reason;
            // Restore immediately and wait for ALL surviving handles on probe_host to settle!
            let seq_down = cluster
                .host("hub")
                .alive
                .wait_peer(probe_host, false, seq_before, WAIT)
                .map(|_| cluster.host("hub").alive.seq_of(probe_host))
                .unwrap_or(seq_before);
            let t_ho_restore = Instant::now();
            cluster
                .host(probe_host)
                .proxy
                .as_ref()
                .expect("probe host proxy")
                .restore();
            for v in &viewers {
                let _ = v.probe("wake");
            }
            if let Some(ref wv) = wall_viewer {
                let _ = wv.send_cmd(&json!({"cmd": "probe", "reason": "wake"}));
            }
            cluster
                .host("hub")
                .alive
                .wait_peer(probe_host, true, seq_down, WAIT)?;
            for hs in subs.iter().filter(|hs| {
                let key = (hs.term.host.clone(), hs.term.ns.clone(), hs.term.id.clone());
                !offline_exit_set.contains(&key)
                    && (hs.term.host == probe_host || hs.viewer_host == probe_host)
            }) {
                viewers[hs.viewer_idx].wait_handle(hs.handle, WAIT, |h| {
                    (matches!(h.link, LinkPhase::Live { .. })
                        && h.first_repaint_after_live
                            .is_some_and(|t| t >= t_ho_restore))
                    .then_some(())
                })?;
            }
            if let Some(ref wv) = wall_viewer {
                for wt in wall_targets.iter().filter(|t| t.host == probe_host) {
                    let wid = wt.canonical_id();
                    wv.wait_panel(&wid, WAIT, |p| {
                        (p.state == "live"
                            && p.first_repaint_after_live
                                .is_some_and(|t| t >= t_ho_restore))
                        .then_some(())
                    })?;
                }
            }
            Some(dt_ms)
        } else {
            None
        }
    } else {
        None
    };

    // -------------------------------------------------------------------------
    // Phase 4: Quiet idle CPU, verify PTY logs, close all viewers, zero-leak proof
    // -------------------------------------------------------------------------
    eprintln!("[load] phase 4: quiet settle, invariant tally, close & leak proof");
    let snap_after_storm = take_snapshot("after_storm", &cluster.tracked_procs(&extra_procs));

    // Send CMD:QUIET + CMD:FLUSH to surviving steady terminals (and CMD:FLUSH to mouse probes)
    // so we get deterministic quiet state for idle CPU measurement.
    let mut flushed_terms: HashSet<(String, String, String)> = HashSet::new();
    for s in &subs {
        let key = (s.term.host.clone(), s.term.ns.clone(), s.term.id.clone());
        if s.role != "attach" || offline_exit_set.contains(&key) || !flushed_terms.insert(key) {
            continue;
        }
        let is_live = viewers[s.viewer_idx]
            .wait_handle(s.handle, WAIT, |h| {
                matches!(h.link, LinkPhase::Live { .. }).then_some(())
            })
            .is_ok();
        if !is_live {
            continue;
        }
        if s.term.is_mouse {
            let _ = viewers[s.viewer_idx].send_input(s.handle, b"CMD:FLUSH\n");
            let _ = viewers[s.viewer_idx].wait_output_contains(s.handle, "MOUSE_FLUSH", WAIT);
        } else {
            let _ = viewers[s.viewer_idx].send_input(s.handle, b"CMD:QUIET\n");
            let _ = viewers[s.viewer_idx].wait_output_contains(s.handle, "QUIET_OK", WAIT);
        }
    }

    // t137 post-settle idle-role invariant: snapshot role event counts before the quiet
    // window, then verify after settle with zero input that NO `EVENT role` arrived on any
    // handle and every live client's last-told role matches its effective role.
    let roles_before_idle: Vec<HashMap<u32, (usize, String, bool)>> =
        viewers.iter().map(|v| v.role_snapshot()).collect();
    let wall_before_idle = wall_viewer.as_ref().map(|w| w.all_panels());

    let idle_window = Duration::from_secs(cfg.idle_window_secs);
    let idle_connected = measure_idle_window(
        "Connected Quiet (viewers open, PTYs idle)",
        &cluster.tracked_procs(&extra_procs),
        idle_window,
        &cancel,
    );

    let mut idle_role_handles_checked = 0usize;
    let mut idle_spurious_role_events = 0u64;
    let mut idle_role_mismatches = 0u64;
    for s in &subs {
        let key = (s.term.host.clone(), s.term.ns.clone(), s.term.id.clone());
        if offline_exit_set.contains(&key) {
            continue;
        }
        let after = viewers[s.viewer_idx].role_snapshot();
        if let (Some(&(cnt0, _, _)), Some((cnt1, role1, is_live))) = (
            roles_before_idle[s.viewer_idx].get(&s.handle),
            after.get(&s.handle),
        ) && *is_live
        {
            idle_role_handles_checked += 1;
            if *cnt1 > cnt0 {
                let diff = (*cnt1 - cnt0) as u64;
                idle_spurious_role_events += diff;
                failures.push(format!(
                    "idle-role invariant: handle {} ({}) received {diff} spurious EVENT role during quiet window",
                    s.handle, s.term.mux_id
                ));
            }
            if role1 != &s.role {
                idle_role_mismatches += 1;
                failures.push(format!(
                    "idle-role invariant: handle {} ({}) last-told role={role1:?} != effective {:?}",
                    s.handle, s.term.mux_id, s.role
                ));
            }
        }
    }
    if let (Some(wv), Some(before_map)) = (&wall_viewer, &wall_before_idle) {
        let after_map = wv.all_panels();
        for wt in &wall_targets {
            let wid = wt.canonical_id();
            if let (Some(p0), Some(p1)) = (before_map.get(&wid), after_map.get(&wid))
                && p1.state == "live"
            {
                idle_role_handles_checked += 1;
                if p1.role_events > p0.role_events {
                    let diff = p1.role_events - p0.role_events;
                    idle_spurious_role_events += diff;
                    failures.push(format!(
                        "idle-role invariant: wall panel {wid} received {diff} spurious role events during quiet window"
                    ));
                }
                if !p1.role.is_empty() && p1.role != "attach" {
                    idle_role_mismatches += 1;
                    failures.push(format!(
                        "idle-role invariant: wall panel {wid} role={:?} != effective \"attach\"",
                        p1.role
                    ));
                }
            }
        }
    }

    // Aggregate viewer metrics before dropping viewers.
    let mut frames_checked = 0u64;
    let mut repaints_checked = 0u64;
    let mut markers_checked = 0u64;
    let mut torn_frames = 0u64;
    let mut events_checked = 0u64;
    let mut order_violations = 0u64;
    let mut owner_seq_checked = 0u64;
    let mut owner_before_size_checked = 0u64;
    let mut owner_before_size_violations = 0u64;
    for v in &viewers {
        let m = v.collect_metrics();
        frames_checked += m.frames_checked;
        repaints_checked += m.repaints_checked;
        markers_checked += m.markers_checked;
        torn_frames += m.torn_frames;
        events_checked += m.events_checked;
        order_violations += m.order_violations;
        owner_seq_checked += m.owner_seq_checked;
        owner_before_size_checked += m.owner_before_size_checked;
        owner_before_size_violations += m.owner_before_size_violations;
        if let Some(err) = m.first_error
            && (m.torn_frames > 0 || m.order_violations > 0)
        {
            failures.push(format!("viewer {}: {err}", v.name));
        }
    }
    let wall_vt_errors = wall_viewer
        .as_ref()
        .map_or(0, WallViewerClient::total_vt_errors);
    if wall_vt_errors > 0 {
        failures.push(format!(
            "wall-viewer reported {wall_vt_errors} VT/marker errors"
        ));
    }
    repaints_checked += wall_viewer
        .as_ref()
        .map_or(0, WallViewerClient::total_repaints);
    if owner_before_size_violations > 0 {
        failures.push(format!(
            "EVENT owner did not precede EVENT size on {owner_before_size_violations} resizes"
        ));
    }

    // Aggregate PTY worker verify logs (input dedupe/ordering & mouse_grab balance).
    let mut input_batches_received = 0u64;
    let mut duplicate_input_batches = 0u64;
    let mut out_of_order_input_batches = 0u64;
    let mut mouse_presses = 0u64;
    let mut mouse_releases = 0u64;
    let mut stuck_mouse_grabs = 0u64;
    for h in &cluster.hosts {
        for t in &h.terminals {
            if !t.verify_log.exists() {
                continue;
            }
            if t.is_mouse {
                let rep = read_mouse_report(&t.verify_log)?;
                mouse_presses += rep.presses;
                mouse_releases += rep.releases;
                if !rep.held_buttons.is_empty() {
                    stuck_mouse_grabs += rep.held_buttons.len() as u64;
                    failures.push(format!(
                        "stuck mouse_grab on {}: held={:?} (presses={}, releases={})",
                        t.mux_id, rep.held_buttons, rep.presses, rep.releases
                    ));
                }
            } else {
                let rep = read_steady_report(&t.verify_log)?;
                input_batches_received += rep.batches_received;
                duplicate_input_batches += rep.duplicate_batches;
                out_of_order_input_batches += rep.out_of_order_batches;
                if let Some(anom) = rep.first_anomaly {
                    failures.push(format!("input anomaly on {}: {anom}", t.mux_id));
                }
            }
        }
    }

    // Close all viewers & wall viewer cleanly!
    if let Some(mut wv) = wall_viewer.take() {
        wv.shutdown();
    }
    drop(subs);
    for v in viewers {
        drop(v);
    }

    // Wait event-driven until ALL remote `rmuxai-screen/*` & `rmuxai-input/*` subscribers
    // vanish from every scratch `g3d-termd`!
    let mut leaked_remote_subscribers = cluster.wait_all_remote_subscribers_reaped(WAIT)?;
    if leaked_remote_subscribers > 0 {
        failures.push(format!(
            "{leaked_remote_subscribers} remote screen/input subscribers leaked after close"
        ));
    }

    // Cap re-probe leak proof (zero product hooks): open `cap_slots` fresh subscriptions
    // to `leaf-1/ld-wall/w0` (hitting MAX_SCREEN_STREAMS=48 on spec!) and close cleanly.
    let cap_slots = streams_per_serving_host.clamp(8, agent_bus::MAX_SCREEN_STREAMS);
    let mut cap_reprobe_ok = run_cap_reprobe(&cluster, cap_slots, &mut failures)?;

    // Record Cycle 1 `after_close` snapshot.
    let mut cycle_after_close = Vec::with_capacity(cfg.cycles);
    cycle_after_close.push(take_snapshot(
        "after_close_cycle_1",
        &cluster.tracked_procs(&[]),
    ));

    // Additional open -> load -> upgrade -> close cycles (`--cycles N`) to separate
    // one-time FD initialization steps (snapshot memfds, upgrade) from per-cycle leaks.
    for cycle_idx in 2..=cfg.cycles {
        eprintln!(
            "[load] cycle {cycle_idx}/{}: open matrix -> load -> upgrade -> close",
            cfg.cycles
        );
        // Discover currently surviving terminals across all serving hosts.
        let mut cyc_viewers: Vec<Arc<MuxViewer>> = Vec::new();
        let mut cyc_host_viewers: HashMap<String, Vec<usize>> = HashMap::new();
        for h_name in &host_names {
            let mux_sock = cluster.host(h_name).bus.mux_sock.clone();
            let v = Arc::new(MuxViewer::connect(
                &format!("v-c{cycle_idx}-{h_name}-0"),
                h_name,
                &mux_sock,
            )?);
            let idx = cyc_viewers.len();
            cyc_viewers.push(v);
            cyc_host_viewers
                .entry(h_name.clone())
                .or_default()
                .push(idx);
        }
        for k in 0..extra_on_hub {
            let mux_sock = cluster.host("hub").bus.mux_sock.clone();
            let v = Arc::new(MuxViewer::connect(
                &format!("v-c{cycle_idx}-hub-extra-{}", k + 1),
                "hub",
                &mux_sock,
            )?);
            let idx = cyc_viewers.len();
            cyc_viewers.push(v);
            cyc_host_viewers.entry("hub".into()).or_default().push(idx);
        }
        let mut cyc_subs: Vec<SubEntry> = Vec::new();
        for srv in &serving_hosts {
            let live_ag: HashSet<String> = cluster
                .host(srv)
                .termd_ag
                .status()?
                .terminals
                .into_iter()
                .map(|t| t.id)
                .collect();
            let live_wall: HashSet<String> = cluster
                .host(srv)
                .termd_wall
                .status()?
                .terminals
                .into_iter()
                .map(|t| t.id)
                .collect();
            let terms: Vec<TermSpec> = cluster
                .host(srv)
                .terminals
                .iter()
                .filter(|t| {
                    if t.ns == NS_AGENTS {
                        live_ag.contains(&t.id)
                    } else {
                        live_wall.contains(&t.id)
                    }
                })
                .cloned()
                .collect();
            let mut chosen: Vec<usize> = Vec::new();
            for other in &host_names {
                if other == srv {
                    continue;
                }
                if let Some(idxs) = cyc_host_viewers.get(other) {
                    for &idx in idxs {
                        if chosen.len() < cfg.viewers_per_serving_host {
                            chosen.push(idx);
                        }
                    }
                }
            }
            for &v_idx in &chosen {
                let v = Arc::clone(&cyc_viewers[v_idx]);
                for term in &terms {
                    let (handle, _) = v.subscribe(&term.mux_id, "attach")?;
                    cyc_subs.push(SubEntry {
                        viewer_idx: v_idx,
                        viewer_host: v.viewer_host.clone(),
                        handle,
                        role: "attach".into(),
                        term: term.clone(),
                    });
                }
            }
        }

        // Send a short tagged input burst + ownership take/release + live upgrade on leaf-1/ld-wall.
        if let Some(s) = cyc_subs
            .iter()
            .find(|s| s.term.host == "leaf-1" && s.term.ns == NS_WALL && s.term.id == "w0")
        {
            let v = &cyc_viewers[s.viewer_idx];
            let tag = format!("c{cycle_idx}");
            v.send_input(s.handle, format!("IN:{tag}:1:cyc\n").as_bytes())?;
            v.wait_output_contains(s.handle, &format!("ACK|{tag}|1"), WAIT)?;
            let _ = v.take(s.handle, Some(96), Some(28), false, true, None, false)?;
            let _ = v.release(s.handle, None)?;
        }
        // Run another live upgrade on `leaf-1/ld-wall` to verify holder FDs do NOT grow per upgrade!
        {
            let gen_want = cluster.host("leaf-1").termd_wall.generation + 1;
            let mut up = cluster.host("leaf-1").termd_wall.dial("load-cyc-up")?;
            let _: serde_json::Value = up.request(Op::Upgrade(Upgrade {
                binary: None,
                holder: None,
            }))?;
            drop(up);
            let _ = cluster
                .host("leaf-1")
                .termd_wall
                .wait_for_generation(gen_want, WAIT)?;
            cluster.host_mut("leaf-1").termd_wall.refresh_pids()?;
            sampler.update_procs(cluster.tracked_procs(&[]));
            for s in cyc_subs
                .iter()
                .filter(|s| s.term.host == "leaf-1" && s.term.ns == NS_WALL)
            {
                cyc_viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |h| {
                    if let LinkPhase::Live { generation, .. } = h.link
                        && generation >= gen_want
                        && h.first_repaint_after_live.is_some()
                    {
                        Some(())
                    } else {
                        None
                    }
                })?;
            }
        }

        for v in &cyc_viewers {
            let m = v.collect_metrics();
            frames_checked += m.frames_checked;
            repaints_checked += m.repaints_checked;
            markers_checked += m.markers_checked;
            torn_frames += m.torn_frames;
            events_checked += m.events_checked;
            order_violations += m.order_violations;
            if let Some(err) = m.first_error
                && (m.torn_frames > 0 || m.order_violations > 0)
            {
                failures.push(format!("cycle {cycle_idx} viewer {}: {err}", v.name));
            }
        }
        drop(cyc_subs);
        drop(cyc_viewers);
        let rem = cluster.wait_all_remote_subscribers_reaped(WAIT)?;
        leaked_remote_subscribers += rem;
        if rem > 0 {
            failures.push(format!("cycle {cycle_idx} left {rem} leaked subscribers"));
        }
        cap_reprobe_ok = cap_reprobe_ok && run_cap_reprobe(&cluster, cap_slots, &mut failures)?;
        cycle_after_close.push(take_snapshot(
            &format!("after_close_cycle_{cycle_idx}"),
            &cluster.tracked_procs(&[]),
        ));
    }

    // Final verify: zero terminals left in a transient-owned state across the whole cluster.
    for h in &cluster.hosts {
        for termd in [&h.termd_ag, &h.termd_wall] {
            let st = termd.status()?;
            for t in &st.terminals {
                if t.owner.as_ref().is_some_and(|o| o.transient) {
                    leaked_transient_sizes += 1;
                    failures.push(format!(
                        "terminal {}/{}/{} still has transient owner after close: {:?}",
                        h.name, termd.ns, t.id, t.owner
                    ));
                }
            }
        }
    }

    let snap_peak = sampler.peaks();
    drop(sampler);
    let snap_after_close = cycle_after_close
        .last()
        .cloned()
        .unwrap_or_else(|| take_snapshot("after_close", &cluster.tracked_procs(&[])));
    let idle_after_close = measure_idle_window(
        "Post-Close Idle (all viewers closed)",
        &cluster.tracked_procs(&[]),
        idle_window,
        &cancel,
    );

    // Check zero-defect gates for final verdict.
    let passed = failures.is_empty()
        && torn_frames == 0
        && wall_vt_errors == 0
        && order_violations == 0
        && owner_before_size_violations == 0
        && role_push_violations == 0
        && idle_spurious_role_events == 0
        && idle_role_mismatches == 0
        && coalesced_repaint_busy_errors == 0
        && direct_sync.misordered == 0
        && duplicate_input_batches == 0
        && out_of_order_input_batches == 0
        && bus_dedupe_verified
        && leaked_transient_sizes == 0
        && stuck_mouse_grabs == 0
        && leaked_remote_subscribers == 0
        && cap_reprobe_ok
        && single_host_isolation_interruptions == 0
        && upgrade_intervening_reconnecting == 0
        && upgrade_lease_invalidated
        && offline_upgrade_lease_not_recalled
        && same_gen_storm_lease_recalled;

    let (git_sha, git_branch, git_dirty) = read_git_provenance();
    let (nofile_soft, nofile_hard) = read_nofile_limits();
    let termd_version = cfg
        .termd_version
        .unwrap_or_else(|| read_binary_version(&cfg.g3d_termd_bin));

    let report = LoadReport {
        timestamp_utc: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        command: cfg.command_line,
        git_sha,
        git_branch,
        git_dirty,
        os_info: format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH),
        cpu_count: std::thread::available_parallelism().map_or(1, |n| n.get()),
        nofile_soft,
        nofile_hard,
        agent_bin: cfg.agent_bin.display().to_string(),
        busd_bin: cfg.busd_bin.display().to_string(),
        g3d_bin: cfg.g3d_bin.display().to_string(),
        g3d_termd_bin: cfg.g3d_termd_bin.display().to_string(),
        termd_version,
        wall_viewer_version: cfg.wall_viewer_version,
        scope_note: "Single-host (scratch hosts on one machine)".into(),
        preset: cfg.preset,
        leaves: cfg.leaves,
        total_hosts: 1 + cfg.leaves,
        total_terminals,
        streams_per_serving_host,
        cycles: cfg.cycles,
        storm_mode: cfg.storm_mode,
        wall_viewer_mode,
        wall_panels_checked: wall_targets.len(),
        passed,
        failures,
        reconnect_alive_to_live: LatencyStats::from_durations(&recon_alive_to_live),
        reconnect_alive_to_repaint: LatencyStats::from_durations(&recon_alive_to_repaint),
        reconnect_restore_to_repaint: LatencyStats::from_durations(&recon_restore_to_repaint),
        reconnect_alive_to_ended_exact: LatencyStats::from_durations(&recon_alive_to_ended_exact),
        reconnect_alive_to_ended_approx: LatencyStats::from_durations(&recon_alive_to_ended_approx),
        reconnect_restore_to_ended: LatencyStats::from_durations(&recon_restore_to_ended),
        wall_reconnect_to_repaint: LatencyStats::from_durations(&wall_recon_to_repaint),
        single_host_isolation_interruptions,
        half_open_wake_probe_ms,
        upgrade_brain_ready_ms,
        upgrade_to_live_gen: LatencyStats::from_durations(&upgrade_to_live_samples),
        upgrade_to_repaint: LatencyStats::from_durations(&upgrade_to_repaint_samples),
        wall_upgrade_to_repaint: LatencyStats::from_durations(&wall_upgrade_to_repaint_samples),
        upgrade_intervening_reconnecting,
        upgrade_lease_invalidated,
        offline_upgrade_lease_not_recalled,
        same_gen_storm_lease_recalled,
        frames_checked,
        repaints_checked,
        markers_checked,
        torn_frames,
        wall_vt_errors,
        events_checked,
        order_violations,
        owner_seq_checked,
        owner_before_size_checked,
        owner_before_size_violations,
        role_push_checked,
        role_push_violations,
        idle_role_handles_checked,
        idle_spurious_role_events,
        idle_role_mismatches,
        coalesced_repaints_checked,
        coalesced_repaint_busy_errors,
        direct_syncs_checked: direct_sync.syncs_checked,
        direct_sync_misordered: direct_sync.misordered,
        input_batches_received,
        duplicate_input_batches,
        out_of_order_input_batches,
        bus_dedupe_verified,
        transient_sigkill_cycles,
        leaked_transient_sizes,
        mouse_presses,
        mouse_releases,
        stuck_mouse_grabs,
        leaked_remote_subscribers,
        cap_reprobe_slots_verified: cap_slots,
        cap_reprobe_ok,
        snap_before,
        snap_loaded,
        snap_during_storm,
        snap_peak,
        snap_after_storm,
        snap_after_close,
        cycle_after_close,
        idle_connected,
        idle_after_close,
    };

    if let Some(ref p) = cfg.report_path {
        report.write_markdown(p)?;
        eprintln!("[load] wrote markdown report to {}", p.display());
    }
    if let Some(ref p) = cfg.json_report_path {
        report.write_json(p)?;
        eprintln!("[load] wrote json report to {}", p.display());
    }

    drop(cluster);
    Ok(report)
}

fn count_remote_subs_on_term(st: &g3d_wire::Status, term_id: &str) -> (usize, usize) {
    let mut screen = 0usize;
    let mut input = 0usize;
    if let Some(t) = st.terminals.iter().find(|t| t.id == term_id) {
        for s in &t.subscribers {
            if s.client.starts_with("rmuxai-screen/") {
                screen += 1;
            } else if s.client.starts_with("rmuxai-input/") {
                input += 1;
            }
        }
    }
    (screen, input)
}

fn count_remote_subs_total(st: &g3d_wire::Status) -> (usize, usize) {
    let mut screen = 0usize;
    let mut input = 0usize;
    for t in &st.terminals {
        for s in &t.subscribers {
            if s.client.starts_with("rmuxai-screen/") {
                screen += 1;
            } else if s.client.starts_with("rmuxai-input/") {
                input += 1;
            }
        }
    }
    (screen, input)
}

/// Temporarily frees one non-critical `leaf-1` handle when the matrix sits right at
/// `MAX_SCREEN_STREAMS` / `MAX_INPUT_SESSIONS` (48), waits event-driven via `status_follow`
/// for `leaf-1` to reap it, runs `f()`, waits for any ephemeral handles opened by `f()` on
/// `leaf-1/ld-wall` to be reaped, and re-subscribes the borrowed handle.
fn with_borrowed_leaf1_slot<T>(
    cluster: &ScratchCluster,
    viewers: &[Arc<MuxViewer>],
    subs: &mut [SubEntry],
    need_borrow: bool,
    f: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    if !need_borrow {
        return f();
    }
    let is_spare = |s: &SubEntry| {
        s.term.host == "leaf-1"
            && !(s.term.ns == NS_WALL
                && (s.term.id == "w0" || s.term.id == "w1" || s.term.id == "m0"))
            && !(s.term.ns == NS_AGENTS && s.term.id == "agent-ag0")
    };
    let idx = subs
        .iter()
        .position(|s| is_spare(s) && s.role == "attach")
        .or_else(|| subs.iter().position(is_spare))
        .ok_or_else(|| anyhow::anyhow!("no spare leaf-1 handle available to borrow a slot"))?;

    let borrowed = subs[idx].clone();
    let leaf1 = cluster.host("leaf-1");
    let borrow_termd = if borrowed.term.ns == NS_AGENTS {
        &leaf1.termd_ag
    } else {
        &leaf1.termd_wall
    };
    let (sc_before, in_before) =
        count_remote_subs_on_term(&borrow_termd.status()?, &borrowed.term.id);
    let mut borrow_follow = borrow_termd.dial("load-borrow-follow")?;
    let _: StatusFollowReply = borrow_follow.request(Op::StatusFollow(StatusFollow {
        interval_ms: Some(1),
    }))?;

    let rep = viewers[borrowed.viewer_idx].unsubscribe(borrowed.handle)?;
    if rep["ok"] != true {
        bail!(
            "failed to unsubscribe borrowed slot {}: {rep}",
            borrowed.term.mux_id
        );
    }
    let need_input_drop = borrowed.role == "attach" && in_before > 0;
    wait_status_condition(&mut borrow_follow, WAIT, |st| {
        let (sc, inp) = count_remote_subs_on_term(st, &borrowed.term.id);
        sc < sc_before && (!need_input_drop || inp < in_before)
    })?;
    drop(borrow_follow);

    let (wall_sc_before, wall_in_before) = count_remote_subs_total(&leaf1.termd_wall.status()?);
    let res = f();

    if res.is_ok() {
        let mut wall_follow = leaf1.termd_wall.dial("load-borrow-reap")?;
        let _: StatusFollowReply = wall_follow.request(Op::StatusFollow(StatusFollow {
            interval_ms: Some(1),
        }))?;
        wait_status_condition(&mut wall_follow, WAIT, |st| {
            let (sc, inp) = count_remote_subs_total(st);
            sc <= wall_sc_before && inp <= wall_in_before
        })?;
        drop(wall_follow);

        let (new_handle, _) =
            viewers[borrowed.viewer_idx].subscribe(&borrowed.term.mux_id, &borrowed.role)?;
        subs[idx].handle = new_handle;
    }
    res
}

/// Cap re-probe leak proof (zero product hooks): opens `cap_slots` fresh `attach` subscriptions
/// to `leaf-1/ld-wall/w0` (testing both `MAX_SCREEN_STREAMS` and `MAX_INPUT_SESSIONS` up to 48)
/// and verifies every slot closes and is reaped cleanly.
fn run_cap_reprobe(
    cluster: &ScratchCluster,
    cap_slots: usize,
    failures: &mut Vec<String>,
) -> anyhow::Result<bool> {
    let hub_mux = cluster.host("hub").bus.mux_sock.clone();
    let v_probe = MuxViewer::connect("v-cap-reprobe", "hub", &hub_mux)?;
    let mut probe_handles = Vec::with_capacity(cap_slots);
    let mut ok = true;
    for i in 0..cap_slots {
        match v_probe.subscribe("leaf-1/ld-wall/w0", "attach") {
            Ok((h, _)) => probe_handles.push(h),
            Err(e) => {
                ok = false;
                failures.push(format!(
                    "cap re-probe failed at slot {}/{cap_slots}: {e}",
                    i + 1
                ));
                break;
            }
        }
    }
    drop(probe_handles);
    drop(v_probe);
    let rem_after_probe = cluster.wait_all_remote_subscribers_reaped(WAIT)?;
    if rem_after_probe > 0 {
        ok = false;
        failures.push(format!(
            "cap re-probe left {rem_after_probe} remote subscribers after close"
        ));
    }
    Ok(ok)
}

fn read_binary_version(bin: &Path) -> String {
    Command::new(bin)
        .arg("--version")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

pub(crate) fn read_git_provenance() -> (String, String, bool) {
    let run_git = |args: &[&str]| -> String {
        Command::new("git")
            .args(args)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_else(|| "unknown".into())
    };
    let sha = run_git(&["rev-parse", "--short", "HEAD"]);
    let branch = run_git(&["rev-parse", "--abbrev-ref", "HEAD"]);
    let dirty = !run_git(&["status", "--porcelain"]).is_empty();
    (sha, branch, dirty)
}

pub(crate) fn read_nofile_limits() -> (u64, u64) {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: valid rlimit pointer passed to POSIX getrlimit.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } == 0 {
        (lim.rlim_cur, lim.rlim_max)
    } else {
        (0, 0)
    }
}

/// Resolves an executable from an explicit path, `CARGO_TARGET_DIR/debug`, or `PATH`.
pub fn resolve_binary(
    explicit: Option<&Path>,
    name: &str,
    sibling_to: Option<&Path>,
) -> anyhow::Result<PathBuf> {
    if let Some(p) = explicit {
        if p.is_file() {
            return Ok(p.to_path_buf());
        }
        bail!("explicit binary {name} not found at {}", p.display());
    }
    if let Some(sib) = sibling_to
        && let Some(dir) = sib.parent()
    {
        let cand = dir.join(name);
        if cand.is_file() {
            return Ok(cand);
        }
    }
    if let Some(path_env) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_env) {
            let cand = dir.join(name);
            if cand.is_file() {
                return Ok(cand);
            }
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        let cand = PathBuf::from(home).join(".local/bin").join(name);
        if cand.is_file() {
            return Ok(cand);
        }
    }
    bail!("could not locate binary {name:?}; pass --{name}-bin or put it on PATH")
}
