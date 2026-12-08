//! Stage 4 cross-host load test and wake-storm orchestrator (`--xhost-hub` / `--xhost-leaf`).
//!
//! Runs strictly on scratch daemons, scratch `g3d-termd` namespaces (`ld-ag`, `ld-wall`),
//! scratch mTLS identities, and a non-live LAN port behind [`BounceProxy`] with a separate
//! token-authenticated out-of-band control channel. Both hosts run the exact same symmetric
//! [`SideRuntime`] so viewers, upgrades, storms, resource snapshots, and idle wake-ups are
//! measured cleanly in both directions (`hub -> peer` and `peer -> hub`).

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use agent_bus::{PeerBundle, ProbeRequest, init_identity, load_identity, load_peers, trust_peer};
use agent_store::{Agent, Store};
use anyhow::{Context as _, bail};
use g3d_wire::{Create, IfExists, Op, StatusFollow, StatusFollowReply, Upgrade};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::metrics::{
    ClusterSnapshot, IdleWindowReport, LatencyStats, PeakSampler, ProcRole, TrackedProc,
    measure_idle_window, take_snapshot,
};
use crate::proxy::{BounceProxy, IpAllowList};
use crate::pty_worker;
use crate::topology::{
    AliveTracker, BusRunHost, MAX_SOCKET_PATH, NS_AGENTS, NS_WALL, ScratchTermd, TermSpec,
    wait_status_condition,
};
use crate::viewer::{MuxViewer, PtyAttachViewer, run_direct_sync_barrier_check};
use crate::vt::LinkPhase;
use crate::wall_viewer::WallViewerClient;

const WAIT: Duration = Duration::from_secs(30);
const SIGSTOP_WAIT: Duration = Duration::from_secs(35);
const PMSET_WAIT: Duration = Duration::from_secs(180);
const CTRL_IO_TIMEOUT: Duration = Duration::from_secs(120);

/// Global signal flag set by SIGINT/SIGTERM handlers in `--xhost-leaf` / `--xhost-hub`.
static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_shutdown_signal(_sig: libc::c_int) {
    SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
}

fn install_signal_handlers() {
    SHUTDOWN_REQUESTED.store(false, Ordering::SeqCst);
    // SAFETY: async-signal-safe handler writing only an AtomicBool.
    unsafe {
        libc::signal(
            libc::SIGINT,
            handle_shutdown_signal as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGTERM,
            handle_shutdown_signal as *const () as libc::sighandler_t,
        );
    }
}

/// Constant-time byte-slice comparison for control channel token validation.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Generates a 256-bit (64 hex chars) cryptographic random token from `/dev/urandom`.
fn generate_random_token() -> anyhow::Result<String> {
    let mut f = std::fs::File::open("/dev/urandom").context("opening /dev/urandom")?;
    let mut bytes = [0u8; 32];
    f.read_exact(&mut bytes)
        .context("reading 32 random bytes")?;
    let mut hex = String::with_capacity(64);
    for b in bytes {
        let _ = write!(hex, "{b:02x}");
    }
    Ok(hex)
}

fn host_dir_for(scratch_root: &Path, is_hub: bool) -> PathBuf {
    if is_hub {
        scratch_root.join("h0")
    } else {
        scratch_root.to_path_buf()
    }
}

/// Initializes a scratch host identity (`--xhost-hub-init` / `--xhost-leaf-init`),
/// writes `<dir>/cfg.json`, exports the public bundle JSON, and optionally writes a fresh
/// control token (for hub init).
pub fn init_scratch_host(
    scratch_root: &Path,
    is_hub: bool,
    host_name: &str,
    proxy_url: Option<&str>,
    export_pub: &Path,
    token_out: Option<&Path>,
) -> anyhow::Result<()> {
    let dir = host_dir_for(scratch_root, is_hub);
    let bus_dir = dir.join("bus");
    let termd_dir = dir.join("t");
    let home_dir = dir.join("h");
    let logs_dir = dir.join("logs");
    let state_dir = dir.join("state");
    let verify_dir = scratch_root.join("v");

    for d in [
        scratch_root,
        &dir,
        &bus_dir,
        &termd_dir,
        &home_dir,
        &logs_dir,
        &state_dir,
        &verify_dir,
    ] {
        std::fs::create_dir_all(d)?;
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700))?;
    }

    for sock in [
        bus_dir.join("bus.sock"),
        bus_dir.join("mux.sock"),
        termd_dir.join(format!("termd-{NS_AGENTS}.sock")),
        termd_dir.join(format!("termd-{NS_WALL}.sock")),
    ] {
        let len = sock.as_os_str().len();
        if len > MAX_SOCKET_PATH {
            bail!(
                "scratch socket path {} is {len} bytes (> {MAX_SOCKET_PATH}-byte sun_path limit)",
                sock.display()
            );
        }
    }

    let db_path = dir.join("agents.db");
    let cfg_path = dir.join("cfg.json");
    let cfg_json = json!({
        "backend": "shell",
        "database_path": db_path.to_string_lossy(),
        "log_dir": logs_dir.to_string_lossy(),
        "state_dir": state_dir.to_string_lossy(),
        "host": host_name,
        "termd_namespace": NS_AGENTS,
        "session_prefix": "agent-",
    });
    std::fs::write(&cfg_path, serde_json::to_string_pretty(&cfg_json)?)?;

    let id = init_identity(&bus_dir, host_name)
        .with_context(|| format!("initializing scratch identity {host_name:?}"))?;
    let bundle = id.public_bundle(proxy_url.unwrap_or(""));
    if let Some(parent) = export_pub.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(export_pub, serde_json::to_string_pretty(&bundle)?)?;
    println!(
        "initialized scratch {} identity {:?} in {} (cert_sha={})",
        if is_hub { "hub" } else { "leaf" },
        host_name,
        bus_dir.display(),
        id.cert_sha
    );
    println!("exported public bundle to {}", export_pub.display());

    if let Some(tok_path) = token_out {
        let token = generate_random_token()?;
        if let Some(parent) = tok_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(tok_path, format!("{token}\n"))?;
        std::fs::set_permissions(tok_path, std::fs::Permissions::from_mode(0o600))?;
        println!("wrote 256-bit control token to {}", tok_path.display());
    }
    Ok(())
}

/// Trusts one scratch peer bundle (`--xhost-hub-trust` / `--xhost-leaf-trust`).
pub fn trust_scratch_peer(
    scratch_root: &Path,
    is_hub: bool,
    peer_pub: &Path,
) -> anyhow::Result<()> {
    let dir = host_dir_for(scratch_root, is_hub);
    let bus_dir = dir.join("bus");
    let raw = std::fs::read_to_string(peer_pub)
        .with_context(|| format!("reading peer public bundle {}", peer_pub.display()))?;
    let bundle: PeerBundle = serde_json::from_str(&raw)
        .with_context(|| format!("parsing peer public bundle {}", peer_pub.display()))?;
    bundle.validate()?;
    let peer_host = bundle.host.clone();
    let peer_url = bundle.url.clone();
    trust_peer(&bus_dir, bundle).with_context(|| {
        format!(
            "trusting scratch peer {peer_host:?} in {}",
            bus_dir.display()
        )
    })?;
    println!(
        "trusted scratch peer {:?} (url={:?}) in {}",
        peer_host,
        peer_url,
        bus_dir.display()
    );
    Ok(())
}

/// Host provenance metadata exchanged between hub and leaf.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HostMeta {
    pub host: String,
    pub os_info: String,
    pub cpu_count: usize,
    pub nofile_soft: u64,
    pub nofile_hard: u64,
    pub agent_version: String,
    pub termd_version: String,
    pub termd_bin: String,
    pub wall_viewer_mode: String,
    pub wall_viewer_version: Option<String>,
    pub git_sha: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SteadyCheckResult {
    pub frames_checked: u64,
    pub repaints_checked: u64,
    pub markers_checked: u64,
    pub torn_frames: u64,
    pub wall_vt_errors: u64,
    pub events_checked: u64,
    pub order_violations: u64,
    pub owner_seq_checked: u64,
    pub owner_before_size_checked: u64,
    pub owner_before_size_violations: u64,
    pub role_push_checked: u64,
    pub role_push_violations: u64,
    pub coalesced_repaints_checked: u64,
    pub coalesced_repaint_busy_errors: u64,
    pub direct_syncs_checked: u64,
    pub direct_sync_misordered: u64,
    pub mouse_presses: u64,
    pub mouse_releases: u64,
    pub stuck_mouse_grabs: u64,
    pub cli_attach_ok: bool,
    pub wall_panels_checked: usize,
    pub failures: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UpgradeObserveResult {
    pub brain_ready_ag_ms: Option<f64>,
    pub brain_ready_wall_ms: Option<f64>,
    pub to_live_gen: LatencyStats,
    pub to_repaint: LatencyStats,
    pub wall_to_repaint: LatencyStats,
    pub intervening_reconnecting: u64,
    pub lease_invalidated: bool,
    pub failures: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StormObserveResult {
    pub alive_to_live: LatencyStats,
    pub alive_to_repaint: LatencyStats,
    pub restore_to_repaint: LatencyStats,
    pub alive_to_ended_exact: LatencyStats,
    pub alive_to_ended_approx: LatencyStats,
    pub wall_to_repaint: LatencyStats,
    pub half_open_wake_probe_ms: Option<f64>,
    pub same_gen_lease_recalled: Option<bool>,
    pub offline_upgrade_lease_not_recalled: Option<bool>,
    pub mouse_cleared_after_storm: bool,
    pub failures: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct IdleCheckResult {
    pub report: IdleWindowReport,
    pub idle_role_handles_checked: usize,
    pub idle_spurious_role_events: u64,
    pub idle_role_mismatches: u64,
    pub failures: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct WakeLogReport {
    pub found_wake_or_network: bool,
    pub matching_lines: Vec<String>,
}

/// Complete bidirectional Stage 4 cross-host report.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CrossHostReport {
    pub timestamp_utc: String,
    pub command: String,
    pub storm_mode: String,
    pub proxy_bind: String,
    pub ctrl_bind: String,
    pub terminals_per_host: usize,
    pub viewers_per_host: usize,
    pub cycles: usize,
    pub hub_meta: HostMeta,
    pub peer_meta: HostMeta,
    pub passed: bool,
    pub failures: Vec<String>,

    // Per-direction steady invariants
    pub hub_to_peer_steady: SteadyCheckResult,
    pub peer_to_hub_steady: SteadyCheckResult,

    // Per-direction live `g3d upgrade`
    pub peer_upgrade_observed_by_hub: UpgradeObserveResult,
    pub hub_upgrade_observed_by_peer: UpgradeObserveResult,

    // Per-direction reconnect storm (primary wave: RST, SIGSTOP, or pmset)
    pub hub_to_peer_storm: StormObserveResult,
    pub peer_to_hub_storm: StormObserveResult,

    // Optional Wave B (half-open wake probe in `proxy` mode)
    pub hub_to_peer_half_open: Option<StormObserveResult>,
    pub peer_to_hub_half_open: Option<StormObserveResult>,
    pub pmset_wake_log: Option<WakeLogReport>,

    // Reap & cap re-probe
    pub hub_leaked_subscribers: usize,
    pub peer_leaked_subscribers: usize,
    pub hub_cap_reprobe_ok: bool,
    pub peer_cap_reprobe_ok: bool,

    // Hub host resources (Linux)
    pub hub_snap_before: ClusterSnapshot,
    pub hub_snap_loaded: ClusterSnapshot,
    pub hub_snap_after_storm: ClusterSnapshot,
    pub hub_snap_peak: ClusterSnapshot,
    pub hub_cycle_after_close: Vec<ClusterSnapshot>,
    pub hub_idle_connected: IdleCheckResult,
    pub hub_idle_after_close: IdleWindowReport,

    // Peer host resources (macOS)
    pub peer_snap_before: ClusterSnapshot,
    pub peer_snap_loaded: ClusterSnapshot,
    pub peer_snap_after_storm: ClusterSnapshot,
    pub peer_snap_peak: ClusterSnapshot,
    pub peer_cycle_after_close: Vec<ClusterSnapshot>,
    pub peer_idle_connected: IdleCheckResult,
    pub peer_idle_after_close: IdleWindowReport,
}

/// Subscription entry tracked by a [`SideRuntime`].
#[derive(Clone)]
struct SideSub {
    viewer_idx: usize,
    handle: u32,
    role: String,
    term: TermSpec,
}

struct UpgradeWatchPrep {
    peer_host: String,
    want_gen_wall: u64,
    pre_repaints: Vec<(usize, u32, u64)>,
    pre_wall_repaints: HashMap<String, u64>,
    started_at: Instant,
}

struct StormWatchPrep {
    peer_host: String,
    pre_alive_seq: u64,
    pre_repaints: Vec<(usize, u32, u64)>,
    pre_wall_repaints: HashMap<String, u64>,
    started_at: Instant,
}

struct SideStartConfig {
    scratch_root: PathBuf,
    is_hub: bool,
    host_name: String,
    terminals_per_host: usize,
    worker_interval_ms: u64,
    agent_bin: PathBuf,
    busd_bin: PathBuf,
    g3d_bin: PathBuf,
    g3d_termd_bin: PathBuf,
    termd_version: Option<String>,
    wall_viewer_cmd: Option<PathBuf>,
    wall_viewer_version: Option<String>,
    use_mock_wall: bool,
    listen: Option<String>,
}

/// Symmetric local host runtime shared by `--xhost-hub` and `--xhost-leaf`.
struct SideRuntime {
    host: String,
    bus_dir: PathBuf,
    termd_dir: PathBuf,
    home_dir: PathBuf,
    cfg_path: PathBuf,
    db_path: PathBuf,
    pids_path: PathBuf,
    agent_bin: PathBuf,
    g3d_bin: PathBuf,
    g3d_termd_bin: PathBuf,
    termd_version: String,
    wall_viewer_cmd: Option<PathBuf>,
    wall_viewer_version: Option<String>,
    use_mock_wall: bool,

    termd_ag: ScratchTermd,
    termd_wall: ScratchTermd,
    bus: BusRunHost,
    alive: AliveTracker,
    terminals: Vec<TermSpec>,
    sampler: PeakSampler,

    // Active outbound viewers watching the peer host.
    viewers: Vec<Arc<MuxViewer>>,
    subs: Vec<SideSub>,
    wall_viewer: Option<WallViewerClient>,
    wall_targets: Vec<TermSpec>,
    offline_killed_peer_terms: HashSet<(String, String, String)>,
    last_restore_at: Option<Instant>,
}

impl SideRuntime {
    fn start(cfg: SideStartConfig) -> anyhow::Result<Self> {
        let dir = host_dir_for(&cfg.scratch_root, cfg.is_hub);
        let bus_dir = dir.join("bus");
        let termd_dir = dir.join("t");
        let home_dir = dir.join("h");
        let cfg_path = dir.join("cfg.json");
        let db_path = dir.join("agents.db");
        let verify_dir = cfg.scratch_root.join("v");
        let pids_path = cfg.scratch_root.join("pids");

        // Ensure init & trust already happened in this scratch dir.
        let id = load_identity(&bus_dir, &cfg.host_name).with_context(|| {
            format!(
                "missing scratch identity in {} (run init first)",
                bus_dir.display()
            )
        })?;
        if id.host != cfg.host_name {
            bail!(
                "scratch identity host {:?} != requested --host-name {:?}",
                id.host,
                cfg.host_name
            );
        }
        let peers = load_peers(&bus_dir)?;
        if peers.is_empty() {
            bail!(
                "no trusted scratch peer in {} (run trust first)",
                bus_dir.display()
            );
        }

        std::fs::create_dir_all(&verify_dir)?;
        // Clean any stale SQLite DB from a previous run so agent rows match freshly spawned PTYs.
        for suffix in ["", "-wal", "-shm"] {
            let p = PathBuf::from(format!("{}{suffix}", db_path.display()));
            let _ = std::fs::remove_file(&p);
        }

        let termd_ag = ScratchTermd::start(&cfg.g3d_termd_bin, &termd_dir, NS_AGENTS, &home_dir)?;
        let termd_wall = ScratchTermd::start(&cfg.g3d_termd_bin, &termd_dir, NS_WALL, &home_dir)?;

        let self_bin = pty_worker::current_binary()?;
        let store = Store::open(&db_path)?;
        let n_ag = cfg.terminals_per_host / 2;
        let n_wall = cfg.terminals_per_host - n_ag;
        let n_mouse = if n_wall >= 4 {
            2
        } else if n_wall >= 2 {
            1
        } else {
            0
        };
        let base_idx = if cfg.is_hub { 0 } else { 100 };
        let mut next_idx = base_idx;
        let mut terminals = Vec::with_capacity(cfg.terminals_per_host);

        {
            let mut client = termd_ag.dial("xhost-create")?;
            for a in 0..n_ag {
                let ag_name = format!("ag{a}");
                let term_id = format!("agent-{ag_name}");
                let term_idx = next_idx;
                next_idx += 1;
                let verify_log =
                    verify_dir.join(format!("{}-{NS_AGENTS}-{term_id}.json", cfg.host_name));
                let argv = pty_worker::worker_argv(
                    &self_bin,
                    "steady",
                    term_idx,
                    &verify_log,
                    cfg.worker_interval_ms,
                );
                let _: g3d_wire::CreateReply = client.request(Op::Create(Create {
                    id: term_id.clone(),
                    argv: Some(argv),
                    cols: 120,
                    rows: 36,
                    cwd: Some(dir.to_string_lossy().into_owned()),
                    if_exists: Some(IfExists::Error),
                    ..Default::default()
                }))?;
                store.create_agent(&Agent {
                    name: ag_name.clone(),
                    session_name: term_id.clone(),
                    backend: "shell".into(),
                    cwd: dir.to_string_lossy().into_owned(),
                    ..Default::default()
                })?;
                terminals.push(TermSpec {
                    host: cfg.host_name.clone(),
                    ns: NS_AGENTS.into(),
                    id: term_id,
                    mux_id: format!("{ag_name}@{}", cfg.host_name),
                    agent_name: Some(ag_name),
                    is_mouse: false,
                    verify_log,
                });
            }
        }

        {
            let mut client = termd_wall.dial("xhost-create")?;
            for w in 0..n_wall {
                let is_mouse = w >= n_wall - n_mouse;
                let term_id = if is_mouse {
                    format!("m{}", w - (n_wall - n_mouse))
                } else {
                    format!("w{w}")
                };
                let term_idx = next_idx;
                next_idx += 1;
                let verify_log =
                    verify_dir.join(format!("{}-{NS_WALL}-{term_id}.json", cfg.host_name));
                let mode = if is_mouse { "mouse" } else { "steady" };
                let argv = pty_worker::worker_argv(
                    &self_bin,
                    mode,
                    term_idx,
                    &verify_log,
                    cfg.worker_interval_ms,
                );
                let _: g3d_wire::CreateReply = client.request(Op::Create(Create {
                    id: term_id.clone(),
                    argv: Some(argv),
                    cols: 120,
                    rows: 36,
                    cwd: Some(dir.to_string_lossy().into_owned()),
                    if_exists: Some(IfExists::Error),
                    ..Default::default()
                }))?;
                terminals.push(TermSpec {
                    host: cfg.host_name.clone(),
                    ns: NS_WALL.into(),
                    id: term_id.clone(),
                    mux_id: format!("{}/{NS_WALL}/{term_id}", cfg.host_name),
                    agent_name: None,
                    is_mouse,
                    verify_log,
                });
            }
        }

        let bus = BusRunHost::spawn(
            &cfg.host_name,
            &cfg.agent_bin,
            &cfg.busd_bin,
            &cfg.g3d_bin,
            &cfg.g3d_termd_bin,
            &cfg_path,
            &bus_dir,
            &termd_dir,
            &home_dir,
            cfg.listen.as_deref(),
        )?;
        let alive = AliveTracker::start(&bus_dir, &cfg.host_name)?;

        let termd_version = cfg
            .termd_version
            .unwrap_or_else(|| read_cmd_stdout(&cfg.g3d_termd_bin, &["--version"]));

        let initial_procs = vec![
            TrackedProc {
                role: ProcRole::TermdHolder,
                name: format!("{}/{NS_AGENTS}", cfg.host_name),
                pid: termd_ag.holder_pid,
            },
            TrackedProc {
                role: ProcRole::TermdBrain,
                name: format!("{}/{NS_AGENTS}", cfg.host_name),
                pid: termd_ag.brain_pid,
            },
            TrackedProc {
                role: ProcRole::TermdHolder,
                name: format!("{}/{NS_WALL}", cfg.host_name),
                pid: termd_wall.holder_pid,
            },
            TrackedProc {
                role: ProcRole::TermdBrain,
                name: format!("{}/{NS_WALL}", cfg.host_name),
                pid: termd_wall.brain_pid,
            },
            TrackedProc {
                role: ProcRole::AgentBusd,
                name: cfg.host_name.clone(),
                pid: bus.busd_pid,
            },
            TrackedProc {
                role: ProcRole::AgentBusRun,
                name: cfg.host_name.clone(),
                pid: bus.pid,
            },
        ];
        let sampler = PeakSampler::start(initial_procs, Duration::from_millis(150));

        let rt = Self {
            host: cfg.host_name,
            bus_dir,
            termd_dir,
            home_dir,
            cfg_path,
            db_path,
            pids_path,
            agent_bin: cfg.agent_bin,
            g3d_bin: cfg.g3d_bin,
            g3d_termd_bin: cfg.g3d_termd_bin,
            termd_version,
            wall_viewer_cmd: cfg.wall_viewer_cmd,
            wall_viewer_version: cfg.wall_viewer_version,
            use_mock_wall: cfg.use_mock_wall,
            termd_ag,
            termd_wall,
            bus,
            alive,
            terminals,
            sampler,
            viewers: Vec::new(),
            subs: Vec::new(),
            wall_viewer: None,
            wall_targets: Vec::new(),
            offline_killed_peer_terms: HashSet::new(),
            last_restore_at: None,
        };
        rt.write_pids_file();
        Ok(rt)
    }

    fn tracked_procs(&self) -> Vec<TrackedProc> {
        let mut out = vec![
            TrackedProc {
                role: ProcRole::TermdHolder,
                name: format!("{}/{NS_AGENTS}", self.host),
                pid: self.termd_ag.holder_pid,
            },
            TrackedProc {
                role: ProcRole::TermdBrain,
                name: format!("{}/{NS_AGENTS}", self.host),
                pid: self.termd_ag.brain_pid,
            },
            TrackedProc {
                role: ProcRole::TermdHolder,
                name: format!("{}/{NS_WALL}", self.host),
                pid: self.termd_wall.holder_pid,
            },
            TrackedProc {
                role: ProcRole::TermdBrain,
                name: format!("{}/{NS_WALL}", self.host),
                pid: self.termd_wall.brain_pid,
            },
            TrackedProc {
                role: ProcRole::AgentBusd,
                name: self.host.clone(),
                pid: self.bus.busd_pid,
            },
            TrackedProc {
                role: ProcRole::AgentBusRun,
                name: self.host.clone(),
                pid: self.bus.pid,
            },
        ];
        if let Some(ref wv) = self.wall_viewer {
            out.push(TrackedProc {
                role: ProcRole::WallViewer,
                name: wv.viewer_id.clone(),
                pid: wv.pid,
            });
        }
        out
    }

    fn refresh_tracking(&self) {
        self.sampler.update_procs(self.tracked_procs());
        self.write_pids_file();
    }

    fn write_pids_file(&self) {
        let mut lines = String::new();
        let _ = writeln!(lines, "{}", std::process::id());
        for p in self.tracked_procs() {
            let _ = writeln!(lines, "{}", p.pid);
        }
        let _ = std::fs::write(&self.pids_path, lines);
    }

    fn meta(&self) -> HostMeta {
        let (nofile_soft, nofile_hard) = read_nofile_limits();
        let wall_viewer_mode = if self.wall_viewer_cmd.is_some() {
            "external".to_string()
        } else if self.use_mock_wall {
            "mock".to_string()
        } else {
            "disabled".to_string()
        };
        let os_info = read_cmd_stdout(Path::new("uname"), &["-srm"]);
        HostMeta {
            host: self.host.clone(),
            os_info,
            cpu_count: std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1),
            nofile_soft,
            nofile_hard,
            agent_version: read_cmd_stdout(&self.agent_bin, &["--version"]),
            termd_version: self.termd_version.clone(),
            termd_bin: self.g3d_termd_bin.display().to_string(),
            wall_viewer_mode,
            wall_viewer_version: self.wall_viewer_version.clone(),
            git_sha: read_cmd_stdout(Path::new("git"), &["rev-parse", "--short", "HEAD"]),
        }
    }

    fn snapshot(&self, label: &str) -> ClusterSnapshot {
        take_snapshot(label, &self.tracked_procs())
    }

    fn pick_wall_targets(peer_terms: &[TermSpec]) -> Vec<TermSpec> {
        let mut targets = Vec::new();
        for want in [
            (NS_AGENTS, "agent-ag0"),
            (NS_AGENTS, "agent-ag1"),
            (NS_WALL, "w0"),
            (NS_WALL, "w2"),
        ] {
            if let Some(t) = peer_terms
                .iter()
                .find(|t| t.ns == want.0 && t.id == want.1 && !t.is_mouse)
            {
                targets.push(t.clone());
            }
        }
        if targets.is_empty()
            && let Some(first) = peer_terms.first()
        {
            targets.push(first.clone());
        }
        targets
    }

    /// Opens outbound viewers on this host watching `peer_terms`:
    /// - Runs ephemeral CLI `agent attach` & disconnect-mouse-grab checks before reaching
    ///   48/48 streams so `MAX_SCREEN_STREAMS` is never tripped.
    /// - Then opens all `viewers_per_host` `MuxViewer`s + optional `WallViewerClient`
    ///   (reserving wall slots on the last viewer when at `MAX_SCREEN_STREAMS`).
    fn open_viewers(
        &mut self,
        peer_terms: &[TermSpec],
        viewers_per_host: usize,
        all_attach: bool,
        run_ephemeral_probes: bool,
    ) -> anyhow::Result<(bool, u64, Vec<String>)> {
        self.close_viewers();
        let mut failures = Vec::new();
        let mut cli_attach_ok = true;
        let mut disconnect_stuck_grabs = 0u64;

        let n_viewers = viewers_per_host.max(2);
        let wall_active = self.wall_viewer_cmd.is_some() || self.use_mock_wall;
        let wall_targets = if wall_active {
            Self::pick_wall_targets(peer_terms)
        } else {
            Vec::new()
        };
        let wall_target_set: HashSet<(String, String, String)> = wall_targets
            .iter()
            .map(|t| (t.host.clone(), t.ns.clone(), t.id.clone()))
            .collect();

        // Connect primary viewers `0..n_viewers-1` first.
        for i in 0..n_viewers {
            let v = Arc::new(MuxViewer::connect(
                &format!("xv-{}-{i}", self.host),
                &self.host,
                &self.bus.mux_sock,
            )?);
            self.viewers.push(v);
        }

        // Open wall viewer if configured.
        if wall_active {
            let wv = if let Some(ref cmd) = self.wall_viewer_cmd {
                WallViewerClient::spawn(
                    cmd,
                    &[],
                    &format!("xwall-{}", self.host),
                    &self.bus.mux_sock,
                    &self.termd_dir,
                )?
            } else {
                let self_bin = pty_worker::current_binary()?;
                WallViewerClient::spawn(
                    &self_bin,
                    &["--mock-wall-viewer"],
                    &format!("xwall-mock-{}", self.host),
                    &self.bus.mux_sock,
                    &self.termd_dir,
                )?
            };
            for wt in &wall_targets {
                let cid = wt.canonical_id();
                let rep = wv.send_and_wait_reply(
                    &json!({"cmd": "subscribe", "id": cid, "role": "attach"}),
                    WAIT,
                )?;
                if rep["ok"] != true {
                    failures.push(format!("wall subscribe {cid} failed: {rep}"));
                }
            }
            for wt in &wall_targets {
                let cid = wt.canonical_id();
                if let Err(e) = wv.wait_panel(&cid, WAIT, |p| {
                    (p.state == "live" && p.repaints >= 1 && p.cols > 0 && p.rows > 0).then_some(())
                }) {
                    failures.push(format!("wall initial live/repaint {cid}: {e}"));
                }
            }
            self.wall_viewer = Some(wv);
            self.wall_targets = wall_targets;
            self.refresh_tracking();
        }

        // Subscribe slots `0..n_viewers-1` (all except the last slot) first so we have headroom
        // under MAX_SCREEN_STREAMS for ephemeral CLI `agent attach` & disconnect-mouse probes.
        let streams_total = n_viewers * peer_terms.len();
        let wall_takes_slot = wall_active && streams_total >= agent_bus::MAX_SCREEN_STREAMS;

        for slot in 0..(n_viewers - 1) {
            for term in peer_terms {
                let (h, _) = self.viewers[slot].subscribe(&term.mux_id, "attach")?;
                self.subs.push(SideSub {
                    viewer_idx: slot,
                    handle: h,
                    role: "attach".into(),
                    term: term.clone(),
                });
            }
        }

        // Wait for primary viewers to become live + repainted.
        for s in &self.subs {
            if let Err(e) = self.viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |hs| {
                (matches!(hs.link, LinkPhase::Live { .. }) && hs.repaint_count >= 1).then_some(())
            }) {
                failures.push(format!("initial live/repaint {}: {e}", s.term.mux_id));
            }
        }

        // Ephemeral probes while below MAX_SCREEN_STREAMS:
        if run_ephemeral_probes {
            // 1. CLI `agent attach --force ag0` local PTY round-trip & transient size restore.
            if let Some(local_ag0) = self
                .terminals
                .iter()
                .find(|t| t.ns == NS_AGENTS && t.agent_name.as_deref() == Some("ag0"))
            {
                match PtyAttachViewer::spawn(
                    &self.agent_bin,
                    &self.g3d_bin,
                    &self.g3d_termd_bin,
                    &self.cfg_path,
                    &self.termd_dir,
                    &self.home_dir,
                    &self.host,
                    &["--force", "ag0"],
                    52,
                    22,
                ) {
                    Ok(mut pty) => {
                        if let Err(e) = pty.wait_ready(WAIT) {
                            cli_attach_ok = false;
                            failures
                                .push(format!("CLI agent attach {} ready: {e}", local_ag0.mux_id));
                        } else {
                            let tag = format!("xcli_{}", self.host);
                            let _ = pty.write_all(format!("IN:{tag}:1:cli\n").as_bytes());
                            let _ = pty.detach_and_wait();
                            // Verify transient narrow 52x22 detach restored 120x36 cleanly.
                            if let Ok(st) = self.termd_ag.status()
                                && let Some(t) = st.terminals.iter().find(|t| t.id == local_ag0.id)
                                && (t.cols != 120 || t.rows != 36)
                            {
                                cli_attach_ok = false;
                                failures.push(format!(
                                    "CLI detach on {} left size {}x{} (want 120x36)",
                                    local_ag0.mux_id, t.cols, t.rows
                                ));
                            }
                        }
                    }
                    Err(e) => {
                        cli_attach_ok = false;
                        failures.push(format!("CLI agent attach {} spawn: {e}", local_ag0.mux_id));
                    }
                }
            }

            // 2. Abrupt-disconnect mouse_grab auto-release check on `m0`.
            if let Some(m0) = peer_terms.iter().find(|t| t.is_mouse && t.id == "m0") {
                match MuxViewer::connect(
                    &format!("xv-mouse-drop-{}", self.host),
                    &self.host,
                    &self.bus.mux_sock,
                ) {
                    Ok(mut ephemeral) => {
                        if let Ok((mh, _)) = ephemeral.subscribe(&m0.mux_id, "attach") {
                            let _ = ephemeral.wait_handle(mh, WAIT, |hs| {
                                (matches!(hs.link, LinkPhase::Live { .. }) && hs.repaint_count >= 1)
                                    .then_some(())
                            });
                            let _ =
                                ephemeral.take(mh, Some(120), Some(36), false, true, None, false);
                            let rep = ephemeral.mouse(mh, "press", "left", 3.0, 2.0);
                            if rep.as_ref().is_ok_and(|v| v["ok"] == true) {
                                // Abruptly close socket while mouse button is held;
                                // mux + termd must auto-release the grab.
                                ephemeral.close_abrupt();
                                // Verify another viewer can cleanly press+release `m0`.
                                if let Some(s0) = self
                                    .subs
                                    .iter()
                                    .find(|s| s.viewer_idx == 0 && s.term.mux_id == m0.mux_id)
                                {
                                    let _ = self.viewers[0].take(
                                        s0.handle,
                                        Some(120),
                                        Some(36),
                                        false,
                                        false,
                                        None,
                                        false,
                                    );
                                    let p =
                                        self.viewers[0].mouse(s0.handle, "press", "left", 4.0, 2.0);
                                    let r = self.viewers[0]
                                        .mouse(s0.handle, "release", "left", 4.0, 2.0);
                                    if !p.as_ref().is_ok_and(|v| v["ok"] == true)
                                        || !r.as_ref().is_ok_and(|v| v["ok"] == true)
                                    {
                                        disconnect_stuck_grabs += 1;
                                        failures.push(format!(
                                            "mouse grab stuck after abrupt disconnect on {}: p={p:?} r={r:?}",
                                            m0.mux_id
                                        ));
                                    }
                                    let _ = self.viewers[0].release(s0.handle, None);
                                }
                            } else {
                                ephemeral.close_abrupt();
                            }
                        }
                    }
                    Err(e) => failures.push(format!("ephemeral mouse viewer connect: {e}")),
                }
            }
        }

        // Now subscribe the final viewer slot `n_viewers - 1` (bringing total up to 48/48).
        let last_slot = n_viewers - 1;
        for (t_pos, term) in peer_terms.iter().enumerate() {
            if wall_takes_slot
                && wall_target_set.contains(&(term.host.clone(), term.ns.clone(), term.id.clone()))
            {
                continue;
            }
            let role = if !all_attach && !term.is_mouse && t_pos >= 4 {
                "watch"
            } else {
                "attach"
            };
            let (h, _) = self.viewers[last_slot].subscribe(&term.mux_id, role)?;
            self.subs.push(SideSub {
                viewer_idx: last_slot,
                handle: h,
                role: role.into(),
                term: term.clone(),
            });
        }
        for s in self.subs.iter().filter(|s| s.viewer_idx == last_slot) {
            if let Err(e) = self.viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |hs| {
                (matches!(hs.link, LinkPhase::Live { .. }) && hs.repaint_count >= 1).then_some(())
            }) {
                failures.push(format!(
                    "initial live/repaint slot {last_slot} {}: {e}",
                    s.term.mux_id
                ));
            }
        }

        Ok((cli_attach_ok, disconnect_stuck_grabs, failures))
    }

    /// Runs bidirectional steady-load invariants against the peer's terminals plus local direct `Op::Sync`.
    fn run_steady_checks(
        &self,
        peer_host: &str,
        cli_attach_ok: bool,
        disconnect_stuck_grabs: u64,
    ) -> anyhow::Result<SteadyCheckResult> {
        let mut res = SteadyCheckResult {
            cli_attach_ok,
            stuck_mouse_grabs: disconnect_stuck_grabs,
            wall_panels_checked: self.wall_targets.len(),
            ..Default::default()
        };

        // 1. Verify marker continuity across all open Mux handles.
        for s in &self.subs {
            if s.term.is_mouse {
                continue;
            }
            if let Err(e) = self.viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |hs| {
                (hs.vt.markers_checked >= 2).then_some(())
            }) {
                res.failures
                    .push(format!("steady markers {}: {e}", s.term.mux_id));
            }
        }

        // 2. Durable + transient owner churn, t137 idle foreign take/release role push,
        //    t142 coalesced repaint, and resize agreement on `w0`.
        let w0_subs: Vec<&SideSub> = self
            .subs
            .iter()
            .filter(|s| s.term.host == peer_host && s.term.ns == NS_WALL && s.term.id == "w0")
            .collect();
        if w0_subs.len() >= 2 {
            let s0 = w0_subs[0];
            let s1 = w0_subs[1];

            // Durable take by s0 (110x34), wait for s1 to see (110, 34).
            let t0 = self.viewers[s0.viewer_idx].take(
                s0.handle,
                Some(110),
                Some(34),
                false,
                false,
                None,
                false,
            )?;
            if t0["ok"] != true {
                res.failures
                    .push(format!("w0 durable take by v0 failed: {t0}"));
            }
            let _ = self.viewers[s1.viewer_idx].wait_handle(s1.handle, WAIT, |hs| {
                (hs.cols == 110 && hs.rows == 34).then_some(())
            });

            // Transient take by s1 (90x26) displacing durable owner s0:
            // verify t137 idle foreign take pushes `EVENT role { role: "attach" }` to s0
            // with zero input from s0, AND EVENT owner arrives before EVENT size.
            let obs0_before = self.viewers[s0.viewer_idx]
                .handle_snapshot(s0.handle, |hs| hs.role_events.len())
                .unwrap_or(0);
            self.viewers[s0.viewer_idx].arm_owner_before_size(s0.handle);
            let t1 = self.viewers[s1.viewer_idx].take(
                s1.handle,
                Some(90),
                Some(26),
                false,
                true,
                None,
                false,
            )?;
            if t1["ok"] != true {
                res.failures
                    .push(format!("w0 transient takeover by v1 failed: {t1}"));
            }
            res.role_push_checked += 1;
            if self.viewers[s0.viewer_idx]
                .wait_handle(s0.handle, WAIT, |hs| {
                    (hs.role_events.len() > obs0_before && hs.role == "attach").then_some(())
                })
                .is_err()
            {
                res.role_push_violations += 1;
                res.failures.push(format!(
                    "t137 idle foreign take did not push EVENT role(attach) to displaced owner on {peer_host}/ld-wall/w0"
                ));
            }

            // Transient self-resize sequence (preserves durable owner's pre_lease_size 110x34).
            for (c, r) in [(96u16, 28u16), (84, 24)] {
                let rz = self.viewers[s1.viewer_idx].resize(s1.handle, c, r)?;
                if rz["ok"] != true {
                    res.failures
                        .push(format!("w0 resize ({c}x{r}) failed: {rz}"));
                }
            }
            for s in &w0_subs {
                if let Err(e) = self.viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |hs| {
                    (hs.cols == 84 && hs.rows == 24).then_some(())
                }) {
                    res.failures.push(format!(
                        "w0 transient resize agreement on v{}: {e}",
                        s.viewer_idx
                    ));
                }
            }

            // Release transient s1 -> restores 110x34 and reinstates durable owner s0:
            // verify t137 idle foreign release pushes `EVENT role { role: "own" }` to s0
            // with zero input from s0!
            let obs0_rel = self.viewers[s0.viewer_idx]
                .handle_snapshot(s0.handle, |hs| hs.role_events.len())
                .unwrap_or(0);
            self.viewers[s0.viewer_idx].arm_owner_before_size(s0.handle);
            let rel = self.viewers[s1.viewer_idx].release(s1.handle, None)?;
            if rel["ok"] != true {
                res.failures
                    .push(format!("w0 transient release by v1 failed: {rel}"));
            }
            res.role_push_checked += 1;
            if self.viewers[s0.viewer_idx]
                .wait_handle(s0.handle, WAIT, |hs| {
                    (hs.role_events.len() > obs0_rel && hs.role == "own").then_some(())
                })
                .is_err()
            {
                res.role_push_violations += 1;
                res.failures.push(format!(
                    "t137 idle foreign release did not push EVENT role(own) to reinstated owner on {peer_host}/ld-wall/w0"
                ));
            }

            // Durable release s0 restoring baseline 120x36; verify final agreement on all viewers.
            let rel0 = self.viewers[s0.viewer_idx].release(s0.handle, Some((120, 36)))?;
            if rel0["ok"] != true {
                res.failures
                    .push(format!("w0 durable release by v0 failed: {rel0}"));
            }
            for s in &w0_subs {
                if let Err(e) = self.viewers[s.viewer_idx].wait_handle(s.handle, WAIT, |hs| {
                    (hs.cols == 120 && hs.rows == 36).then_some(())
                }) {
                    res.failures.push(format!(
                        "w0 final 120x36 agreement on v{}: {e}",
                        s.viewer_idx
                    ));
                }
            }

            // t142: coalesced `repaint` under load must never reply `busy`.
            for s in [s0, s1] {
                for _ in 0..2 {
                    res.coalesced_repaints_checked += 1;
                    let rep = self.viewers[s.viewer_idx].repaint(s.handle)?;
                    if rep["ok"] != true {
                        let code = rep["code"].as_str().unwrap_or("");
                        if code == "busy" {
                            res.coalesced_repaint_busy_errors += 1;
                        }
                        res.failures
                            .push(format!("t142 repaint on {} failed: {rep}", s.term.mux_id));
                    }
                }
            }
        }

        // 3. Wall-viewer take/input/panel_visibility(false -> release) check on `w0`.
        if let Some(ref wv) = self.wall_viewer
            && let Some(w0) = self
                .wall_targets
                .iter()
                .find(|t| t.ns == NS_WALL && t.id == "w0")
        {
            let cid = w0.canonical_id();
            let tk = wv.send_and_wait_reply(
                &json!({"cmd": "take", "id": cid, "cols": 120, "rows": 36, "transient": false, "if_vacant": false, "lease": null}),
                WAIT,
            )?;
            if tk["ok"] != true {
                res.failures.push(format!("wall take {cid} failed: {tk}"));
            }
            let inp = wv.send_and_wait_reply(
                &json!({"cmd": "input", "id": cid, "text": format!("IN:xwall_{}:1:wall\n", self.host)}),
                WAIT,
            )?;
            if inp["ok"] != true {
                res.failures.push(format!("wall input {cid} failed: {inp}"));
            }
            let vis = wv.send_and_wait_reply(
                &json!({"cmd": "panel_visibility", "id": cid, "visible": false}),
                WAIT,
            )?;
            if vis["ok"] != true {
                res.failures
                    .push(format!("wall panel_visibility(false) {cid} failed: {vis}"));
            }
            let _ = wv.send_and_wait_reply(
                &json!({"cmd": "panel_visibility", "id": cid, "visible": true}),
                WAIT,
            )?;
        }

        // 4. Mouse press + release on `m0`.
        if let Some(m0_sub) = self.subs.iter().find(|s| {
            s.viewer_idx == 0 && s.term.host == peer_host && s.term.is_mouse && s.term.id == "m0"
        }) {
            let _ = self.viewers[0].take(
                m0_sub.handle,
                Some(120),
                Some(36),
                false,
                false,
                None,
                false,
            );
            for step in 0..3u16 {
                let p = self.viewers[0].mouse(
                    m0_sub.handle,
                    "press",
                    "left",
                    f64::from(2 + step),
                    2.0,
                )?;
                let r = self.viewers[0].mouse(
                    m0_sub.handle,
                    "release",
                    "left",
                    f64::from(2 + step),
                    2.0,
                )?;
                if p["ok"] == true {
                    res.mouse_presses += 1;
                } else {
                    res.failures.push(format!("mouse press failed: {p}"));
                }
                if r["ok"] == true {
                    res.mouse_releases += 1;
                } else {
                    res.failures.push(format!("mouse release failed: {r}"));
                }
            }
            let _ = self.viewers[0].release(m0_sub.handle, None);
        }

        // 5. Direct `Op::Sync` barrier check on this host's own scratch `ld-wall/w0`.
        if self
            .terminals
            .iter()
            .any(|t| t.ns == NS_WALL && t.id == "w0")
        {
            let ds =
                run_direct_sync_barrier_check(&self.termd_wall.sock_path, "w0", &self.host, 5)?;
            res.direct_syncs_checked = ds.syncs_checked;
            res.direct_sync_misordered = ds.misordered;
            if ds.misordered > 0 {
                res.failures.push(format!(
                    "direct Op::Sync on {}/ld-wall/w0 had {} misordered replies",
                    self.host, ds.misordered
                ));
            }
        }

        // Collect aggregate viewer metrics.
        for v in &self.viewers {
            let m = v.collect_metrics();
            res.frames_checked += m.frames_checked;
            res.repaints_checked += m.repaints_checked;
            res.markers_checked += m.markers_checked;
            res.torn_frames += m.torn_frames;
            res.events_checked += m.events_checked;
            res.order_violations += m.order_violations;
            res.owner_seq_checked += m.owner_seq_checked;
            res.owner_before_size_checked += m.owner_before_size_checked;
            res.owner_before_size_violations += m.owner_before_size_violations;
        }
        if let Some(ref wv) = self.wall_viewer {
            res.wall_vt_errors = wv.total_vt_errors();
            res.repaints_checked += wv.total_repaints();
        }
        Ok(res)
    }

    fn prepare_upgrade_watch(
        &self,
        peer_host: &str,
        want_gen_wall: u64,
    ) -> anyhow::Result<UpgradeWatchPrep> {
        // Acquire a transient lease on `peer/ld-wall/w0` so we verify upgrade invalidates it.
        if let Some(s0) = self.subs.iter().find(|s| {
            s.viewer_idx == 0
                && s.term.host == peer_host
                && s.term.ns == NS_WALL
                && s.term.id == "w0"
        }) {
            let _ = self.viewers[0].take(
                s0.handle,
                Some(104),
                Some(30),
                false,
                true,
                Some("xhost-upg"),
                false,
            );
        }
        let pre_repaints: Vec<(usize, u32, u64)> = self
            .subs
            .iter()
            .filter(|s| {
                s.term.host == peer_host
                    && !self.offline_killed_peer_terms.contains(&(
                        s.term.host.clone(),
                        s.term.ns.clone(),
                        s.term.id.clone(),
                    ))
            })
            .map(|s| {
                let c = self.viewers[s.viewer_idx]
                    .handle_snapshot(s.handle, |hs| hs.repaint_count)
                    .unwrap_or(0);
                (s.viewer_idx, s.handle, c)
            })
            .collect();
        let pre_wall_repaints: HashMap<String, u64> = self
            .wall_viewer
            .as_ref()
            .map(|wv| {
                self.wall_targets
                    .iter()
                    .map(|t| {
                        let cid = t.canonical_id();
                        let c = wv.panel_snapshot(&cid).map_or(0, |p| p.repaints);
                        (cid, c)
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(UpgradeWatchPrep {
            peer_host: peer_host.to_string(),
            want_gen_wall,
            pre_repaints,
            pre_wall_repaints,
            started_at: Instant::now(),
        })
    }

    /// Triggers live `g3d upgrade` on THIS host's `ld-ag` and `ld-wall` scratch termds.
    fn upgrade_local_termds(&mut self) -> anyhow::Result<(f64, f64, u64)> {
        let trigger_and_wait = |termd: &mut ScratchTermd| -> anyhow::Result<(f64, u64)> {
            let old_gen = termd.generation;
            let want_gen = old_gen + 1;
            let t0 = Instant::now();
            let mut c = termd.dial("xhost-upgrade")?;
            let _: Value = c.request(Op::Upgrade(Upgrade {
                binary: Some(self.g3d_termd_bin.to_string_lossy().into_owned()),
                holder: None,
            }))?;
            drop(c);
            let new_gen = termd.wait_for_generation(want_gen, WAIT)?;
            let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            termd.refresh_pids()?;
            Ok((elapsed_ms, new_gen))
        };

        let (ag_ms, _ag_gen) = trigger_and_wait(&mut self.termd_ag)?;
        let (wall_ms, wall_gen) = trigger_and_wait(&mut self.termd_wall)?;
        self.refresh_tracking();
        Ok((ag_ms, wall_ms, wall_gen))
    }

    fn collect_upgrade_watch(
        &self,
        prep: &UpgradeWatchPrep,
        brain_ready_ag_ms: Option<f64>,
        brain_ready_wall_ms: Option<f64>,
    ) -> anyhow::Result<UpgradeObserveResult> {
        let mut to_live = Vec::new();
        let mut to_repaint = Vec::new();
        let mut wall_to_repaint = Vec::new();
        let mut intervening_reconnecting = 0u64;
        let mut failures = Vec::new();

        for &(v_idx, handle, pre_rp) in &prep.pre_repaints {
            match self.viewers[v_idx].wait_handle(handle, WAIT, |hs| {
                (matches!(hs.link, LinkPhase::Live { generation, .. } if generation >= prep.want_gen_wall)
                    && hs.repaint_count > pre_rp)
                    .then_some(())
            }) {
                Ok(()) => {
                    if let Some((live_at, rp_at, recon_seen)) =
                        self.viewers[v_idx].handle_snapshot(handle, |hs| {
                            (
                                hs.last_live_at,
                                hs.first_repaint_after_live.or(hs.last_repaint_at),
                                hs.last_link_at.is_some_and(|t| {
                                    t > prep.started_at
                                        && matches!(hs.link, LinkPhase::Reconnecting { .. })
                                }),
                            )
                        })
                    {
                        if let Some(t) = live_at {
                            to_live.push(t.saturating_duration_since(prep.started_at));
                        }
                        if let Some(t) = rp_at {
                            to_repaint.push(t.saturating_duration_since(prep.started_at));
                        }
                        if recon_seen {
                            intervening_reconnecting += 1;
                        }
                    }
                }
                Err(e) => failures.push(format!(
                    "upgrade wait viewer={v_idx} handle={handle} on {}: {e}",
                    prep.peer_host
                )),
            }
        }

        if let Some(ref wv) = self.wall_viewer {
            for (cid, &pre_rp) in &prep.pre_wall_repaints {
                match wv.wait_panel(cid, WAIT, |p| {
                    (p.state == "live" && p.repaints > pre_rp).then_some(())
                }) {
                    Ok(()) => {
                        if let Some(t) = wv
                            .panel_snapshot(cid)
                            .and_then(|p| p.first_repaint_after_live.or(p.last_repaint_at))
                        {
                            wall_to_repaint.push(t.saturating_duration_since(prep.started_at));
                        }
                    }
                    Err(e) => failures.push(format!("wall upgrade wait {cid}: {e}")),
                }
            }
        }

        // Check whether the transient lease held before upgrade was invalidated on G+1.
        let mut lease_invalidated = false;
        if let Some(s0) = self.subs.iter().find(|s| {
            s.viewer_idx == 0
                && s.term.host == prep.peer_host
                && s.term.ns == NS_WALL
                && s.term.id == "w0"
        }) {
            let role_after = self.viewers[0]
                .handle_snapshot(s0.handle, |hs| {
                    hs.last_role_event
                        .as_ref()
                        .map(|(r, why, _)| (r.clone(), why.clone()))
                })
                .flatten();
            // On G+1, either role dropped back to `attach` (with reason "upgrade") OR
            // another viewer can immediately take `if_vacant=true`.
            if role_after.as_ref().is_some_and(|(r, _)| r == "attach") {
                lease_invalidated = true;
            }
            if let Some(s1) = self.subs.iter().find(|s| {
                s.viewer_idx == 1
                    && s.term.host == prep.peer_host
                    && s.term.ns == NS_WALL
                    && s.term.id == "w0"
            }) {
                let probe_take =
                    self.viewers[1].take(s1.handle, Some(120), Some(36), true, false, None, false);
                if probe_take.as_ref().is_ok_and(|v| v["ok"] == true) {
                    lease_invalidated = true;
                    let _ = self.viewers[1].release(s1.handle, None);
                }
            }
            if !lease_invalidated {
                failures.push(format!(
                    "upgrade on {} (gen {}) did not invalidate pre-upgrade transient lease on w0",
                    prep.peer_host, prep.want_gen_wall
                ));
            }
        }

        Ok(UpgradeObserveResult {
            brain_ready_ag_ms,
            brain_ready_wall_ms,
            to_live_gen: LatencyStats::from_durations(&to_live),
            to_repaint: LatencyStats::from_durations(&to_repaint),
            wall_to_repaint: LatencyStats::from_durations(&wall_to_repaint),
            intervening_reconnecting,
            lease_invalidated,
            failures,
        })
    }

    fn prepare_storm_watch(&self, peer_host: &str) -> anyhow::Result<StormWatchPrep> {
        // Acquire transient lease on `w0` and hold mouse press on `m0` so recovery proves both.
        if let Some(s0) = self.subs.iter().find(|s| {
            s.viewer_idx == 0
                && s.term.host == peer_host
                && s.term.ns == NS_WALL
                && s.term.id == "w0"
        }) {
            let _ = self.viewers[0].take(
                s0.handle,
                Some(108),
                Some(32),
                false,
                true,
                Some("xhost-storm"),
                false,
            );
        }
        if let Some(m0) = self.subs.iter().find(|s| {
            s.viewer_idx == 0 && s.term.host == peer_host && s.term.is_mouse && s.term.id == "m0"
        }) {
            let _ = self.viewers[0].take(m0.handle, Some(120), Some(36), false, true, None, false);
            let _ = self.viewers[0].mouse(m0.handle, "press", "left", 5.0, 2.0);
        }

        let pre_alive_seq = self.alive.seq_of(peer_host);
        let pre_repaints: Vec<(usize, u32, u64)> = self
            .subs
            .iter()
            .filter(|s| {
                s.term.host == peer_host
                    && !self.offline_killed_peer_terms.contains(&(
                        s.term.host.clone(),
                        s.term.ns.clone(),
                        s.term.id.clone(),
                    ))
            })
            .map(|s| {
                let c = self.viewers[s.viewer_idx]
                    .handle_snapshot(s.handle, |hs| hs.repaint_count)
                    .unwrap_or(0);
                (s.viewer_idx, s.handle, c)
            })
            .collect();
        let pre_wall_repaints: HashMap<String, u64> = self
            .wall_viewer
            .as_ref()
            .map(|wv| {
                self.wall_targets
                    .iter()
                    .filter(|t| {
                        !self.offline_killed_peer_terms.contains(&(
                            t.host.clone(),
                            t.ns.clone(),
                            t.id.clone(),
                        ))
                    })
                    .map(|t| {
                        let cid = t.canonical_id();
                        let c = wv.panel_snapshot(&cid).map_or(0, |p| p.repaints);
                        (cid, c)
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(StormWatchPrep {
            peer_host: peer_host.to_string(),
            pre_alive_seq,
            pre_repaints,
            pre_wall_repaints,
            started_at: Instant::now(),
        })
    }

    fn wait_peer_down(
        &self,
        peer_host: &str,
        after_seq: u64,
        timeout: Duration,
    ) -> anyhow::Result<u64> {
        let _ = self.alive.wait_peer(peer_host, false, after_seq, timeout)?;
        // Also wait for at least one surviving Mux handle to reflect `reconnecting`.
        if let Some(s0) = self.subs.iter().find(|s| {
            s.term.host == peer_host
                && !self.offline_killed_peer_terms.contains(&(
                    s.term.host.clone(),
                    s.term.ns.clone(),
                    s.term.id.clone(),
                ))
        }) {
            let _ = self.viewers[s0.viewer_idx].wait_handle(s0.handle, WAIT, |hs| {
                matches!(hs.link, LinkPhase::Reconnecting { .. }).then_some(())
            });
        }
        Ok(self.alive.seq_of(peer_host))
    }

    /// Kills `agent-ag1` (`ld-ag`) and `w1` (`ld-wall`) on THIS host while disconnected,
    /// returning `ag1`'s `GoneWatcher`-recorded `ended_at_ms` when available.
    fn kill_offline_pair(&self, wait_gone_watcher: bool) -> anyhow::Result<(Option<u64>, bool)> {
        let mut ag1_ms = None;
        let mut w1_killed = false;

        if self
            .terminals
            .iter()
            .any(|t| t.ns == NS_AGENTS && t.id == "agent-ag1")
        {
            kill_terminal_on(&self.termd_ag, "agent-ag1", WAIT)?;
            if wait_gone_watcher {
                ag1_ms = Some(self.wait_agent_ended_in_store("ag1", WAIT)?);
            }
        }
        if self
            .terminals
            .iter()
            .any(|t| t.ns == NS_WALL && t.id == "w1" && !t.is_mouse)
        {
            kill_terminal_on(&self.termd_wall, "w1", WAIT)?;
            w1_killed = true;
        }
        Ok((ag1_ms, w1_killed))
    }

    fn wait_agent_ended_in_store(
        &self,
        agent_name: &str,
        timeout: Duration,
    ) -> anyhow::Result<u64> {
        let store = Store::open(&self.db_path)?;
        let deadline = Instant::now() + timeout;
        let mut sub = self
            .alive
            .conn()
            .expect("alive conn")
            .subscribe(&agent_bus::subject_all_status(&self.host))?;
        loop {
            if let Ok(Some(st)) = store.get_state(agent_name, "_status")
                && st.value == "ended"
                && !st.updated_at.0.timestamp_millis().is_negative()
            {
                let ms = u64::try_from(st.updated_at.0.timestamp_millis()).unwrap_or(0);
                if ms > 0 {
                    return Ok(ms);
                }
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                bail!(
                    "timed out waiting for GoneWatcher to record {agent_name}@{} ended",
                    self.host
                );
            }
            let _ = sub.next_msg(rem.min(Duration::from_millis(250)));
        }
    }

    fn probe_wake(&self) -> anyhow::Result<f64> {
        let t0 = Instant::now();
        if let Some(v0) = self.viewers.first() {
            let _ = v0.probe("wake");
        } else {
            let conn = agent_bus::connect_local(&self.bus_dir, &self.host)?;
            let _ = conn.probe(
                &ProbeRequest {
                    reason: "wake".into(),
                    gone_addrs: Vec::new(),
                },
                WAIT,
            )?;
        }
        if let Some(ref wv) = self.wall_viewer {
            let _ = wv.send_cmd(&json!({"cmd": "probe", "reason": "wake"}));
        }
        Ok(t0.elapsed().as_secs_f64() * 1000.0)
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_storm_watch(
        &mut self,
        prep: &StormWatchPrep,
        down_seq: u64,
        restore_at: Instant,
        expect_offline_upgrade: bool,
        offline_killed_ag1: bool,
        offline_killed_w1: bool,
        half_open_probe_ms: Option<f64>,
        timeout: Duration,
    ) -> anyhow::Result<StormObserveResult> {
        let mut failures = Vec::new();
        let alive_up_ts = match self
            .alive
            .wait_peer(&prep.peer_host, true, down_seq, timeout)
        {
            Ok(ts) => ts,
            Err(e) => {
                failures.push(format!("storm Alive({}, up=true): {e}", prep.peer_host));
                Instant::now()
            }
        };

        if offline_killed_ag1 {
            self.offline_killed_peer_terms.insert((
                prep.peer_host.clone(),
                NS_AGENTS.into(),
                "agent-ag1".into(),
            ));
        }
        if offline_killed_w1 {
            self.offline_killed_peer_terms.insert((
                prep.peer_host.clone(),
                NS_WALL.into(),
                "w1".into(),
            ));
        }

        let mut alive_to_live = Vec::new();
        let mut alive_to_repaint = Vec::new();
        let mut restore_to_repaint = Vec::new();
        let mut alive_to_ended_exact = Vec::new();
        let mut alive_to_ended_approx = Vec::new();
        let mut wall_to_repaint = Vec::new();

        for &(v_idx, handle, pre_rp) in &prep.pre_repaints {
            let sub = self
                .subs
                .iter()
                .find(|s| s.viewer_idx == v_idx && s.handle == handle)
                .cloned();
            let Some(sub) = sub else { continue };
            let key = (
                sub.term.host.clone(),
                sub.term.ns.clone(),
                sub.term.id.clone(),
            );
            if self.offline_killed_peer_terms.contains(&key) {
                match self.viewers[v_idx].wait_handle(handle, WAIT, |hs| {
                    matches!(hs.link, LinkPhase::Ended { .. }).then_some(())
                }) {
                    Ok(()) => {
                        if let Some(t) = self.viewers[v_idx]
                            .handle_snapshot(handle, |hs| hs.last_link_at)
                            .flatten()
                        {
                            let d = t.saturating_duration_since(alive_up_ts);
                            if sub.term.ns == NS_AGENTS {
                                alive_to_ended_exact.push(d);
                            } else {
                                alive_to_ended_approx.push(d);
                            }
                        }
                    }
                    Err(e) => failures.push(format!(
                        "offline-ended {} did not deliver EVENT link ended: {e}",
                        sub.term.mux_id
                    )),
                }
                continue;
            }

            match self.viewers[v_idx].wait_handle(handle, WAIT, |hs| {
                (matches!(hs.link, LinkPhase::Live { .. }) && hs.repaint_count > pre_rp)
                    .then_some(())
            }) {
                Ok(()) => {
                    if let Some((live_at, rp_at)) =
                        self.viewers[v_idx].handle_snapshot(handle, |hs| {
                            (
                                hs.last_live_at,
                                hs.first_repaint_after_live.or(hs.last_repaint_at),
                            )
                        })
                    {
                        if let Some(t) = live_at {
                            alive_to_live.push(t.saturating_duration_since(alive_up_ts));
                        }
                        if let Some(t) = rp_at {
                            alive_to_repaint.push(t.saturating_duration_since(alive_up_ts));
                            restore_to_repaint.push(t.saturating_duration_since(restore_at));
                        }
                    }
                }
                Err(e) => failures.push(format!(
                    "storm recovery {} (v{v_idx}): {e}",
                    sub.term.mux_id
                )),
            }
        }

        if let Some(ref wv) = self.wall_viewer {
            for (cid, &pre_rp) in &prep.pre_wall_repaints {
                let killed = self.wall_targets.iter().any(|t| {
                    t.canonical_id() == *cid
                        && self.offline_killed_peer_terms.contains(&(
                            t.host.clone(),
                            t.ns.clone(),
                            t.id.clone(),
                        ))
                });
                if killed {
                    if let Err(e) = wv.wait_panel(cid, WAIT, |p| (p.state == "ended").then_some(()))
                    {
                        failures.push(format!("wall offline-ended {cid}: {e}"));
                    }
                    continue;
                }
                match wv.wait_panel(cid, WAIT, |p| {
                    (p.state == "live" && p.repaints > pre_rp).then_some(())
                }) {
                    Ok(()) => {
                        if let Some(t) = wv
                            .panel_snapshot(cid)
                            .and_then(|p| p.first_repaint_after_live.or(p.last_repaint_at))
                        {
                            let base = if t >= restore_at {
                                restore_at
                            } else {
                                alive_up_ts
                            };
                            wall_to_repaint.push(t.saturating_duration_since(base));
                        }
                    }
                    Err(e) => failures.push(format!("wall storm recovery {cid}: {e}")),
                }
            }
        }

        // Check transient lease behavior on `w0` after storm:
        // - If peer upgraded offline -> lease MUST be invalidated (`if_vacant=true` succeeds).
        // - If same generation -> check if `v0` still owns or recalled transient lease cleanly.
        let mut same_gen_lease_recalled = None;
        let mut offline_upgrade_lease_not_recalled = None;
        if let Some(s1) = self.subs.iter().find(|s| {
            s.viewer_idx == 1
                && s.term.host == prep.peer_host
                && s.term.ns == NS_WALL
                && s.term.id == "w0"
        }) {
            let probe_vacant =
                self.viewers[1].take(s1.handle, Some(120), Some(36), true, false, None, false);
            let vacant_ok = probe_vacant.as_ref().is_ok_and(|v| v["ok"] == true);
            if vacant_ok {
                let _ = self.viewers[1].release(s1.handle, None);
            }
            if expect_offline_upgrade {
                offline_upgrade_lease_not_recalled = Some(vacant_ok);
                if !vacant_ok {
                    failures.push(format!(
                        "offline-upgraded {}/ld-wall/w0 unexpectedly retained pre-storm transient lease",
                        prep.peer_host
                    ));
                }
            } else {
                // On same-generation storm, transient lease either recalled or cleanly releasable.
                same_gen_lease_recalled = Some(!vacant_ok);
                // Ensure w0 is left vacant for subsequent phases.
                if let Some(s0) = self.subs.iter().find(|s| {
                    s.viewer_idx == 0
                        && s.term.host == prep.peer_host
                        && s.term.ns == NS_WALL
                        && s.term.id == "w0"
                }) {
                    let _ = self.viewers[0].release(s0.handle, None);
                }
            }
        }

        // Check mouse grab on `m0` cleared across disconnect/reconnect.
        let mut mouse_cleared_after_storm = true;
        if let Some(m0) = self.subs.iter().find(|s| {
            s.viewer_idx == 1
                && s.term.host == prep.peer_host
                && s.term.is_mouse
                && s.term.id == "m0"
        }) {
            let _ = self.viewers[1].take(m0.handle, Some(120), Some(36), false, false, None, false);
            let p = self.viewers[1].mouse(m0.handle, "press", "left", 6.0, 2.0);
            let r = self.viewers[1].mouse(m0.handle, "release", "left", 6.0, 2.0);
            if !p.as_ref().is_ok_and(|v| v["ok"] == true)
                || !r.as_ref().is_ok_and(|v| v["ok"] == true)
            {
                mouse_cleared_after_storm = false;
                failures.push(format!(
                    "mouse grab on {}/ld-wall/m0 failed after storm recovery: p={p:?} r={r:?}",
                    prep.peer_host
                ));
            }
            let _ = self.viewers[1].release(m0.handle, None);
        }

        // Verify post-storm marker continuity on a surviving handle.
        if let Some(w0) = self.subs.iter().find(|s| {
            s.viewer_idx == 0
                && s.term.host == prep.peer_host
                && s.term.ns == NS_WALL
                && s.term.id == "w0"
        }) {
            let m_before = self.viewers[0]
                .handle_snapshot(w0.handle, |hs| hs.vt.markers_checked)
                .unwrap_or(0);
            if let Err(e) = self.viewers[0].wait_handle(w0.handle, WAIT, |hs| {
                (hs.vt.markers_checked > m_before).then_some(())
            }) {
                failures.push(format!(
                    "post-storm marker continuity on {}/ld-wall/w0: {e}",
                    prep.peer_host
                ));
            }
        }

        Ok(StormObserveResult {
            alive_to_live: LatencyStats::from_durations(&alive_to_live),
            alive_to_repaint: LatencyStats::from_durations(&alive_to_repaint),
            restore_to_repaint: LatencyStats::from_durations(&restore_to_repaint),
            alive_to_ended_exact: LatencyStats::from_durations(&alive_to_ended_exact),
            alive_to_ended_approx: LatencyStats::from_durations(&alive_to_ended_approx),
            wall_to_repaint: LatencyStats::from_durations(&wall_to_repaint),
            half_open_wake_probe_ms: half_open_probe_ms,
            same_gen_lease_recalled,
            offline_upgrade_lease_not_recalled,
            mouse_cleared_after_storm,
            failures,
        })
    }

    /// Sends `CMD:QUIET\n` to every surviving remote terminal watched by `v0` so PTY output stops
    /// cleanly before the 5 s idle-CPU & t137 idle-role silence check.
    fn quiet_peer_terminals(&self, peer_host: &str) {
        let mut quieted = HashSet::new();
        for s in &self.subs {
            if s.viewer_idx != 0 || s.term.host != peer_host || s.term.is_mouse {
                continue;
            }
            let key = (s.term.host.clone(), s.term.ns.clone(), s.term.id.clone());
            if self.offline_killed_peer_terms.contains(&key) || !quieted.insert(key) {
                continue;
            }
            let _ = self.viewers[0].send_input(s.handle, b"CMD:QUIET\n");
        }
        for s in &self.subs {
            if s.viewer_idx != 0 || s.term.host != peer_host || s.term.is_mouse {
                continue;
            }
            let key = (s.term.host.clone(), s.term.ns.clone(), s.term.id.clone());
            if self.offline_killed_peer_terms.contains(&key) {
                continue;
            }
            let _ = self.viewers[0].wait_output_contains(s.handle, "QUIET_OK", WAIT);
        }
    }

    fn run_connected_idle_window(&self, window_secs: u64) -> IdleCheckResult {
        let roles_before: Vec<HashMap<u32, (usize, String, bool)>> =
            self.viewers.iter().map(|v| v.role_snapshot()).collect();
        let wall_before = self.wall_viewer.as_ref().map(|w| w.all_panels());
        let cancel = AtomicBool::new(false);
        let report = measure_idle_window(
            "Connected Quiet (viewers open, PTYs idle)",
            &self.tracked_procs(),
            Duration::from_secs(window_secs),
            &cancel,
        );

        let mut handles_checked = 0usize;
        let mut spurious = 0u64;
        let mut mismatches = 0u64;
        let mut failures = Vec::new();

        for s in &self.subs {
            let key = (s.term.host.clone(), s.term.ns.clone(), s.term.id.clone());
            if self.offline_killed_peer_terms.contains(&key) {
                continue;
            }
            let before = roles_before[s.viewer_idx].get(&s.handle);
            let after_map = self.viewers[s.viewer_idx].role_snapshot();
            let after = after_map.get(&s.handle);
            if let (Some((b_cnt, _, _)), Some((a_cnt, a_role, _))) = (before, after) {
                handles_checked += 1;
                if a_cnt > b_cnt {
                    let delta = (*a_cnt - *b_cnt) as u64;
                    spurious += delta;
                    failures.push(format!(
                        "t137 idle spurious EVENT role ({delta}) on {} (v{})",
                        s.term.mux_id, s.viewer_idx
                    ));
                }
                let expected_base = if s.role == "watch" { "watch" } else { "attach" };
                if a_role != expected_base && a_role != "own" {
                    mismatches += 1;
                    failures.push(format!(
                        "t137 idle role mismatch on {}: got {a_role:?}, want {expected_base:?}",
                        s.term.mux_id
                    ));
                }
            }
        }
        if let (Some(wv), Some(wb)) = (self.wall_viewer.as_ref(), wall_before.as_ref()) {
            let wa = wv.all_panels();
            for (cid, pb) in wb {
                if pb.state != "live" {
                    continue;
                }
                if let Some(pa) = wa.get(cid) {
                    handles_checked += 1;
                    if pa.role_events > pb.role_events {
                        let d = pa.role_events - pb.role_events;
                        spurious += d;
                        failures.push(format!("t137 wall idle spurious role event ({d}) on {cid}"));
                    }
                }
            }
        }

        IdleCheckResult {
            report,
            idle_role_handles_checked: handles_checked,
            idle_spurious_role_events: spurious,
            idle_role_mismatches: mismatches,
            failures,
        }
    }

    fn run_post_close_idle_window(&self, window_secs: u64) -> IdleWindowReport {
        let cancel = AtomicBool::new(false);
        measure_idle_window(
            "Post-Close Idle (all viewers closed)",
            &self.tracked_procs(),
            Duration::from_secs(window_secs),
            &cancel,
        )
    }

    fn close_viewers(&mut self) {
        if let Some(mut wv) = self.wall_viewer.take() {
            wv.shutdown();
        }
        self.wall_targets.clear();
        self.subs.clear();
        self.viewers.clear();
        self.refresh_tracking();
    }

    /// Waits event-driven via `status_follow` until all `rmuxai-screen/*` and `rmuxai-input/*`
    /// subscribers on THIS host's scratch `ld-ag` & `ld-wall` are reaped.
    fn wait_local_subscribers_reaped(&self, timeout: Duration) -> anyhow::Result<usize> {
        let mut remaining = 0usize;
        for termd in [&self.termd_ag, &self.termd_wall] {
            let mut follow = termd.dial("xhost-reap-follow")?;
            let _: StatusFollowReply = follow.request(Op::StatusFollow(StatusFollow {
                interval_ms: Some(1),
            }))?;
            let res = wait_status_condition(&mut follow, timeout, |st| {
                st.terminals.iter().all(|t| {
                    !t.subscribers.iter().any(|s| {
                        s.client.starts_with("rmuxai-screen/")
                            || s.client.starts_with("rmuxai-input/")
                    })
                })
            });
            if res.is_err() {
                let cur = termd.status()?;
                remaining += cur
                    .terminals
                    .iter()
                    .flat_map(|t| t.subscribers.iter())
                    .filter(|s| {
                        s.client.starts_with("rmuxai-screen/")
                            || s.client.starts_with("rmuxai-input/")
                    })
                    .count();
            }
        }
        Ok(remaining)
    }

    /// Opens `slots` fresh `attach` subscriptions to `<peer_host>/ld-wall/w0` and closes them.
    fn run_cap_reprobe_against(&self, peer_host: &str, slots: usize) -> (bool, Vec<String>) {
        let mut failures = Vec::new();
        let Ok(v_probe) = MuxViewer::connect(
            &format!("xv-cap-{}", self.host),
            &self.host,
            &self.bus.mux_sock,
        ) else {
            failures.push(format!("cap re-probe connect failed on {}", self.host));
            return (false, failures);
        };
        let target = format!("{peer_host}/{NS_WALL}/w0");
        let mut ok = true;
        let mut handles = Vec::with_capacity(slots);
        for i in 0..slots {
            match v_probe.subscribe(&target, "attach") {
                Ok((h, _)) => handles.push(h),
                Err(e) => {
                    ok = false;
                    failures.push(format!(
                        "cap re-probe {} -> {target} failed at slot {}/{slots}: {e}",
                        self.host,
                        i + 1
                    ));
                    break;
                }
            }
        }
        drop(handles);
        drop(v_probe);
        (ok, failures)
    }

    fn check_wake_log(&self) -> WakeLogReport {
        let log_path = self.bus_dir.join("bus.log");
        let text = std::fs::read_to_string(&log_path).unwrap_or_default();
        parse_wake_log(&text)
    }

    fn stop(mut self) {
        self.close_viewers();
        self.bus.stop();
        self.termd_ag.stop();
        self.termd_wall.stop();
        let _ = std::fs::remove_file(&self.pids_path);
    }
}

/// Scans `bus.log` lines for automatic macOS wake / network probe events from `os_macos.rs` / `probe.rs`.
pub fn parse_wake_log(text: &str) -> WakeLogReport {
    let mut matching_lines = Vec::new();
    for line in text.lines() {
        let lower = line.to_ascii_lowercase();
        if lower.contains("iokit")
            || lower.contains("nwpathmonitor")
            || lower.contains("reason=wake")
            || lower.contains("reason=\"wake\"")
            || lower.contains("reason=network")
            || lower.contains("reason=\"network\"")
            || lower.contains("stale peer tls link on probe")
            || lower.contains("probe")
        {
            matching_lines.push(line.to_string());
        }
    }
    let found_wake_or_network = matching_lines.iter().any(|l| {
        let low = l.to_ascii_lowercase();
        (low.contains("bus probe completed") || low.contains("stale peer tls link"))
            && (low.contains("wake") || low.contains("network"))
    });
    WakeLogReport {
        found_wake_or_network,
        matching_lines,
    }
}

fn kill_terminal_on(termd: &ScratchTermd, term_id: &str, timeout: Duration) -> anyhow::Result<()> {
    let mut follow = termd.dial("xhost-kill-follow")?;
    let _: StatusFollowReply = follow.request(Op::StatusFollow(StatusFollow {
        interval_ms: Some(1),
    }))?;
    let mut killer = termd.dial("xhost-killer")?;
    let _: Value = killer.request(Op::Kill(g3d_wire::Kill {
        id: term_id.to_string(),
        signal: Some("TERM".into()),
    }))?;
    drop(killer);
    wait_status_condition(&mut follow, timeout, |st| {
        !st.terminals.iter().any(|t| t.id == term_id)
    })?;
    Ok(())
}

// -----------------------------------------------------------------------------
// Out-of-band token-authenticated JSONL control channel
// -----------------------------------------------------------------------------

struct CtrlChannel {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl CtrlChannel {
    fn from_stream(stream: TcpStream, read_timeout: Option<Duration>) -> anyhow::Result<Self> {
        stream.set_nodelay(true)?;
        stream.set_read_timeout(read_timeout)?;
        stream.set_write_timeout(Some(CTRL_IO_TIMEOUT))?;
        let writer = stream.try_clone()?;
        Ok(Self {
            reader: BufReader::new(stream),
            writer,
        })
    }

    fn send(&mut self, msg: &Value) -> anyhow::Result<()> {
        let mut line = serde_json::to_string(msg)?;
        line.push('\n');
        self.writer.write_all(line.as_bytes())?;
        self.writer.flush()?;
        Ok(())
    }

    fn recv(&mut self) -> anyhow::Result<Value> {
        let mut line = String::new();
        let n = self.reader.read_line(&mut line)?;
        if n == 0 {
            bail!("control channel EOF");
        }
        serde_json::from_str(&line).context("parsing control channel JSONL")
    }

    fn call(&mut self, op: &str, args: Value) -> anyhow::Result<Value> {
        self.send(&json!({"op": op, "args": args}))?;
        let rep = self.recv()?;
        if rep["ok"] != true {
            bail!(
                "remote xhost-leaf op {op:?} failed: {}",
                rep["error"].as_str().unwrap_or(&rep.to_string())
            );
        }
        Ok(rep["data"].clone())
    }
}

/// Accepts one authenticated peer connection on `listener`, rejecting any peer outside
/// `allow` or presenting an invalid token.
fn accept_authed_leaf(
    listener: &TcpListener,
    allow: IpAllowList,
    expected_token: &str,
    timeout: Duration,
) -> anyhow::Result<(CtrlChannel, Value)> {
    let deadline = Instant::now() + timeout;
    listener.set_nonblocking(true)?;
    loop {
        if SHUTDOWN_REQUESTED.load(Ordering::SeqCst) {
            bail!("shutdown requested while waiting for xhost-leaf control connection");
        }
        match listener.accept() {
            Ok((stream, peer_addr)) => {
                if !allow.permits(peer_addr.ip()) {
                    eprintln!(
                        "[xhost-hub] rejected control connection from disallowed peer {peer_addr}"
                    );
                    drop(stream);
                    continue;
                }
                stream.set_nonblocking(false)?;
                let mut ch = CtrlChannel::from_stream(stream, Some(CTRL_IO_TIMEOUT))?;
                let auth = match ch.recv() {
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("[xhost-hub] control auth read failed from {peer_addr}: {e}");
                        continue;
                    }
                };
                let got_tok = auth["token"].as_str().unwrap_or("");
                if auth["op"] != "auth"
                    || !constant_time_eq(got_tok.as_bytes(), expected_token.as_bytes())
                {
                    eprintln!(
                        "[xhost-hub] rejected control connection with invalid token from {peer_addr}"
                    );
                    let _ = ch.send(&json!({"ok": false, "error": "unauthorized"}));
                    continue;
                }
                ch.send(&json!({"ok": true}))?;
                return Ok((ch, auth));
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    bail!("timed out waiting for xhost-leaf to connect on control channel");
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => return Err(e.into()),
        }
    }
}

// -----------------------------------------------------------------------------
// Leaf supervisor (`--xhost-leaf`, runs on the Mac)
// -----------------------------------------------------------------------------

pub struct LeafConfig {
    pub scratch_root: PathBuf,
    pub host_name: String,
    pub ctrl_addr: SocketAddr,
    pub ctrl_token: String,
    pub terminals_per_host: usize,
    pub worker_interval_ms: u64,
    pub agent_bin: PathBuf,
    pub busd_bin: PathBuf,
    pub g3d_bin: PathBuf,
    pub g3d_termd_bin: PathBuf,
    pub termd_version: Option<String>,
    pub wall_viewer_cmd: Option<PathBuf>,
    pub wall_viewer_version: Option<String>,
    pub use_mock_wall: bool,
}

pub fn run_leaf(cfg: LeafConfig) -> anyhow::Result<i32> {
    install_signal_handlers();
    println!(
        "[xhost-leaf] starting scratch host {:?} in {} (ctrl={})",
        cfg.host_name,
        cfg.scratch_root.display(),
        cfg.ctrl_addr
    );

    let mut rt = SideRuntime::start(SideStartConfig {
        scratch_root: cfg.scratch_root.clone(),
        is_hub: false,
        host_name: cfg.host_name.clone(),
        terminals_per_host: cfg.terminals_per_host,
        worker_interval_ms: cfg.worker_interval_ms,
        agent_bin: cfg.agent_bin,
        busd_bin: cfg.busd_bin,
        g3d_bin: cfg.g3d_bin,
        g3d_termd_bin: cfg.g3d_termd_bin,
        termd_version: cfg.termd_version,
        wall_viewer_cmd: cfg.wall_viewer_cmd,
        wall_viewer_version: cfg.wall_viewer_version,
        use_mock_wall: cfg.use_mock_wall,
        listen: None,
    })?;
    println!(
        "[xhost-leaf] scratch daemons ready: ld-ag(h={},b={}) ld-wall(h={},b={}) bus(run={},busd={})",
        rt.termd_ag.holder_pid,
        rt.termd_ag.brain_pid,
        rt.termd_wall.holder_pid,
        rt.termd_wall.brain_pid,
        rt.bus.pid,
        rt.bus.busd_pid
    );

    let mut upgrade_prep: Option<UpgradeWatchPrep> = None;
    let mut storm_prep: Option<StormWatchPrep> = None;
    let mut cli_attach_ok = true;
    let mut disconnect_stuck = 0u64;
    let mut last_peer_terms: Vec<TermSpec> = Vec::new();
    let mut resumed = false;

    'reconnect: loop {
        if SHUTDOWN_REQUESTED.load(Ordering::SeqCst) {
            println!("[xhost-leaf] signal received, shutting down cleanly");
            break;
        }
        let stream = match TcpStream::connect_timeout(&cfg.ctrl_addr, Duration::from_secs(10)) {
            Ok(s) => s,
            Err(e) => {
                if !resumed {
                    rt.stop();
                    bail!("connecting to xhost-hub control {}: {e}", cfg.ctrl_addr);
                }
                // After a real pmset sleep/wake, Wi-Fi may take a few seconds to come back.
                std::thread::sleep(Duration::from_millis(500));
                continue 'reconnect;
            }
        };
        let mut ch = CtrlChannel::from_stream(stream, None)?;
        ch.send(&json!({
            "op": "auth",
            "token": cfg.ctrl_token,
            "resume": resumed,
            "meta": rt.meta(),
            "terminals": rt.terminals,
            "snap_before": rt.snapshot("before"),
        }))?;
        let auth_rep = ch.recv()?;
        if auth_rep["ok"] != true {
            rt.stop();
            bail!("xhost-hub rejected auth: {auth_rep}");
        }
        println!(
            "[xhost-leaf] control channel {} to {}",
            if resumed { "reconnected" } else { "connected" },
            cfg.ctrl_addr
        );
        resumed = true;

        loop {
            if SHUTDOWN_REQUESTED.load(Ordering::SeqCst) {
                println!("[xhost-leaf] signal received, shutting down cleanly");
                break 'reconnect;
            }
            let req = match ch.recv() {
                Ok(v) => v,
                Err(e) => {
                    eprintln!(
                        "[xhost-leaf] control channel dropped ({e}); attempting reconnect..."
                    );
                    std::thread::sleep(Duration::from_millis(250));
                    continue 'reconnect;
                }
            };
            let op = req["op"].as_str().unwrap_or("");
            let args = &req["args"];
            println!("[xhost-leaf] op={op}");

            if op == "shutdown" {
                let _ = ch.send(&json!({"ok": true, "data": {}}));
                break 'reconnect;
            }

            let res: anyhow::Result<Value> = match op {
                "wait_peer_up" => {
                    let peer = args["peer"].as_str().unwrap_or("");
                    let after_seq = args["after_seq"].as_u64().unwrap_or(0);
                    rt.alive.wait_peer(peer, true, after_seq, WAIT)?;
                    Ok(json!({"seq": rt.alive.seq_of(peer)}))
                }
                "open_viewers" => {
                    let peer_terms: Vec<TermSpec> =
                        serde_json::from_value(args["peer_terms"].clone())?;
                    let viewers_per_host = args["viewers_per_host"].as_u64().unwrap_or(3) as usize;
                    let all_attach = args["all_attach"].as_bool().unwrap_or(false);
                    let run_ephemeral = args["run_ephemeral"].as_bool().unwrap_or(true);
                    last_peer_terms = peer_terms.clone();
                    let (cli_ok, stuck, failures) =
                        rt.open_viewers(&peer_terms, viewers_per_host, all_attach, run_ephemeral)?;
                    cli_attach_ok = cli_ok;
                    disconnect_stuck = stuck;
                    Ok(json!({"failures": failures}))
                }
                "run_steady_checks" => {
                    let peer = args["peer"].as_str().unwrap_or("");
                    let steady = rt.run_steady_checks(peer, cli_attach_ok, disconnect_stuck)?;
                    Ok(serde_json::to_value(steady)?)
                }
                "prepare_upgrade_watch" => {
                    let peer = args["peer"].as_str().unwrap_or("");
                    let want_gen = args["want_gen_wall"].as_u64().unwrap_or(2);
                    upgrade_prep = Some(rt.prepare_upgrade_watch(peer, want_gen)?);
                    Ok(json!({}))
                }
                "upgrade_termd" => {
                    let (ag_ms, wall_ms, new_gen) = rt.upgrade_local_termds()?;
                    Ok(json!({
                        "brain_ready_ag_ms": ag_ms,
                        "brain_ready_wall_ms": wall_ms,
                        "new_gen_wall": new_gen,
                    }))
                }
                "collect_upgrade_watch" => {
                    let prep = upgrade_prep
                        .take()
                        .ok_or_else(|| anyhow::anyhow!("missing upgrade_prep"))?;
                    let ag_ms = args["brain_ready_ag_ms"].as_f64();
                    let wall_ms = args["brain_ready_wall_ms"].as_f64();
                    let obs = rt.collect_upgrade_watch(&prep, ag_ms, wall_ms)?;
                    Ok(serde_json::to_value(obs)?)
                }
                "prepare_storm_watch" => {
                    let peer = args["peer"].as_str().unwrap_or("");
                    rt.last_restore_at = None;
                    let prep = rt.prepare_storm_watch(peer)?;
                    let seq = prep.pre_alive_seq;
                    storm_prep = Some(prep);
                    Ok(json!({"pre_alive_seq": seq}))
                }
                "wait_peer_down" => {
                    let peer = args["peer"].as_str().unwrap_or("");
                    let after_seq = args["after_seq"].as_u64().unwrap_or(0);
                    let wait_secs = args["timeout_secs"].as_u64().unwrap_or(35);
                    let seq = rt.wait_peer_down(peer, after_seq, Duration::from_secs(wait_secs))?;
                    Ok(json!({"down_seq": seq}))
                }
                "kill_offline" => {
                    let wait_gw = args["wait_gone_watcher"].as_bool().unwrap_or(true);
                    let (ag1_ms, w1_killed) = rt.kill_offline_pair(wait_gw)?;
                    Ok(json!({"ag1_ended_at_ms": ag1_ms, "w1_killed": w1_killed}))
                }
                "sigstop_bus" => {
                    rt.bus.sigstop_pair()?;
                    Ok(json!({}))
                }
                "sigcont_bus" => {
                    rt.last_restore_at = Some(Instant::now());
                    rt.bus.sigcont_pair()?;
                    Ok(json!({}))
                }
                "probe_wake" => {
                    if args["mark_restore"].as_bool().unwrap_or(true) {
                        rt.last_restore_at = Some(Instant::now());
                    }
                    let ms = rt.probe_wake()?;
                    Ok(json!({"probe_ms": ms}))
                }
                "collect_storm_watch" => {
                    let prep = storm_prep
                        .take()
                        .ok_or_else(|| anyhow::anyhow!("missing storm_prep"))?;
                    let down_seq = args["down_seq"].as_u64().unwrap_or(prep.pre_alive_seq);
                    let expect_upg = args["expect_offline_upgrade"].as_bool().unwrap_or(false);
                    let ag1 = args["offline_killed_ag1"].as_bool().unwrap_or(false);
                    let w1 = args["offline_killed_w1"].as_bool().unwrap_or(false);
                    let ho_ms = args["half_open_probe_ms"].as_f64();
                    let wait_secs = args["timeout_secs"].as_u64().unwrap_or(35);
                    let restore_at = rt.last_restore_at.take().unwrap_or(prep.started_at);
                    let obs = rt.collect_storm_watch(
                        &prep,
                        down_seq,
                        restore_at,
                        expect_upg,
                        ag1,
                        w1,
                        ho_ms,
                        Duration::from_secs(wait_secs),
                    )?;
                    Ok(serde_json::to_value(obs)?)
                }
                "check_wake_log" => {
                    let rep = rt.check_wake_log();
                    Ok(serde_json::to_value(rep)?)
                }
                "quiet_peer" => {
                    let peer = args["peer"].as_str().unwrap_or("");
                    rt.quiet_peer_terminals(peer);
                    Ok(json!({}))
                }
                "idle_connected" => {
                    let secs = args["secs"].as_u64().unwrap_or(5);
                    let res = rt.run_connected_idle_window(secs);
                    Ok(serde_json::to_value(res)?)
                }
                "idle_after_close" => {
                    let secs = args["secs"].as_u64().unwrap_or(5);
                    let res = rt.run_post_close_idle_window(secs);
                    Ok(serde_json::to_value(res)?)
                }
                "sample_snapshot" => {
                    let label = args["label"].as_str().unwrap_or("snap");
                    let peak = args["peak"].as_bool().unwrap_or(false);
                    let snap = if peak {
                        rt.sampler.peaks()
                    } else {
                        rt.snapshot(label)
                    };
                    Ok(serde_json::to_value(snap)?)
                }
                "close_viewers" => {
                    rt.close_viewers();
                    Ok(json!({}))
                }
                "reap_check" => {
                    let rem = rt.wait_local_subscribers_reaped(WAIT)?;
                    Ok(json!({"remaining": rem}))
                }
                "cap_reprobe" => {
                    let peer = args["peer"].as_str().unwrap_or("");
                    let slots = args["slots"].as_u64().unwrap_or(48) as usize;
                    let (ok, failures) = rt.run_cap_reprobe_against(peer, slots);
                    Ok(json!({"ok": ok, "failures": failures}))
                }
                "cycle_reopen_close" => {
                    let viewers_per_host = args["viewers_per_host"].as_u64().unwrap_or(3) as usize;
                    let all_attach = args["all_attach"].as_bool().unwrap_or(false);
                    let surviving: Vec<TermSpec> = last_peer_terms
                        .iter()
                        .filter(|t| {
                            !rt.offline_killed_peer_terms.contains(&(
                                t.host.clone(),
                                t.ns.clone(),
                                t.id.clone(),
                            ))
                        })
                        .cloned()
                        .collect();
                    let (_, _, failures) =
                        rt.open_viewers(&surviving, viewers_per_host, all_attach, false)?;
                    rt.close_viewers();
                    Ok(json!({"failures": failures}))
                }
                other => Err(anyhow::anyhow!("unknown xhost-leaf op {other:?}")),
            };

            let reply = match res {
                Ok(data) => json!({"ok": true, "data": data}),
                Err(e) => json!({"ok": false, "error": format!("{e:#}")}),
            };
            if let Err(e) = ch.send(&reply) {
                eprintln!("[xhost-leaf] reply send failed ({e}); reconnecting...");
                continue 'reconnect;
            }
        }
    }

    rt.stop();
    println!("[xhost-leaf] stopped cleanly");
    Ok(0)
}

// -----------------------------------------------------------------------------
// Hub orchestrator (`--xhost-hub`, runs on the Linux hub host)
// -----------------------------------------------------------------------------

pub struct HubConfig {
    pub scratch_root: PathBuf,
    pub host_name: String,
    pub peer_host: String,
    pub proxy_bind: SocketAddr,
    pub ctrl_bind: SocketAddr,
    pub ctrl_token: String,
    pub terminals_per_host: usize,
    pub viewers_per_host: usize,
    pub cycles: usize,
    pub all_attach: bool,
    pub storm_mode: String,
    pub worker_interval_ms: u64,
    pub idle_window_secs: u64,
    pub agent_bin: PathBuf,
    pub busd_bin: PathBuf,
    pub g3d_bin: PathBuf,
    pub g3d_termd_bin: PathBuf,
    pub termd_version: Option<String>,
    pub wall_viewer_cmd: Option<PathBuf>,
    pub wall_viewer_version: Option<String>,
    pub use_mock_wall: bool,
    pub report_path: Option<PathBuf>,
    pub json_report_path: Option<PathBuf>,
    pub command_line: String,
}

pub fn run_hub(cfg: HubConfig) -> anyhow::Result<CrossHostReport> {
    install_signal_handlers();
    if !matches!(cfg.storm_mode.as_str(), "proxy" | "sigstop" | "pmset") {
        bail!(
            "unknown xhost --storm-mode {:?} (expected `proxy`, `sigstop`, or `pmset`)",
            cfg.storm_mode
        );
    }

    // Bind the control listener FIRST so any occupied port fails immediately before spawning daemons.
    let ctrl_allow = IpAllowList::for_bind(cfg.ctrl_bind);
    let ctrl_listener = TcpListener::bind(cfg.ctrl_bind).map_err(|e| {
        anyhow::anyhow!(
            "xhost-hub failed to bind control port {} (port busy or unavailable): {e}",
            cfg.ctrl_bind
        )
    })?;
    let actual_ctrl_bind = ctrl_listener.local_addr()?;

    let mut rt = SideRuntime::start(SideStartConfig {
        scratch_root: cfg.scratch_root.clone(),
        is_hub: true,
        host_name: cfg.host_name.clone(),
        terminals_per_host: cfg.terminals_per_host,
        worker_interval_ms: cfg.worker_interval_ms,
        agent_bin: cfg.agent_bin,
        busd_bin: cfg.busd_bin,
        g3d_bin: cfg.g3d_bin,
        g3d_termd_bin: cfg.g3d_termd_bin,
        termd_version: cfg.termd_version,
        wall_viewer_cmd: cfg.wall_viewer_cmd,
        wall_viewer_version: cfg.wall_viewer_version,
        use_mock_wall: cfg.use_mock_wall,
        listen: Some("127.0.0.1:0".into()),
    })?;
    let hub_loopback = rt
        .bus
        .leaf_addr
        .ok_or_else(|| anyhow::anyhow!("scratch hub did not report a peer listen address"))?;

    let proxy_allow = IpAllowList::for_bind(cfg.proxy_bind);
    let proxy = BounceProxy::start_on(cfg.proxy_bind, hub_loopback, proxy_allow)?;
    let actual_proxy_bind = proxy.addr();

    eprintln!(
        "[xhost-hub] listening: BounceProxy={} -> {} | control={} (waiting up to 180s for peer {:?})",
        actual_proxy_bind, hub_loopback, actual_ctrl_bind, cfg.peer_host
    );

    let (mut ch, auth_payload) = accept_authed_leaf(
        &ctrl_listener,
        ctrl_allow,
        &cfg.ctrl_token,
        Duration::from_secs(180),
    )?;

    let peer_meta: HostMeta = serde_json::from_value(auth_payload["meta"].clone())?;
    let peer_terms: Vec<TermSpec> = serde_json::from_value(auth_payload["terminals"].clone())?;
    let peer_snap_before: ClusterSnapshot =
        serde_json::from_value(auth_payload["snap_before"].clone())?;
    let hub_meta = rt.meta();
    let hub_snap_before = rt.snapshot("before");

    // Wait event-driven until both sides observe each other `Alive { up: true }`.
    rt.alive.wait_peer(&cfg.peer_host, true, 0, WAIT)?;
    let _ = ch.call(
        "wait_peer_up",
        json!({"peer": cfg.host_name, "after_seq": 0}),
    )?;
    eprintln!(
        "[xhost-hub] bidirectional bus link LIVE: {} ({}) <-> {} ({})",
        cfg.host_name, hub_meta.os_info, cfg.peer_host, peer_meta.os_info
    );

    let mut failures: Vec<String> = Vec::new();

    // -------------------------------------------------------------------------
    // Phase 1: Bidirectional open + steady-load & protocol 1.9 invariants
    // -------------------------------------------------------------------------
    eprintln!("[xhost-hub] Phase 1: opening bidirectional viewers & steady checks");
    let (hub_cli_ok, hub_disc_stuck, hub_open_f) =
        rt.open_viewers(&peer_terms, cfg.viewers_per_host, cfg.all_attach, true)?;
    failures.extend(hub_open_f);

    let peer_open_rep = ch.call(
        "open_viewers",
        json!({
            "peer_terms": rt.terminals,
            "viewers_per_host": cfg.viewers_per_host,
            "all_attach": cfg.all_attach,
            "run_ephemeral": true,
        }),
    )?;
    if let Some(arr) = peer_open_rep["failures"].as_array() {
        for f in arr {
            if let Some(s) = f.as_str() {
                failures.push(format!("peer open_viewers: {s}"));
            }
        }
    }

    let hub_to_peer_steady = rt.run_steady_checks(&cfg.peer_host, hub_cli_ok, hub_disc_stuck)?;
    failures.extend(
        hub_to_peer_steady
            .failures
            .iter()
            .map(|s| format!("[hub->peer steady] {s}")),
    );
    let peer_to_hub_steady: SteadyCheckResult =
        serde_json::from_value(ch.call("run_steady_checks", json!({"peer": cfg.host_name}))?)?;
    failures.extend(
        peer_to_hub_steady
            .failures
            .iter()
            .map(|s| format!("[peer->hub steady] {s}")),
    );

    let hub_snap_loaded = rt.snapshot("loaded");
    let peer_snap_loaded: ClusterSnapshot = serde_json::from_value(
        ch.call("sample_snapshot", json!({"label": "loaded", "peak": false}))?,
    )?;

    // -------------------------------------------------------------------------
    // Phase 2: Live `g3d upgrade` on BOTH hosts (peer macOS AND hub Linux)
    // -------------------------------------------------------------------------
    eprintln!(
        "[xhost-hub] Phase 2a: live g3d upgrade on peer ({})",
        cfg.peer_host
    );
    let prep_peer_upg = rt.prepare_upgrade_watch(&cfg.peer_host, 2)?;
    let peer_upg_rep = ch.call("upgrade_termd", json!({}))?;
    let peer_upgrade_observed_by_hub = rt.collect_upgrade_watch(
        &prep_peer_upg,
        peer_upg_rep["brain_ready_ag_ms"].as_f64(),
        peer_upg_rep["brain_ready_wall_ms"].as_f64(),
    )?;
    failures.extend(
        peer_upgrade_observed_by_hub
            .failures
            .iter()
            .map(|s| format!("[peer upgrade] {s}")),
    );

    eprintln!(
        "[xhost-hub] Phase 2b: live g3d upgrade on hub ({})",
        cfg.host_name
    );
    let _ = ch.call(
        "prepare_upgrade_watch",
        json!({"peer": cfg.host_name, "want_gen_wall": rt.termd_wall.generation + 1}),
    )?;
    let (hub_ag_ms, hub_wall_ms, _) = rt.upgrade_local_termds()?;
    let hub_upgrade_observed_by_peer: UpgradeObserveResult = serde_json::from_value(ch.call(
        "collect_upgrade_watch",
        json!({
            "brain_ready_ag_ms": hub_ag_ms,
            "brain_ready_wall_ms": hub_wall_ms,
        }),
    )?)?;
    failures.extend(
        hub_upgrade_observed_by_peer
            .failures
            .iter()
            .map(|s| format!("[hub upgrade] {s}")),
    );

    // -------------------------------------------------------------------------
    // Phase 3: Cross-host storm (`proxy`, `sigstop`, or `pmset`)
    // -------------------------------------------------------------------------
    eprintln!(
        "[xhost-hub] Phase 3: cross-host storm mode={}",
        cfg.storm_mode
    );
    let mut hub_to_peer_half_open = None;
    let mut peer_to_hub_half_open = None;
    let mut pmset_wake_log = None;

    let (hub_to_peer_storm, peer_to_hub_storm) = match cfg.storm_mode.as_str() {
        "proxy" => {
            // Wave A: BounceProxy RST sever + offline upgrade on peer + offline kills on both.
            let hub_prep = rt.prepare_storm_watch(&cfg.peer_host)?;
            let peer_prep = ch.call("prepare_storm_watch", json!({"peer": cfg.host_name}))?;
            let peer_pre_seq = peer_prep["pre_alive_seq"].as_u64().unwrap_or(0);

            proxy.sever_rst();
            let hub_down_seq = rt.wait_peer_down(&cfg.peer_host, hub_prep.pre_alive_seq, WAIT)?;
            let peer_down_rep = ch.call(
                "wait_peer_down",
                json!({"peer": cfg.host_name, "after_seq": peer_pre_seq, "timeout_secs": 30}),
            )?;
            let peer_down_seq = peer_down_rep["down_seq"].as_u64().unwrap_or(peer_pre_seq);

            // Offline upgrade on peer (tests offline-upgrade transient lease invalidation)
            // + offline kills on BOTH sides (`ag1` + `w1`).
            let _ = ch.call("upgrade_termd", json!({}))?;
            let peer_kill = ch.call("kill_offline", json!({"wait_gone_watcher": true}))?;
            let peer_ag1_killed = peer_kill["ag1_ended_at_ms"].is_u64();
            let peer_w1_killed = peer_kill["w1_killed"].as_bool().unwrap_or(false);
            let (hub_ag1_ms, hub_w1_killed) = rt.kill_offline_pair(true)?;

            let restore_at = Instant::now();
            proxy.restore();
            let _ = ch.call("probe_wake", json!({}))?;

            let hub_obs = rt.collect_storm_watch(
                &hub_prep,
                hub_down_seq,
                restore_at,
                true,
                peer_ag1_killed,
                peer_w1_killed,
                None,
                WAIT,
            )?;
            let peer_obs: StormObserveResult = serde_json::from_value(ch.call(
                "collect_storm_watch",
                json!({
                    "down_seq": peer_down_seq,
                    "expect_offline_upgrade": false,
                    "offline_killed_ag1": hub_ag1_ms.is_some(),
                    "offline_killed_w1": hub_w1_killed,
                    "timeout_secs": 30,
                }),
            )?)?;

            // Wave B: Half-open sever + `probe("wake")` 1-RTT RST detection.
            eprintln!("[xhost-hub] Phase 3b: BounceProxy half-open + wake probe");
            let hub_ho_prep = rt.prepare_storm_watch(&cfg.peer_host)?;
            let peer_ho_prep = ch.call("prepare_storm_watch", json!({"peer": cfg.host_name}))?;
            let peer_ho_pre_seq = peer_ho_prep["pre_alive_seq"].as_u64().unwrap_or(0);

            proxy.sever_half_open();
            let probe_rep = ch.call("probe_wake", json!({"mark_restore": false}))?;
            let ho_probe_ms = probe_rep["probe_ms"].as_f64();
            let hub_ho_down = rt.wait_peer_down(&cfg.peer_host, hub_ho_prep.pre_alive_seq, WAIT)?;
            let peer_ho_down_rep = ch.call(
                "wait_peer_down",
                json!({"peer": cfg.host_name, "after_seq": peer_ho_pre_seq, "timeout_secs": 30}),
            )?;
            let peer_ho_down = peer_ho_down_rep["down_seq"]
                .as_u64()
                .unwrap_or(peer_ho_pre_seq);

            let ho_restore_at = Instant::now();
            proxy.restore();
            let _ = ch.call("probe_wake", json!({"mark_restore": true}))?;

            let hub_ho_obs = rt.collect_storm_watch(
                &hub_ho_prep,
                hub_ho_down,
                ho_restore_at,
                false,
                false,
                false,
                ho_probe_ms,
                WAIT,
            )?;
            let peer_ho_obs: StormObserveResult = serde_json::from_value(ch.call(
                "collect_storm_watch",
                json!({
                    "down_seq": peer_ho_down,
                    "expect_offline_upgrade": false,
                    "offline_killed_ag1": false,
                    "offline_killed_w1": false,
                    "half_open_probe_ms": ho_probe_ms,
                    "timeout_secs": 30,
                }),
            )?)?;
            failures.extend(
                hub_ho_obs
                    .failures
                    .iter()
                    .map(|s| format!("[hub->peer half-open] {s}")),
            );
            failures.extend(
                peer_ho_obs
                    .failures
                    .iter()
                    .map(|s| format!("[peer->hub half-open] {s}")),
            );
            hub_to_peer_half_open = Some(hub_ho_obs);
            peer_to_hub_half_open = Some(peer_ho_obs);

            (hub_obs, peer_obs)
        }
        "sigstop" => {
            let hub_prep = rt.prepare_storm_watch(&cfg.peer_host)?;
            let peer_prep = ch.call("prepare_storm_watch", json!({"peer": cfg.host_name}))?;
            let peer_pre_seq = peer_prep["pre_alive_seq"].as_u64().unwrap_or(0);

            let _ = ch.call("sigstop_bus", json!({}))?;
            let hub_down_seq =
                rt.wait_peer_down(&cfg.peer_host, hub_prep.pre_alive_seq, SIGSTOP_WAIT)?;

            // Kill hub's offline pair while peer's bus is frozen so GoneWatcher records exact ended_at_ms.
            let (hub_ag1_ms, hub_w1_killed) = rt.kill_offline_pair(true)?;

            let restore_at = Instant::now();
            let _ = ch.call("sigcont_bus", json!({}))?;
            let _ = ch.call("probe_wake", json!({}))?;

            let hub_obs = rt.collect_storm_watch(
                &hub_prep,
                hub_down_seq,
                restore_at,
                false,
                false,
                false,
                None,
                SIGSTOP_WAIT,
            )?;
            let peer_obs: StormObserveResult = serde_json::from_value(ch.call(
                "collect_storm_watch",
                json!({
                    "down_seq": peer_pre_seq,
                    "expect_offline_upgrade": false,
                    "offline_killed_ag1": hub_ag1_ms.is_some(),
                    "offline_killed_w1": hub_w1_killed,
                    "timeout_secs": 35,
                }),
            )?)?;
            (hub_obs, peer_obs)
        }
        "pmset" => {
            // Phase 4b: ONE real Mac sleep/wake — ZERO manual `probe` call!
            let hub_prep = rt.prepare_storm_watch(&cfg.peer_host)?;
            let peer_prep = ch.call("prepare_storm_watch", json!({"peer": cfg.host_name}))?;
            let peer_pre_seq = peer_prep["pre_alive_seq"].as_u64().unwrap_or(0);

            println!(
                "[xhost-hub] READY FOR REAL PMSET SLEEP/WAKE — run `tools/load-multiview-xhost-mac.sh pmset-sleep` on the Mac now (NO manual probe will be called)"
            );
            let hub_down_seq =
                rt.wait_peer_down(&cfg.peer_host, hub_prep.pre_alive_seq, PMSET_WAIT)?;
            eprintln!(
                "[xhost-hub] observed Alive({}, false) — Mac is asleep; waiting for automatic wake...",
                cfg.peer_host
            );
            let wake_wait_start = Instant::now();

            let hub_obs = rt.collect_storm_watch(
                &hub_prep,
                hub_down_seq,
                wake_wait_start,
                false,
                false,
                false,
                None,
                PMSET_WAIT,
            )?;

            // Control socket may have dropped during Mac sleep; re-accept if call fails.
            let peer_obs_val = match ch.call(
                "collect_storm_watch",
                json!({
                    "down_seq": peer_pre_seq,
                    "expect_offline_upgrade": false,
                    "offline_killed_ag1": false,
                    "offline_killed_w1": false,
                    "timeout_secs": 60,
                }),
            ) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("[xhost-hub] control channel reconnecting after Mac wake ({e})...");
                    let (new_ch, _) = accept_authed_leaf(
                        &ctrl_listener,
                        ctrl_allow,
                        &cfg.ctrl_token,
                        Duration::from_secs(60),
                    )?;
                    ch = new_ch;
                    ch.call(
                        "collect_storm_watch",
                        json!({
                            "down_seq": peer_pre_seq,
                            "expect_offline_upgrade": false,
                            "offline_killed_ag1": false,
                            "offline_killed_w1": false,
                            "timeout_secs": 60,
                        }),
                    )?
                }
            };
            let peer_obs: StormObserveResult = serde_json::from_value(peer_obs_val)?;

            let wl: WakeLogReport = serde_json::from_value(ch.call("check_wake_log", json!({}))?)?;
            if !wl.found_wake_or_network {
                failures.push(
                    "pmset sleep/wake did not record an automatic os_macos.rs wake/network probe in Mac scratch bus.log".into(),
                );
            }
            pmset_wake_log = Some(wl);
            (hub_obs, peer_obs)
        }
        other => bail!("unexpected storm_mode {other:?}"),
    };

    failures.extend(
        hub_to_peer_storm
            .failures
            .iter()
            .map(|s| format!("[hub->peer storm] {s}")),
    );
    failures.extend(
        peer_to_hub_storm
            .failures
            .iter()
            .map(|s| format!("[peer->hub storm] {s}")),
    );

    let hub_snap_after_storm = rt.snapshot("after_storm");
    let peer_snap_after_storm: ClusterSnapshot = serde_json::from_value(ch.call(
        "sample_snapshot",
        json!({"label": "after_storm", "peak": false}),
    )?)?;

    // -------------------------------------------------------------------------
    // Phase 4: Quiet PTYs + 5 s idle CPU/wake-up & t137 idle-role check on BOTH hosts
    // -------------------------------------------------------------------------
    eprintln!(
        "[xhost-hub] Phase 4: quieting PTYs & running {}s idle window on both hosts",
        cfg.idle_window_secs
    );
    rt.quiet_peer_terminals(&cfg.peer_host);
    let _ = ch.call("quiet_peer", json!({"peer": cfg.host_name}))?;

    let hub_idle_connected = rt.run_connected_idle_window(cfg.idle_window_secs);
    failures.extend(
        hub_idle_connected
            .failures
            .iter()
            .map(|s| format!("[hub idle] {s}")),
    );
    let peer_idle_connected: IdleCheckResult =
        serde_json::from_value(ch.call("idle_connected", json!({"secs": cfg.idle_window_secs}))?)?;
    failures.extend(
        peer_idle_connected
            .failures
            .iter()
            .map(|s| format!("[peer idle] {s}")),
    );

    // -------------------------------------------------------------------------
    // Phase 5: Close, reap, cap re-probe & multi-cycle FD stability on BOTH hosts
    // -------------------------------------------------------------------------
    eprintln!("[xhost-hub] Phase 5: close, reap, cap re-probe & multi-cycle FD checks");
    let mut hub_cycle_after_close = Vec::new();
    let mut peer_cycle_after_close = Vec::new();

    rt.close_viewers();
    let _ = ch.call("close_viewers", json!({}))?;

    let hub_leaked_subscribers = rt.wait_local_subscribers_reaped(WAIT)?;
    let peer_reap_rep = ch.call("reap_check", json!({}))?;
    let peer_leaked_subscribers = peer_reap_rep["remaining"].as_u64().unwrap_or(0) as usize;
    if hub_leaked_subscribers > 0 {
        failures.push(format!(
            "hub still had {hub_leaked_subscribers} remote subscribers after close"
        ));
    }
    if peer_leaked_subscribers > 0 {
        failures.push(format!(
            "peer still had {peer_leaked_subscribers} remote subscribers after close"
        ));
    }

    // Cap re-probe in both directions (48 attach subs -> close -> reap).
    let (hub_cap_reprobe_ok, hub_cap_f) =
        rt.run_cap_reprobe_against(&cfg.peer_host, agent_bus::MAX_SCREEN_STREAMS);
    failures.extend(hub_cap_f);
    let _ = ch.call("reap_check", json!({}))?;
    let peer_cap_rep = ch.call(
        "cap_reprobe",
        json!({"peer": cfg.host_name, "slots": agent_bus::MAX_SCREEN_STREAMS}),
    )?;
    let peer_cap_reprobe_ok = peer_cap_rep["ok"].as_bool().unwrap_or(false);
    if let Some(arr) = peer_cap_rep["failures"].as_array() {
        for f in arr {
            if let Some(s) = f.as_str() {
                failures.push(s.to_string());
            }
        }
    }
    let _ = rt.wait_local_subscribers_reaped(WAIT)?;

    hub_cycle_after_close.push(rt.snapshot("after_close_cycle_1"));
    peer_cycle_after_close.push(serde_json::from_value(ch.call(
        "sample_snapshot",
        json!({"label": "after_close_cycle_1", "peak": false}),
    )?)?);

    for cycle in 2..=cfg.cycles {
        eprintln!(
            "[xhost-hub] Phase 5 cycle {cycle}/{}: reopen -> close -> reap",
            cfg.cycles
        );
        let surviving_peer: Vec<TermSpec> = peer_terms
            .iter()
            .filter(|t| {
                !rt.offline_killed_peer_terms.contains(&(
                    t.host.clone(),
                    t.ns.clone(),
                    t.id.clone(),
                ))
            })
            .cloned()
            .collect();
        let (_, _, f_open) =
            rt.open_viewers(&surviving_peer, cfg.viewers_per_host, cfg.all_attach, false)?;
        failures.extend(f_open);
        let c_rep = ch.call(
            "cycle_reopen_close",
            json!({
                "viewers_per_host": cfg.viewers_per_host,
                "all_attach": cfg.all_attach,
            }),
        )?;
        if let Some(arr) = c_rep["failures"].as_array() {
            for f in arr {
                if let Some(s) = f.as_str() {
                    failures.push(format!("peer cycle {cycle}: {s}"));
                }
            }
        }
        rt.close_viewers();
        let rem_h = rt.wait_local_subscribers_reaped(WAIT)?;
        let rem_p = ch.call("reap_check", json!({}))?["remaining"]
            .as_u64()
            .unwrap_or(0) as usize;
        if rem_h > 0 || rem_p > 0 {
            failures.push(format!(
                "cycle {cycle} left remote subscribers (hub={rem_h}, peer={rem_p})"
            ));
        }
        hub_cycle_after_close.push(rt.snapshot(&format!("after_close_cycle_{cycle}")));
        peer_cycle_after_close.push(serde_json::from_value(ch.call(
            "sample_snapshot",
            json!({"label": format!("after_close_cycle_{cycle}"), "peak": false}),
        )?)?);
    }

    let hub_snap_peak = rt.sampler.peaks();
    let peer_snap_peak: ClusterSnapshot = serde_json::from_value(
        ch.call("sample_snapshot", json!({"label": "peak", "peak": true}))?,
    )?;
    let hub_idle_after_close = rt.run_post_close_idle_window(cfg.idle_window_secs);
    let peer_idle_after_close: IdleWindowReport = serde_json::from_value(
        ch.call("idle_after_close", json!({"secs": cfg.idle_window_secs}))?,
    )?;

    // Cleanly shut down peer, proxy, control listener, and hub scratch daemons.
    let _ = ch.call("shutdown", json!({}));
    drop(ch);
    drop(ctrl_listener);
    drop(proxy);
    rt.stop();

    let passed = failures.is_empty()
        && hub_to_peer_steady.torn_frames == 0
        && peer_to_hub_steady.torn_frames == 0
        && hub_to_peer_steady.wall_vt_errors == 0
        && peer_to_hub_steady.wall_vt_errors == 0
        && hub_to_peer_steady.order_violations == 0
        && peer_to_hub_steady.order_violations == 0
        && hub_to_peer_steady.role_push_violations == 0
        && peer_to_hub_steady.role_push_violations == 0
        && hub_to_peer_steady.coalesced_repaint_busy_errors == 0
        && peer_to_hub_steady.coalesced_repaint_busy_errors == 0
        && hub_to_peer_steady.direct_sync_misordered == 0
        && peer_to_hub_steady.direct_sync_misordered == 0
        && hub_to_peer_steady.stuck_mouse_grabs == 0
        && peer_to_hub_steady.stuck_mouse_grabs == 0
        && hub_idle_connected.idle_spurious_role_events == 0
        && peer_idle_connected.idle_spurious_role_events == 0
        && hub_idle_connected.idle_role_mismatches == 0
        && peer_idle_connected.idle_role_mismatches == 0
        && hub_leaked_subscribers == 0
        && peer_leaked_subscribers == 0
        && hub_cap_reprobe_ok
        && peer_cap_reprobe_ok;

    let report = CrossHostReport {
        timestamp_utc: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        command: cfg.command_line,
        storm_mode: cfg.storm_mode,
        proxy_bind: actual_proxy_bind.to_string(),
        ctrl_bind: actual_ctrl_bind.to_string(),
        terminals_per_host: cfg.terminals_per_host,
        viewers_per_host: cfg.viewers_per_host,
        cycles: cfg.cycles,
        hub_meta,
        peer_meta,
        passed,
        failures,
        hub_to_peer_steady,
        peer_to_hub_steady,
        peer_upgrade_observed_by_hub,
        hub_upgrade_observed_by_peer,
        hub_to_peer_storm,
        peer_to_hub_storm,
        hub_to_peer_half_open,
        peer_to_hub_half_open,
        pmset_wake_log,
        hub_leaked_subscribers,
        peer_leaked_subscribers,
        hub_cap_reprobe_ok,
        peer_cap_reprobe_ok,
        hub_snap_before,
        hub_snap_loaded,
        hub_snap_after_storm,
        hub_snap_peak,
        hub_cycle_after_close,
        hub_idle_connected,
        hub_idle_after_close,
        peer_snap_before,
        peer_snap_loaded,
        peer_snap_after_storm,
        peer_snap_peak,
        peer_cycle_after_close,
        peer_idle_connected,
        peer_idle_after_close,
    };

    if let Some(ref p) = cfg.report_path {
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(p, report.render_markdown())?;
        eprintln!("[xhost-hub] wrote markdown report to {}", p.display());
    }
    if let Some(ref p) = cfg.json_report_path {
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(p, serde_json::to_string_pretty(&report)?)?;
        eprintln!("[xhost-hub] wrote json report to {}", p.display());
    }
    Ok(report)
}

impl CrossHostReport {
    pub fn render_markdown(&self) -> String {
        let mut s = String::with_capacity(12 * 1024);
        let verdict = if self.passed { "PASS" } else { "FAIL" };
        let _ = writeln!(
            s,
            "# P2-load-1 Stage 4 Cross-Host Report (`{}`) — **{verdict}**\n",
            self.storm_mode
        );

        let _ = writeln!(s, "## Run Metadata & Versions\n");
        let _ = writeln!(s, "- **Timestamp (UTC):** {}", self.timestamp_utc);
        let _ = writeln!(s, "- **Command:** `{}`", self.command);
        let _ = writeln!(
            s,
            "- **Transport:** `BounceProxy={}` | control=`{}` | storm=`{}` | {} terminals/host, {} viewers/direction, {} cycles",
            self.proxy_bind,
            self.ctrl_bind,
            self.storm_mode,
            self.terminals_per_host,
            self.viewers_per_host,
            self.cycles
        );
        let _ = writeln!(
            s,
            "- **Hub (`{}`):** {} | CPUs: {} | `NOFILE`: {}/{} | agent `{}` | g3d-termd `{}` | wall `{}` ({}) | git `{}`",
            self.hub_meta.host,
            self.hub_meta.os_info,
            self.hub_meta.cpu_count,
            self.hub_meta.nofile_soft,
            self.hub_meta.nofile_hard,
            self.hub_meta.agent_version,
            self.hub_meta.termd_version,
            self.hub_meta.wall_viewer_mode,
            self.hub_meta
                .wall_viewer_version
                .as_deref()
                .unwrap_or("n/a"),
            self.hub_meta.git_sha
        );
        let _ = writeln!(
            s,
            "- **Peer (`{}`):** {} | CPUs: {} | `NOFILE`: {}/{} | agent `{}` | g3d-termd `{}` | wall `{}` ({}) | git `{}`\n",
            self.peer_meta.host,
            self.peer_meta.os_info,
            self.peer_meta.cpu_count,
            self.peer_meta.nofile_soft,
            self.peer_meta.nofile_hard,
            self.peer_meta.agent_version,
            self.peer_meta.termd_version,
            self.peer_meta.wall_viewer_mode,
            self.peer_meta
                .wall_viewer_version
                .as_deref()
                .unwrap_or("n/a"),
            self.peer_meta.git_sha
        );

        let _ = writeln!(s, "## Per-Direction Reconnect-Storm Latency (ms)\n");
        write_storm_table(
            &mut s,
            &format!(
                "{} -> {} (primary `{}`)",
                self.hub_meta.host, self.peer_meta.host, self.storm_mode
            ),
            &self.hub_to_peer_storm,
        );
        write_storm_table(
            &mut s,
            &format!(
                "{} -> {} (primary `{}`)",
                self.peer_meta.host, self.hub_meta.host, self.storm_mode
            ),
            &self.peer_to_hub_storm,
        );
        if let Some(ref ho) = self.hub_to_peer_half_open {
            write_storm_table(
                &mut s,
                &format!(
                    "{} -> {} (half-open + wake probe)",
                    self.hub_meta.host, self.peer_meta.host
                ),
                ho,
            );
        }
        if let Some(ref ho) = self.peer_to_hub_half_open {
            write_storm_table(
                &mut s,
                &format!(
                    "{} -> {} (half-open + wake probe)",
                    self.peer_meta.host, self.hub_meta.host
                ),
                ho,
            );
        }
        if let Some(ref wl) = self.pmset_wake_log {
            let _ = writeln!(
                s,
                "### Real `pmset` Sleep/Wake `os_macos.rs` Log Evidence\n- **Automatic wake/network probe logged:** `{}` ({} matching lines)",
                wl.found_wake_or_network,
                wl.matching_lines.len()
            );
            for line in wl.matching_lines.iter().take(12) {
                let _ = writeln!(s, "  - `{line}`");
            }
            let _ = writeln!(s);
        }

        let _ = writeln!(s, "## Live `g3d upgrade` Latency Per Host (ms)\n");
        write_upgrade_table(
            &mut s,
            &format!(
                "Peer (`{}`, g3d-termd `{}`) observed by `{}`",
                self.peer_meta.host, self.peer_meta.termd_version, self.hub_meta.host
            ),
            &self.peer_upgrade_observed_by_hub,
        );
        write_upgrade_table(
            &mut s,
            &format!(
                "Hub (`{}`, g3d-termd `{}`) observed by `{}`",
                self.hub_meta.host, self.hub_meta.termd_version, self.peer_meta.host
            ),
            &self.hub_upgrade_observed_by_peer,
        );

        let _ = writeln!(s, "## Per-Direction Invariants & Defect Counts\n");
        let _ = writeln!(
            s,
            "| Check | {} -> {} | {} -> {} |",
            self.hub_meta.host, self.peer_meta.host, self.peer_meta.host, self.hub_meta.host
        );
        let _ = writeln!(s, "|---|---:|---:|");
        let h = &self.hub_to_peer_steady;
        let p = &self.peer_to_hub_steady;
        let _ = writeln!(
            s,
            "| Frames / repaints checked | {} / {} | {} / {} |",
            h.frames_checked, h.repaints_checked, p.frames_checked, p.repaints_checked
        );
        let _ = writeln!(
            s,
            "| Markers checked / torn frames | {} / {} | {} / {} |",
            h.markers_checked, h.torn_frames, p.markers_checked, p.torn_frames
        );
        let _ = writeln!(
            s,
            "| Wall panels / VT errors | {} / {} | {} / {} |",
            h.wall_panels_checked, h.wall_vt_errors, p.wall_panels_checked, p.wall_vt_errors
        );
        let _ = writeln!(
            s,
            "| Event order violations / `owner_seq` checked | {} / {} | {} / {} |",
            h.order_violations, h.owner_seq_checked, p.order_violations, p.owner_seq_checked
        );
        let _ = writeln!(
            s,
            "| t137 role-push checked / violations | {} / {} | {} / {} |",
            h.role_push_checked,
            h.role_push_violations,
            p.role_push_checked,
            p.role_push_violations
        );
        let _ = writeln!(
            s,
            "| t137 idle handles / spurious / mismatches | {} / {} / {} | {} / {} / {} |",
            self.hub_idle_connected.idle_role_handles_checked,
            self.hub_idle_connected.idle_spurious_role_events,
            self.hub_idle_connected.idle_role_mismatches,
            self.peer_idle_connected.idle_role_handles_checked,
            self.peer_idle_connected.idle_spurious_role_events,
            self.peer_idle_connected.idle_role_mismatches
        );
        let _ = writeln!(
            s,
            "| t142 coalesced repaints / `busy` errors | {} / {} | {} / {} |",
            h.coalesced_repaints_checked,
            h.coalesced_repaint_busy_errors,
            p.coalesced_repaints_checked,
            p.coalesced_repaint_busy_errors
        );
        let _ = writeln!(
            s,
            "| Direct `Op::Sync` checked / misordered | {} / {} | {} / {} |",
            h.direct_syncs_checked,
            h.direct_sync_misordered,
            p.direct_syncs_checked,
            p.direct_sync_misordered
        );
        let _ = writeln!(
            s,
            "| Mouse press / release / stuck grabs | {} / {} / {} | {} / {} / {} |",
            h.mouse_presses,
            h.mouse_releases,
            h.stuck_mouse_grabs,
            p.mouse_presses,
            p.mouse_releases,
            p.stuck_mouse_grabs
        );
        let _ = writeln!(
            s,
            "| CLI `agent attach` round-trip | {} | {} |",
            h.cli_attach_ok, p.cli_attach_ok
        );
        let _ = writeln!(
            s,
            "| Cap re-probe (48 slots) / leaked subs after close | {} / {} | {} / {} |\n",
            self.hub_cap_reprobe_ok,
            self.hub_leaked_subscribers,
            self.peer_cap_reprobe_ok,
            self.peer_leaked_subscribers
        );

        let _ = writeln!(s, "## Resource Usage — Hub (`{}`)\n", self.hub_meta.host);
        write_host_resource_tables(
            &mut s,
            &self.hub_snap_before,
            &self.hub_snap_loaded,
            &self.hub_snap_after_storm,
            &self.hub_snap_peak,
            &self.hub_cycle_after_close,
        );
        write_idle_table(
            &mut s,
            &format!("Hub (`{}`) — Connected Quiet", self.hub_meta.host),
            &self.hub_idle_connected.report,
        );
        write_idle_table(
            &mut s,
            &format!("Hub (`{}`) — Post-Close Idle", self.hub_meta.host),
            &self.hub_idle_after_close,
        );

        let _ = writeln!(s, "## Resource Usage — Peer (`{}`)\n", self.peer_meta.host);
        write_host_resource_tables(
            &mut s,
            &self.peer_snap_before,
            &self.peer_snap_loaded,
            &self.peer_snap_after_storm,
            &self.peer_snap_peak,
            &self.peer_cycle_after_close,
        );
        write_idle_table(
            &mut s,
            &format!("Peer (`{}`) — Connected Quiet", self.peer_meta.host),
            &self.peer_idle_connected.report,
        );
        write_idle_table(
            &mut s,
            &format!("Peer (`{}`) — Post-Close Idle", self.peer_meta.host),
            &self.peer_idle_after_close,
        );

        if !self.failures.is_empty() {
            let _ = writeln!(s, "## Failures ({})\n", self.failures.len());
            for f in &self.failures {
                let _ = writeln!(s, "- {f}");
            }
            let _ = writeln!(s);
        }
        s
    }
}

fn write_lat_row(out: &mut String, label: &str, st: &LatencyStats) {
    if st.n == 0 {
        let _ = writeln!(out, "| {label} | 0 | n/a | n/a | n/a | n/a |");
    } else {
        let _ = writeln!(
            out,
            "| {label} | {} | {:.1} | {:.1} | {:.1} | {:.1} |",
            st.n, st.p50_ms, st.p95_ms, st.p99_ms, st.max_ms
        );
    }
}

fn write_storm_table(out: &mut String, title: &str, st: &StormObserveResult) {
    let _ = writeln!(out, "### {title}\n");
    let _ = writeln!(out, "| Metric | n | p50 | p95 | p99 | max |");
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|");
    write_lat_row(out, "`Alive(up)` -> `EVENT link live`", &st.alive_to_live);
    write_lat_row(
        out,
        "`Alive(up)` -> `REPAINT` applied",
        &st.alive_to_repaint,
    );
    write_lat_row(
        out,
        "Restore/wake -> `REPAINT` applied",
        &st.restore_to_repaint,
    );
    write_lat_row(
        out,
        "Wall-viewer: restore/wake -> `REPAINT`",
        &st.wall_to_repaint,
    );
    write_lat_row(
        out,
        "Offline ended (`ld-ag` exact)",
        &st.alive_to_ended_exact,
    );
    write_lat_row(
        out,
        "Offline ended (`ld-wall` approx)",
        &st.alive_to_ended_approx,
    );
    if let Some(ms) = st.half_open_wake_probe_ms {
        let _ = writeln!(out, "\n- Half-open wake `probe` RTT: **{ms:.1} ms**");
    }
    let _ = writeln!(
        out,
        "- Mouse cleared after storm: `{}` | same-gen lease recalled: `{:?}` | offline-upgrade lease invalidated: `{:?}`\n",
        st.mouse_cleared_after_storm,
        st.same_gen_lease_recalled,
        st.offline_upgrade_lease_not_recalled
    );
}

fn write_upgrade_table(out: &mut String, title: &str, u: &UpgradeObserveResult) {
    let _ = writeln!(out, "### {title}\n");
    let _ = writeln!(
        out,
        "- Brain ready: `ld-ag`={:?} ms, `ld-wall`={:?} ms | intervening `reconnecting`: `{}` | lease invalidated: `{}`\n",
        u.brain_ready_ag_ms.map(|v| (v * 10.0).round() / 10.0),
        u.brain_ready_wall_ms.map(|v| (v * 10.0).round() / 10.0),
        u.intervening_reconnecting,
        u.lease_invalidated
    );
    let _ = writeln!(out, "| Metric | n | p50 | p95 | p99 | max |");
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|");
    write_lat_row(out, "Upgrade -> `EVENT link live` (`G+1`)", &u.to_live_gen);
    write_lat_row(out, "Upgrade -> Mux `REPAINT` (`G+1`)", &u.to_repaint);
    write_lat_row(out, "Upgrade -> Wall `REPAINT` (`G+1`)", &u.wall_to_repaint);
    let _ = writeln!(out);
}

fn fmt_mb(bytes: u64) -> String {
    format!("{:.1}", (bytes as f64) / (1024.0 * 1024.0))
}

fn write_host_resource_tables(
    out: &mut String,
    before: &ClusterSnapshot,
    loaded: &ClusterSnapshot,
    after_storm: &ClusterSnapshot,
    peak: &ClusterSnapshot,
    cycles: &[ClusterSnapshot],
) {
    if !before.supported && !loaded.supported {
        let _ = writeln!(out, "_Resource sampling not supported on this OS._\n");
        return;
    }
    let roles = [
        ProcRole::TermdHolder,
        ProcRole::TermdBrain,
        ProcRole::AgentBusd,
        ProcRole::AgentBusRun,
        ProcRole::WallViewer,
    ];
    let last_close = cycles.last();
    let _ = writeln!(
        out,
        "| Role | Procs | Before RSS (MB) | Loaded RSS (MB) | After-Storm RSS (MB) | Peak HWM (MB) | Before FDs | Loaded FDs | After-Storm FDs | After-Close FDs |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for role in roles {
        let b = before.roles.get(&role);
        let l = loaded.roles.get(&role);
        let a = after_storm.roles.get(&role);
        let pk = peak.roles.get(&role);
        let c = last_close.and_then(|s| s.roles.get(&role));
        let procs = l.or(b).map_or(0, |r| r.procs);
        if procs == 0 {
            continue;
        }
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            role.label(),
            procs,
            b.map_or("n/a".into(), |r| fmt_mb(r.total_rss_bytes)),
            l.map_or("n/a".into(), |r| fmt_mb(r.total_rss_bytes)),
            a.map_or("n/a".into(), |r| fmt_mb(r.total_rss_bytes)),
            pk.map_or("n/a".into(), |r| fmt_mb(r.max_hwm_bytes)),
            b.map_or("n/a".into(), |r| r.total_fds.to_string()),
            l.map_or("n/a".into(), |r| r.total_fds.to_string()),
            a.map_or("n/a".into(), |r| r.total_fds.to_string()),
            c.map_or("n/a".into(), |r| r.total_fds.to_string()),
        );
    }
    if cycles.len() >= 2 {
        let _ = writeln!(out, "\nMulti-cycle FD check (open -> close):");
        for role in [
            ProcRole::TermdHolder,
            ProcRole::AgentBusd,
            ProcRole::AgentBusRun,
        ] {
            let vals: Vec<String> = cycles
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    format!(
                        "c{}={}",
                        i + 1,
                        s.roles
                            .get(&role)
                            .map_or("n/a".into(), |r| r.total_fds.to_string())
                    )
                })
                .collect();
            let _ = writeln!(out, "- {}: {}", role.label(), vals.join(", "));
        }
    }
    let _ = writeln!(out);
}

fn write_idle_table(out: &mut String, title: &str, rep: &IdleWindowReport) {
    let _ = writeln!(out, "### {title} ({:.1}s)\n", rep.window_secs);
    if !rep.supported {
        let _ = writeln!(out, "_Idle sampling not supported on this OS._\n");
        return;
    }
    let has_macos_wkups = rep
        .roles
        .values()
        .any(|r| r.interrupt_wkups_per_sec.is_some() || r.pkg_idle_wkups_per_sec.is_some());
    if has_macos_wkups {
        let _ = writeln!(
            out,
            "| Role | Procs | Mean CPU % | Max CPU % | csw/s | int_wkup/s | pkg_idle_wkup/s |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
        for (role, st) in &rep.roles {
            let _ = writeln!(
                out,
                "| {} | {} | {:.2} | {:.2} | {:.1} | {} | {} |",
                role.label(),
                st.procs,
                st.mean_cpu_pct,
                st.max_cpu_pct,
                st.vol_ctxt_per_sec,
                st.interrupt_wkups_per_sec
                    .map_or("n/a".into(), |v| format!("{v:.1}")),
                st.pkg_idle_wkups_per_sec
                    .map_or("n/a".into(), |v| format!("{v:.1}")),
            );
        }
    } else {
        let _ = writeln!(
            out,
            "| Role | Procs | Mean CPU % | Max CPU % | vol_ctxt/s | nonvol_ctxt/s |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|");
        for (role, st) in &rep.roles {
            let _ = writeln!(
                out,
                "| {} | {} | {:.2} | {:.2} | {:.1} | {:.1} |",
                role.label(),
                st.procs,
                st.mean_cpu_pct,
                st.max_cpu_pct,
                st.vol_ctxt_per_sec,
                st.nonvol_ctxt_per_sec,
            );
        }
    }
    if !rep.thread_breakdown.is_empty() {
        let _ = writeln!(
            out,
            "\nPer-thread wake-up attribution (Linux `/proc/<pid>/task/*`):"
        );
        for (role, rows) in &rep.thread_breakdown {
            let top: Vec<String> = rows
                .iter()
                .filter(|r| r.total_vol_ctxt_per_sec >= 0.5 || r.total_cpu_pct >= 0.1)
                .take(6)
                .map(|r| {
                    format!(
                        "`{}`(x{}): {:.1}/s ({:.2}%)",
                        r.comm, r.threads, r.total_vol_ctxt_per_sec, r.total_cpu_pct
                    )
                })
                .collect();
            if !top.is_empty() {
                let _ = writeln!(out, "- {}: {}", role.label(), top.join(", "));
            }
        }
    }
    let _ = writeln!(out);
}

fn read_cmd_stdout(bin: &Path, args: &[&str]) -> String {
    Command::new(bin)
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

fn read_nofile_limits() -> (u64, u64) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_checks_exact_bytes() {
        assert!(constant_time_eq(b"abcdef0123", b"abcdef0123"));
        assert!(!constant_time_eq(b"abcdef0123", b"abcdef0124"));
        assert!(!constant_time_eq(b"short", b"longer"));
    }

    #[test]
    fn parse_wake_log_distinguishes_startup_from_real_wake() {
        let startup_only = "INFO listening for macOS IOKit system wake events\nINFO listening for macOS NWPathMonitor network path changes\n";
        let r0 = parse_wake_log(startup_only);
        assert!(!r0.found_wake_or_network);

        let with_wake = format!(
            "{startup_only}INFO reason=\"wake\" closed=1 transmitted=true redial_woken=true linked=0 bus probe completed\n"
        );
        let r1 = parse_wake_log(&with_wake);
        assert!(r1.found_wake_or_network);
        assert!(r1.matching_lines.len() >= 3);
    }

    #[test]
    fn init_and_trust_scratch_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let hub_root = dir.path().join("hx");
        let leaf_root = dir.path().join("lx");
        let hub_pub = dir.path().join("hub.pub.json");
        let leaf_pub = dir.path().join("leaf.pub.json");
        let tok_path = dir.path().join("tok.txt");

        init_scratch_host(
            &hub_root,
            true,
            "hub-t",
            Some("tls://127.0.0.1:5201"),
            &hub_pub,
            Some(&tok_path),
        )
        .unwrap();
        init_scratch_host(&leaf_root, false, "leaf-t", None, &leaf_pub, None).unwrap();

        trust_scratch_peer(&hub_root, true, &leaf_pub).unwrap();
        trust_scratch_peer(&leaf_root, false, &hub_pub).unwrap();

        let tok = std::fs::read_to_string(&tok_path).unwrap();
        assert_eq!(tok.trim().len(), 64);
    }
}
