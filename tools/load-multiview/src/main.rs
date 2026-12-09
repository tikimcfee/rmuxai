//! Multi-viewer, multi-host load test and simulated-wake reconnect storm harness
//! (`P2-load-1`, task `t133`). Runs strictly on scratch `g3d-termd` daemons and
//! scratch `agent bus run` / `agent-busd` routers.

mod metrics;
mod proxy;
mod pty_worker;
mod report;
mod runner;
mod stream_runner;
mod stream_viewer;
mod topology;
mod viewer;
mod vt;
mod wall_viewer;
mod xhost;

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;

#[derive(Parser, Debug)]
#[command(
    name = "load-multiview",
    about = "Scratch multi-viewer, multi-host load test and wake-reconnect storm (P2-load-1)"
)]
struct Cli {
    /// Preset topology: `small` (1 hub + 2 leaves, 8 terminals) or `spec` (1 hub + 3 leaves, 64 terminals, 48 streams/host).
    #[arg(long, default_value = "small")]
    preset: String,

    /// Transport mode: `mux` (legacy `bus/mux.sock` 1.9) or `stream` (Stage 1.5 `bus/stream.sock` + `g3d-termd` 1.10).
    #[arg(long, default_value = "mux")]
    transport: String,

    /// Override number of leaf hosts (default: 2 for small, 3 for spec).
    #[arg(long)]
    leaves: Option<usize>,

    /// Override terminals per serving host (default: 4 for small, 16 for spec).
    #[arg(long)]
    terminals_per_host: Option<usize>,

    /// Override concurrent viewer connections subscribing to each serving host (default: 2 for small, 3 for spec).
    #[arg(long)]
    viewers_per_host: Option<usize>,

    /// Make all remote subscriptions `attach` (pushing 48/48 input sessions on spec).
    #[arg(long)]
    all_attach: bool,

    /// Number of open/load/close cycles to run (default: 1 for small, 2 for spec) to distinguish
    /// one-time FD steps from per-cycle leaks.
    #[arg(long)]
    cycles: Option<usize>,

    /// Storm link-sever mechanism: `proxy` (per-leaf BounceProxy RST + half-open), `sigstop` (sleeping-laptop SIGSTOP/SIGCONT), or `both` (mixed simultaneous proxy + SIGSTOP).
    #[arg(long, default_value = "proxy")]
    storm_mode: String,

    /// Steady-output PTY worker cadence in milliseconds.
    #[arg(long, default_value_t = 120)]
    worker_interval_ms: u64,

    /// Idle CPU measurement window in seconds (telemetry window only; 0 skips).
    #[arg(long, default_value_t = 5)]
    idle_window_secs: u64,

    /// Short scratch root directory under /tmp (must keep bus.sock/mux.sock under 103 bytes).
    #[arg(long)]
    scratch_root: Option<PathBuf>,

    /// Path to workspace-built `agent` binary.
    #[arg(long)]
    agent_bin: Option<PathBuf>,

    /// Path to workspace-built `agent-busd` binary.
    #[arg(long)]
    busd_bin: Option<PathBuf>,

    /// Path to `g3d` 1.9 CLI binary.
    #[arg(long)]
    g3d_bin: Option<PathBuf>,

    /// Path to `g3d-termd` 1.9 daemon binary (env: G3D_TERMD_BIN).
    #[arg(long, env = "G3D_TERMD_BIN")]
    g3d_termd_bin: Option<PathBuf>,

    /// Optional external wall-viewer binary speaking the JSONL v1 seam (for glyph3d-rs t132).
    #[arg(long)]
    wall_viewer_cmd: Option<PathBuf>,

    /// Optional version/revision label for the external wall-viewer (e.g. `glyph3d-rs 7d15841a`).
    #[arg(long)]
    wall_viewer_version: Option<String>,

    /// Optional version/revision label for `g3d-termd` (e.g. `8be0cf9`).
    #[arg(long)]
    termd_version: Option<String>,

    /// Exercise the JSONL v1 wall-viewer seam using the built-in mock wall-viewer subprocess.
    #[arg(long)]
    exercise_wall_seam: bool,

    /// Write Markdown report to this path.
    #[arg(long)]
    report: Option<PathBuf>,

    /// Write machine-readable JSON report to this path.
    #[arg(long)]
    json_report: Option<PathBuf>,

    /// Original driver command line to record verbatim in the report header.
    #[arg(long)]
    recorded_cmd: Option<String>,

    // --- Stage 4 cross-host modes ---
    /// Initialize a scratch cross-host hub identity and export its public bundle.
    #[arg(long)]
    xhost_hub_init: bool,

    /// Trust a peer public bundle in the scratch cross-host hub directory.
    #[arg(long)]
    xhost_hub_trust: bool,

    /// Initialize a scratch cross-host leaf identity and export its public bundle.
    #[arg(long)]
    xhost_leaf_init: bool,

    /// Trust a hub public bundle in the scratch cross-host leaf directory.
    #[arg(long)]
    xhost_leaf_trust: bool,

    /// Run as the Stage 4 cross-host hub orchestrator (Linux hub side).
    #[arg(long)]
    xhost_hub: bool,

    /// Run as the Stage 4 cross-host leaf supervisor (Mac side).
    #[arg(long)]
    xhost_leaf: bool,

    /// Scratch host name for cross-host mode (e.g. `hub-x` or `mac-x`).
    #[arg(long)]
    host_name: Option<String>,

    /// Expected remote peer host name for `--xhost-hub` (e.g. `mac-x`).
    #[arg(long)]
    peer_host: Option<String>,

    /// Hub proxy TLS URL recorded in the exported hub bundle (`tls://<lan-ip>:<port>`).
    #[arg(long)]
    proxy_url: Option<String>,

    /// Output path for exported public bundle JSON (`--xhost-*-init`).
    #[arg(long)]
    export_pub: Option<PathBuf>,

    /// Optional output path for generated 256-bit hex control token (`--xhost-hub-init`).
    #[arg(long)]
    token_out: Option<PathBuf>,

    /// Input path to peer public bundle JSON (`--xhost-*-trust`).
    #[arg(long)]
    peer_pub: Option<PathBuf>,

    /// Bind address for `BounceProxy` in `--xhost-hub` (e.g. `<lan-ip>:5201`).
    #[arg(long)]
    proxy_bind: Option<SocketAddr>,

    /// Bind address for the token-authenticated control listener in `--xhost-hub` (e.g. `<lan-ip>:8080`).
    #[arg(long)]
    ctrl_bind: Option<SocketAddr>,

    /// Remote hub control address for `--xhost-leaf` (e.g. `<lan-ip>:8080`).
    #[arg(long)]
    ctrl_addr: Option<SocketAddr>,

    /// Pre-shared 256-bit hex control token (or set via `--ctrl-token-file`).
    #[arg(long)]
    ctrl_token: Option<String>,

    /// File containing the pre-shared hex control token (safer than passing on argv).
    #[arg(long)]
    ctrl_token_file: Option<PathBuf>,

    // --- Internal multi-call modes ---
    #[arg(long, hide = true)]
    pty_worker: bool,
    #[arg(long, hide = true, default_value = "steady")]
    worker_mode: String,
    #[arg(long, hide = true, default_value_t = 0)]
    worker_term_idx: usize,
    #[arg(long, hide = true)]
    worker_log: Option<PathBuf>,

    #[arg(long, hide = true)]
    mock_wall_viewer: bool,
    #[arg(long, hide = true)]
    mux_socket: Option<PathBuf>,
    #[arg(long, hide = true)]
    termd_dir: Option<PathBuf>,
    #[arg(long, hide = true, default_value = "mock-wall")]
    viewer_id: String,

    #[arg(long, hide = true)]
    stream_viewer: bool,
    #[arg(long, hide = true)]
    viewer_host: Option<String>,
    #[arg(long, hide = true)]
    stream_sock: Option<PathBuf>,
}

fn main() {
    let cli = Cli::parse();
    let code = match dispatch(cli) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("load-multiview error: {e:#}");
            1
        }
    };
    std::process::exit(code);
}

fn dispatch(cli: Cli) -> anyhow::Result<i32> {
    if cli.pty_worker {
        let log = cli
            .worker_log
            .ok_or_else(|| anyhow::anyhow!("--pty-worker requires --worker-log"))?;
        return pty_worker::run(
            &cli.worker_mode,
            cli.worker_term_idx,
            &log,
            cli.worker_interval_ms,
        );
    }
    if cli.mock_wall_viewer {
        let sock = cli
            .mux_socket
            .ok_or_else(|| anyhow::anyhow!("--mock-wall-viewer requires --mux-socket"))?;
        return wall_viewer::run_mock(&cli.viewer_id, &sock);
    }
    if cli.stream_viewer {
        let host = cli
            .viewer_host
            .ok_or_else(|| anyhow::anyhow!("--stream-viewer requires --viewer-host"))?;
        let sock = cli
            .stream_sock
            .ok_or_else(|| anyhow::anyhow!("--stream-viewer requires --stream-sock"))?;
        return stream_viewer::run_stream_viewer_proc(&host, &sock);
    }

    if cli.xhost_hub_init || cli.xhost_leaf_init {
        let is_hub = cli.xhost_hub_init;
        let root = cli
            .scratch_root
            .ok_or_else(|| anyhow::anyhow!("--xhost-*-init requires --scratch-root"))?;
        let host = cli.host_name.unwrap_or_else(|| {
            if is_hub {
                "hub-x".into()
            } else {
                "mac-x".into()
            }
        });
        let export_pub = cli
            .export_pub
            .ok_or_else(|| anyhow::anyhow!("--xhost-*-init requires --export-pub <path>"))?;
        xhost::init_scratch_host(
            &root,
            is_hub,
            &host,
            cli.proxy_url.as_deref(),
            &export_pub,
            cli.token_out.as_deref(),
        )?;
        return Ok(0);
    }
    if cli.xhost_hub_trust || cli.xhost_leaf_trust {
        let is_hub = cli.xhost_hub_trust;
        let root = cli
            .scratch_root
            .ok_or_else(|| anyhow::anyhow!("--xhost-*-trust requires --scratch-root"))?;
        let peer_pub = cli
            .peer_pub
            .ok_or_else(|| anyhow::anyhow!("--xhost-*-trust requires --peer-pub <path>"))?;
        xhost::trust_scratch_peer(&root, is_hub, &peer_pub)?;
        return Ok(0);
    }
    if cli.xhost_leaf {
        let root = cli
            .scratch_root
            .ok_or_else(|| anyhow::anyhow!("--xhost-leaf requires --scratch-root"))?;
        let ctrl_addr = cli
            .ctrl_addr
            .ok_or_else(|| anyhow::anyhow!("--xhost-leaf requires --ctrl-addr"))?;
        let ctrl_token =
            read_ctrl_token(cli.ctrl_token.as_deref(), cli.ctrl_token_file.as_deref())?;
        let self_exe = std::env::current_exe().ok();
        let agent_bin =
            runner::resolve_binary(cli.agent_bin.as_deref(), "agent", self_exe.as_deref())?;
        let busd_bin =
            runner::resolve_binary(cli.busd_bin.as_deref(), "agent-busd", self_exe.as_deref())?;
        let g3d_bin = runner::resolve_binary(cli.g3d_bin.as_deref(), "g3d", None)?;
        let g3d_termd_bin =
            runner::resolve_binary(cli.g3d_termd_bin.as_deref(), "g3d-termd", None)?;
        return xhost::run_leaf(xhost::LeafConfig {
            scratch_root: root,
            host_name: cli.host_name.unwrap_or_else(|| "mac-x".into()),
            ctrl_addr,
            ctrl_token,
            terminals_per_host: cli.terminals_per_host.unwrap_or(16),
            worker_interval_ms: cli.worker_interval_ms,
            agent_bin,
            busd_bin,
            g3d_bin,
            g3d_termd_bin,
            termd_version: cli.termd_version,
            wall_viewer_cmd: cli.wall_viewer_cmd,
            wall_viewer_version: cli.wall_viewer_version,
            use_mock_wall: cli.exercise_wall_seam,
        });
    }
    if cli.xhost_hub {
        let root = cli
            .scratch_root
            .ok_or_else(|| anyhow::anyhow!("--xhost-hub requires --scratch-root"))?;
        let proxy_bind = cli
            .proxy_bind
            .ok_or_else(|| anyhow::anyhow!("--xhost-hub requires --proxy-bind"))?;
        let ctrl_bind = cli
            .ctrl_bind
            .ok_or_else(|| anyhow::anyhow!("--xhost-hub requires --ctrl-bind"))?;
        let ctrl_token =
            read_ctrl_token(cli.ctrl_token.as_deref(), cli.ctrl_token_file.as_deref())?;
        let self_exe = std::env::current_exe().ok();
        let agent_bin =
            runner::resolve_binary(cli.agent_bin.as_deref(), "agent", self_exe.as_deref())?;
        let busd_bin =
            runner::resolve_binary(cli.busd_bin.as_deref(), "agent-busd", self_exe.as_deref())?;
        let g3d_bin = runner::resolve_binary(cli.g3d_bin.as_deref(), "g3d", None)?;
        let g3d_termd_bin =
            runner::resolve_binary(cli.g3d_termd_bin.as_deref(), "g3d-termd", None)?;
        let command_line = cli
            .recorded_cmd
            .unwrap_or_else(|| std::env::args().collect::<Vec<_>>().join(" "));
        let rep = xhost::run_hub(xhost::HubConfig {
            scratch_root: root,
            host_name: cli.host_name.unwrap_or_else(|| "hub-x".into()),
            peer_host: cli.peer_host.unwrap_or_else(|| "mac-x".into()),
            proxy_bind,
            ctrl_bind,
            ctrl_token,
            terminals_per_host: cli.terminals_per_host.unwrap_or(16),
            viewers_per_host: cli.viewers_per_host.unwrap_or(3),
            cycles: cli.cycles.unwrap_or(2).max(1),
            all_attach: cli.all_attach,
            storm_mode: cli.storm_mode,
            worker_interval_ms: cli.worker_interval_ms,
            idle_window_secs: cli.idle_window_secs,
            agent_bin,
            busd_bin,
            g3d_bin,
            g3d_termd_bin,
            termd_version: cli.termd_version,
            wall_viewer_cmd: cli.wall_viewer_cmd,
            wall_viewer_version: cli.wall_viewer_version,
            use_mock_wall: cli.exercise_wall_seam,
            report_path: cli.report,
            json_report_path: cli.json_report,
            command_line,
        })?;
        println!("{}", rep.render_markdown());
        return Ok(if rep.passed { 0 } else { 1 });
    }

    let (default_leaves, hub_serves, default_terms, default_viewers, default_cycles) =
        match cli.preset.as_str() {
            "small" => (2usize, false, 4usize, 2usize, 1usize),
            "spec" => (3usize, true, 16usize, 3usize, 2usize),
            other => anyhow::bail!("unknown --preset {other:?} (expected `small` or `spec`)"),
        };
    if !matches!(cli.storm_mode.as_str(), "proxy" | "sigstop" | "both") {
        anyhow::bail!(
            "unknown --storm-mode {:?} (expected `proxy`, `sigstop`, or `both`)",
            cli.storm_mode
        );
    }

    let self_exe = std::env::current_exe().ok();
    let agent_bin = runner::resolve_binary(cli.agent_bin.as_deref(), "agent", self_exe.as_deref())?;
    let busd_bin =
        runner::resolve_binary(cli.busd_bin.as_deref(), "agent-busd", self_exe.as_deref())?;
    let g3d_bin = runner::resolve_binary(cli.g3d_bin.as_deref(), "g3d", None)?;
    let g3d_termd_bin = runner::resolve_binary(cli.g3d_termd_bin.as_deref(), "g3d-termd", None)?;

    let scratch_root = cli
        .scratch_root
        .unwrap_or_else(|| PathBuf::from(format!("/tmp/rmxl-{}", std::process::id())));
    let command_line = cli
        .recorded_cmd
        .unwrap_or_else(|| std::env::args().collect::<Vec<_>>().join(" "));

    let cfg = runner::RunConfig {
        preset: cli.preset,
        command_line,
        leaves: cli.leaves.unwrap_or(default_leaves),
        hub_serves,
        terminals_per_serving_host: cli.terminals_per_host.unwrap_or(default_terms),
        viewers_per_serving_host: cli.viewers_per_host.unwrap_or(default_viewers),
        cycles: cli.cycles.unwrap_or(default_cycles).max(1),
        all_attach: cli.all_attach,
        storm_mode: cli.storm_mode,
        worker_interval_ms: cli.worker_interval_ms,
        idle_window_secs: cli.idle_window_secs,
        scratch_root,
        agent_bin,
        busd_bin,
        g3d_bin,
        g3d_termd_bin,
        wall_viewer_cmd: cli.wall_viewer_cmd,
        wall_viewer_version: cli.wall_viewer_version,
        termd_version: cli.termd_version,
        use_mock_wall_viewer: cli.exercise_wall_seam,
        report_path: cli.report,
        json_report_path: cli.json_report,
    };

    if !matches!(cli.transport.as_str(), "mux" | "stream") {
        anyhow::bail!(
            "unknown --transport {:?} (expected `mux` or `stream`)",
            cli.transport
        );
    }

    let rep_passed = if cli.transport == "stream" {
        let rep = stream_runner::run_stream(cfg)?;
        println!("{}", rep.render_markdown());
        rep.passed
    } else {
        let rep = runner::run(cfg)?;
        println!("{}", rep.render_markdown());
        rep.passed
    };
    Ok(if rep_passed { 0 } else { 1 })
}

fn read_ctrl_token(inline: Option<&str>, file: Option<&std::path::Path>) -> anyhow::Result<String> {
    if let Some(p) = file {
        let raw = std::fs::read_to_string(p)?;
        let tok = raw.trim().to_string();
        if tok.len() < 32 {
            anyhow::bail!("control token in {} is too short (< 32 chars)", p.display());
        }
        return Ok(tok);
    }
    if let Some(s) = inline {
        let tok = s.trim().to_string();
        if tok.len() < 32 {
            anyhow::bail!("--ctrl-token is too short (< 32 chars)");
        }
        return Ok(tok);
    }
    anyhow::bail!("cross-host mode requires --ctrl-token-file <path> or --ctrl-token <hex>")
}
