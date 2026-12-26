//! `agent doctor`: read-only cross-platform host & fleet service health audit,
//! plus `agent doctor termd-service` for guarded macOS `g3d-termd` Aqua
//! LaunchAgent management built on `agent-os-service`.

use std::fmt::Write as _;
use std::os::unix::fs::{FileTypeExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::time::Duration;

use agent_os_service::{
    Platform, ServiceRunner, Step, SystemRunner, UnitState, current_uid, execute_steps,
    format_steps, launchctl_bootout, launchctl_bootstrap, launchctl_print, launchd_manager_name,
    linger_enabled, macos_log_path, parse_installed_binary, query_unit_state, render_launchd_plist,
    systemctl, termd_launchd_spec,
};
pub use agent_termd::classify_termd_exe_drift;
pub use agent_wire::{
    DoctorCheck, DoctorReport, DoctorRequest, DoctorStatus as CheckStatus, DoctorStatus,
    FleetDoctorReport,
};
use anyhow::{Context as _, bail};

use super::bus::{bus_set_up, query_bus, stale_busd_binary};
use super::bus_service::{
    bus_unit, own_unit_in, running_unit_in, unique_path, unit_dir, unit_prefix,
};
use super::command::{ArgRule, Def, Doc};
use super::remote::{call_remote, canonical_host, is_remote_host, trusted_hosts};
use super::root::{Ctx, getenv};

pub const DOC: Doc = Doc {
    use_line: "doctor",
    short: "Audit this host's agent, bus, termd, data plane, and OS services",
    long: r#"Doctor checks live host state (never log files) and reports pass/warn/fail
health across:

  - agent binary & adjacent agent-busd (plus dirty-build warning)
  - config.json loading and unknown-key / bus-settings warnings
  - bus identity, live bus response, OS service unit/LaunchAgent, and linger/Aqua
  - g3d-termd sockets and running holder/brain binary paths (detects stale
    sockets, dual-binary or /var/tmp test leaks, and unloaded macOS plists)
  - data.sock and g3d-desk service persistence (detects transient units)
  - standing Linux user units (rmuxai-index-*, pg-index, lspmux) when present
  - active vs applied practice snapshot

Always read-only: exits 0 when no checks fail, 1 on any fail, or on warn with
--strict. Use --json for machine-readable output.

Use --host <H> to run the same read-only audit on another host over the bus
(`doctor` RPC op), or --fleet to audit this host and every trusted peer
concurrently.

On macOS, `agent doctor termd-service` manages g3d-termd Aqua LaunchAgents."#,
    example: r#"  agent doctor
  agent doctor --json
  agent doctor --strict
  agent doctor --host laptop-2
  agent doctor --fleet --json
  agent doctor termd-service status --ns agents"#,
    args: ArgRule::Exact(0),
    ..Doc::DEFAULT
};

pub const TERMD_SERVICE_DOC: Doc = Doc {
    use_line: "termd-service <install | remove | status>",
    short: "macOS: manage g3d-termd Aqua LaunchAgents (com.rmuxai.termd-<ns>)",
    long: r#"Manage macOS Aqua LaunchAgent plists for g3d-termd namespaces in
~/Library/LaunchAgents/com.<prefix>.termd-<ns>.plist.

  status    show whether the plist is installed, what binary it runs, and
            whether launchd currently has it loaded (the default)
  install   write the plist and bootstrap it in the Aqua GUI domain
  remove    boot out and remove the plist

Safety guards:
  - install refuses if an ad-hoc g3d-termd already serves --ns (starting a
    LaunchAgent over it would lose the holder lock and loop under KeepAlive).
    Stop the existing daemon first (`g3d --ns <ns> stop`), then install.
  - install (when already loaded) and remove both run `launchctl bootout` on
    the foreground holder, which ends every terminal in --ns. Both refuse
    unless --force is passed.

--dry-run prints the plist and commands and changes nothing."#,
    example: r#"  agent doctor termd-service status --ns agents
  agent doctor termd-service install --ns agents --dry-run
  agent doctor termd-service install --ns default
  agent doctor termd-service remove --ns default --force"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "host",
        value_name = "string",
        default_value = "",
        help = "Audit another host over the agent bus"
    )]
    pub host: String,
    #[arg(
        long = "fleet",
        help = "Audit this host and every trusted peer over the agent bus"
    )]
    pub fleet: bool,
    #[arg(long = "json", help = "Print the audit report as JSON")]
    pub json: bool,
    #[arg(long = "strict", help = "Exit non-zero on warnings as well as failures")]
    pub strict: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

#[derive(clap::Args, Debug, Clone)]
pub struct TermdServiceArgs {
    #[arg(
        long = "ns",
        value_name = "string",
        default_value = "agents",
        help = "g3d-termd namespace (default: agents)"
    )]
    pub ns: String,
    #[arg(
        long = "dry-run",
        help = "Print the plist and commands, and change nothing"
    )]
    pub dry_run: bool,
    #[arg(
        long = "force",
        help = "Confirm booting out an already-loaded LaunchAgent (ends terminals in --ns)"
    )]
    pub force: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    Def {
        subs: vec![termd_service_def()],
        ..leaf!(DOC, Args, run)
    }
}

pub fn termd_service_def() -> Def {
    leaf!(TERMD_SERVICE_DOC, TermdServiceArgs, run_termd_service_cmd)
}

/// Runs this host's full read-only health audit and returns the typed
/// [`DoctorReport`] (shared by local `agent doctor`, `--fleet`, and `OP_DOCTOR`).
pub(crate) fn run_local_doctor(ctx: &Ctx, strict: bool) -> DoctorReport {
    let runner = SystemRunner;
    let checks = collect_checks(ctx, &runner);
    DoctorReport::from_checks(
        ctx.cfg().host.clone(),
        std::env::consts::OS,
        checks,
        strict,
    )
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    if args.fleet && !args.host.is_empty() {
        bail!("pass either --host <H> or --fleet, not both");
    }
    if args.fleet {
        return run_fleet(ctx, args);
    }
    let report = if !args.host.is_empty() {
        agent_bus::validate_host(&args.host)?;
        let host = canonical_host(ctx, &args.host);
        if is_remote_host(ctx, &host) {
            let mut rep = call_remote(ctx, &host, |c| {
                c.doctor(
                    &agent_bus::Context::background(),
                    &host,
                    &DoctorRequest {
                        strict: args.strict,
                    },
                )
            })
            .with_context(|| format!("running doctor on host {host}"))?;
            rep.recompute_counts(args.strict);
            rep
        } else {
            run_local_doctor(ctx, args.strict)
        }
    } else {
        run_local_doctor(ctx, args.strict)
    };
    if args.json {
        ctx.print_json(&report)?;
    } else {
        ctx.write_out(&format_report(&report))?;
    }
    if !report.ok {
        return Err(
            super::exit::ExitError::silent(1, anyhow::anyhow!("doctor checks failed")).into(),
        );
    }
    Ok(())
}

fn run_fleet(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let local = run_local_doctor(ctx, args.strict);
    let mut peers = trusted_hosts(ctx);
    peers.sort();
    peers.dedup();
    let mut hosts = Vec::with_capacity(1 + peers.len());
    hosts.push(local);

    if !peers.is_empty() {
        match ctx.bus_connect() {
            Ok(nc) => {
                let rpc = agent_bus::RpcClient::new(nc.clone(), agent_bus::DEFAULT_RPC_TIMEOUT);
                let req = DoctorRequest {
                    strict: args.strict,
                };
                let remote_reports: Vec<DoctorReport> = std::thread::scope(|s| {
                    let handles: Vec<_> = peers
                        .iter()
                        .map(|peer| {
                            let rpc = rpc.clone();
                            let req = req.clone();
                            s.spawn(move || {
                                match rpc.doctor(&agent_bus::Context::background(), peer, &req) {
                                    Ok(mut rep) => {
                                        rep.recompute_counts(req.strict);
                                        rep
                                    }
                                    Err(e) => DoctorReport::unreachable(peer, format!("{e:#}")),
                                }
                            })
                        })
                        .collect();
                    handles
                        .into_iter()
                        .map(|h| h.join().expect("doctor worker thread panicked"))
                        .collect()
                });
                nc.close();
                hosts.extend(remote_reports);
            }
            Err(e) => {
                let err_text = format!("{e:#}");
                for peer in peers {
                    hosts.push(DoctorReport::unreachable(peer, err_text.clone()));
                }
            }
        }
    }

    let fleet = FleetDoctorReport::from_hosts(hosts, args.strict);
    if args.json {
        ctx.print_json(&fleet)?;
    } else {
        ctx.write_out(&format_fleet_report(&fleet))?;
    }
    if !fleet.ok {
        return Err(
            super::exit::ExitError::silent(1, anyhow::anyhow!("fleet doctor checks failed")).into(),
        );
    }
    Ok(())
}

pub fn format_fleet_report(report: &FleetDoctorReport) -> String {
    let mut out = String::new();
    for (idx, host) in report.hosts.iter().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        if !host.error.is_empty() {
            let _ = writeln!(out, "Doctor on {} (unreachable): {}", host.host, host.error);
        } else {
            out.push_str(&format_report(host));
        }
    }
    let _ = writeln!(
        out,
        "\nFleet summary ({} host(s)): {} warn, {} fail, {} unreachable",
        report.hosts.len(),
        report.warnings,
        report.failures,
        report.unreachable
    );
    out
}

pub fn format_report(report: &DoctorReport) -> String {
    let mut out = format!("Doctor on {} ({}):\n", report.host, report.os);
    for c in &report.checks {
        let _ = writeln!(out, "  [{:<4}] {:<18} {}", c.status.tag(), c.id, c.summary);
        if let Some(detail) = &c.detail
            && !detail.is_empty()
        {
            let _ = writeln!(out, "         detail: {detail}");
        }
        if let Some(hint) = &c.fix_hint
            && !hint.is_empty()
        {
            let _ = writeln!(out, "         fix:    {hint}");
        }
    }
    let _ = writeln!(
        out,
        "\nSummary: {} ok/info, {} warn, {} fail",
        report
            .checks
            .len()
            .saturating_sub(report.warnings)
            .saturating_sub(report.failures),
        report.warnings,
        report.failures
    );
    out
}

fn collect_checks(ctx: &Ctx, runner: &dyn ServiceRunner) -> Vec<DoctorCheck> {
    let units = unit_dir().ok();
    let mut checks = vec![
        check_agent_binary(ctx),
        check_config(ctx),
        check_bus_service_in(ctx, Platform::current(), units.as_deref(), runner),
        check_termd_daemons(ctx, units.as_deref(), runner),
        check_data_plane_and_desk(ctx, runner),
    ];
    if Platform::current() == Some(Platform::SystemdUser) {
        checks.push(check_standing_systemd_units_in(units.as_deref(), runner));
    }
    checks.push(check_practice(ctx));
    checks
}

fn is_executable(path: &Path) -> bool {
    std::fs::metadata(path)
        .map(|m| m.is_file() && (m.permissions().mode() & 0o111) != 0)
        .unwrap_or(false)
}

fn check_agent_binary(ctx: &Ctx) -> DoctorCheck {
    let b = agent_buildinfo::current();
    let bin = PathBuf::from(&ctx.cfg().agent_binary);
    let busd = bin.parent().map(|p| p.join("agent-busd"));
    let busd_ok = busd.as_deref().is_some_and(is_executable);
    if !busd_ok {
        return DoctorCheck {
            id: "agent-binary".into(),
            status: CheckStatus::Fail,
            summary: format!("agent {} (agent-busd missing beside agent)", b.id()),
            detail: busd.map(|p| format!("expected executable at {}", p.display())),
            fix_hint: Some(
                "reinstall rmuxai via `make install` or `fleet-deploy push --package rmuxai --apply`"
                    .into(),
            ),
        };
    }
    if b.modified {
        return DoctorCheck {
            id: "agent-binary".into(),
            status: CheckStatus::Warn,
            summary: format!("agent {} (built from dirty tree); agent-busd present", b.id()),
            detail: Some(bin.display().to_string()),
            fix_hint: Some("rebuild and install from a clean rmuxai commit".into()),
        };
    }
    DoctorCheck {
        id: "agent-binary".into(),
        status: CheckStatus::Ok,
        summary: format!("agent {} + agent-busd present", b.id()),
        detail: Some(bin.display().to_string()),
        fix_hint: None,
    }
}

fn check_config(ctx: &Ctx) -> DoctorCheck {
    let (path, exists, warnings) = super::config::config_health(ctx);
    if !warnings.is_empty() {
        return DoctorCheck {
            id: "config".into(),
            status: CheckStatus::Fail,
            summary: format!("{} warning(s) in {path}", warnings.len()),
            detail: Some(warnings.join("; ")),
            fix_hint: Some("run `agent config` and fix unknown keys or bus settings".into()),
        };
    }
    if exists {
        DoctorCheck {
            id: "config".into(),
            status: CheckStatus::Ok,
            summary: format!("{path} valid (0 warnings)"),
            detail: None,
            fix_hint: None,
        }
    } else {
        DoctorCheck {
            id: "config".into(),
            status: CheckStatus::Info,
            summary: "using default settings (no config.json)".into(),
            detail: Some(path),
            fix_hint: None,
        }
    }
}

fn check_bus_service_in(
    ctx: &Ctx,
    platform: Option<Platform>,
    units_dir: Option<&Path>,
    runner: &dyn ServiceRunner,
) -> DoctorCheck {
    let Some(platform) = platform else {
        return DoctorCheck {
            id: "bus-service".into(),
            status: CheckStatus::Info,
            summary: "unsupported OS for service checks".into(),
            detail: None,
            fix_hint: None,
        };
    };
    if !bus_set_up(ctx) {
        return DoctorCheck {
            id: "bus-service".into(),
            status: CheckStatus::Info,
            summary: "bus identity not initialized on this host".into(),
            detail: None,
            fix_hint: Some("run `agent bus init` to join the fleet bus".into()),
        };
    }
    let answering = query_bus(ctx, Duration::from_secs(2)).is_ok();
    let unit = bus_unit();
    let own = units_dir.and_then(|d| own_unit_in(ctx, platform, d)).is_some();
    let active = units_dir
        .and_then(|d| running_unit_in(ctx, platform, d, runner))
        .is_some();
    let uid = current_uid();

    let mut notes = Vec::new();
    let mut warn = false;
    let mut fix = None;

    if !own {
        warn = true;
        notes.push(format!("{unit} not installed for this agent binary"));
        fix = Some("run `agent bus service install`".into());
    } else if answering && !active {
        warn = true;
        notes.push(format!("bus answers outside {unit}"));
        fix = Some("hand over to service: `agent bus stop && agent bus start`".into());
    }

    match platform {
        Platform::SystemdUser => {
            if linger_enabled(uid, runner) == Some(false) {
                warn = true;
                notes.push("systemd linger is off (units won't start before login)".into());
                fix.get_or_insert_with(|| "run `loginctl enable-linger`".into());
            }
        }
        Platform::LaunchdAqua => {
            if let Some(mgr) = launchd_manager_name(runner)
                && mgr != "Aqua"
            {
                notes.push(format!("current shell is in {mgr} session (not Aqua)"));
            }
        }
    }

    if let Some((pid, exe)) = stale_busd_binary(Path::new(&ctx.cfg().bus_dir())) {
        warn = true;
        notes.push(format!(
            "agent-busd (pid {pid}) is running a replaced/deleted binary ({exe})"
        ));
        fix.get_or_insert_with(|| "run `agent bus restart` to pick up the installed binary".into());
    }

    if !answering {
        return DoctorCheck {
            id: "bus-service".into(),
            status: CheckStatus::Fail,
            summary: format!("bus is not answering ({unit} installed={own})"),
            detail: (!notes.is_empty()).then(|| notes.join("; ")),
            fix_hint: fix
                .or_else(|| Some("run `agent bus start` or `agent bus service install`".into())),
        };
    }
    if warn {
        return DoctorCheck {
            id: "bus-service".into(),
            status: CheckStatus::Warn,
            summary: format!("bus answering, service needs attention ({unit})"),
            detail: Some(notes.join("; ")),
            fix_hint: fix,
        };
    }
    DoctorCheck {
        id: "bus-service".into(),
        status: CheckStatus::Ok,
        summary: format!("bus answering under {unit}"),
        detail: (!notes.is_empty()).then(|| notes.join("; ")),
        fix_hint: None,
    }
}

fn process_exe_path(pid: u32, runner: &dyn ServiceRunner) -> Option<PathBuf> {
    if cfg!(target_os = "linux") {
        return std::fs::read_link(format!("/proc/{pid}/exe")).ok();
    }
    let argv = vec![
        "ps".into(),
        "-p".into(),
        pid.to_string(),
        "-o".into(),
        "comm=".into(),
    ];
    let (ok, out) = runner.run(&argv);
    if !ok {
        return None;
    }
    let line = out.lines().next()?.trim();
    (!line.is_empty()).then(|| PathBuf::from(line))
}

fn query_termd_pids(
    g3d_bin: &str,
    socket_path: &Path,
    runner: &dyn ServiceRunner,
) -> Option<(Option<u32>, Option<u32>)> {
    let argv = vec![
        g3d_bin.to_string(),
        "--socket".into(),
        socket_path.to_string_lossy().into_owned(),
        "status".into(),
        "--json".into(),
    ];
    let (ok, out) = runner.run(&argv);
    if !ok {
        return None;
    }
    let val = serde_json::from_str::<serde_json::Value>(&out).ok()?;
    let pid_of = |role: &str| {
        val.pointer(&format!("/daemon/{role}/pid"))
            .and_then(|v| v.as_u64())
            .and_then(|p| u32::try_from(p).ok())
    };
    Some((pid_of("holder"), pid_of("brain")))
}

fn check_termd_daemons(
    ctx: &Ctx,
    units_dir: Option<&Path>,
    runner: &dyn ServiceRunner,
) -> DoctorCheck {
    let expected_path = match agent_termd::daemon_binary(&ctx.cfg().termd_binary) {
        Ok(p) => p,
        Err(e) => {
            return DoctorCheck {
                id: "termd".into(),
                status: CheckStatus::Fail,
                summary: "g3d-termd binary not found".into(),
                detail: Some(format!("{e:#}")),
                fix_hint: Some("install g3d-termd to ~/.local/bin/g3d-termd".into()),
            };
        }
    };
    if !is_executable(&expected_path) {
        return DoctorCheck {
            id: "termd".into(),
            status: CheckStatus::Fail,
            summary: format!("g3d-termd not executable at {}", expected_path.display()),
            detail: None,
            fix_hint: Some("install g3d-termd to ~/.local/bin/g3d-termd".into()),
        };
    }

    let expected_str = expected_path.to_string_lossy().into_owned();
    let g3d_bin = match agent_termd::attach_binary(&ctx.cfg().g3d_binary, &expected_str) {
        Ok(p) => p.to_string_lossy().into_owned(),
        Err(e) => {
            return DoctorCheck {
                id: "termd".into(),
                status: CheckStatus::Fail,
                summary: "g3d attach binary not found".into(),
                detail: Some(format!("{e:#}")),
                fix_hint: Some("install g3d alongside g3d-termd in ~/.local/bin".into()),
            };
        }
    };
    let sock_dir = agent_termd::socket_dir();
    check_termd_daemons_in(
        &expected_path,
        &g3d_bin,
        &sock_dir,
        Platform::current(),
        units_dir,
        runner,
    )
}

fn termd_upgrade_hint(socket_path: &Path, role: &str, expected_path: &Path) -> String {
    if role == "holder" {
        format!(
            "g3d --socket {} upgrade --holder --binary {}",
            socket_path.display(),
            expected_path.display()
        )
    } else {
        format!(
            "g3d --socket {} upgrade --binary {}",
            socket_path.display(),
            expected_path.display()
        )
    }
}

fn check_termd_daemons_in(
    expected_path: &Path,
    g3d_bin: &str,
    sock_dir: &Path,
    platform: Option<Platform>,
    units_dir: Option<&Path>,
    runner: &dyn ServiceRunner,
) -> DoctorCheck {
    let mut live_ns = Vec::new();
    let mut drifts = Vec::new();
    let mut upgrade_hints = Vec::new();

    if let Ok(entries) = std::fs::read_dir(sock_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(ns) = name
                .strip_prefix("termd-")
                .and_then(|s| s.strip_suffix(".sock"))
            else {
                continue;
            };
            let is_sock = entry
                .file_type()
                .map(|ft| ft.is_socket())
                .unwrap_or(false);
            if !is_sock {
                continue;
            }
            let Some((holder_pid, brain_pid)) = query_termd_pids(g3d_bin, &path, runner) else {
                drifts.push(format!(
                    "ns={ns} socket {} did not answer `g3d status --json` (stale or unresponsive)",
                    path.display()
                ));
                continue;
            };
            live_ns.push(ns.to_string());
            let mut holder_drifted = false;
            let mut brain_drifted = false;
            for (role, pid_opt) in [("holder", holder_pid), ("brain", brain_pid)] {
                if let Some(pid) = pid_opt
                    && let Some(exe) = process_exe_path(pid, runner)
                    && let Some(msg) = classify_termd_exe_drift(ns, role, expected_path, &exe)
                {
                    drifts.push(msg);
                    if role == "holder" {
                        holder_drifted = true;
                    } else {
                        brain_drifted = true;
                    }
                }
            }
            // `g3d upgrade --holder` replaces both holder and brain (`F2`), so emit only
            // the `--holder` command when the holder drifts.
            if holder_drifted {
                upgrade_hints.push(termd_upgrade_hint(&path, "holder", expected_path));
            } else if brain_drifted {
                upgrade_hints.push(termd_upgrade_hint(&path, "brain", expected_path));
            }
        }
    }

    // macOS LaunchAgent audit: detect unloaded plists on disk (e.g. com.rmuxai.termd-default.plist).
    // Never suggest `launchctl bootstrap` while a live non-launchd holder already owns the
    // namespace's socket lock (that causes KeepAlive crash-loops). Keep prose guidance separate
    // from runnable `&&` command chains (`F3`).
    let mut prose_hints = Vec::new();
    if platform == Some(Platform::LaunchdAqua)
        && let Some(dir) = units_dir
    {
        let uid = current_uid();
        let prefix = unit_prefix();
        for ns in ["agents", "default"] {
            let label = format!("com.{prefix}.termd-{ns}");
            let plist = dir.join(format!("{label}.plist"));
            if plist.exists() {
                let state = query_unit_state(Platform::LaunchdAqua, &label, uid, runner);
                if state == UnitState::NotLoaded {
                    let ns_is_live = live_ns.iter().any(|live| live == ns);
                    if ns_is_live {
                        drifts.push(format!(
                            "{} exists on disk but is not loaded in gui/{uid} while a non-launchd g3d-termd already serves ns={ns}",
                            plist.display()
                        ));
                        prose_hints.push(format!(
                            "either remove unused plist (`agent doctor termd-service remove --ns {ns}`) or stop the ad-hoc daemon (`g3d --ns {ns} stop`, which ends terminals in {ns:?}; use `agent resume --all` afterwards) before `agent doctor termd-service install --ns {ns}`"
                        ));
                    } else {
                        drifts.push(format!(
                            "{} exists on disk but is not loaded in gui/{uid}",
                            plist.display()
                        ));
                        upgrade_hints.push(format!(
                            "launchctl bootstrap gui/{uid} {}",
                            plist.display()
                        ));
                    }
                }
            }
        }
    }

    live_ns.sort();
    upgrade_hints.sort();
    upgrade_hints.dedup();
    let fix_hint = match (upgrade_hints.is_empty(), prose_hints.is_empty()) {
        (true, true) => None,
        (false, true) => Some(upgrade_hints.join(" && ")),
        (true, false) => Some(prose_hints.join("; ")),
        (false, false) => Some(format!(
            "{}; {}",
            upgrade_hints.join(" && "),
            prose_hints.join("; ")
        )),
    };
    if !drifts.is_empty() {
        return DoctorCheck {
            id: "termd".into(),
            status: CheckStatus::Warn,
            summary: format!(
                "{} drift issue(s) across {} live namespace(s)",
                drifts.len(),
                live_ns.len()
            ),
            detail: Some(drifts.join("; ")),
            fix_hint,
        };
    }

    DoctorCheck {
        id: "termd".into(),
        status: CheckStatus::Ok,
        summary: format!(
            "g3d-termd OK ({} live namespace(s): {})",
            live_ns.len(),
            if live_ns.is_empty() {
                "none".to_string()
            } else {
                live_ns.join(", ")
            }
        ),
        detail: Some(expected_path.display().to_string()),
        fix_hint: None,
    }
}

/// Evaluates systemd `show` output for `g3d-desk` units (`g3d-desk.service`
/// persistent vs `g3d-desk-live.service` transient).
pub fn evaluate_desk_systemd(
    persistent_active: &str,
    live_active: &str,
    live_transient: bool,
) -> DoctorCheck {
    if persistent_active == "active" {
        return DoctorCheck {
            id: "data-plane-desk".into(),
            status: CheckStatus::Ok,
            summary: "data.sock present; g3d-desk.service active (persistent)".into(),
            detail: None,
            fix_hint: None,
        };
    }
    if live_active == "active" && live_transient {
        return DoctorCheck {
            id: "data-plane-desk".into(),
            status: CheckStatus::Warn,
            summary: "data.sock present; g3d-desk-live.service is transient (won't survive reboot)"
                .into(),
            detail: Some("persistent g3d-desk.service is not active".into()),
            fix_hint: Some(
                "install persistent ~/.config/systemd/user/g3d-desk.service under graphical-session.target"
                    .into(),
            ),
        };
    }
    DoctorCheck {
        id: "data-plane-desk".into(),
        status: CheckStatus::Info,
        summary: format!(
            "data.sock present; g3d-desk binary installed but no service active (g3d-desk.service={persistent_active})"
        ),
        detail: None,
        fix_hint: Some("enable g3d-desk.service if this host serves Stage desk:// KVM".into()),
    }
}

fn check_data_plane_and_desk(ctx: &Ctx, runner: &dyn ServiceRunner) -> DoctorCheck {
    let data_sock = agent_bus::dp::data_socket_path(Path::new(&ctx.cfg().bus_dir()));
    let sock_present = std::fs::symlink_metadata(&data_sock)
        .map(|m| m.file_type().is_socket())
        .unwrap_or(false);
    if !sock_present {
        return DoctorCheck {
            id: "data-plane-desk".into(),
            status: CheckStatus::Info,
            summary: "data.sock not present (bus data plane inactive)".into(),
            detail: Some(data_sock.display().to_string()),
            fix_hint: None,
        };
    }
    let desk_bin = Path::new(&ctx.cfg().agent_binary)
        .parent()
        .map(|p| p.join("g3d-desk"))
        .filter(|p| is_executable(p))
        .or_else(|| {
            std::env::split_paths(&getenv("PATH"))
                .map(|d| d.join("g3d-desk"))
                .find(|p| is_executable(p))
        });
    let Some(desk_path) = desk_bin else {
        return DoctorCheck {
            id: "data-plane-desk".into(),
            status: CheckStatus::Ok,
            summary: "data.sock present (g3d-desk not installed on this host)".into(),
            detail: Some(data_sock.display().to_string()),
            fix_hint: None,
        };
    };
    if Platform::current() == Some(Platform::SystemdUser) {
        let persistent_state = query_unit_state(
            Platform::SystemdUser,
            "g3d-desk.service",
            current_uid(),
            runner,
        );
        let live_state = query_unit_state(
            Platform::SystemdUser,
            "g3d-desk-live.service",
            current_uid(),
            runner,
        );
        let (_, trans_out) = runner.run(&systemctl(&[
            "show",
            "g3d-desk-live.service",
            "-p",
            "Transient",
            "--value",
        ]));
        let live_transient = trans_out.trim() == "yes";
        return evaluate_desk_systemd(
            persistent_state.as_label(),
            live_state.as_label(),
            live_transient,
        );
    }
    DoctorCheck {
        id: "data-plane-desk".into(),
        status: CheckStatus::Ok,
        summary: "data.sock and g3d-desk binary present".into(),
        detail: Some(desk_path.display().to_string()),
        fix_hint: None,
    }
}

fn check_standing_systemd_units_in(
    units_dir: Option<&Path>,
    runner: &dyn ServiceRunner,
) -> DoctorCheck {
    let Some(dir) = units_dir else {
        return DoctorCheck {
            id: "standing-units".into(),
            status: CheckStatus::Info,
            summary: "no systemd user unit directory".into(),
            detail: None,
            fix_hint: None,
        };
    };
    let candidates = [
        "rmuxai-index-serve.service",
        "rmuxai-index-watch.service",
        "rmuxai-index-reload.path",
        "pg-index.service",
        "lspmux.service",
    ];
    let uid = current_uid();
    let mut found = 0usize;
    let mut unhealthy = Vec::new();
    for unit in candidates {
        if dir.join(unit).exists() {
            found += 1;
            let state = query_unit_state(Platform::SystemdUser, unit, uid, runner);
            if state != UnitState::Active {
                unhealthy.push(format!("{unit}={}", state.as_label()));
            }
        }
    }
    if found == 0 {
        return DoctorCheck {
            id: "standing-units".into(),
            status: CheckStatus::Info,
            summary: "no optional standing index/lspmux user units installed".into(),
            detail: None,
            fix_hint: None,
        };
    }
    if !unhealthy.is_empty() {
        return DoctorCheck {
            id: "standing-units".into(),
            status: CheckStatus::Warn,
            summary: format!(
                "{} of {found} standing user unit(s) not active",
                unhealthy.len()
            ),
            detail: Some(unhealthy.join(", ")),
            fix_hint: Some("inspect with `systemctl --user status <unit>`".into()),
        };
    }
    DoctorCheck {
        id: "standing-units".into(),
        status: CheckStatus::Ok,
        summary: format!("all {found} installed standing user units active"),
        detail: None,
        fix_hint: None,
    }
}

fn check_practice(ctx: &Ctx) -> DoctorCheck {
    let home = std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .map(PathBuf::from);
    let claude_config_dir = std::env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let disk_env = home.as_deref().map(|h| (h, claude_config_dir.as_deref()));
    let stale_agents = ctx
        .service()
        .map(|svc| svc.practice_stale_agents())
        .unwrap_or_default();
    match agent_service::practice_status_report(
        Path::new(&ctx.data_dir()),
        &ctx.cfg().host,
        stale_agents,
        disk_env,
    ) {
        Err(e) => DoctorCheck {
            id: "practice".into(),
            status: CheckStatus::Warn,
            summary: "could not inspect practice status".into(),
            detail: Some(format!("{e:#}")),
            fix_hint: None,
        },
        Ok(rep) if rep.active_ver == 0 => DoctorCheck {
            id: "practice".into(),
            status: CheckStatus::Info,
            summary: "no active practice snapshot".into(),
            detail: None,
            fix_hint: None,
        },
        Ok(rep) if rep.applied_ver < rep.active_ver => DoctorCheck {
            id: "practice".into(),
            status: CheckStatus::Warn,
            summary: format!(
                "practice {} active v{}, applied v{}",
                rep.store_id, rep.active_ver, rep.applied_ver
            ),
            detail: None,
            fix_hint: Some(
                "run `agent practice apply` (safe to skip on harness-free viewers)".into(),
            ),
        },
        Ok(rep) => DoctorCheck {
            id: "practice".into(),
            status: CheckStatus::Ok,
            summary: format!(
                "practice {} v{} applied ({} stale agents)",
                rep.store_id,
                rep.active_ver,
                rep.stale_agents.len()
            ),
            detail: None,
            fix_hint: None,
        },
    }
}

/// Validates safety preconditions before mutating a macOS `g3d-termd`
/// LaunchAgent (testable on any OS).
pub fn guard_termd_service_mutation(
    action: &str,
    ns: &str,
    live_daemon: bool,
    launchd_loaded: bool,
    force: bool,
) -> anyhow::Result<()> {
    match action {
        "install" => {
            if live_daemon && !launchd_loaded {
                bail!(
                    "g3d-termd namespace {ns:?} is already running outside launchd; starting a KeepAlive LaunchAgent over it would lose the holder lock and respawn in a loop. Stop it first (`g3d --ns {ns} stop`, which ends terminals in {ns:?}; use `agent resume --all` afterwards), then re-run `agent doctor termd-service install --ns {ns}`"
                );
            }
            if launchd_loaded && !force {
                bail!(
                    "LaunchAgent for g3d-termd namespace {ns:?} is already loaded; reinstalling boots out the foreground holder and ends every terminal in {ns:?}. Re-run with `--force` to confirm (then `agent resume --all`)"
                );
            }
            Ok(())
        }
        "remove" => {
            if launchd_loaded && !force {
                bail!(
                    "LaunchAgent for g3d-termd namespace {ns:?} is currently loaded; removing it boots out the foreground holder and ends every terminal in {ns:?}. Re-run with `--force` to confirm"
                );
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Builds the macOS LaunchAgent install plan for `g3d-termd --ns <ns>` (testable on any OS).
pub fn plan_termd_launchd_install(
    agents_dir: &Path,
    uid: u32,
    prefix: &str,
    ns: &str,
    termd_bin: &str,
    path_env: &str,
) -> anyhow::Result<(String, Vec<Step>)> {
    let spec = termd_launchd_spec(agents_dir, prefix, ns, termd_bin, path_env)?;
    let label = spec.label.clone();
    let plist_path = agents_dir.join(format!("{label}.plist"));
    let plist = render_launchd_plist(&spec)?;
    let steps = vec![
        Step::Write(plist_path.clone(), plist),
        Step::LaunchdBootoutWait {
            uid,
            label: label.clone(),
        },
        Step::Run(launchctl_bootstrap(uid, &plist_path), false),
    ];
    Ok((label, steps))
}

/// Builds the macOS LaunchAgent remove plan for `g3d-termd --ns <ns>` (testable on any OS).
pub fn plan_termd_launchd_remove(
    agents_dir: &Path,
    uid: u32,
    prefix: &str,
    ns: &str,
) -> anyhow::Result<(String, Vec<Step>)> {
    if ns.is_empty()
        || !ns
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
    {
        bail!("invalid termd namespace {ns:?}");
    }
    let label = format!("com.{prefix}.termd-{ns}");
    let plist_path = agents_dir.join(format!("{label}.plist"));
    let steps = vec![
        Step::Run(launchctl_bootout(uid, &label), true),
        Step::Remove(plist_path),
    ];
    Ok((label, steps))
}

pub fn run_termd_service_cmd(ctx: &Ctx, args: &TermdServiceArgs) -> anyhow::Result<()> {
    let words: Vec<&str> = args.args.iter().map(String::as_str).collect();
    let action = match words.as_slice() {
        [] => "status",
        [a] => *a,
        _ => bail!("termd-service takes install, remove, or status"),
    };
    run_termd_service(ctx, action, &args.ns, args.dry_run, args.force)
}

fn run_termd_service(
    ctx: &Ctx,
    action: &str,
    ns: &str,
    dry_run: bool,
    force: bool,
) -> anyhow::Result<()> {
    if Platform::current() != Some(Platform::LaunchdAqua) {
        bail!(
            "doctor termd-service is for macOS Aqua LaunchAgents; on Linux g3d-termd runs under transient delegated systemd --user units automatically"
        );
    }
    let dir = unit_dir()?;
    let uid = current_uid();
    let prefix = unit_prefix();
    let runner = SystemRunner;

    match action {
        "status" => {
            let label = format!("com.{prefix}.termd-{ns}");
            let plist_path = dir.join(format!("{label}.plist"));
            let Ok(text) = std::fs::read_to_string(&plist_path) else {
                return ctx.write_out(&format!(
                    "{label}: not installed ({})\n",
                    plist_path.display()
                ));
            };
            let bin = parse_installed_binary(Platform::LaunchdAqua, &text).unwrap_or_default();
            let loaded = runner.run(&launchctl_print(uid, &label)).0;
            let state = if loaded { "loaded" } else { "not-loaded" };
            ctx.write_out(&format!(
                "{label}: {state} ({})\n  runs {bin} --ns {ns} --idle-exit 0\n",
                plist_path.display()
            ))
        }
        "install" => {
            let termd_bin = agent_termd::daemon_binary(&ctx.cfg().termd_binary)?;
            let termd_bin_str = termd_bin.to_string_lossy();
            let path_env = unique_path(&getenv("PATH"));
            let (label, steps) =
                plan_termd_launchd_install(&dir, uid, &prefix, ns, &termd_bin_str, &path_env)?;
            if dry_run {
                return ctx.write_out(&format_steps(&steps));
            }
            if let Some(mgr) = launchd_manager_name(&runner)
                && mgr != "Aqua"
            {
                bail!(
                    "macOS termd LaunchAgent install must run inside the Aqua GUI session (launchctl managername returned {mgr:?})"
                );
            }
            let launchd_loaded =
                query_unit_state(Platform::LaunchdAqua, &label, uid, &runner) != UnitState::NotLoaded;
            let sock = agent_termd::socket_dir().join(format!("termd-{ns}.sock"));
            let live_daemon = if sock.exists() {
                agent_termd::attach_binary(&ctx.cfg().g3d_binary, &termd_bin_str)
                    .ok()
                    .and_then(|g3d| {
                        query_termd_pids(&g3d.to_string_lossy(), &sock, &runner)
                    })
                    .is_some()
            } else {
                false
            };
            guard_termd_service_mutation("install", ns, live_daemon, launchd_loaded, force)?;
            if let Some(log_dir) = macos_log_path(&dir, &label).parent() {
                let _ = std::fs::create_dir_all(log_dir);
            }
            execute_steps(&steps, &runner)
                .with_context(|| format!("installing LaunchAgent {label}"))?;
            ctx.write_out(&format!(
                "Installed and bootstrapped {label} ({termd_bin_str} --ns {ns} --idle-exit 0).\n"
            ))
        }
        "remove" => {
            let (label, steps) = plan_termd_launchd_remove(&dir, uid, &prefix, ns)?;
            if dry_run {
                return ctx.write_out(&format_steps(&steps));
            }
            let launchd_loaded =
                query_unit_state(Platform::LaunchdAqua, &label, uid, &runner) != UnitState::NotLoaded;
            guard_termd_service_mutation("remove", ns, false, launchd_loaded, force)?;
            execute_steps(&steps, &runner)
                .with_context(|| format!("removing LaunchAgent {label}"))?;
            ctx.write_out(&format!("Removed LaunchAgent {label}.\n"))
        }
        _ => bail!("termd-service takes install, remove, or status (got {action:?})"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;

    struct FnRunner<F>(F);
    impl<F: Fn(&[String]) -> (bool, String)> ServiceRunner for FnRunner<F> {
        fn run(&self, argv: &[String]) -> (bool, String) {
            (self.0)(argv)
        }
    }

    #[test]
    fn detects_termd_dual_binary_var_tmp_leaks_and_bare_macos_comm() {
        let expected = Path::new("/opt/rmuxai/bin/g3d-termd");
        assert!(classify_termd_exe_drift("agents", "brain", expected, expected).is_none());
        // Holder legitimately stays on `<expected> (deleted)` across brain-only upgrades.
        assert!(
            classify_termd_exe_drift(
                "agents",
                "holder",
                expected,
                Path::new("/opt/rmuxai/bin/g3d-termd (deleted)")
            )
            .is_none()
        );
        // Brain running `(deleted)` means `g3d upgrade` has not yet re-execed brain.
        let stale_brain = classify_termd_exe_drift(
            "agents",
            "brain",
            expected,
            Path::new("/opt/rmuxai/bin/g3d-termd (deleted)"),
        );
        assert!(stale_brain.is_some());
        assert!(stale_brain.unwrap().contains("unlinked/stale"));

        let app_drift = classify_termd_exe_drift(
            "default",
            "brain",
            expected,
            Path::new("/Applications/Glyph3D Stage.app/Contents/MacOS/g3d-termd"),
        );
        assert!(app_drift.is_some());
        assert!(app_drift.unwrap().contains("Glyph3D Stage.app"));

        let leak = classify_termd_exe_drift(
            "sidecar",
            "holder",
            expected,
            Path::new("/var/tmp/g3d-termd-credit-bin/g3d-termd (deleted)"),
        );
        assert!(leak.is_some());
        assert!(leak.unwrap().contains("/var/tmp/g3d-termd-credit-bin"));

        // macOS `ps -o comm=` bare basename match vs mismatch.
        assert!(
            classify_termd_exe_drift("agents", "brain", expected, Path::new("g3d-termd")).is_none()
        );
        assert!(
            classify_termd_exe_drift("agents", "brain", expected, Path::new("other-termd"))
                .is_some()
        );
    }

    #[test]
    fn termd_check_flags_stale_unresponsive_socket_instead_of_counting_live() {
        let dir = tempfile::tempdir().unwrap();
        let stale_sock = dir.path().join("termd-stale.sock");
        let _listener = UnixListener::bind(&stale_sock).unwrap();

        let runner = FnRunner(|_argv: &[String]| (false, "connection refused".into()));
        let check = check_termd_daemons_in(
            Path::new("/opt/rmuxai/bin/g3d-termd"),
            "/opt/rmuxai/bin/g3d",
            dir.path(),
            Some(Platform::SystemdUser),
            None,
            &runner,
        );
        assert_eq!(check.status, CheckStatus::Warn);
        assert!(check.summary.contains("0 live namespace(s)"));
        assert!(
            check
                .detail
                .as_deref()
                .unwrap_or("")
                .contains("stale or unresponsive")
        );

        let ok_runner = FnRunner(|_argv: &[String]| {
            (true, r#"{"daemon":{"holder":{},"brain":{}}}"#.into())
        });
        let ok_check = check_termd_daemons_in(
            Path::new("/opt/rmuxai/bin/g3d-termd"),
            "/opt/rmuxai/bin/g3d",
            dir.path(),
            Some(Platform::SystemdUser),
            None,
            &ok_runner,
        );
        assert_eq!(ok_check.status, CheckStatus::Ok);
        assert!(ok_check.summary.contains("1 live namespace(s): stale"));
    }

    #[test]
    fn guards_termd_service_against_live_ad_hoc_and_unforced_bootout() {
        // Ad-hoc live daemon is refused even with --force (prevents KeepAlive flock spin-loop).
        let err = guard_termd_service_mutation("install", "agents", true, false, true).unwrap_err();
        assert!(err.to_string().contains("g3d --ns agents stop"));

        // Loaded LaunchAgent install requires --force.
        let err =
            guard_termd_service_mutation("install", "agents", true, true, false).unwrap_err();
        assert!(err.to_string().contains("--force"));
        guard_termd_service_mutation("install", "agents", true, true, true).unwrap();

        // Loaded LaunchAgent remove requires --force.
        let err = guard_termd_service_mutation("remove", "default", false, true, false).unwrap_err();
        assert!(err.to_string().contains("--force"));
        guard_termd_service_mutation("remove", "default", false, true, true).unwrap();

        // Fresh install on an idle namespace succeeds without --force.
        guard_termd_service_mutation("install", "default", false, false, false).unwrap();
    }

    #[test]
    fn flags_transient_g3d_desk_live_service() {
        let warn = evaluate_desk_systemd("inactive", "active", true);
        assert_eq!(warn.status, CheckStatus::Warn);
        assert!(warn.summary.contains("transient"));

        let ok = evaluate_desk_systemd("active", "inactive", false);
        assert_eq!(ok.status, CheckStatus::Ok);
    }

    #[test]
    fn plans_macos_termd_launchd_install_and_remove() {
        let dir = Path::new("/tmp/test-launchagents");
        let (label, steps) = plan_termd_launchd_install(
            dir,
            501,
            "rmuxai",
            "default",
            "/opt/rmuxai/bin/g3d-termd",
            "/opt/rmuxai/bin:/opt/homebrew/bin:/usr/bin",
        )
        .unwrap();
        assert_eq!(label, "com.rmuxai.termd-default");
        assert_eq!(steps.len(), 3);
        let rendered = format_steps(&steps);
        assert!(rendered.contains("com.rmuxai.termd-default.plist"));
        assert!(rendered.contains("<string>Aqua</string>"));
        assert!(rendered.contains("/Logs/com.rmuxai.termd-default.err"));
        assert!(
            rendered.contains("launchctl bootout gui/501/com.rmuxai.termd-default (wait until unloaded)")
        );
        assert!(rendered.contains("launchctl bootstrap gui/501"));

        let (rlabel, rsteps) = plan_termd_launchd_remove(dir, 501, "rmuxai", "default").unwrap();
        assert_eq!(rlabel, "com.rmuxai.termd-default");
        assert_eq!(rsteps.len(), 2);
        assert!(format_steps(&rsteps).contains("launchctl bootout gui/501/com.rmuxai.termd-default"));
    }

    #[test]
    fn report_counts_formats_and_honors_strict_flag() {
        let checks = vec![
            DoctorCheck {
                id: "config".into(),
                status: CheckStatus::Ok,
                summary: "valid".into(),
                detail: None,
                fix_hint: None,
            },
            DoctorCheck {
                id: "data-plane-desk".into(),
                status: CheckStatus::Warn,
                summary: "transient".into(),
                detail: Some("g3d-desk-live.service".into()),
                fix_hint: Some("install g3d-desk.service".into()),
            },
        ];
        let report = DoctorReport::from_checks("test-host", "linux", checks.clone(), false);
        assert!(report.ok);
        assert_eq!(report.warnings, 1);
        assert_eq!(report.failures, 0);
        let text = format_report(&report);
        assert!(text.contains("[OK  ] config"));
        assert!(text.contains("[WARN] data-plane-desk"));
        assert!(text.contains("fix:    install g3d-desk.service"));

        let strict = DoctorReport::from_checks("test-host", "linux", checks, true);
        assert!(!strict.ok, "--strict must set ok=false when warnings > 0");
    }

    #[test]
    fn termd_fix_hint_includes_holder_flag_for_holder_drift_and_avoids_unsafe_launchd_bootstrap() {
        let sock = Path::new("/tmp/g3d-501/termd-default.sock");
        let expected = Path::new("/opt/rmuxai/bin/g3d-termd");
        assert_eq!(
            termd_upgrade_hint(sock, "holder", expected),
            "g3d --socket /tmp/g3d-501/termd-default.sock upgrade --holder --binary /opt/rmuxai/bin/g3d-termd"
        );
        assert_eq!(
            termd_upgrade_hint(sock, "brain", expected),
            "g3d --socket /tmp/g3d-501/termd-default.sock upgrade --binary /opt/rmuxai/bin/g3d-termd"
        );

        // End-to-end check on LaunchdAqua: BOTH holder AND brain drifting on one live socket
        // plus an unloaded plist on disk must:
        // - report both drifts in `detail`,
        // - emit ONLY the `--holder` upgrade command (no redundant plain `upgrade --binary`, F2),
        // - keep prose guidance separated with `; ` instead of chaining into `&&` (F3),
        // - warn explicitly that `g3d --ns default stop` ends terminals + mention `agent resume --all` (F1),
        // - NEVER advise `launchctl bootstrap` over the live socket lock.
        let sock_dir = tempfile::tempdir().unwrap();
        let units_dir = tempfile::tempdir().unwrap();
        let live_sock = sock_dir.path().join("termd-default.sock");
        let _listener = UnixListener::bind(&live_sock).unwrap();
        let prefix = unit_prefix();
        let plist = units_dir.path().join(format!("com.{prefix}.termd-default.plist"));
        std::fs::write(&plist, "<plist/>").unwrap();

        let self_pid = std::process::id();
        let runner = FnRunner(move |argv: &[String]| {
            if argv.iter().any(|a| a == "status") {
                return (
                    true,
                    format!(
                        r#"{{"daemon":{{"holder":{{"pid":{self_pid}}},"brain":{{"pid":{self_pid}}}}}}}"#
                    ),
                );
            }
            if argv.first().map(String::as_str) == Some("ps") {
                return (true, "/Applications/Stage.app/Contents/MacOS/g3d-termd\n".into());
            }
            if argv.first().map(String::as_str) == Some("launchctl") {
                return (false, "Could not find service".into());
            }
            (false, String::new())
        });
        let check = check_termd_daemons_in(
            expected,
            "/opt/rmuxai/bin/g3d",
            sock_dir.path(),
            Some(Platform::LaunchdAqua),
            Some(units_dir.path()),
            &runner,
        );
        assert_eq!(check.status, CheckStatus::Warn);
        let detail = check.detail.as_deref().unwrap_or("");
        assert!(
            detail.contains("holder ns=default") && detail.contains("brain ns=default"),
            "both holder and brain drifts should appear in detail: {detail}"
        );
        let hint = check.fix_hint.as_deref().unwrap_or("");
        assert!(
            hint.contains("upgrade --holder --binary /opt/rmuxai/bin/g3d-termd"),
            "holder drift must emit --holder: {hint}"
        );
        assert!(
            !hint.contains("upgrade --binary /opt/rmuxai/bin/g3d-termd"),
            "holder+brain drift must not emit redundant plain brain upgrade (F2): {hint}"
        );
        assert!(
            !hint.contains("&&"),
            "prose guidance must be separated with `; ` instead of chained with `&&` (F3): {hint}"
        );
        assert!(
            !hint.contains("launchctl bootstrap"),
            "must never advise launchctl bootstrap over a live ad-hoc daemon: {hint}"
        );
        assert!(
            hint.contains("agent doctor termd-service remove --ns default")
                && hint.contains("g3d --ns default stop")
                && hint.contains("which ends terminals in \"default\"")
                && hint.contains("agent resume --all"),
            "expected safe plist removal or terminal-ending stop guidance (F1): {hint}"
        );

        // When no live ad-hoc daemon serves the namespace, unloaded plist MAY advise bootstrap.
        let empty_sock_dir = tempfile::tempdir().unwrap();
        let idle_check = check_termd_daemons_in(
            expected,
            "/opt/rmuxai/bin/g3d",
            empty_sock_dir.path(),
            Some(Platform::LaunchdAqua),
            Some(units_dir.path()),
            &runner,
        );
        assert_eq!(idle_check.status, CheckStatus::Warn);
        let idle_hint = idle_check.fix_hint.as_deref().unwrap_or("");
        assert!(
            idle_hint.contains("launchctl bootstrap"),
            "idle namespace with unloaded plist should advise bootstrap: {idle_hint}"
        );
    }

    #[test]
    fn history_classifies_doctor_and_termd_service() {
        use super::super::history::{Class, class_of};
        assert_eq!(class_of("doctor"), Some(Class::Read));
        assert_eq!(class_of("doctor termd-service"), Some(Class::Depends));
    }
}
