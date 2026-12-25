//! `agent ground` — read-only multi-repo, pin-drift, fleet, task/artifact,
//! handoff-claim, and dry-run disk-sweep grounding snapshot.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use agent_bus::{
    Context as BusContext, RpcClient, TaskAction, TaskArtifact, TaskArtifactsRequest, TaskItem,
    TaskListRequest, TaskReply, TaskRequest,
};
use agent_fleet::fleet;
use agent_fleet::ground::{
    DiskSweepSummary, FleetGroundSummary, GroundSnapshot, HandoffCheckInputs, PinCheckSummary,
    PinDrift, RepoGroundState, TaskGroundSummary, detect_pin_drift, discover_repos,
    format_ground_text, inspect_repos, run_disk_sweep_dry_run, verify_handoff_claims,
};

use super::command::{ArgRule, Def, Doc};
use super::remote::trusted_hosts;
use super::root::Ctx;
use super::task_route::{
    call_task_op, local_holds_task_store, local_verified_host,
};

/// Tight per-RPC timeout so bus queries in `agent ground` degrade cleanly when
/// a remote peer or task store is sleeping or offline.
const GROUND_RPC_TIMEOUT: Duration = Duration::from_millis(450);

pub const DOC: Doc = Doc {
    use_line: "ground",
    short: "Read-only grounding snapshot across repos, Cargo pins, fleet, tasks, handoff, and disk",
    long: r#"Ground collects one read-only snapshot (with a 450 ms per-RPC timeout on
remote bus queries), composing:

  1. Multi-repo git state via agent-source (origin/main SHA, branch,
     ahead/behind, dirty count, linked worktrees; fail-closed on git errors)
  2. Cross-repo Cargo.toml git-rev pin lag (rev = "..." vs local origin/main,
     compared vs unchecked pin counts, and stale adjacent SHA comments)
  3. Live fleet agents, open/active tasks, and landed-uncleaned artifacts
     (degrading gracefully to local state if the bus is unreachable)
  4. Optional agent-dream::claims factual verification on --handoff FILE
  5. Dry-run disk-sweep reclaimable summary (never deletes anything)

With --json, prints the typed GroundSnapshot struct directly."#,
    example: r#"  agent ground
  agent ground --json
  agent ground --repos /path/to/repo-a,/path/to/repo-b --handoff docs/HANDOFF.md"#,
    args: ArgRule::None,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct Args {
    #[arg(
        long = "repos",
        value_name = "strings",
        value_delimiter = ',',
        action = clap::ArgAction::Append,
        help = "Repository directories to inspect (comma-separated or repeatable; default: registered sources + cwd)"
    )]
    pub repos: Vec<String>,
    #[arg(
        long = "handoff",
        value_name = "string",
        default_value = "",
        help = "Optional handoff markdown file to verify with agent-dream::claims"
    )]
    pub handoff: String,
    #[arg(long = "json", help = "Print GroundSnapshot as JSON")]
    pub json: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

/// Optional test/caller overrides so tests stay 100% hermetic (never touching live `/var/tmp` or systemd).
#[derive(Debug, Clone, Default)]
pub(crate) struct GroundOverrides {
    pub sweep_dirs: Option<(PathBuf, PathBuf, u64)>,
    pub known_units: Option<Option<BTreeSet<String>>>,
}

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    run_with_overrides(ctx, args, &GroundOverrides::default())
}

pub(crate) fn run_with_overrides(
    ctx: &Ctx,
    args: &Args,
    overrides: &GroundOverrides,
) -> anyhow::Result<()> {
    let snap = gather_ground_snapshot(ctx, args, overrides);
    if args.json {
        ctx.print_json(&snap)
    } else {
        ctx.write_out(&format_ground_text(&snap))
    }
}

fn resolve_sweep_dirs() -> Option<(PathBuf, PathBuf, u64)> {
    let dev_dir = std::env::var_os("DISK_SWEEP_DEV")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join("dev"))
        })?;
    let vt_dir = std::env::var_os("DISK_SWEEP_VT")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/var/tmp"));
    let idle_days = std::env::var("IDLE_DAYS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(2);
    Some((dev_dir, vt_dir, idle_days))
}

fn registered_source_paths(ctx: &Ctx) -> Vec<PathBuf> {
    if !local_holds_task_store(ctx) {
        return Vec::new();
    }
    match call_task_op(ctx, "", None, TaskAction::ConfigShow, None) {
        Ok(TaskReply::Config(cfg)) => cfg.sources.into_values().map(PathBuf::from).collect(),
        _ => Vec::new(),
    }
}

fn gather_fleet_and_roster(ctx: &Ctx) -> (FleetGroundSummary, BTreeSet<String>, Vec<String>) {
    let mut departed = BTreeSet::new();
    let mut live_names = Vec::new();

    let svc = match ctx.service() {
        Ok(s) => s,
        Err(e) => {
            return (
                FleetGroundSummary::unavailable(format!("local store unavailable: {e:#}")),
                departed,
                live_names,
            );
        }
    };

    let opts = fleet::Options::default();
    let live_cfg = svc.live_config();
    let local = match fleet::local(
        svc,
        svc.storage(),
        &live_cfg,
        &super::fleet::host_build(),
        &opts,
    ) {
        Ok(h) => h,
        Err(e) => {
            return (
                FleetGroundSummary::unavailable(format!("local fleet read failed: {e:#}")),
                departed,
                live_names,
            );
        }
    };

    let peers = trusted_hosts(ctx);
    let (view, degraded) = match ctx.bus_connect() {
        Ok(nc) => {
            let rpc = RpcClient::new(nc.clone(), GROUND_RPC_TIMEOUT);
            let view = fleet::gather(local, Some(&rpc), &peers, &opts);
            nc.close();
            (view, None)
        }
        Err(e) => {
            let reason = if agent_bus::is_no_bus(&e) {
                if peers.is_empty() {
                    "bus not running (local host only)".to_string()
                } else {
                    format!(
                        "bus unreachable (local host only; skipped peers: {})",
                        peers.join(", ")
                    )
                }
            } else {
                format!("bus connect failed (local host only): {e:#}")
            };
            let view = fleet::gather(local, None, &peers, &opts);
            (view, Some(reason))
        }
    };

    let summary = FleetGroundSummary::from_fleet_view(&view, degraded);
    for h in &summary.hosts {
        for a in &h.agents {
            if a.status.eq_ignore_ascii_case("ended") {
                departed.insert(a.name.clone());
            } else {
                live_names.push(a.name.clone());
            }
        }
    }
    live_names.sort();
    live_names.dedup();

    (summary, departed, live_names)
}

/// Bounded read of open/active tasks and landed-uncleaned artifacts: reads directly from
/// the local store when this host holds the task store role (sub-millisecond), and uses
/// [`GROUND_RPC_TIMEOUT`] (450 ms) when querying remote store hosts over the bus.
fn gather_tasks_graceful(ctx: &Ctx) -> TaskGroundSummary {
    let list_req = TaskListRequest::default();
    let art_req = TaskArtifactsRequest {
        landed: true,
        uncleaned: true,
        ..Default::default()
    };

    // Fast path: local task-store host avoids bus overhead completely.
    if local_holds_task_store(ctx) {
        let Ok(svc) = ctx.service() else {
            return TaskGroundSummary::unavailable("local task store unavailable".to_string());
        };
        let host = local_verified_host(ctx);
        let caller = agent_service::TaskCaller::local(&host, "ground", None);
        let items = svc.tasks(&caller, TaskRequest::new(TaskAction::List(list_req)));
        let arts = svc.tasks(&caller, TaskRequest::new(TaskAction::Artifacts(art_req)));
        return match (items, arts) {
            (Ok(TaskReply::Items(items)), Ok(TaskReply::Artifacts(arts))) => {
                TaskGroundSummary::from_items_and_artifacts(&items, &arts, None)
            }
            (Ok(TaskReply::Items(items)), Err(e)) => TaskGroundSummary::from_items_and_artifacts(
                &items,
                &[],
                Some(format!("artifacts query failed: {e:#}")),
            ),
            (Ok(TaskReply::Items(items)), Ok(other)) => {
                TaskGroundSummary::from_items_and_artifacts(
                    &items,
                    &[],
                    Some(format!("unexpected artifacts reply: {other:?}")),
                )
            }
            (Err(e), _) => {
                TaskGroundSummary::unavailable(format!("local task query failed: {e:#}"))
            }
            (Ok(other), _) => {
                TaskGroundSummary::unavailable(format!("unexpected task reply: {other:?}"))
            }
        };
    }

    // Remote path: bounded by GROUND_RPC_TIMEOUT (never blocks for 15s TASK_RPC_TIMEOUT).
    let nc = match ctx.bus_connect() {
        Ok(nc) => nc,
        Err(e) => {
            return TaskGroundSummary::unavailable(format!("task store unreachable: {e:#}"));
        }
    };
    let root_ctx = BusContext::background();
    let (bus_ctx, _cancel) = BusContext::with_timeout(&root_ctx, GROUND_RPC_TIMEOUT);
    let stores = match agent_bus::task_store_hosts_ctx(&nc, &bus_ctx) {
        Ok(s) => s,
        Err(e) => {
            nc.close();
            return TaskGroundSummary::unavailable(format!("discovering task store hosts: {e:#}"));
        }
    };
    if stores.is_empty() {
        nc.close();
        return TaskGroundSummary::unavailable("no task store hosts advertised on bus".to_string());
    }
    let rpc = RpcClient::new(nc.clone(), GROUND_RPC_TIMEOUT);
    let mut all_items: Vec<TaskItem> = Vec::new();
    let mut all_arts: Vec<TaskArtifact> = Vec::new();
    let mut errs: Vec<String> = Vec::new();
    let mut any_ok = false;

    for host in &stores {
        let (call_ctx, _c1) = BusContext::with_timeout(&root_ctx, GROUND_RPC_TIMEOUT);
        match rpc.tasks(
            &call_ctx,
            host,
            &TaskRequest::new(TaskAction::List(list_req.clone())),
        ) {
            Ok(TaskReply::Items(items)) => {
                any_ok = true;
                all_items.extend(items);
            }
            Ok(other) => errs.push(format!("{host}: unexpected list reply {other:?}")),
            Err(e) => errs.push(format!("{host}: {e:#}")),
        }
        let (call_ctx2, _c2) = BusContext::with_timeout(&root_ctx, GROUND_RPC_TIMEOUT);
        match rpc.tasks(
            &call_ctx2,
            host,
            &TaskRequest::new(TaskAction::Artifacts(art_req.clone())),
        ) {
            Ok(TaskReply::Artifacts(arts)) => all_arts.extend(arts),
            Ok(other) => errs.push(format!("{host}: unexpected artifacts reply {other:?}")),
            Err(e) => errs.push(format!("{host} artifacts: {e:#}")),
        }
    }
    nc.close();

    if any_ok {
        let degraded = (!errs.is_empty()).then(|| errs.join("; "));
        TaskGroundSummary::from_items_and_artifacts(&all_items, &all_arts, degraded)
    } else {
        TaskGroundSummary::unavailable(errs.join("; "))
    }
}

#[cfg(target_os = "linux")]
fn probe_installed_systemd_units_if_needed(handoff_path: &Path) -> Option<BTreeSet<String>> {
    let text = std::fs::read_to_string(handoff_path).ok()?;
    if agent_dream::claims::extract_unit_names(&text).is_empty() {
        return None;
    }
    let out = std::process::Command::new("systemctl")
        .args(["--user", "list-unit-files", "--no-legend", "--no-pager"])
        .stdin(std::process::Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let units: BTreeSet<String> = stdout
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|u| !u.is_empty())
        .map(ToString::to_string)
        .collect();
    Some(units)
}

#[cfg(not(target_os = "linux"))]
fn probe_installed_systemd_units_if_needed(_handoff_path: &Path) -> Option<BTreeSet<String>> {
    None
}

fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// Converts a panicked repo/pin inspection worker into explicit structured error
/// entries (never silently dropping repos or claiming pins are clean).
fn join_repos_and_pins_result(
    res: std::thread::Result<(Vec<RepoGroundState>, Vec<PinDrift>, PinCheckSummary)>,
    repo_dirs: &[PathBuf],
) -> (Vec<RepoGroundState>, Vec<PinDrift>, PinCheckSummary) {
    match res {
        Ok(tuple) => tuple,
        Err(payload) => {
            let reason = format!(
                "repo/pin inspection worker panicked: {}",
                panic_payload_message(payload.as_ref())
            );
            let repos = if repo_dirs.is_empty() {
                vec![RepoGroundState {
                    name: "<repos>".to_string(),
                    path: String::new(),
                    error: Some(reason.clone()),
                    ..Default::default()
                }]
            } else {
                repo_dirs
                    .iter()
                    .map(|dir| RepoGroundState {
                        name: dir
                            .file_name()
                            .map(|s| s.to_string_lossy().into_owned())
                            .unwrap_or_else(|| dir.display().to_string()),
                        path: dir.display().to_string(),
                        error: Some(reason.clone()),
                        ..Default::default()
                    })
                    .collect()
            };
            let mut pin_summary = PinCheckSummary::default();
            pin_summary.parse_errors.push(reason);
            (repos, Vec::new(), pin_summary)
        }
    }
}

/// Collects the complete [`GroundSnapshot`], running repo inspection, fleet/task
/// reads, and `disk-sweep` dry-run concurrently.
pub(crate) fn gather_ground_snapshot(
    ctx: &Ctx,
    args: &Args,
    overrides: &GroundOverrides,
) -> GroundSnapshot {
    let started = Instant::now();
    let cwd = ctx
        .run_cwd
        .as_deref()
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
    let explicit: Vec<PathBuf> = args
        .repos
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .collect();
    let registered = if explicit.is_empty() {
        registered_source_paths(ctx)
    } else {
        Vec::new()
    };
    let repo_dirs = discover_repos(&explicit, &cwd, &registered);

    let sweep_cfg = overrides.sweep_dirs.clone().or_else(resolve_sweep_dirs);

    let ((repos, pin_drift, pin_summary), fleet_bundle, tasks, disk_sweep) =
        std::thread::scope(|s| {
            let h_repos = s.spawn(|| {
                let repos = inspect_repos(&repo_dirs);
                let (pin_drift, pin_summary) = detect_pin_drift(&repos);
                (repos, pin_drift, pin_summary)
            });
            let h_sweep = s.spawn(|| match sweep_cfg {
                Some((ref dev, ref vt, idle_days)) => run_disk_sweep_dry_run(dev, vt, idle_days),
                None => DiskSweepSummary::unavailable("HOME / DISK_SWEEP_DEV unset".to_string()),
            });

            let fleet_bundle = gather_fleet_and_roster(ctx);
            let tasks = gather_tasks_graceful(ctx);

            let repos_and_pins = join_repos_and_pins_result(h_repos.join(), &repo_dirs);
            let disk_sweep = h_sweep.join().unwrap_or_else(|payload| {
                DiskSweepSummary::unavailable(format!(
                    "disk-sweep worker panicked: {}",
                    panic_payload_message(payload.as_ref())
                ))
            });
            (repos_and_pins, fleet_bundle, tasks, disk_sweep)
        });

    let (fleet, departed_agents, live_agents) = fleet_bundle;

    let handoff_path = args.handoff.trim();
    let handoff_claims = if handoff_path.is_empty() {
        None
    } else {
        let p = Path::new(handoff_path);
        let resolved = if p.is_absolute() {
            p.to_path_buf()
        } else {
            cwd.join(p)
        };
        let home_dir = super::root::getenv("HOME");
        let this_host = local_verified_host(ctx);
        let other_hosts = trusted_hosts(ctx);
        let known_units = match &overrides.known_units {
            Some(explicit_units) => explicit_units.clone(),
            None => probe_installed_systemd_units_if_needed(&resolved),
        };
        let inputs = HandoffCheckInputs {
            departed_agents,
            live_agents,
            known_units,
            home_dir,
            this_host,
            other_hosts,
        };
        Some(verify_handoff_claims(&resolved, &repos, &inputs))
    };

    GroundSnapshot {
        generated_at: jiff::Timestamp::now().to_string(),
        elapsed_ms: started.elapsed().as_millis() as u64,
        repos,
        pin_drift,
        pin_summary,
        fleet,
        tasks,
        handoff_claims,
        disk_sweep,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::testenv::TestEnv;

    fn git(dir: &Path, args: &[&str]) {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_AUTHOR_NAME", "tester")
            .env("GIT_AUTHOR_EMAIL", "noreply@example.invalid")
            .env("GIT_COMMITTER_NAME", "tester")
            .env("GIT_COMMITTER_EMAIL", "noreply@example.invalid")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn ground_composes_repos_pin_drift_handoff_units_and_stays_isolated_from_host_var_tmp() {
        let env = TestEnv::setup_cli();
        env.no_bus();

        let tmp = tempfile::tempdir().unwrap();
        let fake_dev = tmp.path().join("sweep-dev");
        let fake_vt = tmp.path().join("sweep-vt");
        std::fs::create_dir_all(&fake_dev).unwrap();
        std::fs::create_dir_all(&fake_vt).unwrap();

        // Set up upstream lib repo with bare origin + two commits on origin/main.
        let lib_bare = tmp.path().join("librepo.git");
        let lib_dir = tmp.path().join("librepo");
        std::fs::create_dir_all(&lib_bare).unwrap();
        git(&lib_bare, &["init", "--bare", "-b", "main"]);
        std::fs::create_dir_all(&lib_dir).unwrap();
        git(&lib_dir, &["init", "-b", "main"]);
        git(
            &lib_dir,
            &["remote", "add", "origin", lib_bare.to_str().unwrap()],
        );
        std::fs::write(lib_dir.join("README.md"), "v1\n").unwrap();
        git(&lib_dir, &["add", "."]);
        git(&lib_dir, &["commit", "-m", "v1"]);
        let sha1 = String::from_utf8_lossy(
            &std::process::Command::new("git")
                .arg("-C")
                .arg(&lib_dir)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap()
                .stdout,
        )
        .trim()
        .to_string();
        std::fs::write(lib_dir.join("README.md"), "v2\n").unwrap();
        git(&lib_dir, &["add", "."]);
        git(&lib_dir, &["commit", "-m", "v2"]);
        git(&lib_dir, &["push", "-u", "origin", "main"]);
        git(&lib_dir, &["remote", "set-head", "origin", "main"]);

        // Consumer repo pinning sha1 (1 commit behind origin/main) with a stale comment SHA.
        let app_dir = tmp.path().join("apprepo");
        std::fs::create_dir_all(&app_dir).unwrap();
        git(&app_dir, &["init", "-b", "main"]);
        std::fs::write(
            app_dir.join("Cargo.toml"),
            format!(
                "[package]\nname = \"app\"\nversion = \"0.1.0\"\n\n[dependencies]\n# old pin 1234abcd\nlibrepo = {{ git = \"{}\", rev = \"{sha1}\" }}\n",
                lib_bare.display()
            ),
        )
        .unwrap();
        git(&app_dir, &["add", "."]);
        git(&app_dir, &["commit", "-m", "pin librepo"]);

        let handoff = tmp.path().join("HANDOFF.md");
        std::fs::write(
            &handoff,
            "Missing path: `~/definitely-missing-ground-handoff-file-xyz.txt`\nUnit: `missing-demo.service`\n",
        )
        .unwrap();

        let args = Args {
            repos: vec![lib_dir.display().to_string(), app_dir.display().to_string()],
            handoff: handoff.display().to_string(),
            json: true,
            args: Vec::new(),
        };
        let overrides = GroundOverrides {
            sweep_dirs: Some((fake_dev.clone(), fake_vt.clone(), 2)),
            known_units: Some(Some(BTreeSet::from(["present.service".to_string()]))),
        };
        run_with_overrides(&env.ctx, &args, &overrides).unwrap();
        let out = env.out.contents();
        let snap: GroundSnapshot = serde_json::from_str(&out).expect("valid GroundSnapshot JSON");

        assert_eq!(snap.repos.len(), 2);
        assert_eq!(snap.pin_summary.compared_pins, 1);
        assert_eq!(snap.pin_summary.unchecked_pins, 0);
        assert_eq!(snap.pin_drift.len(), 1);
        assert!(snap.pin_drift[0].behind_origin_main);
        assert_eq!(snap.pin_drift[0].commits_behind, Some(1));
        assert_eq!(snap.pin_drift[0].stale_comment_shas.len(), 1);
        assert!(snap.fleet.available);
        assert!(snap.fleet.degraded_reason.is_some());
        assert_eq!(
            snap.disk_sweep.vt_dir,
            std::fs::canonicalize(&fake_vt).unwrap().display().to_string(),
            "test must stay isolated from live /var/tmp"
        );
        let hc = snap.handoff_claims.expect("handoff claims populated");
        assert!(!hc.clean);
        assert_eq!(hc.leads.paths.len(), 1);
        assert_eq!(hc.leads.units.len(), 1);
        assert_eq!(hc.leads.units[0].unit, "missing-demo.service");
    }

    #[test]
    fn outer_repo_worker_panic_becomes_structured_error_never_silent_empty() {
        let handle = std::thread::spawn(
            || -> (Vec<RepoGroundState>, Vec<PinDrift>, PinCheckSummary) {
                panic!("simulated repo worker boom");
            },
        );
        let dirs = vec![PathBuf::from("/tmp/example-repo")];
        let (repos, drifts, summary) = join_repos_and_pins_result(handle.join(), &dirs);
        assert!(drifts.is_empty());
        assert_eq!(repos.len(), 1);
        assert_eq!(repos[0].name, "example-repo");
        assert!(
            repos[0]
                .error
                .as_deref()
                .is_some_and(|e| e.contains("simulated repo worker boom")),
            "expected structured panic error on repo: {repos:#?}"
        );
        assert!(
            summary
                .parse_errors
                .iter()
                .any(|e| e.contains("simulated repo worker boom")),
            "expected panic surfaced in pin_summary.parse_errors: {summary:#?}"
        );
    }
}
