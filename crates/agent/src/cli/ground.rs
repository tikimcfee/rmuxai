//! `agent ground` — fast (`<1 s`), read-only multi-repo, pin-drift, fleet,
//! task/artifact, handoff-claim, and dry-run disk-sweep grounding snapshot.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use agent_bus::{
    RpcClient, TaskAction, TaskArtifact, TaskArtifactsRequest, TaskItem, TaskListRequest,
    TaskReply,
};
use agent_fleet::fleet;
use agent_fleet::ground::{
    DiskSweepSummary, FleetGroundSummary, GroundSnapshot, HandoffCheckInputs, TaskGroundSummary,
    detect_pin_drift, discover_repos, format_ground_text, inspect_repos, run_disk_sweep_dry_run,
    verify_handoff_claims,
};

use super::command::{ArgRule, Def, Doc};
use super::remote::trusted_hosts;
use super::root::Ctx;
use super::task_route::{
    call_task_artifacts, call_task_list, call_task_op, local_holds_task_store, local_verified_host,
};

/// Tight per-peer RPC budget so `agent ground` stays under 1 second even when
/// a remote peer is sleeping or offline.
const GROUND_RPC_TIMEOUT: Duration = Duration::from_millis(450);

pub const DOC: Doc = Doc {
    use_line: "ground",
    short: "Fast read-only grounding snapshot across repos, Cargo pins, fleet, tasks, handoff, and disk",
    long: r#"Ground collects one read-only snapshot in under a second, composing:

  1. Multi-repo git state via agent-source (origin/main SHA, branch,
     ahead/behind, dirty count, linked worktrees)
  2. Cross-repo Cargo.toml git-rev pin lag (rev = "..." behind local
     origin/main and stale adjacent SHA comments)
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

pub fn def() -> Def {
    leaf!(DOC, Args, run)
}

pub fn run(ctx: &Ctx, args: &Args) -> anyhow::Result<()> {
    let snap = gather_ground_snapshot(ctx, args);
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

fn gather_tasks_graceful(ctx: &Ctx) -> TaskGroundSummary {
    let list_req = TaskListRequest::default();
    let art_req = TaskArtifactsRequest {
        landed: true,
        uncleaned: true,
        ..Default::default()
    };

    let items: Result<Vec<TaskItem>, anyhow::Error> = call_task_list(ctx, "", list_req);
    let artifacts: Result<Vec<TaskArtifact>, anyhow::Error> = call_task_artifacts(ctx, "", art_req);

    match (items, artifacts) {
        (Ok(items), Ok(arts)) => TaskGroundSummary::from_items_and_artifacts(&items, &arts, None),
        (Ok(items), Err(e)) => TaskGroundSummary::from_items_and_artifacts(
            &items,
            &[],
            Some(format!("artifacts query failed: {e:#}")),
        ),
        (Err(e), _) => TaskGroundSummary::unavailable(format!("task store unreachable: {e:#}")),
    }
}

/// Collects the complete [`GroundSnapshot`], running repo inspection, fleet/task
/// reads, and `disk-sweep` dry-run concurrently.
pub(crate) fn gather_ground_snapshot(ctx: &Ctx, args: &Args) -> GroundSnapshot {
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

    let sweep_cfg = resolve_sweep_dirs();

    let (repos_and_pins, fleet_bundle, tasks, disk_sweep) = std::thread::scope(|s| {
        let h_repos = s.spawn(|| {
            let repos = inspect_repos(&repo_dirs);
            let pin_drift = detect_pin_drift(&repos);
            (repos, pin_drift)
        });
        let h_sweep = s.spawn(|| match sweep_cfg {
            Some((ref dev, ref vt, idle_days)) => run_disk_sweep_dry_run(dev, vt, idle_days),
            None => DiskSweepSummary::unavailable("HOME / DISK_SWEEP_DEV unset".to_string()),
        });

        let fleet_bundle = gather_fleet_and_roster(ctx);
        let tasks = gather_tasks_graceful(ctx);

        let repos_and_pins = h_repos.join().unwrap_or_default();
        let disk_sweep = h_sweep
            .join()
            .unwrap_or_else(|_| DiskSweepSummary::unavailable("disk-sweep worker panicked".into()));
        (repos_and_pins, fleet_bundle, tasks, disk_sweep)
    });

    let (repos, pin_drift) = repos_and_pins;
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
        let inputs = HandoffCheckInputs {
            departed_agents,
            live_agents,
            known_units: None,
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
    fn ground_composes_repos_pin_drift_handoff_and_degrades_gracefully_without_bus() {
        let env = TestEnv::setup_cli();
        env.no_bus();

        let tmp = tempfile::tempdir().unwrap();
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
                "[package]\nname = \"app\"\nversion = \"0.1.0\"\n\n[dependencies]\n# old comment deadbeef1\nlibrepo = {{ git = \"{}\", rev = \"{sha1}\" }}\n",
                lib_bare.display()
            ),
        )
        .unwrap();
        git(&app_dir, &["add", "."]);
        git(&app_dir, &["commit", "-m", "pin librepo"]);

        let handoff = tmp.path().join("HANDOFF.md");
        std::fs::write(
            &handoff,
            "Missing path: `~/definitely-missing-ground-handoff-file-xyz.txt`\n",
        )
        .unwrap();

        let args = Args {
            repos: vec![
                lib_dir.display().to_string(),
                app_dir.display().to_string(),
            ],
            handoff: handoff.display().to_string(),
            json: true,
            args: Vec::new(),
        };
        run(&env.ctx, &args).unwrap();
        let out = env.out.contents();
        let snap: GroundSnapshot = serde_json::from_str(&out).expect("valid GroundSnapshot JSON");

        assert_eq!(snap.repos.len(), 2);
        assert_eq!(snap.pin_drift.len(), 1);
        assert!(snap.pin_drift[0].behind_origin_main);
        assert_eq!(snap.pin_drift[0].commits_behind, Some(1));
        assert_eq!(snap.pin_drift[0].stale_comment_shas.len(), 1);
        assert!(snap.fleet.available);
        assert!(snap.fleet.degraded_reason.is_some());
        let hc = snap.handoff_claims.expect("handoff claims populated");
        assert!(!hc.clean);
        assert_eq!(hc.leads.paths.len(), 1);
    }
}
