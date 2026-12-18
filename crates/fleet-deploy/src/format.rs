//! Human-readable formatting for `status`, `plan`, `deploy`, and `validate`.
//!
//! All formatters produce deterministic, aligned, ANSI-free plain text.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use crate::config::{
    DeployConfig, EndpointConfig, Strategy, Transport, resolve_ssh_dest, topo_sort_packages,
};
use crate::runner::{
    ActionKind, DeployOutcome, DeployPlan, DeployReport, DriftState, PreflightResult, StatusReport,
};

/// Formats `fleet-deploy status` output as an aligned plain-text table.
pub fn format_status(report: &StatusReport) -> String {
    if report.entries.is_empty() {
        return "No matching endpoints or packages.\n".to_string();
    }

    let headers = [
        "ENDPOINT", "PACKAGE", "STRATEGY", "STATE", "VERSION", "DETAIL",
    ];
    let rows: Vec<[String; 6]> = report
        .entries
        .iter()
        .map(|entry| {
            let version = entry
                .installed_version
                .as_deref()
                .unwrap_or("-")
                .to_string();
            let detail = match (&entry.detail, &entry.desired_rev) {
                (Some(d), _) if !d.is_empty() => d.clone(),
                (_, Some(rev)) if entry.drift != DriftState::Unreachable => {
                    format!("desired {rev}")
                }
                _ => "-".to_string(),
            };
            [
                entry.endpoint.clone(),
                entry.package.clone(),
                strategy_label(entry.strategy).to_string(),
                drift_label(entry.drift).to_string(),
                version,
                detail,
            ]
        })
        .collect();

    let mut widths = [0usize; 6];
    for i in 0..6 {
        widths[i] = headers[i].len();
    }
    for row in &rows {
        for i in 0..6 {
            widths[i] = widths[i].max(row[i].len());
        }
    }

    let mut out = String::new();
    write_table_row(&mut out, &headers, &widths);

    for (entry, row) in report.entries.iter().zip(&rows) {
        let cols: [&str; 6] = [&row[0], &row[1], &row[2], &row[3], &row[4], &row[5]];
        write_table_row(&mut out, &cols, &widths);

        let show_preflights = entry.drift == DriftState::PreflightFailed
            || entry.preflights.iter().any(|pf| !pf.passed);
        if show_preflights {
            write_preflights(&mut out, "  ", &entry.preflights);
        }
    }

    out
}

/// Formats `fleet-deploy plan` output with deduplicated `Builds:` and
/// per-endpoint `Plan:` sections.
pub fn format_plan(plan: &DeployPlan) -> String {
    if plan.builds.is_empty() && plan.items.is_empty() {
        return "Nothing to plan (no matching endpoints or packages).\n".to_string();
    }

    let mut out = String::new();

    if plan.builds.is_empty() {
        out.push_str("Builds: (none)\n");
    } else {
        out.push_str("Builds:\n");
        for build in &plan.builds {
            let mode = if build.skipped { "skip" } else { "run" };
            let _ = write!(
                out,
                "  {} [{}] ({})  {}",
                build.package, build.target, mode, build.cmd
            );
            if let Some(cwd) = &build.cwd {
                let _ = write!(out, " (in {cwd})");
            }
            out.push('\n');
        }
    }

    out.push('\n');
    if plan.items.is_empty() {
        out.push_str("Plan: (none)\n");
    } else {
        out.push_str("Plan:\n");
        for item in &plan.items {
            let _ = write!(
                out,
                "  {}/{} [{}] -> {}",
                item.endpoint,
                item.package,
                strategy_label(item.strategy),
                action_label(item.action)
            );
            if let Some(rev) = &item.desired_rev {
                let _ = write!(out, " (rev {rev})");
            }
            out.push('\n');

            if let Some(reason) = &item.reason {
                let _ = writeln!(out, "    reason: {reason}");
            }
            write_preflights(&mut out, "    ", &item.preflights);
            for step in &item.steps {
                let _ = writeln!(out, "    - {step}");
            }
        }
    }

    out
}

/// Formats `fleet-deploy push [--apply]` execution output with dry-run banner,
/// build results, per-endpoint results, and a one-line summary.
pub fn format_deploy(report: &DeployReport) -> String {
    let mut out = String::new();

    if !report.apply {
        out.push_str("[DRY RUN] No changes were applied. Pass --apply to execute.\n\n");
    }

    if !report.builds.is_empty() {
        out.push_str("Builds:\n");
        for build in &report.builds {
            let tag = if build.skipped {
                "SKIP"
            } else if !build.succeeded {
                "FAIL"
            } else if !report.apply {
                "PLAN"
            } else {
                "OK"
            };
            let timing = if build.skipped {
                "skipped".to_string()
            } else if !report.apply && build.succeeded {
                "planned".to_string()
            } else {
                format_duration_ms(build.duration_ms)
            };
            let _ = writeln!(
                out,
                "  {tag:<4} {} [{}] ({timing})  {}",
                build.package, build.target, build.cmd
            );
            if let Some(err) = &build.error {
                let _ = writeln!(out, "       error: {err}");
            }
        }
        out.push('\n');
    }

    out.push_str("Deployments:\n");
    if report.entries.is_empty() {
        out.push_str("  (none)\n");
    } else {
        for entry in &report.entries {
            let _ = write!(
                out,
                "  {}/{} [{}]  {} ({})",
                entry.endpoint,
                entry.package,
                strategy_label(entry.strategy),
                outcome_label(entry.outcome),
                format_duration_ms(entry.duration_ms)
            );
            if let Some(rev) = &entry.desired_rev {
                let _ = write!(out, " rev={rev}");
            }
            if let Some(ver) = &entry.version_after {
                let _ = write!(out, " version={ver}");
            }
            out.push('\n');

            write_preflights(&mut out, "    ", &entry.preflights);
            for action in &entry.actions_taken {
                let _ = writeln!(out, "    - {action}");
            }
            if let Some(err) = &entry.error {
                let label = match entry.outcome {
                    DeployOutcome::DryRun | DeployOutcome::UpToDate | DeployOutcome::Deployed => {
                        "note"
                    }
                    DeployOutcome::Unreachable
                    | DeployOutcome::PreflightFailed
                    | DeployOutcome::Failed => "error",
                };
                let _ = writeln!(out, "    {label}: {err}");
            }
        }
    }

    let mut dry_run = 0usize;
    let mut deployed = 0usize;
    let mut up_to_date = 0usize;
    let mut unreachable = 0usize;
    let mut preflight_failed = 0usize;
    let mut failed = 0usize;
    for entry in &report.entries {
        match entry.outcome {
            DeployOutcome::DryRun => dry_run += 1,
            DeployOutcome::Deployed => deployed += 1,
            DeployOutcome::UpToDate => up_to_date += 1,
            DeployOutcome::Unreachable => unreachable += 1,
            DeployOutcome::PreflightFailed => preflight_failed += 1,
            DeployOutcome::Failed => failed += 1,
        }
    }
    let build_failed = report.builds.iter().filter(|b| !b.succeeded).count();

    out.push('\n');
    if report.apply {
        let _ = write!(
            out,
            "Summary: {deployed} deployed, {up_to_date} up-to-date, {unreachable} unreachable, {preflight_failed} preflight-failed, {failed} failed"
        );
    } else {
        let _ = write!(
            out,
            "Summary: {dry_run} dry-run, {up_to_date} up-to-date, {unreachable} unreachable, {preflight_failed} preflight-failed, {failed} failed"
        );
    }
    if build_failed > 0 {
        let _ = write!(out, ", {build_failed} build-failed");
    }
    out.push('\n');

    out
}

/// Formats `fleet-deploy validate` output listing packages in topological order
/// and resolved endpoint transports / SSH destinations.
pub fn format_validation(
    path: &Path,
    cfg: &DeployConfig,
    bus_ssh_map: &BTreeMap<String, String>,
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "Config: {} (valid)", path.display());

    let pkg_order =
        topo_sort_packages(cfg).unwrap_or_else(|_| cfg.packages.keys().cloned().collect());

    out.push('\n');
    if pkg_order.is_empty() {
        out.push_str("Packages: (none)\n");
    } else {
        out.push_str("Packages (deploy order):\n");
        for (idx, name) in pkg_order.iter().enumerate() {
            let pkg = &cfg.packages[name];
            let _ = write!(out, "  {}. {name}", idx + 1);
            let mut details = Vec::new();
            if let Some(repo) = &pkg.repo {
                details.push(format!("repo={repo}"));
            }
            if !pkg.depends_on.is_empty() {
                details.push(format!("depends_on=[{}]", pkg.depends_on.join(", ")));
            }
            if !pkg.builds.is_empty() {
                let targets: Vec<&str> = pkg.builds.keys().map(String::as_str).collect();
                details.push(format!("builds=[{}]", targets.join(", ")));
            }
            if !details.is_empty() {
                let _ = write!(out, "  ({})", details.join("; "));
            }
            out.push('\n');
        }
    }

    out.push('\n');
    if cfg.endpoints.is_empty() {
        out.push_str("Endpoints: (none)\n");
    } else {
        out.push_str("Endpoints:\n");
        let headers = ["ENDPOINT", "STATE", "TRANSPORT", "SSH", "PACKAGES"];
        let rows: Vec<[String; 5]> = cfg
            .endpoints
            .iter()
            .map(|(name, ep)| {
                let state = if ep.enabled { "enabled" } else { "disabled" };
                let transport = match ep.transport {
                    Transport::Local => "local".to_string(),
                    Transport::Ssh => "ssh".to_string(),
                    Transport::G3dAqua => format!("g3d-aqua (ns={})", ep.g3d_ns),
                };
                let ssh = resolved_ssh_display(name, ep, bus_ssh_map);
                let pkgs = if ep.packages.is_empty() {
                    "-".to_string()
                } else {
                    pkg_order
                        .iter()
                        .filter_map(|p| {
                            ep.packages
                                .get(p)
                                .map(|b| format!("{p}:{}", strategy_label(b.strategy)))
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                let ep_label = match &ep.host {
                    Some(h) if h != name => format!("{name} (host={h})"),
                    _ => name.clone(),
                };
                [ep_label, state.to_string(), transport, ssh, pkgs]
            })
            .collect();

        let mut widths = [0usize; 5];
        for i in 0..5 {
            widths[i] = headers[i].len();
        }
        for row in &rows {
            for i in 0..5 {
                widths[i] = widths[i].max(row[i].len());
            }
        }

        write_indented_table_row(&mut out, "  ", &headers, &widths);
        for row in &rows {
            let cols: [&str; 5] = [&row[0], &row[1], &row[2], &row[3], &row[4]];
            write_indented_table_row(&mut out, "  ", &cols, &widths);
        }
    }

    out
}

fn resolved_ssh_display(
    name: &str,
    ep: &EndpointConfig,
    bus_ssh_map: &BTreeMap<String, String>,
) -> String {
    if ep.transport == Transport::Local {
        return "-".to_string();
    }
    let dest = resolve_ssh_dest(name, ep, bus_ssh_map);
    if ep.ssh.as_deref().is_some_and(|s| !s.trim().is_empty()) {
        dest
    } else {
        let host = ep.host.as_deref().unwrap_or(name);
        if bus_ssh_map
            .get(host)
            .or_else(|| bus_ssh_map.get(name))
            .is_some_and(|s| !s.trim().is_empty())
        {
            format!("{dest} (bus/ssh.json)")
        } else {
            format!("{dest} (default)")
        }
    }
}

fn write_table_row<const N: usize>(out: &mut String, cols: &[&str; N], widths: &[usize; N]) {
    write_indented_table_row(out, "", cols, widths);
}

fn write_indented_table_row<const N: usize>(
    out: &mut String,
    indent: &str,
    cols: &[&str; N],
    widths: &[usize; N],
) {
    out.push_str(indent);
    for i in 0..N {
        if i + 1 == N {
            out.push_str(cols[i]);
        } else {
            let _ = write!(out, "{:<width$}  ", cols[i], width = widths[i]);
        }
    }
    out.push('\n');
}

fn write_preflights(out: &mut String, indent: &str, preflights: &[PreflightResult]) {
    for pf in preflights {
        let status = if pf.passed { "PASS" } else { "FAIL" };
        let _ = writeln!(out, "{indent}preflight {status} {}: {}", pf.name, pf.detail);
    }
}

fn strategy_label(s: Strategy) -> &'static str {
    match s {
        Strategy::Push => "push",
        Strategy::RemoteBuild => "remote-build",
        Strategy::Command => "command",
    }
}

fn drift_label(d: DriftState) -> &'static str {
    match d {
        DriftState::UpToDate => "up-to-date",
        DriftState::Outdated => "outdated",
        DriftState::Unbuilt => "unbuilt",
        DriftState::PreflightFailed => "preflight-failed",
        DriftState::Unreachable => "unreachable",
        DriftState::Unknown => "unknown",
    }
}

fn action_label(a: ActionKind) -> &'static str {
    match a {
        ActionKind::Apply => "apply",
        ActionKind::SkipUpToDate => "skip (up-to-date)",
        ActionKind::SkipUnreachable => "skip (unreachable)",
        ActionKind::BlockedPreflight => "blocked (preflight)",
    }
}

fn outcome_label(o: DeployOutcome) -> &'static str {
    match o {
        DeployOutcome::DryRun => "dry-run",
        DeployOutcome::Deployed => "deployed",
        DeployOutcome::UpToDate => "up-to-date",
        DeployOutcome::Unreachable => "unreachable",
        DeployOutcome::PreflightFailed => "preflight-failed",
        DeployOutcome::Failed => "failed",
    }
}

fn format_duration_ms(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms}ms")
    } else {
        format!("{}.{:02}s", ms / 1000, (ms % 1000) / 10)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::{
        BuildReport, DeployEntryReport, PackageStatus, PlannedBuild, PlannedDeploy,
    };

    #[test]
    fn format_status_handles_empty_report() {
        let text = format_status(&StatusReport::default());
        assert_eq!(text, "No matching endpoints or packages.\n");
    }

    #[test]
    fn format_status_renders_all_states_and_failed_preflights() {
        let report = StatusReport {
            entries: vec![
                PackageStatus {
                    endpoint: "hub".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    reachable: true,
                    drift: DriftState::UpToDate,
                    desired_rev: Some("abc1234".to_string()),
                    installed_version: Some("agent 0.2.0 abc1234".to_string()),
                    preflights: vec![PreflightResult {
                        name: "agy-version".to_string(),
                        passed: true,
                        detail: "1.6.0 >= 1.6.0".to_string(),
                    }],
                    detail: None,
                },
                PackageStatus {
                    endpoint: "laptop".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::RemoteBuild,
                    reachable: true,
                    drift: DriftState::PreflightFailed,
                    desired_rev: Some("abc1234".to_string()),
                    installed_version: Some("agent 0.2.0 old1111".to_string()),
                    preflights: vec![PreflightResult {
                        name: "agy-version".to_string(),
                        passed: false,
                        detail: "1.5.0 < 1.6.0".to_string(),
                    }],
                    detail: Some("preflight blocked".to_string()),
                },
                PackageStatus {
                    endpoint: "phone".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    reachable: false,
                    drift: DriftState::Unreachable,
                    desired_rev: Some("abc1234".to_string()),
                    installed_version: None,
                    preflights: vec![],
                    detail: Some("ssh connect failed".to_string()),
                },
                PackageStatus {
                    endpoint: "tablet".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    reachable: true,
                    drift: DriftState::Outdated,
                    desired_rev: Some("abc1234".to_string()),
                    installed_version: Some("agent 0.2.0 0000000".to_string()),
                    preflights: vec![],
                    detail: Some("sha256 differs".to_string()),
                },
            ],
        };

        let text = format_status(&report);
        assert!(!text.contains('\x1b'), "output must be ANSI-free");
        assert!(text.contains("ENDPOINT"));
        assert!(text.contains("PACKAGE"));
        assert!(text.contains("STRATEGY"));
        assert!(text.contains("STATE"));
        assert!(text.contains("VERSION"));
        assert!(text.contains("DETAIL"));
        assert!(text.contains("up-to-date"));
        assert!(text.contains("preflight-failed"));
        assert!(text.contains("unreachable"));
        assert!(text.contains("outdated"));
        assert!(text.contains("preflight FAIL agy-version: 1.5.0 < 1.6.0"));
        // Passing preflight on up-to-date row should not add noise.
        assert!(!text.contains("preflight PASS agy-version"));
    }

    #[test]
    fn format_plan_handles_empty_and_populated_plans() {
        assert_eq!(
            format_plan(&DeployPlan::default()),
            "Nothing to plan (no matching endpoints or packages).\n"
        );

        let plan = DeployPlan {
            builds: vec![
                PlannedBuild {
                    package: "rmuxai".to_string(),
                    target: "linux-x86_64".to_string(),
                    cmd: "make build".to_string(),
                    cwd: Some("~/dev/rmuxai".to_string()),
                    skipped: false,
                },
                PlannedBuild {
                    package: "rmuxai".to_string(),
                    target: "linux-arm64".to_string(),
                    cmd: "make arm64".to_string(),
                    cwd: None,
                    skipped: true,
                },
            ],
            items: vec![
                PlannedDeploy {
                    endpoint: "hub".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    action: ActionKind::Apply,
                    desired_rev: Some("abc1234".to_string()),
                    preflights: vec![PreflightResult {
                        name: "agy-version".to_string(),
                        passed: true,
                        detail: "1.6.0 >= 1.6.0".to_string(),
                    }],
                    steps: vec![
                        "push agent -> ~/.local/bin/agent".to_string(),
                        "restart: ~/.local/bin/agent bus restart".to_string(),
                    ],
                    reason: None,
                },
                PlannedDeploy {
                    endpoint: "laptop".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::RemoteBuild,
                    action: ActionKind::BlockedPreflight,
                    desired_rev: None,
                    preflights: vec![PreflightResult {
                        name: "agy-version".to_string(),
                        passed: false,
                        detail: "1.5.0 < 1.6.0".to_string(),
                    }],
                    steps: vec![],
                    reason: Some("preflight agy-version failed".to_string()),
                },
                PlannedDeploy {
                    endpoint: "phone".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    action: ActionKind::SkipUnreachable,
                    desired_rev: None,
                    preflights: vec![],
                    steps: vec![],
                    reason: Some("host unreachable".to_string()),
                },
                PlannedDeploy {
                    endpoint: "tablet".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    action: ActionKind::SkipUpToDate,
                    desired_rev: None,
                    preflights: vec![],
                    steps: vec![],
                    reason: Some("all outputs match sha256".to_string()),
                },
            ],
        };

        let text = format_plan(&plan);
        assert!(text.contains("Builds:\n"));
        assert!(text.contains("rmuxai [linux-x86_64] (run)  make build (in ~/dev/rmuxai)"));
        assert!(text.contains("rmuxai [linux-arm64] (skip)  make arm64"));
        assert!(text.contains("hub/rmuxai [push] -> apply (rev abc1234)"));
        assert!(text.contains("push agent -> ~/.local/bin/agent"));
        assert!(text.contains("laptop/rmuxai [remote-build] -> blocked (preflight)"));
        assert!(text.contains("phone/rmuxai [push] -> skip (unreachable)"));
        assert!(text.contains("tablet/rmuxai [push] -> skip (up-to-date)"));
    }

    #[test]
    fn format_deploy_covers_dry_run_and_apply_outcomes() {
        let dry_report = DeployReport {
            apply: false,
            builds: vec![
                BuildReport {
                    package: "rmuxai".to_string(),
                    target: "linux-x86_64".to_string(),
                    cmd: "make build".to_string(),
                    skipped: true,
                    succeeded: true,
                    error: None,
                    duration_ms: 0,
                },
                BuildReport {
                    package: "tool".to_string(),
                    target: "linux-x86_64".to_string(),
                    cmd: "cargo build".to_string(),
                    skipped: false,
                    succeeded: true,
                    error: None,
                    duration_ms: 0,
                },
            ],
            entries: vec![
                DeployEntryReport {
                    endpoint: "hub".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    outcome: DeployOutcome::DryRun,
                    desired_rev: Some("abc1234".to_string()),
                    version_after: None,
                    preflights: vec![],
                    actions_taken: vec!["would push agent -> ~/.local/bin/agent".to_string()],
                    error: Some(
                        "local build outputs match remote, but installed version lacks abc1234; rebuild & push"
                            .to_string(),
                    ),
                    duration_ms: 42,
                },
                DeployEntryReport {
                    endpoint: "phone".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    outcome: DeployOutcome::Unreachable,
                    desired_rev: None,
                    version_after: None,
                    preflights: vec![],
                    actions_taken: vec![],
                    error: Some("ssh timed out".to_string()),
                    duration_ms: 1500,
                },
            ],
        };

        let dry_text = format_deploy(&dry_report);
        assert!(dry_text.contains("[DRY RUN]"));
        assert!(dry_text.contains("SKIP rmuxai [linux-x86_64] (skipped)"));
        assert!(dry_text.contains("PLAN tool [linux-x86_64] (planned)  cargo build"));
        assert!(!dry_text.contains("OK   tool"));
        assert!(dry_text.contains("hub/rmuxai [push]  dry-run (42ms) rev=abc1234"));
        assert!(dry_text.contains(
            "    note: local build outputs match remote, but installed version lacks abc1234; rebuild & push"
        ));
        assert!(!dry_text.contains("    error: local build outputs match remote"));
        assert!(dry_text.contains("phone/rmuxai [push]  unreachable (1.50s)"));
        assert!(dry_text.contains("    error: ssh timed out"));
        assert!(dry_text.contains(
            "Summary: 1 dry-run, 0 up-to-date, 1 unreachable, 0 preflight-failed, 0 failed"
        ));

        let apply_report = DeployReport {
            apply: true,
            builds: vec![
                BuildReport {
                    package: "rmuxai".to_string(),
                    target: "linux-x86_64".to_string(),
                    cmd: "make build".to_string(),
                    skipped: false,
                    succeeded: true,
                    error: None,
                    duration_ms: 2350,
                },
                BuildReport {
                    package: "rmuxai".to_string(),
                    target: "linux-arm64".to_string(),
                    cmd: "make arm64".to_string(),
                    skipped: false,
                    succeeded: false,
                    error: Some("zig not found".to_string()),
                    duration_ms: 120,
                },
            ],
            entries: vec![
                DeployEntryReport {
                    endpoint: "hub".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    outcome: DeployOutcome::Deployed,
                    desired_rev: Some("abc1234".to_string()),
                    version_after: Some("agent 0.2.0 abc1234".to_string()),
                    preflights: vec![PreflightResult {
                        name: "agy-version".to_string(),
                        passed: true,
                        detail: "1.6.0 >= 1.6.0".to_string(),
                    }],
                    actions_taken: vec!["installed agent".to_string()],
                    error: None,
                    duration_ms: 310,
                },
                DeployEntryReport {
                    endpoint: "phone".to_string(),
                    package: "rmuxai".to_string(),
                    strategy: Strategy::Push,
                    outcome: DeployOutcome::Failed,
                    desired_rev: None,
                    version_after: None,
                    preflights: vec![],
                    actions_taken: vec![],
                    error: Some("build failed".to_string()),
                    duration_ms: 0,
                },
            ],
        };

        let apply_text = format_deploy(&apply_report);
        assert!(!apply_text.contains("[DRY RUN]"));
        assert!(apply_text.contains("OK   rmuxai [linux-x86_64] (2.35s)"));
        assert!(apply_text.contains("FAIL rmuxai [linux-arm64] (120ms)"));
        assert!(apply_text.contains("error: zig not found"));
        assert!(apply_text.contains("version=agent 0.2.0 abc1234"));
        assert!(apply_text.contains(
            "Summary: 1 deployed, 0 up-to-date, 0 unreachable, 0 preflight-failed, 1 failed, 1 build-failed"
        ));
    }

    #[test]
    fn format_validation_lists_topo_order_and_resolved_ssh() {
        let cfg: DeployConfig = toml::from_str(
            r#"
            [packages.rmuxai]
            repo = "~/dev/rmuxai"
            depends_on = ["agy"]

            [packages.rmuxai.builds.linux-x86_64]
            cmd = "make build"
            outputs = [{ src = "bin/agent", dst = "agent" }]

            [packages.agy]

            [endpoints.hub]
            transport = "local"
            target = "linux-x86_64"
            bin_dir = "~/.local/bin"

            [endpoints.hub.packages.rmuxai]
            strategy = "push"

            [endpoints.phone]
            transport = "ssh"
            target = "linux-x86_64"
            bin_dir = "~/.local/bin"

            [endpoints.phone.packages.rmuxai]
            strategy = "push"

            [endpoints.laptop]
            transport = "g3d-aqua"
            g3d_ns = "agents"
            enabled = false

            [endpoints.laptop.packages.agy]
            strategy = "command"
            cmd = "agy update"
            "#,
        )
        .unwrap();

        let bus_map = BTreeMap::from([("phone".to_string(), "phone-alias".to_string())]);
        let text = format_validation(Path::new("/tmp/endpoints.toml"), &cfg, &bus_map);

        assert!(text.contains("Config: /tmp/endpoints.toml (valid)"));
        let agy_pos = text.find("1. agy").expect("agy first in topo order");
        let rmux_pos = text.find("2. rmuxai").expect("rmuxai second in topo order");
        assert!(agy_pos < rmux_pos);
        assert!(text.contains("phone-alias (bus/ssh.json)"));
        assert!(text.contains("g3d-aqua (ns=agents)"));
        assert!(text.contains("disabled"));
        assert!(text.contains("rmuxai:push"));
    }
}
