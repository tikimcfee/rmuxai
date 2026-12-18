//! Core deployment engine (`status`, `plan`, `deploy`).
//!
//! All three share one selection pass ([`Selection`]): validate the filter,
//! pick endpoints and packages, resolve each package's desired revision, and
//! probe each selected endpoint's reachability once. `status` and `plan` (and
//! `deploy` without `apply`) only read; `deploy` with `apply` builds each
//! needed `(package, target)` once, then deploys package by package in
//! `depends_on` order, re-running preflights right before each package so an
//! earlier package in the same run can satisfy them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, bail};

use crate::config::{
    self, DeployConfig, EndpointConfig, EndpointPackage, PackageConfig, PreflightCheck, RunOn,
    Strategy, TemplateVars, Transport,
};
use crate::runner::{
    ActionKind, BuildReport, CmdOutput, DeployEntryReport, DeployOptions, DeployOutcome,
    DeployPlan, DeployReport, DriftState, ExecMode, FileTransfer, Filter, PackageStatus,
    PlannedBuild, PlannedDeploy, PreflightResult, Runner, StatusReport, TargetHost, sha256_file,
};

/// A package's desired revision, resolved once per call.
#[derive(Debug, Clone)]
struct RevInfo {
    full: String,
    short: String,
    /// The checked-out `HEAD` when `--rev` named a different revision.
    head: Option<String>,
}

#[derive(Debug, Clone)]
struct Reach {
    ok: bool,
    detail: Option<String>,
}

/// One selected `(endpoint, package)` binding.
struct Pair<'a> {
    ep_name: &'a str,
    ep: &'a EndpointConfig,
    pkg_name: &'a str,
    pkg: &'a PackageConfig,
    binding: &'a EndpointPackage,
}

/// The shared selection pass for `status`, `plan`, and `deploy`.
struct Selection<'a> {
    cfg: &'a DeployConfig,
    /// Selected endpoint names, sorted.
    endpoints: Vec<&'a str>,
    /// Selected package names, in `depends_on` order.
    packages: Vec<&'a str>,
    /// Packages actually referenced by at least one selected endpoint.
    in_play_packages: Vec<&'a str>,
    targets: BTreeMap<&'a str, TargetHost>,
    revs: BTreeMap<&'a str, RevInfo>,
    rev_errors: BTreeMap<&'a str, String>,
    reach: BTreeMap<&'a str, Reach>,
}

impl<'a> Selection<'a> {
    fn new(
        cfg: &'a DeployConfig,
        runner: &dyn Runner,
        filter: &Filter,
        allow_rev_errors: bool,
    ) -> Result<Self> {
        config::validate_filter_names(cfg, &filter.endpoints, &filter.packages)?;

        let endpoints: Vec<&str> = cfg
            .endpoints
            .iter()
            .filter(|(name, ep)| {
                if filter.endpoints.is_empty() {
                    ep.enabled
                } else {
                    filter.endpoints.contains(name)
                }
            })
            .map(|(name, _)| name.as_str())
            .collect();

        let order = config::topo_sort_packages(cfg)?;
        let packages: Vec<&str> = order
            .iter()
            .filter(|p| filter.packages.is_empty() || filter.packages.contains(p))
            .map(|p| {
                cfg.packages
                    .get_key_value(p.as_str())
                    .expect("topo order names configured packages")
                    .0
                    .as_str()
            })
            .collect();

        let bus_ssh_map = config::load_bus_ssh_map(cfg)?;
        let timeout = cfg.defaults.ssh_connect_timeout_secs;
        let mut targets = BTreeMap::new();
        for &name in &endpoints {
            let ep = &cfg.endpoints[name];
            let dest = if ep.transport == Transport::Local {
                name.to_string()
            } else {
                config::resolve_ssh_dest_checked(name, ep, &bus_ssh_map)?
            };
            targets.insert(name, TargetHost::from_config(name, ep, dest, timeout));
        }

        let mut sel = Selection {
            cfg,
            endpoints,
            packages,
            in_play_packages: Vec::new(),
            targets,
            revs: BTreeMap::new(),
            rev_errors: BTreeMap::new(),
            reach: BTreeMap::new(),
        };

        let pairs = sel.pairs_by_endpoint();
        let used_pkgs: BTreeSet<&str> = pairs.iter().map(|p| p.pkg_name).collect();
        sel.in_play_packages = sel
            .packages
            .iter()
            .copied()
            .filter(|p| used_pkgs.contains(p))
            .collect();

        if let Some(r) = &filter.rev {
            config::validate_git_rev(r)?;
        }
        for &name in &sel.in_play_packages {
            match resolve_rev(runner, &cfg.packages[name], filter.rev.as_deref())
                .with_context(|| format!("resolving revision of package {name:?}"))
            {
                Ok(Some(info)) => {
                    sel.revs.insert(name, info);
                }
                Ok(None) => {}
                Err(e) if allow_rev_errors => {
                    sel.rev_errors.insert(name, format!("{e:#}"));
                }
                Err(e) => return Err(e),
            }
        }

        // Probe each endpoint that has a selected package exactly once.
        let used_eps: BTreeSet<&str> = pairs.iter().map(|p| p.ep_name).collect();
        for name in used_eps {
            let reach = match runner.probe_reachable(&sel.targets[name]) {
                Ok(true) => Reach {
                    ok: true,
                    detail: None,
                },
                Ok(false) => Reach {
                    ok: false,
                    detail: Some(format!("{name} is unreachable")),
                },
                Err(e) => Reach {
                    ok: false,
                    detail: Some(format!("probing {name}: {e:#}")),
                },
            };
            sel.reach.insert(name, reach);
        }
        Ok(sel)
    }

    fn pair(&self, ep_name: &'a str, pkg_name: &'a str) -> Option<Pair<'a>> {
        let ep = &self.cfg.endpoints[ep_name];
        let binding = ep.packages.get(pkg_name)?;
        Some(Pair {
            ep_name,
            ep,
            pkg_name,
            pkg: &self.cfg.packages[pkg_name],
            binding,
        })
    }

    /// Selected pairs, endpoint-major (status and plan order).
    fn pairs_by_endpoint(&self) -> Vec<Pair<'a>> {
        let mut out = Vec::new();
        for &e in &self.endpoints {
            for &p in &self.packages {
                out.extend(self.pair(e, p));
            }
        }
        out
    }

    /// Selected pairs, package-major (deploy execution order).
    fn pairs_by_package(&self) -> Vec<Pair<'a>> {
        let mut out = Vec::new();
        for &p in &self.packages {
            for &e in &self.endpoints {
                out.extend(self.pair(e, p));
            }
        }
        out
    }

    fn reach(&self, ep_name: &str) -> &Reach {
        &self.reach[ep_name]
    }

    fn rev(&self, pkg_name: &str) -> Option<&RevInfo> {
        self.revs.get(pkg_name)
    }

    fn short_rev(&self, pkg_name: &str) -> Option<String> {
        self.rev(pkg_name).map(|r| r.short.clone())
    }

    fn rev_error(&self, pkg_name: &str) -> Option<&str> {
        self.rev_errors.get(pkg_name).map(String::as_str)
    }

    fn build_rev_mismatch(&self, pkg_name: &str, skip_build: bool) -> Option<String> {
        if skip_build {
            return None;
        }
        let rev = self.rev(pkg_name)?;
        let head = rev.head.as_deref()?;
        Some(format!(
            "--rev {} is not the checked-out HEAD ({head}); check it out before building (or pass --skip-build)",
            rev.short
        ))
    }

    /// Unique `(package, target)` local builds needed by reachable `push`
    /// bindings, in package order then target name order.
    fn needed_builds(&self) -> Vec<(&'a str, String)> {
        let mut per_pkg: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
        for pair in self.pairs_by_package() {
            if pair.binding.strategy == Strategy::Push && self.reach(pair.ep_name).ok {
                per_pkg
                    .entry(pair.pkg_name)
                    .or_default()
                    .insert(push_target(&pair).to_string());
            }
        }
        let mut out = Vec::new();
        for &p in &self.packages {
            if let Some(targets) = per_pkg.remove(p) {
                out.extend(targets.into_iter().map(|t| (p, t)));
            }
        }
        out
    }
}

fn resolve_rev(
    runner: &dyn Runner,
    pkg: &PackageConfig,
    rev: Option<&str>,
) -> Result<Option<RevInfo>> {
    let Some(repo) = pkg.repo.as_deref() else {
        return Ok(rev.map(|r| RevInfo {
            full: r.to_string(),
            short: r.to_string(),
            head: None,
        }));
    };
    let repo = config::expand_tilde(repo);
    let cmd = match rev {
        Some(r) => format!(
            "git rev-parse --verify {r}^{{commit}} && git rev-parse --short {r}^{{commit}} && git rev-parse HEAD"
        ),
        None => "git rev-parse HEAD && git rev-parse --short HEAD".to_string(),
    };
    let out = runner.run_local(&cmd, Some(&repo))?;
    if !out.success() {
        bail!(
            "git rev-parse in {} failed: {}",
            repo.display(),
            failure_text(&out)
        );
    }
    let mut lines = out.stdout.lines().map(str::trim).filter(|l| !l.is_empty());
    let full = lines.next().unwrap_or_default().to_string();
    let short = lines.next().unwrap_or_default().to_string();
    let head = lines.next().map(str::to_string);
    config::validate_git_rev(&full)
        .and_then(|()| config::validate_git_rev(&short))
        .with_context(|| format!("unexpected git rev-parse output {:?}", out.stdout))?;
    let head = head.filter(|h| *h != full);
    Ok(Some(RevInfo { full, short, head }))
}

fn push_target<'b>(pair: &Pair<'b>) -> &'b str {
    pair.binding
        .target
        .as_deref()
        .or(pair.ep.target.as_deref())
        .expect("validated: push binding has a target")
}

fn bin_dir<'b>(pair: &Pair<'b>) -> &'b str {
    pair.binding
        .bin_dir
        .as_deref()
        .or(pair.ep.bin_dir.as_deref())
        .unwrap_or("")
}

fn repo_dir(pkg: &PackageConfig) -> Option<PathBuf> {
    pkg.repo.as_deref().map(config::expand_tilde)
}

/// One push output resolved to a local file.
struct LocalOutput {
    src: PathBuf,
    dst: String,
    mode: String,
}

fn local_outputs(pkg: &PackageConfig, target: &str) -> Vec<LocalOutput> {
    let repo = repo_dir(pkg);
    pkg.builds[target]
        .outputs
        .iter()
        .map(|o| {
            let src = config::expand_tilde(&o.src);
            let src = match (&repo, src.is_absolute()) {
                (Some(r), false) => r.join(src),
                _ => src,
            };
            LocalOutput {
                src,
                dst: o.dst.clone(),
                mode: o.mode.clone(),
            }
        })
        .collect()
}

/// Local hashes of a `(package, target)`'s outputs; `Ok(None)` if any is not
/// built yet.
fn hash_outputs(outputs: &[LocalOutput]) -> Result<Option<Vec<String>>> {
    let mut hashes = Vec::with_capacity(outputs.len());
    for o in outputs {
        if !o.src.is_file() {
            return Ok(None);
        }
        hashes.push(sha256_file(&o.src)?);
    }
    Ok(Some(hashes))
}

/// Indices of outputs whose remote hash differs from the local one.
fn differing_outputs(
    runner: &dyn Runner,
    target: &TargetHost,
    bin_dir: &str,
    outputs: &[LocalOutput],
    hashes: &[String],
) -> Result<Vec<usize>> {
    let mut diff = Vec::new();
    for (i, (o, h)) in outputs.iter().zip(hashes).enumerate() {
        let remote = runner.read_file_sha256(target, bin_dir, &o.dst)?;
        if remote.as_deref() != Some(h.as_str()) {
            diff.push(i);
        }
    }
    Ok(diff)
}

fn direct_mode(target: &TargetHost) -> ExecMode {
    match target.transport {
        Transport::Local => ExecMode::Local,
        Transport::Ssh | Transport::G3dAqua => ExecMode::Ssh,
    }
}

fn first_line(s: &str) -> Option<String> {
    s.lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .map(str::to_string)
}

/// Short failure description: the last stderr lines, else stdout's.
fn failure_text(out: &CmdOutput) -> String {
    let text = if out.stderr.trim().is_empty() {
        out.stdout.trim()
    } else {
        out.stderr.trim()
    };
    let lines: Vec<&str> = text.lines().collect();
    let tail = lines[lines.len().saturating_sub(5)..].join("\n");
    if tail.is_empty() {
        format!("exit {}", out.exit_code)
    } else {
        format!("exit {}: {tail}", out.exit_code)
    }
}

fn run_preflights(
    runner: &dyn Runner,
    target: &TargetHost,
    checks: &[PreflightCheck],
) -> Vec<PreflightResult> {
    let mode = direct_mode(target);
    checks
        .iter()
        .map(|pf| {
            let (passed, detail) = match runner.run_on_target(target, &mode, &pf.cmd, None) {
                Err(e) => (false, format!("{e:#}")),
                Ok(out) => evaluate_preflight(pf, &out),
            };
            PreflightResult {
                name: pf.name.clone(),
                passed,
                detail,
            }
        })
        .collect()
}

fn evaluate_preflight(pf: &PreflightCheck, out: &CmdOutput) -> (bool, String) {
    if !out.success() {
        return (false, failure_text(out));
    }
    let shown = first_line(&out.stdout).unwrap_or_default();
    if let Some(min) = &pf.min_version {
        let Ok(want) = config::parse_semver(min) else {
            return (false, format!("invalid min_version {min:?}"));
        };
        match config::extract_semver(&out.stdout) {
            None => {
                return (
                    false,
                    format!("no version in output {shown:?}; need >= {min}"),
                );
            }
            Some(got) if got < want => {
                return (
                    false,
                    format!("{}.{}.{} < required {min}", got.0, got.1, got.2),
                );
            }
            Some(_) => {}
        }
    }
    if let Some(expected) = &pf.expect_contains
        && !out.stdout.contains(expected.as_str())
    {
        return (false, format!("output lacks {expected:?}"));
    }
    (true, shown)
}

fn failed_preflight(results: &[PreflightResult]) -> Option<&PreflightResult> {
    results.iter().find(|r| !r.passed)
}

fn installed_version(
    runner: &dyn Runner,
    target: &TargetHost,
    pkg: &PackageConfig,
) -> Option<String> {
    let cmd = pkg.version_cmd.as_deref()?;
    let out = runner
        .run_on_target(target, &direct_mode(target), cmd, None)
        .ok()?;
    if out.success() {
        first_line(&out.stdout)
    } else {
        None
    }
}

fn render_cmd(sel: &Selection<'_>, pair: &Pair<'_>) -> Result<String> {
    let template = pair
        .binding
        .cmd
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("{} on {} has no cmd", pair.pkg_name, pair.ep_name))?;
    let target = &sel.targets[pair.ep_name];
    let rev = sel.rev(pair.pkg_name);
    let ssh = if target.transport == Transport::Local {
        ""
    } else {
        target.ssh_dest.as_str()
    };
    config::render_command_template(
        template,
        &TemplateVars {
            rev: rev.map(|r| r.full.as_str()),
            short_rev: rev.map(|r| r.short.as_str()),
            endpoint: pair.ep_name,
            host: &target.host,
            ssh,
            bin_dir: bin_dir(pair),
        },
    )
}

fn transport_label(t: Transport) -> &'static str {
    match t {
        Transport::Local => "local",
        Transport::Ssh => "ssh",
        Transport::G3dAqua => "g3d-aqua",
    }
}

/// Human-readable steps an `Apply` would take (push lines are supplied).
fn planned_steps(
    sel: &Selection<'_>,
    pair: &Pair<'_>,
    push_lines: Vec<String>,
    no_restart: bool,
) -> Vec<String> {
    let target = &sel.targets[pair.ep_name];
    let mut steps = push_lines;
    let rendered = || match render_cmd(sel, pair) {
        Ok(c) => c,
        Err(e) => format!(
            "{} (cannot render: {e:#})",
            pair.binding.cmd.as_deref().unwrap_or("")
        ),
    };
    match pair.binding.strategy {
        Strategy::Push => {}
        Strategy::RemoteBuild => steps.push(format!(
            "remote-build ({}): {}",
            transport_label(target.transport),
            rendered()
        )),
        Strategy::Command => {
            let on = match pair.binding.run_on {
                RunOn::Controller => "controller",
                RunOn::Endpoint => "endpoint",
            };
            steps.push(format!("command ({on}): {}", rendered()));
        }
    }
    let post = &pair.binding.post_install;
    if let Some(c) = &post.verify_cmd {
        steps.push(format!("verify: {c}"));
    }
    if let Some(c) = &post.restart_cmd {
        if no_restart {
            steps.push(format!("restart skipped (--no-restart): {c}"));
        } else {
            steps.push(format!("restart: {c}"));
        }
    }
    if let Some(c) = &post.health_cmd {
        steps.push(format!("health: {c}"));
    }
    if post.install_check {
        steps.push(format!("install-check --host {}", target.host));
    }
    steps
}

fn push_line(o: &LocalOutput, bin_dir: &str) -> String {
    format!(
        "push {} -> {}/{}",
        o.src.display(),
        bin_dir.trim_end_matches('/'),
        o.dst
    )
}

/// Packages `pkg_name` depends on, directly or transitively.
fn dependency_closure<'c>(cfg: &'c DeployConfig, pkg_name: &str) -> BTreeSet<&'c str> {
    let mut out = BTreeSet::new();
    let mut stack: Vec<&str> = cfg.packages[pkg_name]
        .depends_on
        .iter()
        .map(String::as_str)
        .collect();
    while let Some(dep) = stack.pop() {
        if let Some((name, pkg)) = cfg.packages.get_key_value(dep)
            && out.insert(name.as_str())
        {
            stack.extend(pkg.depends_on.iter().map(String::as_str));
        }
    }
    out
}

/// Probes configured endpoints and packages without mutating anything.
pub fn status(cfg: &DeployConfig, runner: &dyn Runner, filter: &Filter) -> Result<StatusReport> {
    let sel = Selection::new(cfg, runner, filter, true)?;
    let mut entries = Vec::new();
    for pair in sel.pairs_by_endpoint() {
        let desired_rev = sel.short_rev(pair.pkg_name);
        let reach = sel.reach(pair.ep_name);
        let mut entry = PackageStatus {
            endpoint: pair.ep_name.to_string(),
            package: pair.pkg_name.to_string(),
            strategy: pair.binding.strategy,
            reachable: reach.ok,
            drift: DriftState::Unreachable,
            desired_rev,
            installed_version: None,
            preflights: Vec::new(),
            detail: reach.detail.clone(),
        };
        if !reach.ok {
            entries.push(entry);
            continue;
        }
        let target = &sel.targets[pair.ep_name];
        entry.preflights = run_preflights(runner, target, &pair.binding.preflight);
        entry.installed_version = installed_version(runner, target, pair.pkg);
        let (drift, detail) = if let Some(err) = sel.rev_error(pair.pkg_name) {
            (DriftState::Unknown, Some(err.to_string()))
        } else if let Some(f) = failed_preflight(&entry.preflights) {
            (
                DriftState::PreflightFailed,
                Some(format!("preflight {} failed: {}", f.name, f.detail)),
            )
        } else {
            match pair.binding.strategy {
                Strategy::Push => {
                    if is_post_install_pending(runner, target, &pair) {
                        (
                            DriftState::Outdated,
                            Some("post-install/restart pending from an earlier deploy".to_string()),
                        )
                    } else {
                        let (d, det) = push_drift(runner, target, &pair);
                        if d == DriftState::UpToDate
                            && let (Some(rev), Some(v)) =
                                (sel.rev(pair.pkg_name), &entry.installed_version)
                            && running_version_shows_other_rev(v, rev)
                        {
                            (
                                DriftState::Outdated,
                                Some(format!(
                                    "local build matches remote, but installed version lacks {}",
                                    rev.short
                                )),
                            )
                        } else {
                            (d, det)
                        }
                    }
                }
                Strategy::RemoteBuild | Strategy::Command => {
                    if is_post_install_pending(runner, target, &pair) {
                        (
                            DriftState::Outdated,
                            Some("post-install/restart pending from an earlier deploy".to_string()),
                        )
                    } else {
                        match (sel.rev(pair.pkg_name), &entry.installed_version) {
                            (Some(rev), Some(v)) if version_matches_rev(v, rev) => {
                                (DriftState::UpToDate, None)
                            }
                            (Some(rev), Some(_)) => (
                                DriftState::Outdated,
                                Some(format!("installed version lacks {}", rev.short)),
                            ),
                            _ => (DriftState::Unknown, None),
                        }
                    }
                }
            }
        };
        entry.drift = drift;
        entry.detail = detail;
        entries.push(entry);
    }
    Ok(StatusReport { entries })
}

fn push_drift(
    runner: &dyn Runner,
    target: &TargetHost,
    pair: &Pair<'_>,
) -> (DriftState, Option<String>) {
    let outputs = local_outputs(pair.pkg, push_target(pair));
    let hashes = match hash_outputs(&outputs) {
        Ok(Some(h)) => h,
        Ok(None) => {
            return (
                DriftState::Unbuilt,
                Some("local build outputs missing".to_string()),
            );
        }
        Err(e) => return (DriftState::Unknown, Some(format!("{e:#}"))),
    };
    match differing_outputs(runner, target, bin_dir(pair), &outputs, &hashes) {
        Ok(d) if d.is_empty() => (DriftState::UpToDate, None),
        Ok(d) => (
            DriftState::Outdated,
            Some(format!(
                "{} differ",
                d.iter()
                    .map(|&i| outputs[i].dst.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )),
        ),
        Err(e) => (DriftState::Unknown, Some(format!("{e:#}"))),
    }
}

/// Computes a dry-run deployment plan without mutating anything.
pub fn plan(cfg: &DeployConfig, runner: &dyn Runner, filter: &Filter) -> Result<DeployPlan> {
    plan_with_skip_build(cfg, runner, filter, false)
}

/// Computes a dry-run deployment plan honoring `--skip-build`.
pub fn plan_with_skip_build(
    cfg: &DeployConfig,
    runner: &dyn Runner,
    filter: &Filter,
    skip_build: bool,
) -> Result<DeployPlan> {
    let sel = Selection::new(cfg, runner, filter, false)?;
    Ok(plan_with(&sel, runner, false, skip_build, false))
}

fn plan_with(
    sel: &Selection<'_>,
    runner: &dyn Runner,
    no_restart: bool,
    skip_build: bool,
    force: bool,
) -> DeployPlan {
    let builds = sel
        .needed_builds()
        .into_iter()
        .map(|(pkg, target)| PlannedBuild {
            package: pkg.to_string(),
            cmd: sel.cfg.packages[pkg].builds[&target].cmd.clone(),
            cwd: sel.cfg.packages[pkg].repo.clone(),
            target,
            skipped: skip_build,
        })
        .collect();

    let mut items: Vec<PlannedDeploy> = Vec::new();
    for pair in sel.pairs_by_endpoint() {
        let reach = sel.reach(pair.ep_name);
        let mut item = PlannedDeploy {
            endpoint: pair.ep_name.to_string(),
            package: pair.pkg_name.to_string(),
            strategy: pair.binding.strategy,
            action: ActionKind::SkipUnreachable,
            desired_rev: sel.short_rev(pair.pkg_name),
            preflights: Vec::new(),
            steps: Vec::new(),
            reason: reach.detail.clone(),
        };
        if !reach.ok {
            items.push(item);
            continue;
        }
        let target = &sel.targets[pair.ep_name];
        item.preflights = run_preflights(runner, target, &pair.binding.preflight);
        if let Some(f) = failed_preflight(&item.preflights) {
            // A dependency applied to this endpoint earlier in the same run
            // may satisfy the preflight: deploy re-checks it right before.
            let deps = dependency_closure(sel.cfg, pair.pkg_name);
            let dep_applies = items.iter().any(|i| {
                i.endpoint == pair.ep_name
                    && i.action == ActionKind::Apply
                    && deps.contains(i.package.as_str())
            });
            let why = format!("preflight {} failed: {}", f.name, f.detail);
            if !dep_applies {
                item.action = ActionKind::BlockedPreflight;
                item.reason = Some(why);
                items.push(item);
                continue;
            }
            item.reason = Some(format!("{why} (re-checked after its dependencies deploy)"));
        }

        let mut push_lines = Vec::new();
        let pending_post = is_post_install_pending(runner, target, &pair);
        match pair.binding.strategy {
            Strategy::Push => {
                if let Some(mismatch) = sel.build_rev_mismatch(pair.pkg_name, skip_build) {
                    item.reason.get_or_insert(mismatch);
                }
                let outputs = local_outputs(pair.pkg, push_target(&pair));
                let bin = bin_dir(&pair);
                match hash_outputs(&outputs) {
                    Ok(Some(hashes)) => {
                        match differing_outputs(runner, target, bin, &outputs, &hashes) {
                            Ok(d) if d.is_empty() && !force => {
                                let can_restart =
                                    pair.binding.post_install.restart_cmd.is_some() && !no_restart;
                                let version_lacks_rev = sel.rev(pair.pkg_name).and_then(|rev| {
                                    installed_version(runner, target, pair.pkg)
                                        .filter(|v| running_version_shows_other_rev(v, rev))
                                        .map(|_| rev)
                                });
                                if pending_post {
                                    item.reason.get_or_insert_with(|| {
                                        "post-install/restart pending from an earlier deploy"
                                            .to_string()
                                    });
                                } else if let Some(rev) = version_lacks_rev {
                                    if !skip_build {
                                        push_lines =
                                            outputs.iter().map(|o| push_line(o, bin)).collect();
                                        item.reason.get_or_insert_with(|| {
                                            format!(
                                                "local build outputs match remote, but installed version lacks {}; rebuild & push",
                                                rev.short
                                            )
                                        });
                                    } else if can_restart {
                                        item.reason.get_or_insert_with(|| {
                                            "files match, but installed version lacks desired rev (post-install/restart needed)"
                                                .to_string()
                                        });
                                    } else if item.reason.is_none() {
                                        item.action = ActionKind::SkipUpToDate;
                                        items.push(item);
                                        continue;
                                    }
                                } else if item.reason.is_none() {
                                    item.action = ActionKind::SkipUpToDate;
                                    items.push(item);
                                    continue;
                                }
                            }
                            Ok(d) => {
                                push_lines =
                                    d.iter().map(|&i| push_line(&outputs[i], bin)).collect();
                            }
                            Err(e) => {
                                item.reason
                                    .get_or_insert(format!("cannot compare remote: {e:#}"));
                                push_lines = outputs.iter().map(|o| push_line(o, bin)).collect();
                            }
                        }
                    }
                    Ok(None) | Err(_) => {
                        push_lines = outputs.iter().map(|o| push_line(o, bin)).collect();
                    }
                }
            }
            Strategy::RemoteBuild | Strategy::Command => {
                if !force
                    && !pending_post
                    && let Some(rev) = sel.rev(pair.pkg_name)
                    && installed_version(runner, target, pair.pkg)
                        .is_some_and(|v| version_matches_rev(&v, rev))
                {
                    item.action = ActionKind::SkipUpToDate;
                    items.push(item);
                    continue;
                }
                if pending_post {
                    item.reason.get_or_insert_with(|| {
                        "post-install/restart pending from an earlier deploy".to_string()
                    });
                }
            }
        }
        item.action = ActionKind::Apply;
        item.steps = planned_steps(sel, &pair, push_lines, no_restart);
        items.push(item);
    }
    DeployPlan { builds, items }
}

/// Executes a deployment (or dry-run when `!opts.apply`).
pub fn deploy(
    cfg: &DeployConfig,
    runner: &dyn Runner,
    opts: &DeployOptions,
) -> Result<DeployReport> {
    let sel = Selection::new(cfg, runner, &opts.filter, false)?;
    if !opts.apply {
        return Ok(dry_run(&sel, runner, opts));
    }

    // Refuse before any side effect when an in-play require_clean repo is dirty.
    for &name in &sel.in_play_packages {
        let pkg = &cfg.packages[name];
        if !pkg.require_clean {
            continue;
        }
        let Some(repo) = repo_dir(pkg) else { continue };
        let out = runner.run_local("git status --porcelain", Some(&repo))?;
        if !out.success() {
            bail!(
                "git status in {} failed: {}",
                repo.display(),
                failure_text(&out)
            );
        }
        if !out.stdout.trim().is_empty() {
            bail!(
                "package {name:?} requires a clean repo, but {} has uncommitted changes",
                repo.display()
            );
        }
    }

    let mut report = DeployReport {
        apply: true,
        builds: Vec::new(),
        entries: Vec::new(),
    };
    let mut aborted: Option<String> = None;

    // Local builds, once per (package, target).
    let mut built: BTreeMap<(String, String), Result<Vec<String>, String>> = BTreeMap::new();
    for (pkg_name, target) in sel.needed_builds() {
        let pkg = &cfg.packages[pkg_name];
        let cmd = pkg.builds[&target].cmd.clone();
        let started = Instant::now();
        let outputs = local_outputs(pkg, &target);
        let result: Result<Vec<String>, String> = if aborted.is_some() {
            Err("not built: stopped after an earlier failure".to_string())
        } else {
            build_one(&sel, runner, pkg_name, pkg, &cmd, &outputs, opts.skip_build)
        };
        report.builds.push(BuildReport {
            package: pkg_name.to_string(),
            target: target.clone(),
            cmd,
            skipped: opts.skip_build,
            succeeded: result.is_ok(),
            error: result.as_ref().err().cloned(),
            duration_ms: elapsed_ms(started),
        });
        if let Err(e) = &result
            && !opts.continue_on_error
            && aborted.is_none()
        {
            aborted = Some(format!("build of {pkg_name} ({target}) failed: {e}"));
        }
        built.insert((pkg_name.to_string(), target), result);
    }

    for pair in sel.pairs_by_package() {
        let started = Instant::now();
        let mut entry = DeployEntryReport {
            endpoint: pair.ep_name.to_string(),
            package: pair.pkg_name.to_string(),
            strategy: pair.binding.strategy,
            outcome: DeployOutcome::Failed,
            desired_rev: sel.short_rev(pair.pkg_name),
            version_after: None,
            preflights: Vec::new(),
            actions_taken: Vec::new(),
            error: None,
            duration_ms: 0,
        };
        let reach = sel.reach(pair.ep_name);
        if !reach.ok {
            entry.outcome = DeployOutcome::Unreachable;
            entry.error = reach.detail.clone();
        } else if let Some(why) = &aborted {
            entry.error = Some(format!(
                "not attempted: {why} (pass --continue-on-error to keep going)"
            ));
        } else {
            let target = &sel.targets[pair.ep_name];
            entry.preflights = run_preflights(runner, target, &pair.binding.preflight);
            if let Some(f) = failed_preflight(&entry.preflights) {
                entry.outcome = DeployOutcome::PreflightFailed;
                entry.error = Some(format!("preflight {} failed: {}", f.name, f.detail));
            } else {
                match apply_pair(&sel, runner, opts, &pair, &built, &mut entry) {
                    Ok(outcome) => entry.outcome = outcome,
                    Err(e) => {
                        entry.outcome = DeployOutcome::Failed;
                        entry.error = Some(format!("{e:#}"));
                    }
                }
            }
            if matches!(
                entry.outcome,
                DeployOutcome::Failed | DeployOutcome::PreflightFailed
            ) && !opts.continue_on_error
            {
                aborted = Some(format!("{} on {} failed", pair.pkg_name, pair.ep_name));
            }
        }
        entry.duration_ms = elapsed_ms(started);
        report.entries.push(entry);
    }
    Ok(report)
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Runs (or skips) one local build and hashes its outputs.
fn build_one(
    sel: &Selection<'_>,
    runner: &dyn Runner,
    pkg_name: &str,
    pkg: &PackageConfig,
    cmd: &str,
    outputs: &[LocalOutput],
    skip_build: bool,
) -> Result<Vec<String>, String> {
    if !skip_build {
        if let Some(err) = sel.build_rev_mismatch(pkg_name, false) {
            return Err(err);
        }
        let repo = repo_dir(pkg);
        let out = runner
            .run_local(cmd, repo.as_deref())
            .map_err(|e| format!("{e:#}"))?;
        if !out.success() {
            return Err(format!("build failed: {}", failure_text(&out)));
        }
    }
    match hash_outputs(outputs) {
        Ok(Some(h)) => Ok(h),
        Ok(None) => {
            let missing: Vec<String> = outputs
                .iter()
                .filter(|o| !o.src.is_file())
                .map(|o| o.src.display().to_string())
                .collect();
            Err(format!("build output missing: {}", missing.join(", ")))
        }
        Err(e) => Err(format!("{e:#}")),
    }
}

/// Deploys one pair whose preflights passed; returns its outcome.
fn apply_pair(
    sel: &Selection<'_>,
    runner: &dyn Runner,
    opts: &DeployOptions,
    pair: &Pair<'_>,
    built: &BTreeMap<(String, String), Result<Vec<String>, String>>,
    entry: &mut DeployEntryReport,
) -> Result<DeployOutcome> {
    let target = &sel.targets[pair.ep_name];
    match pair.binding.strategy {
        Strategy::Push => {
            let tname = push_target(pair);
            let hashes = match built.get(&(pair.pkg_name.to_string(), tname.to_string())) {
                Some(Ok(h)) => h,
                Some(Err(e)) => bail!("{e}"),
                None => bail!("no build recorded for {} ({tname})", pair.pkg_name),
            };
            let outputs = local_outputs(pair.pkg, tname);
            let bin = bin_dir(pair);
            let diff = differing_outputs(runner, target, bin, &outputs, hashes)?;
            let pending_post = is_post_install_pending(runner, target, pair);
            if diff.is_empty() && !opts.force {
                if pending_post {
                    run_post_install_and_clear_marker(sel, runner, opts, pair, entry)?;
                    return Ok(DeployOutcome::Deployed);
                }
                return verify_or_recover_up_to_date(sel, runner, opts, pair, entry);
            }
            mark_post_install_pending(runner, target, pair)?;
            for i in diff {
                let o = &outputs[i];
                runner.install_file(
                    target,
                    &FileTransfer {
                        local_src: o.src.clone(),
                        remote_bin_dir: bin.to_string(),
                        remote_dst_rel: o.dst.clone(),
                        mode: o.mode.clone(),
                        sha256: hashes[i].clone(),
                    },
                )?;
                entry.actions_taken.push(push_line(o, bin));
            }
        }
        Strategy::RemoteBuild => {
            let pending_post = is_post_install_pending(runner, target, pair);
            if !opts.force
                && let Some(rev) = sel.rev(pair.pkg_name)
                && installed_version(runner, target, pair.pkg)
                    .is_some_and(|v| version_matches_rev(&v, rev))
            {
                if pending_post {
                    run_post_install_and_clear_marker(sel, runner, opts, pair, entry)?;
                    return Ok(DeployOutcome::Deployed);
                }
                return verify_or_recover_up_to_date(sel, runner, opts, pair, entry);
            }
            mark_post_install_pending(runner, target, pair)?;
            let cmd = render_cmd(sel, pair)?;
            let mode = match target.transport {
                Transport::G3dAqua => ExecMode::G3dAqua {
                    ns: target.g3d_ns.clone(),
                },
                _ => direct_mode(target),
            };
            let out = runner.run_on_target(target, &mode, &cmd, pair.binding.cwd.as_deref())?;
            entry.actions_taken.push(format!(
                "remote-build ({}): {cmd}",
                transport_label(target.transport)
            ));
            if !out.success() {
                bail!("remote-build failed: {}", failure_text(&out));
            }
        }
        Strategy::Command => {
            let pending_post = is_post_install_pending(runner, target, pair);
            if !opts.force
                && let Some(rev) = sel.rev(pair.pkg_name)
                && installed_version(runner, target, pair.pkg)
                    .is_some_and(|v| version_matches_rev(&v, rev))
            {
                if pending_post {
                    run_post_install_and_clear_marker(sel, runner, opts, pair, entry)?;
                    return Ok(DeployOutcome::Deployed);
                }
                return verify_or_recover_up_to_date(sel, runner, opts, pair, entry);
            }
            mark_post_install_pending(runner, target, pair)?;
            let cmd = render_cmd(sel, pair)?;
            let (on, out) = match pair.binding.run_on {
                RunOn::Controller => {
                    let cwd = pair.binding.cwd.as_deref().map(config::expand_tilde);
                    ("controller", runner.run_local(&cmd, cwd.as_deref())?)
                }
                RunOn::Endpoint => (
                    "endpoint",
                    runner.run_on_target(
                        target,
                        &direct_mode(target),
                        &cmd,
                        pair.binding.cwd.as_deref(),
                    )?,
                ),
            };
            entry.actions_taken.push(format!("command ({on}): {cmd}"));
            if !out.success() {
                bail!("command failed: {}", failure_text(&out));
            }
        }
    }
    run_post_install_and_clear_marker(sel, runner, opts, pair, entry)?;
    Ok(DeployOutcome::Deployed)
}

fn has_post_install(pair: &Pair<'_>) -> bool {
    let p = &pair.binding.post_install;
    p.verify_cmd.is_some() || p.restart_cmd.is_some() || p.health_cmd.is_some() || p.install_check
}

const PENDING_MARKER_DIR: &str = "~/.cache/fleet-deploy";

fn pending_marker_rel(pkg_name: &str) -> String {
    format!("pending-{pkg_name}")
}

fn is_post_install_pending(runner: &dyn Runner, target: &TargetHost, pair: &Pair<'_>) -> bool {
    if !has_post_install(pair) {
        return false;
    }
    runner
        .read_file_sha256(
            target,
            PENDING_MARKER_DIR,
            &pending_marker_rel(pair.pkg_name),
        )
        .ok()
        .flatten()
        .is_some()
}

fn mark_post_install_pending(
    runner: &dyn Runner,
    target: &TargetHost,
    pair: &Pair<'_>,
) -> Result<()> {
    if !has_post_install(pair) {
        return Ok(());
    }
    runner.touch_marker(
        target,
        PENDING_MARKER_DIR,
        &pending_marker_rel(pair.pkg_name),
    )
}

fn clear_post_install_pending(
    runner: &dyn Runner,
    target: &TargetHost,
    pair: &Pair<'_>,
) -> Result<()> {
    if !has_post_install(pair) {
        return Ok(());
    }
    runner.remove_marker(
        target,
        PENDING_MARKER_DIR,
        &pending_marker_rel(pair.pkg_name),
    )
}

fn run_post_install_and_clear_marker(
    sel: &Selection<'_>,
    runner: &dyn Runner,
    opts: &DeployOptions,
    pair: &Pair<'_>,
    entry: &mut DeployEntryReport,
) -> Result<()> {
    let target = &sel.targets[pair.ep_name];
    post_install(sel, runner, opts, pair, entry)?;
    let skipped_restart = opts.no_restart && pair.binding.post_install.restart_cmd.is_some();
    if !skipped_restart {
        clear_post_install_pending(runner, target, pair)?;
    }
    Ok(())
}

/// Handles an endpoint whose installed files already match and that has no
/// pending post-install marker: still runs read-only verification and health
/// checks, and judges version staleness from the same `version_cmd` source as
/// `status` and `plan` (restarting if `restart_cmd` is enabled and either the
/// running version shows a different commit prefix or `health_cmd` fails).
fn verify_or_recover_up_to_date(
    sel: &Selection<'_>,
    runner: &dyn Runner,
    opts: &DeployOptions,
    pair: &Pair<'_>,
    entry: &mut DeployEntryReport,
) -> Result<DeployOutcome> {
    let target = &sel.targets[pair.ep_name];
    let mode = direct_mode(target);
    let post = &pair.binding.post_install;

    if let Some(cmd) = &post.verify_cmd {
        let out = runner.run_on_target(target, &mode, cmd, None)?;
        entry.actions_taken.push(format!("verify: {cmd}"));
        if !out.success() {
            bail!("verify failed: {}", failure_text(&out));
        }
        if post.expect_json_empty_warnings {
            check_verify_json(&out).context("verify")?;
        }
    }

    // Use `pkg.version_cmd` (matching `status` and `plan`) for staleness so
    // dry-run and apply agree (R3).
    let current_ver = installed_version(runner, target, pair.pkg);
    let version_stale = sel.rev(pair.pkg_name).is_some_and(|rev| {
        current_ver
            .as_deref()
            .is_some_and(|v| running_version_shows_other_rev(v, rev))
    });

    let mut health_err: Option<String> = None;
    if let Some(cmd) = &post.health_cmd {
        let out = runner.run_on_target(target, &mode, cmd, None)?;
        entry.actions_taken.push(format!("health: {cmd}"));
        if out.success() {
            entry.version_after = first_line(&out.stdout);
        } else {
            health_err = Some(format!("health check failed: {}", failure_text(&out)));
        }
    }
    if entry.version_after.is_none() && health_err.is_none() {
        entry.version_after = current_ver;
    }

    if (health_err.is_some() || version_stale) && post.restart_cmd.is_some() && !opts.no_restart {
        let restart_cmd = post.restart_cmd.as_deref().unwrap();
        let out = runner.run_on_target(target, &mode, restart_cmd, None)?;
        entry.actions_taken.push(format!("restart: {restart_cmd}"));
        if !out.success() {
            bail!("restart failed: {}", failure_text(&out));
        }
        if let Some(cmd) = &post.health_cmd {
            let out = runner.run_on_target(target, &mode, cmd, None)?;
            entry.actions_taken.push(format!("health: {cmd}"));
            if !out.success() {
                bail!("health check failed: {}", failure_text(&out));
            }
            entry.version_after = first_line(&out.stdout);
        } else {
            entry.version_after = installed_version(runner, target, pair.pkg);
        }
        if post.install_check {
            run_install_check(sel, runner, target, entry)?;
        }
        return Ok(DeployOutcome::Deployed);
    }

    if let Some(err) = health_err {
        bail!("{err}");
    }
    Ok(DeployOutcome::UpToDate)
}

/// True when `version_line` contains a hex token (`7..=40` hex chars) that is a
/// prefix of `rev.full` (case-insensitive) — handling `git rev-parse --short`
/// growing to 8+ chars while a binary truncates its printed hash to 7 chars.
fn version_matches_rev(version_line: &str, rev: &RevInfo) -> bool {
    let full = rev.full.to_ascii_lowercase();
    let full_is_hex = full.len() >= 7 && full.bytes().all(|b| b.is_ascii_hexdigit());
    if !full_is_hex {
        return version_line.contains(rev.short.as_str());
    }
    version_line
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|tok| {
            (7..=40).contains(&tok.len())
                && tok.bytes().all(|b| b.is_ascii_hexdigit())
                && full.starts_with(&tok.to_ascii_lowercase())
        })
}

/// True when `version_line` does NOT match `rev` and embeds a git-commit-like
/// hex token (`7..=40` hex chars containing at least one `a-f` letter so
/// decimal dates/build numbers like `20261218` never false-positive).
fn running_version_shows_other_rev(version_line: &str, rev: &RevInfo) -> bool {
    if version_matches_rev(version_line, rev) {
        return false;
    }
    version_line
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|tok| {
            (7..=40).contains(&tok.len())
                && tok.bytes().all(|b| b.is_ascii_hexdigit())
                && tok.bytes().any(|b| matches!(b, b'a'..=b'f' | b'A'..=b'F'))
        })
}

fn run_install_check(
    sel: &Selection<'_>,
    runner: &dyn Runner,
    target: &TargetHost,
    entry: &mut DeployEntryReport,
) -> Result<()> {
    let agent = config::resolve_agent_bin(sel.cfg);
    let cmd = format!(
        "{} task install-check --host {}",
        crate::transport::sh_quote(&agent.to_string_lossy()),
        crate::transport::sh_quote(&target.host)
    );
    let out = runner.run_local(&cmd, None)?;
    entry
        .actions_taken
        .push(format!("install-check --host {}", target.host));
    if !out.success() {
        bail!("install-check failed: {}", failure_text(&out));
    }
    Ok(())
}

fn post_install(
    sel: &Selection<'_>,
    runner: &dyn Runner,
    opts: &DeployOptions,
    pair: &Pair<'_>,
    entry: &mut DeployEntryReport,
) -> Result<()> {
    let target = &sel.targets[pair.ep_name];
    let mode = direct_mode(target);
    let post = &pair.binding.post_install;

    if let Some(cmd) = &post.verify_cmd {
        let out = runner.run_on_target(target, &mode, cmd, None)?;
        entry.actions_taken.push(format!("verify: {cmd}"));
        if !out.success() {
            bail!("verify failed: {}", failure_text(&out));
        }
        if post.expect_json_empty_warnings {
            check_verify_json(&out).context("verify")?;
        }
    }

    if let Some(cmd) = &post.restart_cmd {
        if opts.no_restart {
            entry
                .actions_taken
                .push(format!("restart skipped (--no-restart): {cmd}"));
        } else {
            let out = runner.run_on_target(target, &mode, cmd, None)?;
            entry.actions_taken.push(format!("restart: {cmd}"));
            if !out.success() {
                bail!("restart failed: {}", failure_text(&out));
            }
        }
    }

    if let Some(cmd) = &post.health_cmd {
        let out = runner.run_on_target(target, &mode, cmd, None)?;
        entry.actions_taken.push(format!("health: {cmd}"));
        if !out.success() {
            bail!("health check failed: {}", failure_text(&out));
        }
        entry.version_after = first_line(&out.stdout);
    }
    if entry.version_after.is_none() {
        entry.version_after = installed_version(runner, target, pair.pkg);
    }

    if post.install_check {
        run_install_check(sel, runner, target, entry)?;
    }
    Ok(())
}

/// `expect_json_empty_warnings`: empty stderr, JSON stdout, `exists` not
/// false, and `warnings` an empty array.
fn check_verify_json(out: &CmdOutput) -> Result<()> {
    if !out.stderr.trim().is_empty() {
        bail!("expected empty stderr, got {:?}", out.stderr.trim());
    }
    let json: serde_json::Value =
        serde_json::from_str(out.stdout.trim()).context("stdout is not JSON")?;
    if json.get("exists") == Some(&serde_json::Value::Bool(false)) {
        bail!("config reports \"exists\": false");
    }
    match json.get("warnings") {
        Some(serde_json::Value::Array(w)) if w.is_empty() => Ok(()),
        Some(serde_json::Value::Array(w)) => bail!(
            "{} warning(s): {}",
            w.len(),
            serde_json::to_string(w).unwrap_or_default()
        ),
        _ => bail!("JSON has no \"warnings\" array"),
    }
}

/// `deploy` without `apply`: the plan, reported as a [`DeployReport`].
fn dry_run(sel: &Selection<'_>, runner: &dyn Runner, opts: &DeployOptions) -> DeployReport {
    let plan = plan_with(sel, runner, opts.no_restart, opts.skip_build, opts.force);
    let builds = plan
        .builds
        .into_iter()
        .map(|b| {
            let mismatch = sel.build_rev_mismatch(&b.package, opts.skip_build);
            BuildReport {
                package: b.package,
                target: b.target,
                cmd: b.cmd,
                skipped: opts.skip_build,
                succeeded: mismatch.is_none(),
                error: mismatch,
                duration_ms: 0,
            }
        })
        .collect();
    let entries = plan
        .items
        .into_iter()
        .map(|i| DeployEntryReport {
            endpoint: i.endpoint,
            package: i.package,
            strategy: i.strategy,
            outcome: match i.action {
                ActionKind::Apply => DeployOutcome::DryRun,
                ActionKind::SkipUpToDate => DeployOutcome::UpToDate,
                ActionKind::SkipUnreachable => DeployOutcome::Unreachable,
                ActionKind::BlockedPreflight => DeployOutcome::PreflightFailed,
            },
            desired_rev: i.desired_rev,
            version_after: None,
            preflights: i.preflights,
            actions_taken: i.steps,
            error: i.reason,
            duration_ms: 0,
        })
        .collect();
    DeployReport {
        apply: false,
        builds,
        entries,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pf(min: Option<&str>, contains: Option<&str>) -> PreflightCheck {
        PreflightCheck {
            name: "p".into(),
            cmd: "x".into(),
            min_version: min.map(str::to_string),
            expect_contains: contains.map(str::to_string),
        }
    }

    fn ok(stdout: &str) -> CmdOutput {
        CmdOutput {
            exit_code: 0,
            stdout: stdout.into(),
            stderr: String::new(),
        }
    }

    #[test]
    fn preflight_semver_and_contains() {
        assert!(evaluate_preflight(&pf(Some("1.6.0"), None), &ok("agy 1.6.0\n")).0);
        assert!(evaluate_preflight(&pf(Some("1.6.0"), None), &ok("1.10.2")).0);
        assert!(!evaluate_preflight(&pf(Some("1.6.0"), None), &ok("1.5.9")).0);
        assert!(!evaluate_preflight(&pf(Some("1.6.0"), None), &ok("none")).0);
        assert!(evaluate_preflight(&pf(None, Some("ready")), &ok("is ready")).0);
        assert!(!evaluate_preflight(&pf(None, Some("ready")), &ok("nope")).0);
        let failed = CmdOutput {
            exit_code: 2,
            stdout: "1.9.0".into(),
            stderr: "boom".into(),
        };
        let (passed, detail) = evaluate_preflight(&pf(Some("1.6.0"), None), &failed);
        assert!(!passed);
        assert_eq!(detail, "exit 2: boom");
    }

    #[test]
    fn verify_json_rules() {
        assert!(check_verify_json(&ok(r#"{"exists":true,"warnings":[]}"#)).is_ok());
        assert!(check_verify_json(&ok(r#"{"warnings":[]}"#)).is_ok());
        assert!(check_verify_json(&ok(r#"{"exists":false,"warnings":[]}"#)).is_err());
        assert!(check_verify_json(&ok(r#"{"warnings":["w"]}"#)).is_err());
        assert!(check_verify_json(&ok(r#"{"exists":true}"#)).is_err());
        assert!(check_verify_json(&ok("not json")).is_err());
        let noisy = CmdOutput {
            exit_code: 0,
            stdout: r#"{"warnings":[]}"#.into(),
            stderr: "warn: x".into(),
        };
        assert!(check_verify_json(&noisy).is_err());
    }
}
