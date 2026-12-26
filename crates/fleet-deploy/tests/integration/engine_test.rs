//! Engine behavior against a scripted [`MockRunner`], plus real
//! [`SystemRunner`] runs against local temp dirs (including the exact remote
//! scripts, executed by a local `sh`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Mutex;

use anyhow::Result;
use fleet_deploy::config::{DeployConfig, Transport, validate_config};
use fleet_deploy::engine;
use fleet_deploy::runner::{
    ActionKind, CmdOutput, DeployOptions, DeployOutcome, DriftState, ExecMode, FileTransfer,
    Filter, Runner, TargetHost, sha256_bytes, sha256_file,
};
use fleet_deploy::transport::{
    SystemRunner, install_script, parse_sha256_output, remote_exec_script, sha256_probe_script,
};

const FULL: &str = "1111111111111111111111111111111111111111";
const SHORT: &str = "1111111";

type Responder =
    dyn Fn(&str, &str, &mut BTreeMap<String, String>) -> Option<CmdOutput> + Send + Sync;

/// Records every call; answers commands through `responder(where, cmd, state)`
/// (`where` is `local` or the endpoint name), defaulting to exit 0 and empty
/// output. Remote files are a map of `endpoint:bin_dir/dst` to SHA-256.
struct MockRunner {
    unreachable: BTreeSet<String>,
    calls: Mutex<Vec<String>>,
    files: Mutex<BTreeMap<String, String>>,
    state: Mutex<BTreeMap<String, String>>,
    responder: Box<Responder>,
}

fn out(code: i32, stdout: &str, stderr: &str) -> CmdOutput {
    CmdOutput {
        exit_code: code,
        stdout: stdout.into(),
        stderr: stderr.into(),
    }
}

impl MockRunner {
    fn new() -> Self {
        Self::with(|_, _, _| None)
    }

    fn with(
        f: impl Fn(&str, &str, &mut BTreeMap<String, String>) -> Option<CmdOutput>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            unreachable: BTreeSet::new(),
            calls: Mutex::new(Vec::new()),
            files: Mutex::new(BTreeMap::new()),
            state: Mutex::new(BTreeMap::new()),
            responder: Box::new(f),
        }
    }

    fn offline(mut self, ep: &str) -> Self {
        self.unreachable.insert(ep.to_string());
        self
    }

    fn put_file(&self, ep: &str, path: &str, sha: &str) {
        self.files
            .lock()
            .unwrap()
            .insert(format!("{ep}:{path}"), sha.to_string());
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn count(&self, needle: &str) -> usize {
        self.calls().iter().filter(|c| c.contains(needle)).count()
    }

    fn index_of(&self, needle: &str) -> usize {
        self.calls()
            .iter()
            .position(|c| c.contains(needle))
            .unwrap_or_else(|| panic!("no call containing {needle:?} in {:#?}", self.calls()))
    }

    fn answer(&self, place: &str, cmd: &str) -> CmdOutput {
        {
            let mut state = self.state.lock().unwrap();
            if let Some(reply) = (self.responder)(place, cmd, &mut state) {
                return reply;
            }
        }
        if cmd == "git rev-parse HEAD && git rev-parse --short HEAD" {
            return out(0, &format!("{FULL}\n{SHORT}\n"), "");
        }
        out(0, "", "")
    }
}

impl Runner for MockRunner {
    fn run_local(&self, cmd: &str, cwd: Option<&Path>) -> Result<CmdOutput> {
        let cwd = cwd.map(|c| c.display().to_string()).unwrap_or_default();
        self.calls
            .lock()
            .unwrap()
            .push(format!("local[{cwd}]: {cmd}"));
        let place = if cwd.is_empty() {
            "local".to_string()
        } else {
            format!("local[{cwd}]")
        };
        Ok(self.answer(&place, cmd))
    }

    fn run_on_target(
        &self,
        target: &TargetHost,
        mode: &ExecMode,
        cmd: &str,
        cwd: Option<&str>,
    ) -> Result<CmdOutput> {
        let mode = match mode {
            ExecMode::Local => "local".to_string(),
            ExecMode::Ssh => "ssh".to_string(),
            ExecMode::G3dAqua { ns } => format!("g3d:{ns}"),
        };
        self.calls.lock().unwrap().push(format!(
            "{}[{mode}{}]: {cmd}",
            target.name,
            cwd.map(|c| format!(" in {c}")).unwrap_or_default()
        ));
        Ok(self.answer(&target.name, cmd))
    }

    fn probe_reachable(&self, target: &TargetHost) -> Result<bool> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("probe {}", target.name));
        Ok(!self.unreachable.contains(&target.name))
    }

    fn read_file_sha256(
        &self,
        target: &TargetHost,
        bin_dir: &str,
        dst_rel: &str,
    ) -> Result<Option<String>> {
        let key = format!("{}:{bin_dir}/{dst_rel}", target.name);
        self.calls.lock().unwrap().push(format!("read {key}"));
        Ok(self.files.lock().unwrap().get(&key).cloned())
    }

    fn install_file(&self, target: &TargetHost, t: &FileTransfer) -> Result<()> {
        let key = format!("{}:{}/{}", target.name, t.remote_bin_dir, t.remote_dst_rel);
        assert_eq!(
            sha256_file(&t.local_src)?,
            t.sha256,
            "transfer sha matches source"
        );
        let sudo = if t.use_sudo { " sudo" } else { "" };
        self.calls
            .lock()
            .unwrap()
            .push(format!("install {key} mode {}{sudo}", t.mode));
        self.files.lock().unwrap().insert(key, t.sha256.clone());
        Ok(())
    }

    fn touch_marker(&self, target: &TargetHost, bin_dir: &str, rel: &str) -> Result<()> {
        let key = format!("{}:{bin_dir}/{rel}", target.name);
        self.calls.lock().unwrap().push(format!("touch {key}"));
        self.files
            .lock()
            .unwrap()
            .insert(key, sha256_bytes(b"pending\n"));
        Ok(())
    }

    fn remove_marker(&self, target: &TargetHost, bin_dir: &str, rel: &str) -> Result<()> {
        let key = format!("{}:{bin_dir}/{rel}", target.name);
        self.calls.lock().unwrap().push(format!("remove {key}"));
        self.files.lock().unwrap().remove(&key);
        Ok(())
    }
}

/// Built outputs in a temp dir, referenced by absolute `src` paths.
struct Outputs {
    dir: tempfile::TempDir,
}

impl Outputs {
    fn new() -> Self {
        let o = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        o.write("agent", b"agent v1");
        o.write("agent-busd", b"busd v1");
        o
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn write(&self, name: &str, bytes: &[u8]) {
        std::fs::write(self.path(name), bytes).unwrap();
    }

    fn sha(&self, name: &str) -> String {
        sha256_file(&self.path(name)).unwrap()
    }
}

fn load(text: &str, outputs: &Outputs) -> DeployConfig {
    let text = text.replace("@OUT@", &outputs.dir.path().display().to_string());
    let cfg: DeployConfig = toml::from_str(&text).unwrap();
    validate_config(&cfg).unwrap();
    cfg
}

/// `hub` (local) and `laptop` (ssh) get `rmuxai` by push; `laptop` also gets
/// `agy` by command, and `rmuxai` there needs `agy >= 1.6.0`. `tablet` is
/// disabled; `mac` builds `rmuxai` remotely inside g3d-aqua.
const BASE: &str = r#"
[defaults]
bus_ssh_json = "/nonexistent/fleet-deploy-test/ssh.json"
agent_bin = "/opt/fleet/agent"

[packages.agy]
version_cmd = "agy --version"

[packages.rmuxai]
repo = "/src/rmuxai"
version_cmd = "agent --version"
depends_on = ["agy"]

[packages.rmuxai.builds.linux]
cmd = "make build"
outputs = [
  { src = "@OUT@/agent", dst = "agent" },
  { src = "@OUT@/agent-busd", dst = "agent-busd", mode = "0750" },
]

[endpoints.hub]
transport = "local"
target = "linux"
bin_dir = "~/.local/bin"

[endpoints.hub.packages.rmuxai]
strategy = "push"

[endpoints.hub.packages.rmuxai.post_install]
restart_cmd = "agent bus restart"
health_cmd = "agent --version"
install_check = true

[endpoints.laptop]
transport = "ssh"
ssh = "laptop-alias"
target = "linux"
bin_dir = "~/.local/bin"

[endpoints.laptop.packages.agy]
strategy = "command"
cmd = "agy update"

[endpoints.laptop.packages.rmuxai]
strategy = "push"
preflight = [{ name = "agy", cmd = "agy --version", min_version = "1.6.0" }]

[endpoints.tablet]
transport = "ssh"
target = "linux"
bin_dir = "~/bin"
enabled = false

[endpoints.tablet.packages.rmuxai]
strategy = "push"

[endpoints.mac]
transport = "g3d-aqua"
g3d_ns = "aqua"
enabled = false

[endpoints.mac.packages.rmuxai]
strategy = "remote-build"
cwd = "~/dev/rmuxai"
cmd = "git checkout {rev} && make install"
"#;

/// Answers `agy --version` from state (`1.5.0` until `agy update` runs).
fn agy_world() -> MockRunner {
    MockRunner::with(|place, cmd, state| match cmd {
        "agy update" => {
            state.insert(format!("{place}:agy"), "1.6.0".into());
            Some(out(0, "updated\n", ""))
        }
        "agy --version" => {
            let v = state
                .get(&format!("{place}:agy"))
                .cloned()
                .unwrap_or_else(|| "1.5.0".into());
            Some(out(0, &format!("{v}\n"), ""))
        }
        "agent --version" => Some(out(0, &format!("agent 0.2.0 {SHORT}\n"), "")),
        _ => None,
    })
}

fn filter(endpoints: &[&str], packages: &[&str]) -> Filter {
    Filter {
        endpoints: endpoints.iter().map(|s| s.to_string()).collect(),
        packages: packages.iter().map(|s| s.to_string()).collect(),
        rev: None,
    }
}

fn apply(f: Filter) -> DeployOptions {
    DeployOptions {
        filter: f,
        apply: true,
        ..DeployOptions::default()
    }
}

fn entry<'r>(
    report: &'r fleet_deploy::runner::DeployReport,
    ep: &str,
    pkg: &str,
) -> &'r fleet_deploy::runner::DeployEntryReport {
    report
        .entries
        .iter()
        .find(|e| e.endpoint == ep && e.package == pkg)
        .unwrap_or_else(|| panic!("no entry {ep}/{pkg} in {report:#?}"))
}

#[test]
fn unknown_filter_names_are_errors() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = MockRunner::new();
    let err = engine::status(&cfg, &r, &filter(&["nope"], &[])).unwrap_err();
    assert!(err.to_string().contains("unknown endpoint"), "{err:#}");
    let err = engine::plan(&cfg, &r, &filter(&[], &["nope"])).unwrap_err();
    assert!(err.to_string().contains("unknown package"), "{err:#}");
    assert!(r.calls().is_empty(), "nothing runs before validation");
}

#[test]
fn default_selection_is_enabled_endpoints_explicit_names_include_disabled() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    let report = engine::status(&cfg, &r, &Filter::default()).unwrap();
    let pairs: Vec<(String, String)> = report
        .entries
        .iter()
        .map(|e| (e.endpoint.clone(), e.package.clone()))
        .collect();
    // Endpoint order, then depends_on order (agy before rmuxai).
    assert_eq!(
        pairs,
        [("hub", "rmuxai"), ("laptop", "agy"), ("laptop", "rmuxai")]
            .map(|(a, b)| (a.to_string(), b.to_string()))
    );

    let report = engine::status(&cfg, &r, &filter(&["tablet"], &[])).unwrap();
    assert_eq!(report.entries.len(), 1);
    assert_eq!(report.entries[0].endpoint, "tablet");
}

#[test]
fn reachability_is_probed_once_per_endpoint() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    engine::deploy(&cfg, &r, &apply(Filter::default())).unwrap();
    assert_eq!(r.count("probe laptop"), 1);
    assert_eq!(r.count("probe hub"), 1);
    assert_eq!(r.count("probe tablet"), 0, "disabled endpoint not probed");
}

#[test]
fn status_classifies_drift_without_side_effects() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    // hub: both outputs current. laptop: agent current, busd stale.
    for ep in ["hub", "laptop"] {
        r.put_file(ep, "~/.local/bin/agent", &o.sha("agent"));
    }
    r.put_file("hub", "~/.local/bin/agent-busd", &o.sha("agent-busd"));
    r.put_file("laptop", "~/.local/bin/agent-busd", &sha256_bytes(b"old"));

    let report = engine::status(&cfg, &r, &filter(&["hub", "laptop", "mac"], &[])).unwrap();
    let drift = |ep: &str, pkg: &str| {
        report
            .entries
            .iter()
            .find(|e| e.endpoint == ep && e.package == pkg)
            .unwrap()
    };
    assert_eq!(drift("hub", "rmuxai").drift, DriftState::UpToDate);
    assert_eq!(drift("hub", "rmuxai").desired_rev.as_deref(), Some(SHORT));
    assert_eq!(
        drift("hub", "rmuxai").installed_version.as_deref(),
        Some("agent 0.2.0 1111111")
    );
    // agy is a command with no repo/rev: unknown.
    assert_eq!(drift("laptop", "agy").drift, DriftState::Unknown);
    // laptop's agy is 1.5.0, so rmuxai's preflight fails.
    let lr = drift("laptop", "rmuxai");
    assert_eq!(lr.drift, DriftState::PreflightFailed);
    assert!(!lr.preflights[0].passed);
    // mac: remote-build, installed version contains the short rev.
    assert_eq!(drift("mac", "rmuxai").drift, DriftState::UpToDate);

    let calls = r.calls();
    assert!(
        !calls.iter().any(|c| c.contains("make build")),
        "{calls:#?}"
    );
    assert!(
        !calls.iter().any(|c| c.starts_with("install")),
        "{calls:#?}"
    );
    assert!(
        !calls.iter().any(|c| c.contains("agy update")),
        "{calls:#?}"
    );
    assert!(!calls.iter().any(|c| c.contains("restart")), "{calls:#?}");
}

#[test]
fn status_outdated_unbuilt_and_unreachable() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world().offline("laptop");
    r.put_file("hub", "~/.local/bin/agent", &sha256_bytes(b"old"));
    r.put_file("hub", "~/.local/bin/agent-busd", &o.sha("agent-busd"));
    let report = engine::status(&cfg, &r, &filter(&["hub", "laptop"], &["rmuxai"])).unwrap();
    assert_eq!(report.entries[0].drift, DriftState::Outdated);
    assert_eq!(report.entries[1].drift, DriftState::Unreachable);
    assert!(!report.entries[1].reachable);
    assert!(report.has_unreachable());

    std::fs::remove_file(o.path("agent-busd")).unwrap();
    let report = engine::status(&cfg, &r, &filter(&["hub"], &[])).unwrap();
    assert_eq!(report.entries[0].drift, DriftState::Unbuilt);
}

#[test]
fn plan_dedups_builds_and_assigns_actions() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    r.put_file("hub", "~/.local/bin/agent", &o.sha("agent"));
    r.put_file("hub", "~/.local/bin/agent-busd", &o.sha("agent-busd"));
    let plan = engine::plan(&cfg, &r, &filter(&["hub", "laptop", "tablet"], &[])).unwrap();

    assert_eq!(plan.builds.len(), 1, "one build for (rmuxai, linux)");
    assert_eq!(plan.builds[0].package, "rmuxai");
    assert_eq!(plan.builds[0].target, "linux");
    assert_eq!(plan.builds[0].cmd, "make build");
    assert_eq!(plan.builds[0].cwd.as_deref(), Some("/src/rmuxai"));

    let item = |ep: &str, pkg: &str| {
        plan.items
            .iter()
            .find(|i| i.endpoint == ep && i.package == pkg)
            .unwrap()
    };
    assert_eq!(item("hub", "rmuxai").action, ActionKind::SkipUpToDate);
    assert_eq!(item("laptop", "agy").action, ActionKind::Apply);
    assert_eq!(
        item("laptop", "agy").steps,
        ["command (endpoint): agy update"]
    );
    // Fails its preflight now, but agy deploys first in the same run.
    let lr = item("laptop", "rmuxai");
    assert_eq!(lr.action, ActionKind::Apply);
    assert!(
        lr.reason.as_deref().unwrap().contains("re-checked"),
        "{lr:?}"
    );
    assert!(
        lr.steps
            .iter()
            .any(|s| s.ends_with("/agent -> ~/.local/bin/agent")),
        "{lr:?}"
    );
    assert_eq!(item("tablet", "rmuxai").action, ActionKind::Apply);
    assert!(!r.calls().iter().any(|c| c.contains("make build")));
}

#[test]
fn plan_blocks_preflight_without_dependency_in_run() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    let plan = engine::plan(&cfg, &r, &filter(&["laptop"], &["rmuxai"])).unwrap();
    assert_eq!(plan.items[0].action, ActionKind::BlockedPreflight);
    assert!(plan.items[0].reason.as_deref().unwrap().contains("1.5.0"));
}

#[test]
fn plan_skips_unreachable_and_its_build() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world().offline("laptop");
    let plan = engine::plan(&cfg, &r, &filter(&["laptop"], &[])).unwrap();
    assert!(plan.builds.is_empty(), "no reachable push endpoint");
    assert!(
        plan.items
            .iter()
            .all(|i| i.action == ActionKind::SkipUnreachable)
    );
}

#[test]
fn dry_run_has_zero_side_effects() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    r.put_file("hub", "~/.local/bin/agent", &o.sha("agent"));
    r.put_file("hub", "~/.local/bin/agent-busd", &o.sha("agent-busd"));
    let opts = DeployOptions {
        filter: filter(&["hub", "laptop", "mac"], &[]),
        apply: false,
        ..DeployOptions::default()
    };
    let report = engine::deploy(&cfg, &r, &opts).unwrap();
    assert!(!report.apply);
    assert_eq!(report.builds.len(), 1);
    assert!(report.builds[0].succeeded && !report.builds[0].skipped);
    assert_eq!(
        entry(&report, "hub", "rmuxai").outcome,
        DeployOutcome::UpToDate
    );
    assert_eq!(
        entry(&report, "laptop", "agy").outcome,
        DeployOutcome::DryRun
    );
    assert_eq!(
        entry(&report, "laptop", "rmuxai").outcome,
        DeployOutcome::DryRun
    );
    assert_eq!(
        entry(&report, "mac", "rmuxai").outcome,
        DeployOutcome::UpToDate
    );
    assert_eq!(report.exit_code(), 0);

    let calls = r.calls();
    for forbidden in [
        "make build",
        "agy update",
        "make install",
        "restart",
        "install-check",
    ] {
        assert!(
            !calls.iter().any(|c| c.contains(forbidden)),
            "{forbidden}: {calls:#?}"
        );
    }
    assert!(
        !calls.iter().any(|c| c.starts_with("install ")),
        "{calls:#?}"
    );
}

#[test]
fn deploy_builds_once_and_pushes_to_every_endpoint() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    let report = engine::deploy(&cfg, &r, &apply(filter(&["hub", "tablet"], &[]))).unwrap();
    assert_eq!(report.exit_code(), 0, "{report:#?}");
    assert_eq!(r.count("make build"), 1);
    assert_eq!(
        r.count("local[/src/rmuxai]: make build"),
        1,
        "builds in repo"
    );
    assert_eq!(r.count("install hub:~/.local/bin/agent mode 0755"), 1);
    assert_eq!(r.count("install hub:~/.local/bin/agent-busd mode 0750"), 1);
    assert_eq!(r.count("install tablet:~/bin/agent mode 0755"), 1);
    assert_eq!(
        entry(&report, "hub", "rmuxai").outcome,
        DeployOutcome::Deployed
    );
    assert_eq!(
        entry(&report, "tablet", "rmuxai").outcome,
        DeployOutcome::Deployed
    );

    // hub's post_install: restart, health (version_after), install-check.
    let hub = entry(&report, "hub", "rmuxai");
    assert_eq!(hub.version_after.as_deref(), Some("agent 0.2.0 1111111"));
    assert_eq!(r.count("hub[local]: agent bus restart"), 1);
    assert_eq!(
        r.count("local[]: '/opt/fleet/agent' task install-check --host 'hub'"),
        1
    );

    // A second run finds everything current: no install, no restart.
    let again = engine::deploy(&cfg, &r, &apply(filter(&["hub", "tablet"], &[]))).unwrap();
    assert_eq!(
        entry(&again, "hub", "rmuxai").outcome,
        DeployOutcome::UpToDate
    );
    assert_eq!(
        entry(&again, "tablet", "rmuxai").outcome,
        DeployOutcome::UpToDate
    );
    assert_eq!(r.count("install hub"), 2);
    assert_eq!(r.count("agent bus restart"), 1);
}

#[test]
fn depends_on_order_satisfies_preflight_in_same_run() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    let report = engine::deploy(&cfg, &r, &apply(filter(&["laptop"], &[]))).unwrap();
    assert_eq!(report.exit_code(), 0, "{report:#?}");
    assert_eq!(
        entry(&report, "laptop", "agy").outcome,
        DeployOutcome::Deployed
    );
    let rm = entry(&report, "laptop", "rmuxai");
    assert_eq!(rm.outcome, DeployOutcome::Deployed);
    assert!(rm.preflights[0].passed, "{rm:?}");
    assert_eq!(report.entries[0].package, "agy", "agy executes first");
    assert!(r.index_of("laptop[ssh]: agy update") < r.index_of("laptop[ssh]: agy --version"));
    assert_eq!(r.count("install laptop"), 2);
}

#[test]
fn failed_preflight_blocks_deploy() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    let report = engine::deploy(&cfg, &r, &apply(filter(&["laptop"], &["rmuxai"]))).unwrap();
    let rm = entry(&report, "laptop", "rmuxai");
    assert_eq!(rm.outcome, DeployOutcome::PreflightFailed);
    assert!(
        rm.error
            .as_deref()
            .unwrap()
            .contains("1.5.0 < required 1.6.0")
    );
    assert_eq!(r.count("install "), 0);
    assert_eq!(report.exit_code(), 1);
}

#[test]
fn unreachable_endpoint_exits_75() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world().offline("tablet");
    let report = engine::deploy(&cfg, &r, &apply(filter(&["hub", "tablet"], &[]))).unwrap();
    assert_eq!(
        entry(&report, "hub", "rmuxai").outcome,
        DeployOutcome::Deployed
    );
    assert_eq!(
        entry(&report, "tablet", "rmuxai").outcome,
        DeployOutcome::Unreachable
    );
    assert_eq!(report.exit_code(), fleet_deploy::EXIT_PARTIAL_UNREACHABLE);
    assert_eq!(r.count("install tablet"), 0);
}

#[test]
fn no_restart_and_skip_build() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = agy_world();
    let opts = DeployOptions {
        no_restart: true,
        skip_build: true,
        ..apply(filter(&["hub"], &[]))
    };
    let report = engine::deploy(&cfg, &r, &opts).unwrap();
    assert_eq!(report.exit_code(), 0, "{report:#?}");
    assert!(report.builds[0].skipped && report.builds[0].succeeded);
    assert_eq!(r.count("make build"), 0);
    assert_eq!(r.count("agent bus restart"), 0);
    let hub = entry(&report, "hub", "rmuxai");
    assert!(
        hub.actions_taken
            .iter()
            .any(|a| a.starts_with("restart skipped")),
        "{hub:?}"
    );
    assert_eq!(r.count("install hub"), 2, "pushes already-built outputs");
}

#[test]
fn skip_build_with_missing_output_fails_entry() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    std::fs::remove_file(o.path("agent")).unwrap();
    let r = agy_world();
    let opts = DeployOptions {
        skip_build: true,
        ..apply(filter(&["hub"], &[]))
    };
    let report = engine::deploy(&cfg, &r, &opts).unwrap();
    assert!(!report.builds[0].succeeded);
    assert_eq!(
        entry(&report, "hub", "rmuxai").outcome,
        DeployOutcome::Failed
    );
    assert_eq!(report.exit_code(), 1);
}

#[test]
fn verify_json_warnings_fail_the_entry() {
    let o = Outputs::new();
    let text = BASE.replace(
        "restart_cmd = \"agent bus restart\"",
        "verify_cmd = \"agent config --json -q\"\nexpect_json_empty_warnings = true\nrestart_cmd = \"agent bus restart\"",
    );
    let cfg = load(&text, &o);
    let r = MockRunner::with(|_, cmd, _| {
        (cmd == "agent config --json -q")
            .then(|| out(0, r#"{"exists":true,"warnings":["bad key"]}"#, ""))
    });
    let report = engine::deploy(&cfg, &r, &apply(filter(&["hub"], &[]))).unwrap();
    let hub = entry(&report, "hub", "rmuxai");
    assert_eq!(hub.outcome, DeployOutcome::Failed);
    assert!(hub.error.as_deref().unwrap().contains("bad key"), "{hub:?}");
    assert_eq!(r.count("agent bus restart"), 0, "restart after verify only");
}

#[test]
fn stop_on_first_failure_unless_continue_on_error() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let failing_update =
        || MockRunner::with(|_, cmd, _| (cmd == "agy update").then(|| out(1, "", "network down")));

    let r = failing_update();
    let report = engine::deploy(&cfg, &r, &apply(filter(&["hub", "laptop"], &[]))).unwrap();
    let agy = entry(&report, "laptop", "agy");
    assert_eq!(agy.outcome, DeployOutcome::Failed);
    assert!(agy.error.as_deref().unwrap().contains("network down"));
    // rmuxai comes after agy in package order: not attempted anywhere.
    for ep in ["hub", "laptop"] {
        let e = entry(&report, ep, "rmuxai");
        assert_eq!(e.outcome, DeployOutcome::Failed);
        assert!(
            e.error.as_deref().unwrap().contains("not attempted"),
            "{e:?}"
        );
    }
    assert_eq!(r.count("install "), 0);

    let r = failing_update();
    let opts = DeployOptions {
        continue_on_error: true,
        ..apply(filter(&["hub", "laptop"], &[]))
    };
    let report = engine::deploy(&cfg, &r, &opts).unwrap();
    assert_eq!(
        entry(&report, "hub", "rmuxai").outcome,
        DeployOutcome::Deployed
    );
    // laptop's rmuxai still needs agy >= 1.6.0, which never arrived.
    assert_eq!(
        entry(&report, "laptop", "rmuxai").outcome,
        DeployOutcome::PreflightFailed
    );
    assert_eq!(report.exit_code(), 1);
}

#[test]
fn build_failure_fails_dependent_pushes() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r =
        MockRunner::with(|_, cmd, _| (cmd == "make build").then(|| out(2, "", "compile error")));
    let report = engine::deploy(&cfg, &r, &apply(filter(&["hub", "tablet"], &[]))).unwrap();
    assert!(!report.builds[0].succeeded);
    assert!(
        report.builds[0]
            .error
            .as_deref()
            .unwrap()
            .contains("compile error")
    );
    for ep in ["hub", "tablet"] {
        assert_eq!(entry(&report, ep, "rmuxai").outcome, DeployOutcome::Failed);
    }
    assert_eq!(r.count("install "), 0);
    assert_eq!(report.exit_code(), 1);
}

#[test]
fn require_clean_refuses_dirty_repo_before_side_effects() {
    let o = Outputs::new();
    let text = BASE.replace(
        "repo = \"/src/rmuxai\"",
        "repo = \"/src/rmuxai\"\nrequire_clean = true",
    );
    let cfg = load(&text, &o);
    let r = MockRunner::with(|_, cmd, _| {
        (cmd == "git status --porcelain").then(|| out(0, " M src/lib.rs\n", ""))
    });
    let err = engine::deploy(&cfg, &r, &apply(filter(&["hub"], &[]))).unwrap_err();
    assert!(err.to_string().contains("uncommitted"), "{err:#}");
    assert_eq!(r.count("make build"), 0);
    assert_eq!(r.count("install "), 0);

    // Dry-run never checks cleanliness.
    let dry = DeployOptions {
        filter: filter(&["hub"], &[]),
        ..DeployOptions::default()
    };
    engine::deploy(&cfg, &r, &dry).unwrap();
}

#[test]
fn remote_build_on_g3d_aqua_renders_rev() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = MockRunner::with(|_, cmd, _| {
        cmd.starts_with("git rev-parse --verify v0.2.0^{commit}")
            .then(|| out(0, &format!("{}\n2222222\n{FULL}\n", "2".repeat(40)), ""))
    });
    let mut f = filter(&["mac"], &[]);
    f.rev = Some("v0.2.0".into());
    let report = engine::deploy(&cfg, &r, &apply(f)).unwrap();
    assert_eq!(report.exit_code(), 0, "{report:#?}");
    let mac = entry(&report, "mac", "rmuxai");
    assert_eq!(mac.desired_rev.as_deref(), Some("2222222"));
    let want = format!(
        "mac[g3d:aqua in ~/dev/rmuxai]: git checkout {} && make install",
        "2".repeat(40)
    );
    assert_eq!(r.count(&want), 1, "{:#?}", r.calls());
}

#[test]
fn rev_other_than_head_refuses_local_build() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = MockRunner::with(|_, cmd, _| {
        cmd.starts_with("git rev-parse --verify")
            .then(|| out(0, &format!("{}\n2222222\n{FULL}\n", "2".repeat(40)), ""))
    });
    let mut f = filter(&["hub"], &[]);
    f.rev = Some("v0.2.0".into());
    let report = engine::deploy(&cfg, &r, &apply(f.clone())).unwrap();
    assert!(!report.builds[0].succeeded);
    assert!(
        report.builds[0]
            .error
            .as_deref()
            .unwrap()
            .contains("not the checked-out HEAD")
    );
    assert_eq!(r.count("make build"), 0);

    f.rev = Some("bad;rev".into());
    assert!(engine::deploy(&cfg, &r, &apply(f)).is_err());
}

#[test]
fn command_on_controller_runs_locally() {
    let o = Outputs::new();
    let text = format!(
        "{BASE}\n[endpoints.phone]\ntransport = \"ssh\"\nssh = \"phone-alias\"\n\n[endpoints.phone.packages.agy]\nstrategy = \"command\"\nrun_on = \"controller\"\ncwd = \"/src/layers\"\ncmd = \"device-sync ship --to {{ssh}}\"\n"
    );
    let cfg = load(&text, &o);
    let r = MockRunner::new();
    let report = engine::deploy(&cfg, &r, &apply(filter(&["phone"], &[]))).unwrap();
    assert_eq!(report.exit_code(), 0, "{report:#?}");
    assert_eq!(
        r.count("local[/src/layers]: device-sync ship --to phone-alias"),
        1
    );
}

// ---- SystemRunner against the local machine ----

#[test]
fn system_run_local_captures_output_and_exit_code() {
    let dir = tempfile::tempdir().unwrap();
    let r = SystemRunner::new();
    let o = r
        .run_local("pwd; echo oops >&2; exit 3", Some(dir.path()))
        .unwrap();
    assert_eq!(o.exit_code, 3);
    assert_eq!(
        Path::new(o.stdout.trim()).canonicalize().unwrap(),
        dir.path().canonicalize().unwrap()
    );
    assert_eq!(o.stderr, "oops\n");
}

fn local_target(path_prefix: Option<&str>) -> TargetHost {
    TargetHost {
        name: "hub".into(),
        host: "hub".into(),
        transport: Transport::Local,
        ssh_dest: "hub".into(),
        g3d_ns: "agents".into(),
        path_prefix: path_prefix.map(str::to_string),
        ssh_connect_timeout_secs: 5,
    }
}

#[test]
fn system_run_on_target_local_applies_cwd_and_path_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    write_exe(&bin.join("fd-probe-tool"), "#!/bin/sh\necho tool-ran\n");
    let r = SystemRunner::new();
    let t = local_target(Some(&bin.display().to_string()));
    let o = r
        .run_on_target(
            &t,
            &ExecMode::Local,
            "fd-probe-tool && pwd",
            Some(&dir.path().display().to_string()),
        )
        .unwrap();
    assert_eq!(o.exit_code, 0, "{o:?}");
    let mut lines = o.stdout.lines();
    assert_eq!(lines.next(), Some("tool-ran"));
    assert_eq!(
        Path::new(lines.next().unwrap()).canonicalize().unwrap(),
        dir.path().canonicalize().unwrap()
    );
    assert!(r.probe_reachable(&t).unwrap());
}

#[test]
fn system_local_push_is_atomic_with_prev_backup_mode_and_skip() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src.txt");
    let built = work.path().join("built");
    let bin = work.path().join("bin");
    std::fs::write(&src, b"version one").unwrap();
    let text = format!(
        r#"
[defaults]
bus_ssh_json = "{w}/none.json"

[packages.tool]
[packages.tool.builds.host]
cmd = "cp '{src}' '{built}'"
outputs = [{{ src = "{built}", dst = "sub/tool", mode = "0750" }}]

[endpoints.hub]
transport = "local"
target = "host"
bin_dir = "{bin}"

[endpoints.hub.packages.tool]
strategy = "push"
"#,
        w = work.path().display(),
        src = src.display(),
        built = built.display(),
        bin = bin.display(),
    );
    let cfg: DeployConfig = toml::from_str(&text).unwrap();
    validate_config(&cfg).unwrap();
    let r = SystemRunner::new();
    let dst = bin.join("sub/tool");
    let prev = bin.join("sub/tool.prev");

    // Dry-run touches nothing.
    let dry = DeployOptions::default();
    let report = engine::deploy(&cfg, &r, &dry).unwrap();
    assert_eq!(report.entries[0].outcome, DeployOutcome::DryRun);
    assert!(!built.exists() && !bin.exists());

    let opts = DeployOptions {
        apply: true,
        ..DeployOptions::default()
    };
    let report = engine::deploy(&cfg, &r, &opts).unwrap();
    assert_eq!(report.exit_code(), 0, "{report:#?}");
    assert_eq!(report.entries[0].outcome, DeployOutcome::Deployed);
    assert_eq!(std::fs::read(&dst).unwrap(), b"version one");
    let mode = std::fs::metadata(&dst).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o750);
    assert!(!prev.exists(), "nothing to back up on first install");

    // Unchanged: up to date, untouched.
    let report = engine::deploy(&cfg, &r, &opts).unwrap();
    assert_eq!(report.entries[0].outcome, DeployOutcome::UpToDate);
    let status = engine::status(&cfg, &r, &Filter::default()).unwrap();
    assert_eq!(status.entries[0].drift, DriftState::UpToDate);

    // Changed: the old file becomes .prev.
    std::fs::write(&src, b"version two").unwrap();
    let report = engine::deploy(&cfg, &r, &opts).unwrap();
    assert_eq!(report.entries[0].outcome, DeployOutcome::Deployed);
    assert_eq!(std::fs::read(&dst).unwrap(), b"version two");
    assert_eq!(std::fs::read(&prev).unwrap(), b"version one");
    assert!(!bin.join("sub/tool.new").exists());
    assert!(!bin.join("sub/tool.prev.new").exists());
}

#[test]
fn system_local_install_rejects_sha_mismatch_and_cleans_up() {
    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("payload");
    std::fs::write(&src, b"payload").unwrap();
    let bin = work.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    std::fs::write(bin.join("tool"), b"current").unwrap();
    let r = SystemRunner::new();
    let err = r
        .install_file(
            &local_target(None),
            &FileTransfer {
                local_src: src,
                remote_bin_dir: bin.display().to_string(),
                remote_dst_rel: "tool".into(),
                mode: "0755".into(),
                sha256: sha256_bytes(b"something else"),
                use_sudo: false,
            },
        )
        .unwrap_err();
    assert!(format!("{err:#}").contains("sha256 mismatch"));
    assert_eq!(std::fs::read(bin.join("tool")).unwrap(), b"current");
    assert!(!bin.join("tool.new").exists());
    assert!(!bin.join("tool.prev").exists());
    assert_eq!(
        r.read_file_sha256(&local_target(None), &bin.display().to_string(), "missing")
            .unwrap(),
        None
    );
}

fn write_exe(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Runs a remote script with a local `sh`, as the remote side would: `-s`
/// reads the script from stdin; `-c` takes it as an argument with `stdin`
/// as the payload.
fn run_sh(home: &Path, script: &str, as_arg: bool, stdin: &[u8]) -> CmdOutput {
    let mut c = Command::new("sh");
    if as_arg {
        c.arg("-c").arg(script);
    } else {
        c.arg("-s");
    }
    let mut child = c
        .env("HOME", home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let payload: Vec<u8> = if as_arg {
        stdin.to_vec()
    } else {
        script.as_bytes().to_vec()
    };
    let mut pipe = child.stdin.take().unwrap();
    let writer = std::thread::spawn(move || {
        let _ = pipe.write_all(&payload);
    });
    let o = child.wait_with_output().unwrap();
    writer.join().unwrap();
    CmdOutput {
        exit_code: o.status.code().unwrap_or(1),
        stdout: String::from_utf8_lossy(&o.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&o.stderr).into_owned(),
    }
}

fn ssh_target(transport: Transport, path_prefix: &str) -> TargetHost {
    TargetHost {
        name: "mac".into(),
        host: "mac".into(),
        transport,
        ssh_dest: "mac-alias".into(),
        g3d_ns: "aqua".into(),
        path_prefix: Some(path_prefix.into()),
        ssh_connect_timeout_secs: 5,
    }
}

#[test]
fn ssh_exec_script_expands_home_cwd_and_path_prefix() {
    let home = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(home.path().join("work dir")).unwrap();
    std::fs::create_dir_all(home.path().join("tools")).unwrap();
    write_exe(
        &home.path().join("tools/fd-probe-tool"),
        "#!/bin/sh\necho tool-ran\n",
    );
    let t = ssh_target(Transport::Ssh, "~/tools");
    // `cat` must not swallow the rest of the script from stdin.
    let script = remote_exec_script(
        &t,
        &ExecMode::Ssh,
        "cat; fd-probe-tool; pwd; echo bad >&2; exit 4",
        Some("~/work dir"),
    )
    .unwrap();
    let o = run_sh(home.path(), &script, false, b"");
    assert_eq!(o.exit_code, 4, "{o:?}\n{script}");
    let lines: Vec<&str> = o.stdout.lines().collect();
    assert_eq!(lines[0], "tool-ran");
    assert_eq!(
        Path::new(lines[1]).canonicalize().unwrap(),
        home.path().join("work dir").canonicalize().unwrap()
    );
    assert_eq!(o.stderr, "bad\n");
}

#[test]
fn g3d_aqua_script_waits_on_fifo_barrier() {
    let home = tempfile::tempdir().unwrap();
    let bin = home.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(home.path().join("dev/proj")).unwrap();
    // A stand-in `g3d`: supports `ls` (daemon liveness check) and `new`
    // (printing a realistic status line on stdout that must NOT leak, then
    // running the session's program detached, as the daemon would).
    write_exe(
        &bin.join("g3d"),
        r#"#!/bin/sh
[ "$1" = --ns ] || exit 90
ns=$2; shift 2
if [ "$1" = ls ]; then
  [ ! -f "$(dirname "$0")/no-daemon" ] || { echo "no daemon at $ns" >&2; exit 1; }
  exit 0
fi
[ "$1" = new ] || exit 91; shift
[ "$1" = --clean ] || exit 92; shift
id=$1; shift
[ "$1" = -- ] || exit 93; shift
printf '%s %s\n' "$ns" "$id" >"$(dirname "$0")/g3d.log"
echo "$id handle 2 pid 99999 80x24: fake status line that must not leak"
"$@" </dev/null >/dev/null 2>&1 &
exit 0
"#,
    );
    write_exe(&bin.join("fd-probe-tool"), "#!/bin/sh\necho tool-ran\n");
    let t = ssh_target(Transport::G3dAqua, "~/bin");
    let mode = ExecMode::G3dAqua { ns: "aqua".into() };
    let script = remote_exec_script(
        &t,
        &mode,
        "fd-probe-tool; pwd; echo to-stderr >&2; exit 7",
        Some("~/dev/proj"),
    )
    .unwrap();
    assert!(script.contains(r#"mkfifo "$d/done""#), "{script}");
    assert!(
        script.contains("g3d --ns 'aqua' ls >/dev/null 2>&1"),
        "{script}"
    );
    assert!(
        script.contains(
            r#"g3d --ns 'aqua' new --clean "fleet-deploy-$$" -- /bin/bash -c 'trap '\''printf "%s\n" "${rc:-137}" >"$4"'\'' EXIT; "$1" </dev/null >"$2" 2>"$3"; rc=$?' _ "$d/run.sh" "$d/out" "$d/err" "$d/done" >/dev/null || exit $?"#
        ),
        "{script}"
    );
    assert!(!script.contains("sleep"), "{script}");

    let o = run_sh(home.path(), &script, false, b"");
    assert_eq!(o.exit_code, 7, "{o:?}\n{script}");
    let lines: Vec<&str> = o.stdout.lines().collect();
    assert_eq!(
        lines.len(),
        2,
        "g3d new status line must not leak into stdout: {lines:?}"
    );
    assert_eq!(lines[0], "tool-ran", "PATH applied inside run.sh");
    assert_eq!(
        Path::new(lines[1]).canonicalize().unwrap(),
        home.path().join("dev/proj").canonicalize().unwrap()
    );
    assert_eq!(o.stderr, "to-stderr\n");
    let log = std::fs::read_to_string(bin.join("g3d.log")).unwrap();
    assert!(log.starts_with("aqua fleet-deploy-"), "{log}");

    // When no daemon is running in `ns`, refuse before calling `g3d new` (D3).
    std::fs::remove_file(bin.join("g3d.log")).unwrap();
    std::fs::write(bin.join("no-daemon"), "1").unwrap();
    let o_no_daemon = run_sh(home.path(), &script, false, b"");
    assert_eq!(o_no_daemon.exit_code, 1, "{o_no_daemon:?}");
    assert!(
        o_no_daemon.stderr.contains("no running g3d-termd daemon"),
        "{o_no_daemon:?}"
    );
    assert!(
        !bin.join("g3d.log").exists(),
        "must not invoke g3d new when no daemon is running"
    );

    // When g3d is not on PATH, report that instead of "no running daemon" (R6).
    std::fs::remove_file(bin.join("g3d")).unwrap();
    let o_no_g3d = {
        let out = std::process::Command::new("sh")
            .arg("-s")
            .env("HOME", home.path())
            .env("PATH", "/usr/bin:/bin")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .and_then(|mut c| {
                use std::io::Write as _;
                c.stdin.take().unwrap().write_all(script.as_bytes())?;
                c.wait_with_output()
            })
            .unwrap();
        CmdOutput {
            exit_code: out.status.code().unwrap_or(1),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    };
    assert_eq!(o_no_g3d.exit_code, 127, "{o_no_g3d:?}");
    assert!(
        o_no_g3d.stderr.contains("g3d not found on PATH"),
        "{o_no_g3d:?}"
    );

    let bad = remote_exec_script(&t, &ExecMode::G3dAqua { ns: "a;b".into() }, "true", None);
    assert!(bad.is_err());
}

#[test]
fn remote_install_script_is_atomic_and_verifies_sha() {
    let home = tempfile::tempdir().unwrap();
    let transfer = |sha256: String| FileTransfer {
        local_src: PathBuf::from("/unused"),
        remote_bin_dir: "~/.local/bin".into(),
        remote_dst_rel: "sub/tool".into(),
        mode: "0750".into(),
        sha256,
        use_sudo: false,
    };
    let dst = home.path().join(".local/bin/sub/tool");

    let v1 = b"version one";
    let s = install_script(&transfer(sha256_bytes(v1))).unwrap();
    let o = run_sh(home.path(), &s, true, v1);
    assert_eq!(o.exit_code, 0, "{o:?}");
    assert_eq!(std::fs::read(&dst).unwrap(), v1);
    assert_eq!(
        std::fs::metadata(&dst).unwrap().permissions().mode() & 0o777,
        0o750
    );
    assert!(!home.path().join(".local/bin/sub/tool.prev").exists());

    let v2 = b"version two";
    let s = install_script(&transfer(sha256_bytes(v2))).unwrap();
    let o = run_sh(home.path(), &s, true, v2);
    assert_eq!(o.exit_code, 0, "{o:?}");
    assert_eq!(std::fs::read(&dst).unwrap(), v2);
    assert_eq!(
        std::fs::read(home.path().join(".local/bin/sub/tool.prev")).unwrap(),
        v1
    );

    // Corrupted in transit: rejected, .new removed, destination untouched.
    let s = install_script(&transfer(sha256_bytes(b"expected"))).unwrap();
    let o = run_sh(home.path(), &s, true, v1);
    assert_ne!(o.exit_code, 0);
    assert!(o.stderr.contains("sha256 mismatch"), "{o:?}");
    assert_eq!(std::fs::read(&dst).unwrap(), v2);
    assert!(!home.path().join(".local/bin/sub/tool.new").exists());

    assert!(install_script(&transfer("nothex".into())).is_err());
}

#[test]
fn remote_sha256_probe_script_and_parser() {
    let home = tempfile::tempdir().unwrap();
    let o = run_sh(
        home.path(),
        &sha256_probe_script("~/bin", "tool"),
        false,
        b"",
    );
    assert_eq!(o.exit_code, 0, "{o:?}");
    assert_eq!(parse_sha256_output(&o.stdout).unwrap(), None);

    std::fs::create_dir_all(home.path().join("bin")).unwrap();
    std::fs::write(home.path().join("bin/tool"), b"bytes").unwrap();
    let o = run_sh(
        home.path(),
        &sha256_probe_script("~/bin", "tool"),
        false,
        b"",
    );
    assert_eq!(
        parse_sha256_output(&o.stdout).unwrap(),
        Some(sha256_bytes(b"bytes"))
    );

    let upper = format!("{}  f\n", sha256_bytes(b"x").to_uppercase());
    assert_eq!(
        parse_sha256_output(&upper).unwrap(),
        Some(sha256_bytes(b"x"))
    );
    assert!(parse_sha256_output("garbage\n").is_err());
}

#[test]
fn ssh_install_command_survives_outer_login_shell() {
    let home = tempfile::tempdir().unwrap();
    let payload = b"#!/bin/sh\necho 'quoted ok'\n";
    let t = FileTransfer {
        local_src: PathBuf::from("/unused"),
        remote_bin_dir: "~/.local/bin".into(),
        remote_dst_rel: "demo".into(),
        mode: "0755".into(),
        sha256: sha256_bytes(payload),
        use_sudo: false,
    };
    let script = install_script(&t).unwrap();
    // Simulate OpenSSH joining remote argv and passing to the remote login shell.
    let outer_cmd = fleet_deploy::transport::ssh_install_command(&script);
    let o = run_sh(home.path(), &outer_cmd, true, payload);
    assert_eq!(o.exit_code, 0, "{o:?}");
    let dst = home.path().join(".local/bin/demo");
    assert_eq!(std::fs::read(&dst).unwrap(), payload);
}

#[test]
fn remote_and_local_sudo_install_stage_verify_backup_and_replace_atomically() {
    let work = tempfile::tempdir().unwrap();
    let home = work.path().join("home");
    let fake_bin = work.path().join("fake-bin");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&fake_bin).unwrap();
    let sudo_log = work.path().join("sudo.log");

    // Fake `sudo` that requires `-n`, logs the command, and executes it without root.
    let fake_sudo = fake_bin.join("sudo");
    write_exe(
        &fake_sudo,
        &format!(
            "#!/bin/sh\nif [ \"$1\" != \"-n\" ]; then echo \"missing -n\" >&2; exit 99; fi\nshift\nprintf '%s\\n' \"$*\" >> {}\nexec \"$@\"\n",
            fleet_deploy::transport::sh_quote(&sudo_log.display().to_string())
        ),
    );
    let path_env = format!(
        "{}:{}",
        fake_bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let run_sh_with_fake_sudo = |script: &str, stdin: &[u8]| -> CmdOutput {
        use std::io::Write as _;
        use std::process::{Command, Stdio};
        let mut child = Command::new("sh")
            .args(["-c", script])
            .env("HOME", &home)
            .env("PATH", &path_env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(stdin).unwrap();
        let out = child.wait_with_output().unwrap();
        CmdOutput {
            exit_code: out.status.code().unwrap_or(1),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    };

    let dst_dir = work.path().join("usr-local-bin");
    let make_transfer = |src: PathBuf, sha256: String| FileTransfer {
        local_src: src,
        remote_bin_dir: dst_dir.display().to_string(),
        remote_dst_rel: "sys-tool".into(),
        mode: "0755".into(),
        sha256,
        use_sudo: true,
    };

    // 1. Remote `install_script` with `use_sudo = true` contains expected `sudo -n` commands
    //    and rejects a SHA-256 mismatch BEFORE invoking `sudo` at all.
    let v1 = b"sys-tool-v1";
    let bad_script = install_script(&make_transfer(
        PathBuf::from("/unused"),
        sha256_bytes(b"different"),
    ))
    .unwrap();
    assert!(
        bad_script.contains("sudo -n install -m 0755"),
        "{bad_script}"
    );
    assert!(
        bad_script.contains("sudo -n mv -f \"$tmp\" \"$dst\""),
        "{bad_script}"
    );
    let bad_out = run_sh_with_fake_sudo(&bad_script, v1);
    assert_ne!(bad_out.exit_code, 0);
    assert!(
        bad_out.stderr.contains("sha256 mismatch on staged payload"),
        "{bad_out:?}"
    );
    assert!(
        !bad_out.stderr.contains(".new"),
        "sudo mismatch message must not refer to uncreated $tmp (.new): {bad_out:?}"
    );
    assert!(
        !sudo_log.exists(),
        "sudo must NOT be called when staged SHA-256 mismatches"
    );

    // Direct transport guards: reject special mode bits (setuid/setgid/sticky) and `~` bin_dir with use_sudo.
    let setuid_transfer = FileTransfer {
        mode: "4755".into(),
        ..make_transfer(PathBuf::from("/unused"), sha256_bytes(v1))
    };
    assert!(install_script(&setuid_transfer).is_err());
    let tilde_transfer = FileTransfer {
        remote_bin_dir: "~/.local/bin".into(),
        ..make_transfer(PathBuf::from("/unused"), sha256_bytes(v1))
    };
    assert!(install_script(&tilde_transfer).is_err());

    // 2. Fresh remote install + second install creating `.prev` backup.
    let s1 = install_script(&make_transfer(PathBuf::from("/unused"), sha256_bytes(v1))).unwrap();
    let o1 = run_sh_with_fake_sudo(&s1, v1);
    assert_eq!(o1.exit_code, 0, "{o1:?}");
    let dst = dst_dir.join("sys-tool");
    assert_eq!(std::fs::read(&dst).unwrap(), v1);
    assert_eq!(
        std::fs::metadata(&dst).unwrap().permissions().mode() & 0o777,
        0o755
    );
    assert!(!dst_dir.join("sys-tool.prev").exists());

    let v2 = b"sys-tool-v2";
    let s2 = install_script(&make_transfer(PathBuf::from("/unused"), sha256_bytes(v2))).unwrap();
    let o2 = run_sh_with_fake_sudo(&s2, v2);
    assert_eq!(o2.exit_code, 0, "{o2:?}");
    assert_eq!(std::fs::read(&dst).unwrap(), v2);
    assert_eq!(std::fs::read(dst_dir.join("sys-tool.prev")).unwrap(), v1);
    let logged = std::fs::read_to_string(&sudo_log).unwrap();
    assert!(logged.contains("install -m 0755"), "{logged}");
    assert!(logged.contains("cp -p"), "{logged}");
    assert!(logged.contains("mv -f"), "{logged}");

    // 3. Local `install_local_with_sudo`: validates SHA on a private staged copy before sudo,
    //    rejects setuid / `~` bin_dir, backs up v2 -> .prev, writes v3, and eliminates TOCTOU.
    let _ = std::fs::remove_file(&sudo_log);
    let src_v3 = work.path().join("src-v3");
    let v3 = b"sys-tool-v3";
    std::fs::write(&src_v3, v3).unwrap();
    assert!(
        fleet_deploy::transport::install_local_with_sudo(
            &FileTransfer {
                mode: "4755".into(),
                ..make_transfer(src_v3.clone(), sha256_bytes(v3))
            },
            fake_sudo.as_os_str(),
        )
        .is_err()
    );
    assert!(
        fleet_deploy::transport::install_local_with_sudo(
            &FileTransfer {
                remote_bin_dir: "~/.local/bin".into(),
                ..make_transfer(src_v3.clone(), sha256_bytes(v3))
            },
            fake_sudo.as_os_str(),
        )
        .is_err()
    );
    let bad_local = fleet_deploy::transport::install_local_with_sudo(
        &make_transfer(src_v3.clone(), sha256_bytes(b"wrong")),
        fake_sudo.as_os_str(),
    );
    assert!(bad_local.is_err());
    assert!(
        !sudo_log.exists(),
        "local sudo must not be called on sha256 mismatch"
    );

    fleet_deploy::transport::install_local_with_sudo(
        &make_transfer(src_v3.clone(), sha256_bytes(v3)),
        fake_sudo.as_os_str(),
    )
    .unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), v3);
    assert_eq!(std::fs::read(dst_dir.join("sys-tool.prev")).unwrap(), v2);
    let local_logged = std::fs::read_to_string(&sudo_log).unwrap();
    assert!(
        !local_logged.contains(&src_v3.display().to_string()),
        "sudo install must read the private staged copy, not local_src directly: {local_logged}"
    );

    // 3b. TOCTOU proof: mutate `local_src` during `sudo -n mkdir -p` (after SHA
    //     verification, before `sudo -n install`). Because `install_local_with_sudo`
    //     passes the verified private staged copy to `sudo install`, `dst` still
    //     receives the verified v4 bytes and NOT the mutated bytes.
    let src_v4 = work.path().join("src-v4");
    let v4 = b"sys-tool-v4-verified";
    std::fs::write(&src_v4, v4).unwrap();
    let toctou_sudo = work.path().join("toctou-sudo");
    std::fs::write(
        &toctou_sudo,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"-n\" ]; then shift; fi\n\
             if [ \"$1\" = \"mkdir\" ]; then\n\
               printf 'CORRUPTED-REBUILD' > {}\n\
             fi\n\
             exec \"$@\"\n",
            fleet_deploy::transport::sh_quote(&src_v4.display().to_string()),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&toctou_sudo, std::fs::Permissions::from_mode(0o755)).unwrap();
    fleet_deploy::transport::install_local_with_sudo(
        &make_transfer(src_v4.clone(), sha256_bytes(v4)),
        toctou_sudo.as_os_str(),
    )
    .unwrap();
    assert_eq!(
        std::fs::read(&src_v4).unwrap(),
        b"CORRUPTED-REBUILD",
        "sanity check: mock mutated local_src before install"
    );
    assert_eq!(
        std::fs::read(&dst).unwrap(),
        v4,
        "installed file must come from the verified staged copy, not mutated local_src"
    );
    assert_eq!(std::fs::read(dst_dir.join("sys-tool.prev")).unwrap(), v3);

    // 4. `use_sudo = false` script stays free of `sudo`.
    let non_sudo = install_script(&FileTransfer {
        local_src: PathBuf::from("/unused"),
        remote_bin_dir: "~/.local/bin".into(),
        remote_dst_rel: "plain".into(),
        mode: "0755".into(),
        sha256: sha256_bytes(v1),
        use_sudo: false,
    })
    .unwrap();
    assert!(
        !non_sudo.contains("sudo"),
        "use_sudo=false must remain 100% free of sudo: {non_sudo}"
    );
}

#[test]
fn engine_push_passes_use_sudo_to_runner_transfer_and_plan() {
    let o = Outputs::new();
    let cfg = load(
        &format!(
            r#"
[packages.systool]
repo = "{repo}"
[packages.systool.builds.linux]
cmd = "make build"
outputs = [{{ src = "agent", dst = "sys-tool", mode = "0755" }}]

[endpoints.tablet]
transport = "ssh"
ssh = "tablet-ssh"
target = "linux"
bin_dir = "/usr/local/bin"
[endpoints.tablet.packages.systool]
strategy = "push"
use_sudo = true
"#,
            repo = o.dir.path().display()
        ),
        &o,
    );
    let r = MockRunner::new();
    let p = engine::plan(&cfg, &r, &Filter::default()).unwrap();
    assert_eq!(p.items.len(), 1);
    assert!(
        p.items[0]
            .steps
            .iter()
            .any(|s| s.starts_with("push (sudo) ") && s.contains("/usr/local/bin/sys-tool")),
        "{:#?}",
        p.items[0].steps
    );

    let rep = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            apply: true,
            skip_build: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(rep.entries[0].outcome, DeployOutcome::Deployed);
    let calls = r.calls.lock().unwrap();
    assert!(
        calls
            .iter()
            .any(|c| c == "install tablet:/usr/local/bin/sys-tool mode 0755 sudo"),
        "runner must receive FileTransfer with use_sudo=true: {calls:#?}"
    );
}

#[test]
fn unrelated_missing_or_dirty_package_does_not_block_other_endpoints() {
    let o = Outputs::new();
    let cfg = load(
        &format!(
            "{BASE}\n[packages.other]\nrepo = \"/src/other\"\nrequire_clean = true\n\n[endpoints.disabled_ep]\ntransport = \"local\"\nenabled = false\n[endpoints.disabled_ep.packages.other]\nstrategy = \"command\"\ncmd = \"true\"\n"
        ),
        &o,
    );
    let r = MockRunner::with(|place, cmd, _| match (place, cmd) {
        ("local[/src/other]", c) if c.starts_with("git rev-parse") => {
            Some(out(128, "", "not a repo"))
        }
        ("local[/src/other]", "git status --porcelain") => Some(out(0, " M dirty.rs\n", "")),
        (_, "agent --version") => Some(out(0, &format!("agent 0.2.0 {SHORT}\n"), "")),
        _ => None,
    });
    r.put_file("hub", "~/.local/bin/agent", &o.sha("agent"));
    r.put_file("hub", "~/.local/bin/agent-busd", &o.sha("agent-busd"));

    // status on hub ignores unrelated package `other` (D4).
    let st = engine::status(&cfg, &r, &filter(&["hub"], &[])).unwrap();
    assert_eq!(st.entries.len(), 1);
    assert_eq!(st.entries[0].drift, DriftState::UpToDate);

    // push --apply on hub ignores dirty `other` (D4).
    let dep = engine::deploy(&cfg, &r, &apply(filter(&["hub"], &[]))).unwrap();
    assert_eq!(dep.exit_code(), 0);
    assert_eq!(dep.entries[0].outcome, DeployOutcome::UpToDate);

    // status on disabled_ep reports `other`'s rev error on the row, not hard Err.
    let st2 = engine::status(&cfg, &r, &filter(&["disabled_ep"], &[])).unwrap();
    assert_eq!(st2.entries[0].drift, DriftState::Unknown);
    assert!(
        st2.entries[0]
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("resolving revision"),
        "{:?}",
        st2.entries[0]
    );
}

#[test]
fn dry_run_flags_rev_mismatch_and_remote_build_skips_up_to_date_unless_force() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let r = MockRunner::with(|_place, cmd, _| match cmd {
        c if c.contains("git rev-parse --verify 2222222^{commit}") => Some(out(
            0,
            &format!("2222222222222222222222222222222222222222\n2222222\n{FULL}\n"),
            "",
        )),
        "agent --version" => Some(out(0, &format!("agent 0.2.0 {SHORT}\n"), "")),
        _ => None,
    });

    // Dry-run with --rev != HEAD flags the build mismatch just like apply (D10).
    let dry_opts = DeployOptions {
        filter: Filter {
            endpoints: vec!["hub".into()],
            packages: vec!["rmuxai".into()],
            rev: Some("2222222".into()),
        },
        apply: false,
        ..Default::default()
    };
    let dry = engine::deploy(&cfg, &r, &dry_opts).unwrap();
    assert_eq!(dry.exit_code(), 1);
    assert!(!dry.builds[0].succeeded);
    assert!(
        dry.builds[0]
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("not the checked-out HEAD")
    );

    // Remote-build skips when installed version already contains desired short rev (J2),
    // and runs when --force is set.
    let mac_apply = apply(filter(&["mac"], &["rmuxai"]));
    let rep_skip = engine::deploy(&cfg, &r, &mac_apply).unwrap();
    assert_eq!(rep_skip.entries[0].outcome, DeployOutcome::UpToDate);
    assert_eq!(r.count("mac[g3d:aqua"), 0);

    let mut mac_force = mac_apply;
    mac_force.force = true;
    let rep_force = engine::deploy(&cfg, &r, &mac_force).unwrap();
    assert_eq!(rep_force.entries[0].outcome, DeployOutcome::Deployed);
    assert_eq!(r.count("mac[g3d:aqua"), 1);
}

#[test]
fn rev_prefix_match_handles_8_char_short_and_digit_only_build_numbers() {
    let o = Outputs::new();
    let cfg = load(BASE, &o);
    let full8 = "19f9feae1234567890abcdef1234567890abcdef";
    let short8 = "19f9feae";

    // R2(a): git --short returns 8 chars, binary prints 7 chars -> up-to-date, zero restarts!
    let r_a = MockRunner::with(move |_place, cmd, _| match cmd {
        "git rev-parse HEAD && git rev-parse --short HEAD" => {
            Some(out(0, &format!("{full8}\n{short8}\n"), ""))
        }
        "agent --version" => Some(out(0, "agent 0.2.0 19f9fea\n", "")),
        _ => None,
    });
    r_a.put_file("hub", "~/.local/bin/agent", &o.sha("agent"));
    r_a.put_file("hub", "~/.local/bin/agent-busd", &o.sha("agent-busd"));
    let st = engine::status(&cfg, &r_a, &filter(&["hub", "mac"], &["rmuxai"])).unwrap();
    assert_eq!(st.entries[0].drift, DriftState::UpToDate);
    assert_eq!(st.entries[1].drift, DriftState::UpToDate);
    let dep = engine::deploy(&cfg, &r_a, &apply(filter(&["hub", "mac"], &["rmuxai"]))).unwrap();
    assert_eq!(
        entry(&dep, "hub", "rmuxai").outcome,
        DeployOutcome::UpToDate
    );
    assert_eq!(
        entry(&dep, "mac", "rmuxai").outcome,
        DeployOutcome::UpToDate
    );
    assert_eq!(r_a.count("agent bus restart"), 0);
    assert_eq!(r_a.count("mac[g3d:aqua"), 0);

    // R2(b): digit-only token like `build 20261218` is NOT a git hash -> zero restarts!
    let r_b = MockRunner::with(move |_place, cmd, _| match cmd {
        "git rev-parse HEAD && git rev-parse --short HEAD" => {
            Some(out(0, &format!("{full8}\n{short8}\n"), ""))
        }
        "agent --version" => Some(out(0, "demo 1.4.2 build 20261218\n", "")),
        _ => None,
    });
    r_b.put_file("hub", "~/.local/bin/agent", &o.sha("agent"));
    r_b.put_file("hub", "~/.local/bin/agent-busd", &o.sha("agent-busd"));
    let st_b = engine::status(&cfg, &r_b, &filter(&["hub"], &["rmuxai"])).unwrap();
    assert_eq!(st_b.entries[0].drift, DriftState::UpToDate);
    let dep_b = engine::deploy(&cfg, &r_b, &apply(filter(&["hub"], &["rmuxai"]))).unwrap();
    assert_eq!(
        entry(&dep_b, "hub", "rmuxai").outcome,
        DeployOutcome::UpToDate
    );
    assert_eq!(r_b.count("agent bus restart"), 0);
}

#[test]
fn remote_build_without_bin_dir_recovers_failed_restart_via_cache_marker() {
    let o = Outputs::new();
    let cfg = load(
        r#"
[defaults]
bus_ssh_json = "/nonexistent/ssh.json"

[packages.rmuxai]
repo = "/src/rmuxai"
version_cmd = "agent --version"

[endpoints.mac]
transport = "g3d-aqua"
g3d_ns = "aqua"

[endpoints.mac.packages.rmuxai]
strategy = "remote-build"
cwd = "~/dev/rmuxai"
cmd = "git checkout {rev} && make install"

[endpoints.mac.packages.rmuxai.post_install]
restart_cmd = "agent bus restart"
health_cmd = "agent --version"
"#,
        &o,
    );
    let r = MockRunner::with(|_place, cmd, state| match cmd {
        "agent --version" => {
            let v = state
                .get("mac:ver")
                .cloned()
                .unwrap_or_else(|| "agent 0.2.0 deadbee".into());
            Some(out(0, &format!("{v}\n"), ""))
        }
        c if c.contains("make install") => {
            state.insert("mac:ver".into(), format!("agent 0.2.0 {SHORT}"));
            Some(out(0, "", ""))
        }
        "agent bus restart" => {
            let n: u32 = state
                .get("mac:restarts")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0)
                + 1;
            state.insert("mac:restarts".into(), n.to_string());
            if n == 1 {
                Some(out(1, "", "bus busy"))
            } else {
                Some(out(0, "", ""))
            }
        }
        _ => None,
    });

    let r1 = engine::deploy(&cfg, &r, &apply(filter(&["mac"], &["rmuxai"]))).unwrap();
    assert_eq!(r1.exit_code(), 1);
    assert_eq!(entry(&r1, "mac", "rmuxai").outcome, DeployOutcome::Failed);

    let st = engine::status(&cfg, &r, &filter(&["mac"], &["rmuxai"])).unwrap();
    assert_eq!(st.entries[0].drift, DriftState::Outdated);
    let pl = engine::plan(&cfg, &r, &filter(&["mac"], &["rmuxai"])).unwrap();
    assert_eq!(pl.items[0].action, ActionKind::Apply);

    let r2 = engine::deploy(&cfg, &r, &apply(filter(&["mac"], &["rmuxai"]))).unwrap();
    assert_eq!(r2.exit_code(), 0, "{r2:#?}");
    assert_eq!(entry(&r2, "mac", "rmuxai").outcome, DeployOutcome::Deployed);
    assert_eq!(r.count("make install"), 1, "must not rebuild on recovery");
    assert_eq!(r.count("agent bus restart"), 2);

    let r3 = engine::deploy(&cfg, &r, &apply(filter(&["mac"], &["rmuxai"]))).unwrap();
    assert_eq!(entry(&r3, "mac", "rmuxai").outcome, DeployOutcome::UpToDate);
    assert_eq!(r.count("agent bus restart"), 2);
}

#[test]
fn push_dry_run_with_stale_local_outputs_plans_push_even_with_no_restart() {
    let o = Outputs::new();
    let cfg = load(
        r#"
[defaults]
bus_ssh_json = "/nonexistent/ssh.json"

[packages.rmuxai]
repo = "/src/rmuxai"
version_cmd = "agent --version"

[packages.rmuxai.builds.linux-x86_64]
cmd = "make build"
outputs = [
  { src = "@OUT@/agent", dst = "agent" },
  { src = "@OUT@/agent-busd", dst = "agent-busd" },
]

[endpoints.hub]
transport = "local"
target = "linux-x86_64"
bin_dir = "~/.local/bin"

[endpoints.hub.packages.rmuxai]
strategy = "push"

[endpoints.hub.packages.rmuxai.post_install]
restart_cmd = "agent bus restart"
health_cmd = "agent --version"
"#,
        &o,
    );

    // Local build outputs currently match remote, but both are from an older rev (deadbee).
    let r = MockRunner::with(|_place, cmd, _| match cmd {
        "agent --version" => Some(out(0, "agent 0.2.0 deadbee linux/amd64\n", "")),
        _ => None,
    });
    r.put_file("hub", "~/.local/bin/agent", &o.sha("agent"));
    r.put_file("hub", "~/.local/bin/agent-busd", &o.sha("agent-busd"));

    // 1) Default dry-run (!skip_build): plans rebuild & push with both push steps.
    let dry = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            filter: filter(&["hub"], &["rmuxai"]),
            ..DeployOptions::default()
        },
    )
    .unwrap();
    let e = entry(&dry, "hub", "rmuxai");
    assert_eq!(e.outcome, DeployOutcome::DryRun);
    assert!(
        e.actions_taken
            .iter()
            .any(|s| s.contains("-> ~/.local/bin/agent")),
        "expected agent push step, got {:?}",
        e.actions_taken
    );
    assert!(
        e.actions_taken
            .iter()
            .any(|s| s.contains("-> ~/.local/bin/agent-busd")),
        "expected agent-busd push step, got {:?}",
        e.actions_taken
    );
    assert!(
        e.error
            .as_deref()
            .is_some_and(|s| s.contains("rebuild & push")),
        "unexpected note: {:?}",
        e.error
    );

    // 2) --no-restart dry-run (!skip_build): MUST still plan push (not SkipUpToDate).
    let dry_no_restart = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            filter: filter(&["hub"], &["rmuxai"]),
            no_restart: true,
            ..DeployOptions::default()
        },
    )
    .unwrap();
    let e_nr = entry(&dry_no_restart, "hub", "rmuxai");
    assert_eq!(e_nr.outcome, DeployOutcome::DryRun);
    assert!(
        e_nr.actions_taken
            .iter()
            .any(|s| s.contains("-> ~/.local/bin/agent")),
        "expected push step under --no-restart, got {:?}",
        e_nr.actions_taken
    );

    // 3) --skip-build dry-run: no rebuild, so restart-only without push steps.
    let dry_skip_build = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            filter: filter(&["hub"], &["rmuxai"]),
            skip_build: true,
            ..DeployOptions::default()
        },
    )
    .unwrap();
    let e_sb = entry(&dry_skip_build, "hub", "rmuxai");
    assert_eq!(e_sb.outcome, DeployOutcome::DryRun);
    assert!(
        !e_sb.actions_taken.iter().any(|s| s.starts_with("push ")),
        "must not list push steps under --skip-build when hashes match: {:?}",
        e_sb.actions_taken
    );
    assert!(
        e_sb.error
            .as_deref()
            .is_some_and(|s| s.contains("post-install/restart needed")),
        "unexpected note: {:?}",
        e_sb.error
    );

    // 4) --skip-build --no-restart dry-run: apply won't rebuild or restart -> UpToDate.
    let dry_skip_both = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            filter: filter(&["hub"], &["rmuxai"]),
            skip_build: true,
            no_restart: true,
            ..DeployOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        entry(&dry_skip_both, "hub", "rmuxai").outcome,
        DeployOutcome::UpToDate
    );

    // 5) Pending marker from an earlier interrupted deploy takes precedence:
    //    keep restart-only recovery plan without falsely claiming rebuild & push.
    r.put_file("hub", "~/.cache/fleet-deploy/pending-rmuxai", "marker");
    let dry_pending = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            filter: filter(&["hub"], &["rmuxai"]),
            ..DeployOptions::default()
        },
    )
    .unwrap();
    let e_p = entry(&dry_pending, "hub", "rmuxai");
    assert_eq!(e_p.outcome, DeployOutcome::DryRun);
    assert!(
        !e_p.actions_taken.iter().any(|s| s.starts_with("push ")),
        "pending marker recovery should not list push steps: {:?}",
        e_p.actions_taken
    );
    assert!(
        e_p.error
            .as_deref()
            .is_some_and(|s| s.contains("pending from an earlier deploy")),
        "unexpected note: {:?}",
        e_p.error
    );
}

#[test]
fn command_package_min_version_skips_when_met_and_applies_when_below_or_forced() {
    let cfg: DeployConfig = toml::from_str(
        r#"
[defaults]
bus_ssh_json = "/nonexistent/ssh.json"

[packages.agy]
version_cmd = "agy --version"
min_version = "1.6.3"

[endpoints.hub]
transport = "local"
bin_dir = "~/.local/bin"

[endpoints.hub.packages.agy]
strategy = "command"
run_on = "endpoint"
cmd = "agy update"

[endpoints.laptop]
transport = "ssh"
ssh = "laptop-alias"

[endpoints.laptop.packages.agy]
strategy = "command"
run_on = "endpoint"
cmd = "agy update"
"#,
    )
    .unwrap();
    validate_config(&cfg).unwrap();

    let r = MockRunner::with(|place, cmd, state| {
        if cmd == "agy --version" {
            let v = state
                .get(place)
                .cloned()
                .unwrap_or_else(|| if place == "hub" { "1.6.3" } else { "1.6.2" }.into());
            return Some(out(0, &format!("{v}\n"), ""));
        }
        if cmd == "agy update" {
            state.insert(place.to_string(), "1.6.3".into());
            return Some(out(0, "updated\n", ""));
        }
        None
    });

    let st = engine::status(&cfg, &r, &Filter::default()).unwrap();
    let hub_st = st.entries.iter().find(|e| e.endpoint == "hub").unwrap();
    let lap_st = st.entries.iter().find(|e| e.endpoint == "laptop").unwrap();
    assert_eq!(hub_st.drift, DriftState::UpToDate);
    assert_eq!(hub_st.detail.as_deref(), Some("min 1.6.3"));
    assert_eq!(lap_st.drift, DriftState::Outdated);
    assert_eq!(lap_st.detail.as_deref(), Some("installed version < 1.6.3"));

    let pl = engine::plan(&cfg, &r, &Filter::default()).unwrap();
    assert_eq!(
        pl.items
            .iter()
            .find(|i| i.endpoint == "hub")
            .unwrap()
            .action,
        ActionKind::SkipUpToDate
    );
    assert_eq!(
        pl.items
            .iter()
            .find(|i| i.endpoint == "laptop")
            .unwrap()
            .action,
        ActionKind::Apply
    );

    let rep = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            apply: true,
            ..DeployOptions::default()
        },
    )
    .unwrap();
    assert_eq!(entry(&rep, "hub", "agy").outcome, DeployOutcome::UpToDate);
    assert_eq!(
        entry(&rep, "laptop", "agy").outcome,
        DeployOutcome::Deployed
    );
    assert_eq!(r.count("agy update"), 1);

    // --rev on a multi-package run must NOT override a repo-less min_version package.
    let rev_filter = Filter {
        rev: Some(FULL.to_string()),
        ..Filter::default()
    };
    let st_rev = engine::status(&cfg, &r, &rev_filter).unwrap();
    assert_eq!(
        st_rev
            .entries
            .iter()
            .find(|e| e.endpoint == "hub")
            .unwrap()
            .drift,
        DriftState::UpToDate
    );
    assert!(
        st_rev
            .entries
            .iter()
            .find(|e| e.endpoint == "hub")
            .unwrap()
            .desired_rev
            .is_none()
    );
    let pl_rev = engine::plan(&cfg, &r, &rev_filter).unwrap();
    assert_eq!(
        pl_rev
            .items
            .iter()
            .find(|i| i.endpoint == "hub")
            .unwrap()
            .action,
        ActionKind::SkipUpToDate
    );

    // If the update command exits 0 without reaching min_version, deploy MUST fail.
    let stuck_runner = MockRunner::with(|_, cmd, _| {
        if cmd == "agy --version" {
            return Some(out(0, "1.6.2\n", ""));
        }
        if cmd == "agy update" {
            return Some(out(0, "already up to date\n", ""));
        }
        None
    });
    let stuck = engine::deploy(
        &cfg,
        &stuck_runner,
        &DeployOptions {
            apply: true,
            filter: filter(&["hub"], &["agy"]),
            ..DeployOptions::default()
        },
    )
    .unwrap();
    assert_eq!(entry(&stuck, "hub", "agy").outcome, DeployOutcome::Failed);
    assert!(
        entry(&stuck, "hub", "agy")
            .error
            .as_deref()
            .is_some_and(|e| e.contains("min_version 1.6.3"))
    );

    // --force still runs `agy update` even when min_version is already met.
    let forced = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            apply: true,
            force: true,
            filter: filter(&["hub"], &["agy"]),
            ..DeployOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        entry(&forced, "hub", "agy").outcome,
        DeployOutcome::Deployed
    );
    assert_eq!(r.count("agy update"), 2);
}

#[test]
fn git_describe_and_dirty_version_end_to_end() {
    let cfg: DeployConfig = toml::from_str(
        r#"
[defaults]
bus_ssh_json = "/nonexistent/ssh.json"

[packages.stage]
repo = "/tmp/stage-repo"
version_cmd = "g3d-stage --installed"

[endpoints.hub]
transport = "local"

[endpoints.hub.packages.stage]
strategy = "command"
run_on = "endpoint"
cmd = "cargo glyph install"
"#,
    )
    .unwrap();
    validate_config(&cfg).unwrap();

    // Clean git-describe output with leading 'g' (t588) is UpToDate.
    let clean_runner = MockRunner::with(|_, cmd, _| {
        if cmd == "g3d-stage --installed" {
            return Some(out(0, &format!("v0.1.0-10-g{SHORT} main 2026-12-23\n"), ""));
        }
        None
    });
    let st = engine::status(&cfg, &clean_runner, &Filter::default()).unwrap();
    assert_eq!(st.entries[0].drift, DriftState::UpToDate);
    let pl = engine::plan(&cfg, &clean_runner, &Filter::default()).unwrap();
    assert_eq!(pl.items[0].action, ActionKind::SkipUpToDate);

    // Dirty git-describe output must be Outdated and trigger install.
    let dirty_runner = MockRunner::with(|_, cmd, state| {
        if cmd == "g3d-stage --installed" {
            let line = if state.contains_key("installed") {
                format!("v0.1.0-10-g{SHORT} main 2026-12-23\n")
            } else {
                format!("v0.1.0-10-g{SHORT}-dirty main 2026-12-23\n")
            };
            return Some(out(0, &line, ""));
        }
        if cmd == "cargo glyph install" {
            state.insert("installed".into(), "1".into());
            return Some(out(0, "ok\n", ""));
        }
        None
    });
    let st_dirty = engine::status(&cfg, &dirty_runner, &Filter::default()).unwrap();
    assert_eq!(st_dirty.entries[0].drift, DriftState::Outdated);
    let rep_dirty = engine::deploy(
        &cfg,
        &dirty_runner,
        &DeployOptions {
            apply: true,
            ..DeployOptions::default()
        },
    )
    .unwrap();
    assert_eq!(
        entry(&rep_dirty, "hub", "stage").outcome,
        DeployOutcome::Deployed
    );
    assert_eq!(dirty_runner.count("cargo glyph install"), 1);

    // Pretty-printed --version --json is compacted cleanly and matched.
    let pretty_runner = MockRunner::with(|_, cmd, _| {
        if cmd == "g3d-stage --installed" {
            return Some(out(
                0,
                &format!(
                    "{{\n  \"version\": \"0.1.0\",\n  \"build_revision\": \"{FULL}\",\n  \"local_changes\": false\n}}\n"
                ),
                "",
            ));
        }
        None
    });
    let st_pretty = engine::status(&cfg, &pretty_runner, &Filter::default()).unwrap();
    assert_eq!(st_pretty.entries[0].drift, DriftState::UpToDate);
}

#[test]
fn push_with_dirty_binary_fails_instead_of_looping_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let built = dir.path().join("bin/agent");
    std::fs::create_dir_all(built.parent().unwrap()).unwrap();
    std::fs::write(&built, b"dirty-bin").unwrap();
    let sha = sha256_file(&built).unwrap();

    let cfg: DeployConfig = toml::from_str(&format!(
        r#"
[defaults]
bus_ssh_json = "/nonexistent/ssh.json"

[packages.rmuxai]
repo = "{repo}"
version_cmd = "agent --version"

[packages.rmuxai.builds.host]
cmd = "true"
outputs = [{{ src = "bin/agent", dst = "agent", mode = "0755" }}]

[endpoints.hub]
transport = "local"
target = "host"
bin_dir = "~/.local/bin"

[endpoints.hub.packages.rmuxai]
strategy = "push"

[endpoints.hub.packages.rmuxai.post_install]
restart_cmd = "agent bus restart"
health_cmd = "agent --version"
"#,
        repo = dir.path().display(),
    ))
    .unwrap();
    validate_config(&cfg).unwrap();

    let r = MockRunner::with(|_, cmd, _| {
        if cmd == "agent --version" {
            return Some(out(0, &format!("agent 0.2.0 {SHORT}-dirty\n"), ""));
        }
        None
    });
    r.put_file("hub", "~/.local/bin/agent", &sha);

    // When hashes already match remote and the binary on disk itself is dirty,
    // restart cannot cure it: deploy MUST fail loudly instead of reporting Deployed.
    let rep = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            apply: true,
            skip_build: true,
            ..DeployOptions::default()
        },
    )
    .unwrap();
    assert_eq!(entry(&rep, "hub", "rmuxai").outcome, DeployOutcome::Failed);
    assert!(
        entry(&rep, "hub", "rmuxai")
            .error
            .as_deref()
            .is_some_and(|e| e.contains("rebuild from a clean tree")),
        "unexpected error: {:?}",
        entry(&rep, "hub", "rmuxai").error
    );
}

#[test]
fn post_install_version_checks_use_version_cmd_not_health_cmd() {
    let cfg: DeployConfig = toml::from_str(
        r#"
[defaults]
bus_ssh_json = "/nonexistent/ssh.json"

[packages.agy]
version_cmd = "agy --version"
min_version = "1.6.3"

[packages.stage]
repo = "/tmp/stage-repo"
version_cmd = "g3d-stage --installed"

[endpoints.hub]
transport = "local"

[endpoints.hub.packages.agy]
strategy = "command"
run_on = "endpoint"
cmd = "agy update"

[endpoints.hub.packages.agy.post_install]
health_cmd = "echo ok"

[endpoints.hub.packages.stage]
strategy = "command"
run_on = "endpoint"
cmd = "cargo glyph install"

[endpoints.hub.packages.stage.post_install]
health_cmd = "echo 0 dirty files"
"#,
    )
    .unwrap();
    validate_config(&cfg).unwrap();

    let r = MockRunner::with(|_, cmd, state| {
        if cmd == "agy --version" {
            let v = if state.contains_key("agy") {
                "1.6.3\n"
            } else {
                "1.6.2\n"
            };
            return Some(out(0, v, ""));
        }
        if cmd == "agy update" {
            state.insert("agy".into(), "1".into());
            return Some(out(0, "updated\n", ""));
        }
        if cmd == "echo ok" {
            return Some(out(0, "ok\n", ""));
        }
        if cmd == "g3d-stage --installed" {
            let v = if state.contains_key("stage") {
                format!("v0.1.0-10-g{SHORT} main 2026-12-23\n")
            } else {
                "v0.1.0-0-gdeadbee main 2026-12-20\n".to_string()
            };
            return Some(out(0, &v, ""));
        }
        if cmd == "cargo glyph install" {
            state.insert("stage".into(), "1".into());
            return Some(out(0, "installed\n", ""));
        }
        if cmd == "echo 0 dirty files" {
            return Some(out(0, "0 dirty files\n", ""));
        }
        None
    });

    let rep = engine::deploy(
        &cfg,
        &r,
        &DeployOptions {
            apply: true,
            ..DeployOptions::default()
        },
    )
    .unwrap();
    assert_eq!(entry(&rep, "hub", "agy").outcome, DeployOutcome::Deployed);
    assert_eq!(
        entry(&rep, "hub", "agy").version_after.as_deref(),
        Some("ok")
    );
    assert_eq!(entry(&rep, "hub", "stage").outcome, DeployOutcome::Deployed);
    assert_eq!(
        entry(&rep, "hub", "stage").version_after.as_deref(),
        Some("0 dirty files")
    );
}
