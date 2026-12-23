//! `agent bus service`: cross-platform user service (`systemd --user` on Linux,
//! `launchd` `Aqua` LaunchAgent on macOS) that runs this host's bus from boot
//! and optionally resumes agents once it is up, built on `agent-os-service`.
//!
//! The bus service runs `agent bus run --saved`: the settings `agent bus start`
//! and `restart` save (`bus/settings.json`), so changing them never rewrites
//! the unit/plist. While the service runs the bus, `agent bus start`, `stop`,
//! `restart` and `rename` go through `systemctl --user` / `launchctl` instead
//! of the `rmux-bus` session.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use agent_os_service::{
    KillMode, Platform, RestartPolicy, ServiceKind, ServiceRunner, ServiceSpec, ServiceTarget,
    SystemRunner, UnitState, current_uid, execute_steps, launchctl_bootout,
    launchctl_bootout_and_wait, launchctl_bootstrap, launchctl_kickstart, launchd_manager_name,
    linger_enabled, macos_log_path, parse_installed_binary, parse_launchd_program_args,
    query_unit_state, render_launchd_plist, render_systemd_service,
};
pub use agent_os_service::{Step, format_steps};
use anyhow::bail;

use super::bus::{BUS_START_TIMEOUT, bus_answers, bus_session, bus_set_up, query_bus};
use super::bus_identity::{
    BusSettings, load_bus_settings, running_bus_settings, save_bus_settings,
};
use super::command::{ArgRule, Def, Doc};
use super::dream_schedule::{systemctl, unit_value};
use super::root::{Ctx, getenv};

pub const DOC: Doc = Doc {
    use_line: "service <install | remove | status>",
    short: "Run the bus from boot (systemd user units or macOS LaunchAgent)",
    long: r#"Service makes this host's bus come back by itself after a reboot: on Linux,
a systemd user unit (rmuxai-bus.service in ~/.config/systemd/user); on macOS,
an Aqua LaunchAgent plist (com.rmuxai.bus.plist in ~/Library/LaunchAgents)
that runs the bus with its saved settings (what agent bus start and restart
save: --listen and --remote-ops).

  install   write the unit/plist and enable it. With no bus running it starts
            now. A bus running in session rmux-bus is left alone: stop it
            and start it again to hand it to the service (install says how),
            or let the service take over at the next boot.
  remove    stop the bus if the service runs it, and remove the units/plists
  status    what is installed, what it runs, and whether it is running
            (the default)

While the service runs the bus, agent bus status, start, stop, restart and
rename work as before: they start and stop the service instead of a session.
On Linux, the bus's output is in the journal (journalctl --user -u rmuxai-bus);
on macOS, it logs to ~/Library/Logs/com.rmuxai.bus.err.

install can also write a resume service (rmuxai-resume.service on Linux,
com.rmuxai.resume.plist on macOS). On Linux it runs once at boot after the bus
and resumes agents the reboot ended; on macOS it runs at Aqua GUI login
(unordered against com.rmuxai.bus):

  --resume a,b,c   those agents, in that order (parents before helpers)
  --resume-all     agent resume --all: every agent the reboot ended
  --no-resume      remove the resume service

With none of them, install leaves an installed resume service as it is. The
service runs this agent binary with the PATH install was run with. On Linux,
units start at boot only if linger is on: loginctl enable-linger. On macOS,
install must run in the Aqua GUI login session.

--dry-run prints what install or remove would write and run, and changes
nothing."#,
    example: r#"  agent bus service install --dry-run
  agent bus service install --resume lead,lead-build
  agent bus service status
  agent bus service remove"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ServiceArgs {
    #[arg(
        long = "resume",
        value_name = "strings",
        value_delimiter = ',',
        help = "install: also resume these agents at boot, in this order"
    )]
    pub resume: Vec<String>,
    #[arg(
        long = "resume-all",
        help = "install: also run agent resume --all at boot"
    )]
    pub resume_all: bool,
    #[arg(long = "no-resume", help = "install: remove the resume unit")]
    pub no_resume: bool,
    #[arg(
        long = "dry-run",
        help = "Print the units and commands, and change nothing"
    )]
    pub dry_run: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, ServiceArgs, run_service)
}

/// What a test's stand-in for running a command answers: whether it
/// succeeded, and its stdout (or, failed, its stderr).
type ToolFn = Box<dyn Fn(&[String]) -> (bool, String)>;

thread_local! {
    /// A test's unit directory, instead of the user's.
    static TEST_UNIT_DIR: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    /// A test's stand-in for systemctl, loginctl, journalctl and launchctl.
    static TEST_TOOL: RefCell<Option<ToolFn>> = const { RefCell::new(None) };
}

/// Points this test thread at its own unit directory and stand-in tools.
#[cfg(test)]
pub fn set_test_units(dir: Option<PathBuf>, tool: Option<ToolFn>) {
    TEST_UNIT_DIR.with(|d| *d.borrow_mut() = dir);
    TEST_TOOL.with(|t| *t.borrow_mut() = tool);
}

struct ThreadToolRunner;

impl ServiceRunner for ThreadToolRunner {
    fn run(&self, argv: &[String]) -> (bool, String) {
        tool(argv)
    }
}

/// Where the user service manager looks for unit/plist files.
pub(crate) fn unit_dir() -> anyhow::Result<PathBuf> {
    match TEST_UNIT_DIR.with(|d| d.borrow().clone()) {
        Some(dir) => Ok(dir),
        // A test without its own never reads the user's units.
        None if cfg!(test) => bail!("no unit directory in tests"),
        None => super::dream_schedule::unit_dir(),
    }
}

/// Runs a command: whether it succeeded, and its stdout (failed: its stderr
/// if it wrote any, else its stdout, which is where systemctl is-active
/// says "inactive").
fn tool(c: &[String]) -> (bool, String) {
    if let Some(res) = TEST_TOOL.with(|t| t.borrow().as_ref().map(|f| f(c))) {
        return res;
    }
    // A test without a stand-in never reaches the user's systemd/launchd.
    if cfg!(test) {
        return (false, "no service manager in tests".to_string());
    }
    SystemRunner.run(c)
}

/// Runs a command that must succeed.
fn must(c: &[String]) -> anyhow::Result<String> {
    agent_os_service::must_run(&ThreadToolRunner, c)
}

/// The first part of both services' names: "rmuxai", or RMUXAI_UNIT_PREFIX
/// (letters, digits, "-" and "_"), for a second agent binary with its own
/// data dir on the machine, and for tests against a real service manager.
pub fn unit_prefix() -> String {
    let p = getenv("RMUXAI_UNIT_PREFIX");
    let plain = !p.is_empty()
        && p.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if plain { p } else { "rmuxai".to_string() }
}

/// The Linux systemd unit that runs the bus (or macOS LaunchAgent label).
pub fn bus_unit() -> String {
    if cfg!(target_os = "macos") {
        bus_launchd_label()
    } else {
        format!("{}-bus.service", unit_prefix())
    }
}

/// The Linux systemd unit that resumes agents at boot (or macOS LaunchAgent label).
pub fn resume_unit() -> String {
    if cfg!(target_os = "macos") {
        resume_launchd_label()
    } else {
        format!("{}-resume.service", unit_prefix())
    }
}

/// macOS LaunchAgent label for the bus (`com.rmuxai.bus`).
pub fn bus_launchd_label() -> String {
    format!("com.{}.bus", unit_prefix())
}

/// macOS LaunchAgent label for boot resume (`com.rmuxai.resume`).
pub fn resume_launchd_label() -> String {
    format!("com.{}.resume", unit_prefix())
}

fn service_file(platform: Platform, unit_or_label: &str) -> String {
    platform.service_file_name(unit_or_label)
}

/// What the resume unit resumes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resume {
    /// `agent resume --all`.
    All,
    /// These agents, in this order.
    Names(Vec<String>),
}

fn bus_service_spec(
    label: &str,
    binary: &str,
    path_env: &str,
    workdir: &str,
    macos_agents_dir: Option<&Path>,
) -> ServiceSpec {
    let mut spec = ServiceSpec::new(
        label,
        "rmuxai agent bus (agent bus run)",
        vec![
            binary.to_string(),
            "bus".into(),
            "run".into(),
            "--saved".into(),
        ],
    );
    spec.kind = ServiceKind::Simple;
    spec.workdir = Some(workdir.to_string());
    spec.env.push(("PATH".into(), path_env.to_string()));
    spec.restart = RestartPolicy::OnFailure { sec: 5 };
    spec.kill_mode = Some(KillMode::Process);
    spec.target = Some(ServiceTarget::Default);
    spec.run_at_load = true;
    if let Some(dir) = macos_agents_dir {
        spec.session_type = Some("Aqua".into());
        spec.stderr_path = Some(macos_log_path(dir, label).to_string_lossy().into_owned());
    }
    spec
}

fn resume_service_spec(
    label: &str,
    binary: &str,
    path_env: &str,
    workdir: &str,
    bus_unit: &str,
    what: &Resume,
    macos_agents_dir: Option<&Path>,
) -> ServiceSpec {
    let mut spec = ServiceSpec::new(
        label,
        "rmuxai: resume agents after a boot (agent resume)",
        Vec::new(),
    );
    spec.after.push(bus_unit.to_string());
    spec.wants.push(bus_unit.to_string());
    spec.kind = ServiceKind::Oneshot {
        remain_after_exit: true,
    };
    spec.kill_mode = Some(KillMode::Process);
    spec.workdir = Some(workdir.to_string());
    spec.env.push(("PATH".into(), path_env.to_string()));
    spec.target = Some(ServiceTarget::Default);
    spec.restart = RestartPolicy::No;
    spec.run_at_load = true;
    match what {
        Resume::All => {
            spec.argv = vec![binary.to_string(), "resume".into(), "--all".into()];
            spec.ignore_exit_failure = true;
        }
        Resume::Names(names) => {
            for n in names {
                spec.extra_commands
                    .push((vec![binary.to_string(), "resume".into(), n.clone()], true));
            }
        }
    }
    if let Some(dir) = macos_agents_dir {
        spec.session_type = Some("Aqua".into());
        spec.stderr_path = Some(macos_log_path(dir, label).to_string_lossy().into_owned());
    }
    spec
}

/// The Linux systemd bus unit text.
pub fn bus_unit_text(binary: &str, path_env: &str, workdir: &str) -> String {
    let spec = bus_service_spec(
        &format!("{}-bus", unit_prefix()),
        binary,
        path_env,
        workdir,
        None,
    );
    render_systemd_service(&spec).expect("bus_unit_text expects pre-validated inputs")
}

/// The macOS launchd bus plist text.
pub fn bus_plist_text(
    dir: &Path,
    binary: &str,
    path_env: &str,
    workdir: &str,
) -> anyhow::Result<String> {
    let spec = bus_service_spec(&bus_launchd_label(), binary, path_env, workdir, Some(dir));
    render_launchd_plist(&spec)
}

/// The Linux systemd resume unit text.
pub fn resume_unit_text(
    binary: &str,
    path_env: &str,
    workdir: &str,
    bus_unit: &str,
    what: &Resume,
) -> String {
    let spec = resume_service_spec(
        &format!("{}-resume", unit_prefix()),
        binary,
        path_env,
        workdir,
        bus_unit,
        what,
        None,
    );
    render_systemd_service(&spec).expect("resume_unit_text expects pre-validated inputs")
}

/// The macOS launchd resume plist text.
pub fn resume_plist_text(
    dir: &Path,
    binary: &str,
    path_env: &str,
    workdir: &str,
    what: &Resume,
) -> anyhow::Result<String> {
    let spec = resume_service_spec(
        &resume_launchd_label(),
        binary,
        path_env,
        workdir,
        &bus_launchd_label(),
        what,
        Some(dir),
    );
    render_launchd_plist(&spec)
}

/// The binary a systemd unit's first ExecStart runs.
#[cfg(test)]
pub fn unit_binary(unit: &str) -> Option<String> {
    agent_os_service::parse_systemd_exec_binary(unit)
}

/// What a systemd resume unit resumes, read back from its ExecStart lines.
pub fn unit_resumes(unit: &str) -> Option<Resume> {
    let mut names = Vec::new();
    for l in unit.lines() {
        let Some(cmd) = l.strip_prefix("ExecStart=") else {
            continue;
        };
        let words: Vec<&str> = cmd.split_whitespace().collect();
        match words.as_slice() {
            [_, "resume", "--all"] => return Some(Resume::All),
            [_, "resume", name] => names.push(name.to_string()),
            _ => {}
        }
    }
    (!names.is_empty()).then_some(Resume::Names(names))
}

/// What a macOS launchd resume plist resumes, read back from `ProgramArguments`.
pub fn plist_resumes(plist: &str) -> Option<Resume> {
    let args = parse_launchd_program_args(plist);
    match args.as_slice() {
        [_, cmd, arg] if cmd == "resume" && arg == "--all" => Some(Resume::All),
        [_, cmd, arg] if cmd == "resume" => Some(Resume::Names(vec![arg.clone()])),
        [sh, flag, script] if sh == "/bin/sh" && flag == "-c" => {
            let mut names = Vec::new();
            for part in script.split(';') {
                let words: Vec<&str> = part
                    .split_whitespace()
                    .map(|w| w.trim_matches('\''))
                    .collect();
                if let Some(pos) = words.iter().position(|w| *w == "resume")
                    && let Some(arg) = words.get(pos + 1)
                {
                    if *arg == "--all" {
                        return Some(Resume::All);
                    }
                    names.push((*arg).to_string());
                }
            }
            (!names.is_empty()).then_some(Resume::Names(names))
        }
        _ => None,
    }
}

fn installed_binary(platform: Platform, content: &str) -> Option<String> {
    parse_installed_binary(platform, content)
}

fn carry_out(steps: &[Step]) -> anyhow::Result<()> {
    execute_steps(steps, &ThreadToolRunner)
}

/// The bus unit/label's name in `dir`, if it is installed and runs this agent
/// binary (and so this data dir's bus).
pub(crate) fn own_unit_in(ctx: &Ctx, platform: Platform, dir: &Path) -> Option<String> {
    let unit = bus_unit();
    let path = dir.join(service_file(platform, &unit));
    let text = std::fs::read_to_string(path).ok()?;
    let binary = &ctx.cfg().agent_binary;
    (!binary.is_empty() && installed_binary(platform, &text).as_deref() == Some(binary.as_str()))
        .then_some(unit)
}

/// The bus unit/label's name, if it is installed and runs this agent binary (and
/// so this data dir's bus). A unit for another binary isn't this one's.
pub fn own_unit(ctx: &Ctx) -> Option<String> {
    let platform = Platform::current()?;
    let dir = unit_dir().ok()?;
    own_unit_in(ctx, platform, &dir)
}

/// What the service manager says of a unit/label: "active", "inactive", "failed",
/// "not-loaded", ..., or "unknown" if it can't be asked.
fn unit_state(unit: &str) -> String {
    let Some(platform) = Platform::current() else {
        return "unknown".to_string();
    };
    query_unit_state(platform, unit, current_uid(), &ThreadToolRunner)
        .as_label()
        .to_string()
}

/// The unit/label that runs this data dir's bus right now using `runner`.
pub(crate) fn running_unit_in(
    ctx: &Ctx,
    platform: Platform,
    dir: &Path,
    runner: &dyn ServiceRunner,
) -> Option<String> {
    let unit = own_unit_in(ctx, platform, dir)?;
    (query_unit_state(platform, &unit, current_uid(), runner) == UnitState::Active).then_some(unit)
}

/// The unit/label that runs this data dir's bus right now, if one does.
pub fn running_unit(ctx: &Ctx) -> Option<String> {
    let platform = Platform::current()?;
    let dir = unit_dir().ok()?;
    running_unit_in(ctx, platform, &dir, &ThreadToolRunner)
}

/// The last lines the unit wrote to the journal (or macOS stderr log), for an error.
fn journal_tail(unit: &str) -> String {
    if cfg!(target_os = "macos") {
        let log_path = unit_dir()
            .map(|d| macos_log_path(&d, unit))
            .unwrap_or_else(|_| PathBuf::from(format!("/tmp/{unit}.err")));
        if let Ok(text) = std::fs::read_to_string(&log_path) {
            let lines: Vec<&str> = text.lines().collect();
            let start = lines.len().saturating_sub(20);
            let tail = lines[start..].join("\n");
            if !tail.trim().is_empty() {
                return tail;
            }
        }
        return format!("(nothing read; see {})", log_path.display());
    }
    let c: Vec<String> = [
        "journalctl",
        "--user",
        "-u",
        unit,
        "-n",
        "20",
        "--no-pager",
        "-o",
        "cat",
    ]
    .map(String::from)
    .to_vec();
    match tool(&c) {
        (true, out) if !out.is_empty() => out,
        _ => format!("(nothing read; journalctl --user -u {unit} shows it)"),
    }
}

/// Waits for the bus the unit started to answer as host.
fn wait_up(ctx: &Ctx, unit: &str, host: &str) -> anyhow::Result<()> {
    let start = Instant::now();
    loop {
        if bus_answers(ctx, host) {
            return Ok(());
        }
        let state = unit_state(unit);
        if start.elapsed() >= Duration::from_secs(2)
            && matches!(state.as_str(), "failed" | "inactive" | "not-loaded")
        {
            bail!(
                "the bus exited under {unit} without coming up ({state}); its last output:\n{}",
                journal_tail(unit)
            );
        }
        if start.elapsed() >= BUS_START_TIMEOUT {
            bail!(
                "the bus hasn't answered within {}s under {unit} ({state}): agent bus status shows whether it came up; its last output:\n{}",
                BUS_START_TIMEOUT.as_secs(),
                journal_tail(unit)
            );
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Starts a macOS LaunchAgent job via `runner` (testable on any OS).
pub(crate) fn start_launchd_with(
    uid: u32,
    unit: &str,
    plist: &Path,
    runner: &dyn ServiceRunner,
) -> anyhow::Result<()> {
    if query_unit_state(Platform::LaunchdAqua, unit, uid, runner) == UnitState::NotLoaded {
        agent_os_service::must_run(runner, &launchctl_bootstrap(uid, plist))?;
    } else {
        agent_os_service::must_run(runner, &launchctl_kickstart(uid, unit, false))?;
    }
    Ok(())
}

/// Reloads and restarts a macOS LaunchAgent job via `runner` (testable on any OS).
/// Uses `bootout` + wait-for-unload + `bootstrap` (not `kickstart -k`) so any
/// edited plist on disk takes effect immediately without racing `EIO`.
pub(crate) fn restart_launchd_with(
    uid: u32,
    unit: &str,
    plist: &Path,
    runner: &dyn ServiceRunner,
) -> anyhow::Result<()> {
    if query_unit_state(Platform::LaunchdAqua, unit, uid, runner) != UnitState::NotLoaded {
        launchctl_bootout_and_wait(uid, unit, runner)?;
    }
    agent_os_service::must_run(runner, &launchctl_bootstrap(uid, plist))?;
    Ok(())
}

/// Starts the bus under its service with s (saved first: the service runs the
/// saved settings), and waits for it to answer as host.
pub fn start(ctx: &Ctx, unit: &str, host: &str, s: &BusSettings) -> anyhow::Result<()> {
    save_bus_settings(ctx, s)?;
    if cfg!(target_os = "macos") {
        let uid = current_uid();
        let plist = unit_dir()?.join(service_file(Platform::LaunchdAqua, unit));
        start_launchd_with(uid, unit, &plist, &ThreadToolRunner)?;
    } else {
        must(&systemctl(&["start", unit]))?;
    }
    wait_up(ctx, unit, host)
}

/// Stops the bus under its service.
pub fn stop(unit: &str) -> anyhow::Result<()> {
    if cfg!(target_os = "macos") {
        must(&launchctl_bootout(current_uid(), unit)).map(|_| ())
    } else {
        must(&systemctl(&["stop", unit])).map(|_| ())
    }
}

/// Restarts the bus under its service with s, and waits for it to answer.
pub fn restart(ctx: &Ctx, unit: &str, host: &str, s: &BusSettings) -> anyhow::Result<()> {
    save_bus_settings(ctx, s)?;
    if cfg!(target_os = "macos") {
        let uid = current_uid();
        let plist = unit_dir()?.join(service_file(Platform::LaunchdAqua, unit));
        restart_launchd_with(uid, unit, &plist, &ThreadToolRunner)?;
    } else {
        must(&systemctl(&["restart", unit]))?;
    }
    wait_up(ctx, unit, host)
}

/// Whether the user's systemd manager starts at boot (linger): None if it
/// can't be told.
fn linger() -> Option<bool> {
    linger_enabled(current_uid(), &ThreadToolRunner)
}

const LINGER_NOTE: &str = "Linger is off for this user, so the units start at login, not at boot: loginctl enable-linger\n";

/// What --resume, --resume-all and --no-resume ask for: None leaves the
/// resume unit as it is, Some(None) removes it.
fn resume_wanted(args: &ServiceArgs) -> anyhow::Result<Option<Option<Resume>>> {
    let given = [!args.resume.is_empty(), args.resume_all, args.no_resume];
    if given.iter().filter(|g| **g).count() > 1 {
        bail!("give one of --resume, --resume-all and --no-resume");
    }
    if args.no_resume {
        return Ok(Some(None));
    }
    if args.resume_all {
        return Ok(Some(Some(Resume::All)));
    }
    if args.resume.is_empty() {
        return Ok(None);
    }
    for n in &args.resume {
        unit_value("an agent name", n)?;
        if n.starts_with('-') || n.contains('@') {
            bail!("--resume takes this host's agents by name, not {n:?}");
        }
    }
    Ok(Some(Some(Resume::Names(args.resume.clone()))))
}

enum UnitSettingsOrigin {
    RunningBus,
    SavedFile,
    Defaults,
}

fn unit_settings(
    ctx: &Ctx,
    _dry_run: bool,
) -> anyhow::Result<(BusSettings, &'static str, UnitSettingsOrigin)> {
    if let Ok(Some(s)) = running_bus_settings(ctx) {
        return Ok((s, "as the bus runs now", UnitSettingsOrigin::RunningBus));
    }
    if let Some(s) = load_bus_settings(ctx)? {
        return Ok((s, "the saved settings", UnitSettingsOrigin::SavedFile));
    }
    Ok((
        BusSettings {
            listen: String::new(),
            remote_ops: agent_bus::DEFAULT_REMOTE_OPS
                .iter()
                .map(|s| s.to_string())
                .collect(),
            task_store: None,
            non_agent_namespaces: None,
            ..Default::default()
        },
        "the defaults; on the hub: agent bus restart --listen 0.0.0.0:7422",
        UnitSettingsOrigin::Defaults,
    ))
}

/// A PATH with each directory once, in its first place (a shell inside
/// several nested sessions repeats them).
pub fn unique_path(path: &str) -> String {
    let mut seen = Vec::new();
    for d in path.split(':').filter(|d| !d.is_empty()) {
        if !seen.contains(&d) {
            seen.push(d);
        }
    }
    seen.join(":")
}

pub fn run_service(ctx: &Ctx, args: &ServiceArgs) -> anyhow::Result<()> {
    let Some(platform) = Platform::current() else {
        bail!("agent bus service is only supported on Linux (systemd) and macOS (launchd)");
    };
    let words: Vec<&str> = args.args.iter().map(String::as_str).collect();
    let dir = unit_dir()?;
    match words.as_slice() {
        [] | ["status"] => status(ctx, platform, &dir),
        ["install"] => install(ctx, platform, args, &dir),
        ["remove"] => remove(ctx, platform, args, &dir),
        _ => bail!("agent bus service takes install, remove or status"),
    }
}

/// Builds the install [`Step`] plan for macOS `launchd` `Aqua` (testable on any OS).
pub fn plan_launchd_install(
    dir: &Path,
    uid: u32,
    binary: &str,
    path_env: &str,
    workdir: &str,
    resume: &Option<Option<Resume>>,
    answering: bool,
) -> anyhow::Result<Vec<Step>> {
    let bus_label = bus_launchd_label();
    let res_label = resume_launchd_label();
    let bus_path = dir.join(service_file(Platform::LaunchdAqua, &bus_label));
    let res_path = dir.join(service_file(Platform::LaunchdAqua, &res_label));
    let bus_text = bus_plist_text(dir, binary, path_env, workdir)?;
    let mut steps = vec![Step::Write(bus_path.clone(), bus_text)];
    match resume {
        Some(Some(what)) => {
            steps.push(Step::Write(
                res_path.clone(),
                resume_plist_text(dir, binary, path_env, workdir, what)?,
            ));
        }
        Some(None) => {
            steps.push(Step::Run(launchctl_bootout(uid, &res_label), true));
            steps.push(Step::Remove(res_path));
        }
        None => {}
    }
    if !answering {
        steps.push(Step::LaunchdBootoutWait {
            uid,
            label: bus_label,
        });
        steps.push(Step::Run(launchctl_bootstrap(uid, &bus_path), false));
    }
    Ok(steps)
}

/// Builds the remove [`Step`] plan for macOS `launchd` `Aqua` (testable on any OS).
pub fn plan_launchd_remove(dir: &Path, uid: u32) -> Vec<Step> {
    let bus_label = bus_launchd_label();
    let res_label = resume_launchd_label();
    vec![
        Step::Run(launchctl_bootout(uid, &bus_label), true),
        Step::Run(launchctl_bootout(uid, &res_label), true),
        Step::Remove(dir.join(service_file(Platform::LaunchdAqua, &bus_label))),
        Step::Remove(dir.join(service_file(Platform::LaunchdAqua, &res_label))),
    ]
}

fn install(ctx: &Ctx, platform: Platform, args: &ServiceArgs, dir: &Path) -> anyhow::Result<()> {
    let resume = resume_wanted(args)?;
    let cfg = ctx.cfg();
    if !bus_set_up(ctx) {
        bail!(
            "this host ({}) has no bus identity yet, so there is no bus to run: agent bus init (see agent bus --help)",
            cfg.host
        );
    }
    let binary = cfg.agent_binary.clone();
    let path_env = unique_path(&getenv("PATH"));
    let workdir = Path::new(&binary)
        .parent()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    match platform {
        Platform::SystemdUser => {
            unit_value("the agent binary's path", &binary)?;
            unit_value("PATH", &path_env)?;
            unit_value("the agent binary's directory", &workdir)?;
        }
        Platform::LaunchdAqua => {
            agent_os_service::validate_plist_value("the agent binary's path", &binary)?;
            agent_os_service::validate_plist_value("PATH", &path_env)?;
            agent_os_service::validate_plist_value("the agent binary's directory", &workdir)?;
            if !args.dry_run
                && let Some(mgr) = launchd_manager_name(&ThreadToolRunner)
                && mgr != "Aqua"
            {
                bail!(
                    "macOS LaunchAgent install must run inside the Aqua GUI session (launchctl managername returned {mgr:?})"
                );
            }
        }
    }

    let (bus, res) = (bus_unit(), resume_unit());
    let bus_path = dir.join(service_file(platform, &bus));
    let res_path = dir.join(service_file(platform, &res));
    let installed = std::fs::read_to_string(&bus_path).ok();
    if let Some(other) = installed
        .as_deref()
        .and_then(|t| installed_binary(platform, t))
        && other != binary
    {
        bail!(
            "{} already runs another agent binary's bus ({other}): remove it with that binary's agent bus service remove, or set RMUXAI_UNIT_PREFIX to name this one's units apart",
            bus_path.display()
        );
    }
    if let Some(Some(Resume::Names(names))) = &resume
        && let Ok(store) = ctx.store()
    {
        for n in names {
            if store.get_agent(n)?.is_none() {
                bail!(
                    "no agent named {n:?} on this host to resume at boot (agent fleet shows them)"
                );
            }
        }
    }

    let (settings, from, origin) = unit_settings(ctx, args.dry_run)?;
    let settings_path = super::bus_identity::bus_settings_path(ctx);
    let ops_source = match origin {
        UnitSettingsOrigin::RunningBus => super::bus_identity::BusOpsSource::RunningBus,
        UnitSettingsOrigin::SavedFile => {
            super::bus_identity::BusOpsSource::SavedFile(&settings_path)
        }
        UnitSettingsOrigin::Defaults => super::bus_identity::BusOpsSource::Flag,
    };
    super::bus_identity::check_bus_settings_from(&settings, ops_source)?;
    let answering = query_bus(ctx, Duration::from_secs(2)).is_ok();
    let by_unit = running_unit(ctx).is_some();

    let (steps, changed) = match platform {
        Platform::SystemdUser => {
            let bus_text = bus_unit_text(&binary, &path_env, &workdir);
            let changed = installed.as_deref() != Some(bus_text.as_str());
            let mut steps = vec![Step::Write(bus_path, bus_text)];
            match &resume {
                Some(Some(what)) => steps.push(Step::Write(
                    res_path.clone(),
                    resume_unit_text(&binary, &path_env, &workdir, &bus, what),
                )),
                Some(None) => {
                    steps.push(Step::Run(systemctl(&["disable", "--now", &res]), true));
                    steps.push(Step::Remove(res_path.clone()));
                }
                None => {}
            }
            steps.push(Step::Run(systemctl(&["daemon-reload"]), false));
            let enable: &[&str] = if answering {
                &["enable", &bus]
            } else {
                &["enable", "--now", &bus]
            };
            steps.push(Step::Run(systemctl(enable), false));
            if matches!(resume, Some(Some(_))) {
                steps.push(Step::Run(systemctl(&["enable", &res]), false));
            }
            (steps, changed)
        }
        Platform::LaunchdAqua => {
            let bus_text = bus_plist_text(dir, &binary, &path_env, &workdir)?;
            let changed = installed.as_deref() != Some(bus_text.as_str());
            let steps = plan_launchd_install(
                dir,
                current_uid(),
                &binary,
                &path_env,
                &workdir,
                &resume,
                answering,
            )?;
            (steps, changed)
        }
    };

    if args.dry_run {
        let mut out = format_steps(&steps);
        out.push_str(&format!("The bus would run with {settings} ({from}).\n"));
        return ctx.write_out(&out);
    }
    if platform == Platform::LaunchdAqua
        && let Some(log_dir) = macos_log_path(dir, &bus).parent()
    {
        let _ = std::fs::create_dir_all(log_dir);
    }
    save_bus_settings(ctx, &settings)?;
    carry_out(&steps)?;
    let mut out =
        format!("Installed {bus}: it runs {binary} bus run with {settings} ({from}) at boot.\n");
    if !answering {
        wait_up(ctx, &bus, &cfg.host)?;
        out.push_str("The bus is started under it now.\n");
    } else if by_unit {
        if changed {
            out.push_str("It runs the bus now; the unit changed, which applies when the bus restarts: agent bus restart\n");
        } else {
            out.push_str("It runs the bus now.\n");
        }
    } else {
        let session = bus_session();
        let in_session = ctx
            .termd()
            .ok()
            .and_then(|t| t.session_exists(&session).ok())
            .unwrap_or(false);
        if in_session {
            out.push_str(&format!(
                "The bus still runs in session {session}, and the unit takes over at the next boot. To hand it over now (peers relink in a few seconds): agent bus stop, then agent bus start\n"
            ));
        } else {
            out.push_str("A bus is running outside the unit, and the unit takes over at the next boot. To hand it over now: stop the bus where it runs, then agent bus start\n");
        }
    }
    let res_read = std::fs::read_to_string(&res_path).ok();
    let res_what = res_read.as_deref().and_then(|t| match platform {
        Platform::SystemdUser => unit_resumes(t),
        Platform::LaunchdAqua => plist_resumes(t),
    });
    match res_what {
        Some(what) => {
            let when = match platform {
                Platform::SystemdUser => "at boot, after the bus",
                Platform::LaunchdAqua => "at Aqua GUI login (unordered against the bus)",
            };
            out.push_str(&format!(
                "{res}: {when}, it resumes {}.\n",
                describe_resume(&what)
            ));
        }
        None if resume == Some(None) => out.push_str(&format!("Removed {res}.\n")),
        None => {}
    }
    if platform == Platform::SystemdUser && linger() == Some(false) {
        out.push_str(LINGER_NOTE);
    }
    ctx.write_out(&out)
}

fn describe_resume(what: &Resume) -> String {
    match what {
        Resume::All => "every agent the reboot ended (agent resume --all)".to_string(),
        Resume::Names(names) => names.join(", "),
    }
}

fn remove(ctx: &Ctx, platform: Platform, args: &ServiceArgs, dir: &Path) -> anyhow::Result<()> {
    let (bus, res) = (bus_unit(), resume_unit());
    let bus_path = dir.join(service_file(platform, &bus));
    let res_path = dir.join(service_file(platform, &res));
    let steps = match platform {
        Platform::SystemdUser => vec![
            Step::Run(systemctl(&["disable", "--now", &bus]), true),
            Step::Run(systemctl(&["disable", "--now", &res]), true),
            Step::Remove(bus_path.clone()),
            Step::Remove(res_path.clone()),
            Step::Run(systemctl(&["daemon-reload"]), false),
        ],
        Platform::LaunchdAqua => plan_launchd_remove(dir, current_uid()),
    };
    if args.dry_run {
        return ctx.write_out(&format_steps(&steps));
    }
    let installed = std::fs::read_to_string(&bus_path).ok();
    if installed.is_none() && !res_path.exists() {
        return ctx.write_out("No bus service is installed; nothing to remove.\n");
    }
    let binary = &ctx.cfg().agent_binary;
    if let Some(other) = installed
        .as_deref()
        .and_then(|t| installed_binary(platform, t))
        && &other != binary
    {
        bail!(
            "{} runs another agent binary's bus ({other}): remove it with that binary's agent bus service remove",
            bus_path.display()
        );
    }
    let ran = running_unit(ctx).is_some();
    carry_out(&steps)?;
    let mut out = "Removed the bus service: its units are disabled and deleted.\n".to_string();
    if ran {
        out.push_str(
            "The bus ran under it and is stopped: agent bus start runs it in a session.\n",
        );
    }
    ctx.write_out(&out)
}

fn status(ctx: &Ctx, platform: Platform, dir: &Path) -> anyhow::Result<()> {
    let (bus, res) = (bus_unit(), resume_unit());
    let bus_path = dir.join(service_file(platform, &bus));
    let Ok(text) = std::fs::read_to_string(&bus_path) else {
        return ctx.write_out(
            "No bus service is installed: the bus runs only when started (agent bus start). agent bus service install runs it from boot.\n",
        );
    };
    let binary = installed_binary(platform, &text).unwrap_or_default();
    let enabled = match platform {
        Platform::SystemdUser => {
            let raw = tool(&systemctl(&["is-enabled", &bus])).1;
            raw.lines().next().unwrap_or("unknown").trim().to_string()
        }
        Platform::LaunchdAqua => "launchd".to_string(),
    };
    let mut out = format!(
        "{bus}: {}, {enabled} ({})\n  runs {binary} bus run --saved\n",
        unit_state(&bus),
        bus_path.display()
    );
    if binary != ctx.cfg().agent_binary {
        out.push_str(&format!(
            "  that is another agent binary's bus, not this one's ({})\n",
            ctx.cfg().agent_binary
        ));
    } else {
        match load_bus_settings(ctx)? {
            Some(s) => out.push_str(&format!("  saved settings: {s}\n")),
            None => out.push_str("  no saved settings: it runs with the defaults\n"),
        }
        if query_bus(ctx, Duration::from_secs(2)).is_ok() && running_unit(ctx).is_none() {
            out.push_str("  a bus is running outside the unit; to hand it over: stop it (agent bus stop), then agent bus start\n");
        }
    }
    let res_path = dir.join(service_file(platform, &res));
    let res_read = std::fs::read_to_string(&res_path).ok();
    let res_what = res_read.as_deref().and_then(|t| match platform {
        Platform::SystemdUser => unit_resumes(t),
        Platform::LaunchdAqua => plist_resumes(t),
    });
    match res_what {
        Some(what) => {
            let enabled = match platform {
                Platform::SystemdUser => {
                    let raw = tool(&systemctl(&["is-enabled", &res])).1;
                    raw.lines().next().unwrap_or("unknown").trim().to_string()
                }
                Platform::LaunchdAqua => "launchd".to_string(),
            };
            let when = match platform {
                Platform::SystemdUser => "at boot",
                Platform::LaunchdAqua => "at Aqua GUI login",
            };
            out.push_str(&format!(
                "{res}: {}; {when} it resumes {}\n",
                enabled,
                describe_resume(&what)
            ));
        }
        None => out.push_str(&format!(
            "{res}: not installed (agent bus service install --resume NAMES)\n"
        )),
    }
    if platform == Platform::SystemdUser {
        match linger() {
            Some(true) => out.push_str("Linger is on: the units start at boot.\n"),
            Some(false) => out.push_str(LINGER_NOTE),
            None => {}
        }
    }
    ctx.write_out(&out)
}

#[cfg(test)]
#[path = "bus_service_test.rs"]
mod bus_service_test;
