//! `agent dream schedule`: cross-platform scheduled `agent dream run`
//! (Linux `systemd --user` timer + macOS `launchd` `StartCalendarInterval`
//! LaunchAgent via `agent-os-service`).

use std::path::{Path, PathBuf};

use agent_base::config::agent_binary_path;
use agent_dream::schedule::{self, Recurrence};
use agent_os_service::{
    CalendarSchedule, Platform, RestartPolicy, ServiceKind, ServiceRunner, ServiceSpec, Step,
    SystemRunner, current_uid, execute_steps, format_steps, launchctl_bootout, launchctl_bootstrap,
    launchctl_print, launchd_manager_name, macos_log_path, render_launchd_plist,
    render_systemd_service, render_systemd_timer,
};
use anyhow::{Context as _, bail};

use super::command::{ArgRule, Def, Doc};
use super::dream::read_scope;
use super::root::{Ctx, getenv};

pub const DOC: Doc = Doc {
    use_line: "schedule <daily HH:MM | every Nh | off | status>",
    short: "Run dreams on a schedule (systemd user timer or macOS LaunchAgent)",
    long: r#"Schedule runs agent dream run on a schedule: on Linux, a systemd user
timer and service (rmuxai-dream.timer and rmuxai-dream.service in
~/.config/systemd/user); on macOS, a LaunchAgent plist
(com.rmuxai.dream.plist in ~/Library/LaunchAgents).

  daily HH:MM   once a day at that local time
  every Nh      every N hours (1h to 24h), on the hour
  off           stop the schedule and remove its units/plist
  status        whether it's on, how often, and when it runs next (the
                default)

Turning it on writes the unit/plist, reloads the service manager and enables
the schedule. The service runs this agent binary, from its directory, with
the PATH schedule was run with (so a dream finds claude and git). It refuses
while nothing is in the dream scope (agent dream scope add). Schedule again
to change the time.

--dry-run prints the units/plist and commands, and changes nothing."#,
    example: r#"  agent dream schedule daily 04:00 --dry-run
  agent dream schedule daily 04:00
  agent dream schedule every 6h
  agent dream schedule status
  agent dream schedule off"#,
    args: ArgRule::Any,
    ..Doc::DEFAULT
};

#[derive(clap::Args, Debug, Clone)]
pub struct ScheduleArgs {
    #[arg(
        long = "dry-run",
        help = "Print the units and commands, and change nothing"
    )]
    pub dry_run: bool,
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn def() -> Def {
    leaf!(DOC, ScheduleArgs, run_schedule)
}

/// Where systemd looks for a user's units (or launchd for LaunchAgents on macOS).
pub(super) fn unit_dir() -> anyhow::Result<PathBuf> {
    let platform = Platform::current().unwrap_or(Platform::SystemdUser);
    let xdg = getenv("XDG_CONFIG_HOME");
    let xdg_opt = (!xdg.is_empty()).then_some(xdg.as_str());
    platform.unit_dir_from(&getenv("HOME"), xdg_opt)
}

fn timer_name() -> String {
    format!("{}.timer", schedule::UNIT)
}

fn service_name() -> String {
    format!("{}.service", schedule::UNIT)
}

fn launchd_dream_label() -> String {
    format!("com.{}.dream", super::bus_service::unit_prefix())
}

fn launchd_plist_name() -> String {
    format!("{}.plist", launchd_dream_label())
}

/// What turning the schedule on or off writes, removes and runs.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Plan {
    pub write: Vec<(PathBuf, String)>,
    pub remove: Vec<PathBuf>,
    pub commands: Vec<Vec<String>>,
}

impl Plan {
    fn to_steps(&self, tolerate_first: bool) -> Vec<Step> {
        let mut steps = Vec::new();
        for (path, content) in &self.write {
            steps.push(Step::Write(path.clone(), content.clone()));
        }
        let (first, rest) = if self.remove.is_empty() {
            (&self.commands[..], &[][..])
        } else {
            self.commands.split_at(1)
        };
        for c in first {
            steps.push(Step::Run(c.clone(), tolerate_first));
        }
        for path in &self.remove {
            steps.push(Step::Remove(path.clone()));
        }
        for c in rest {
            steps.push(Step::Run(c.clone(), false));
        }
        steps
    }
}

pub(super) fn systemctl(args: &[&str]) -> Vec<String> {
    agent_os_service::systemctl(args)
}

/// A value going into a unit file: systemd would split it at whitespace,
/// expand % specifiers, and read quotes and backslashes.
pub(super) fn unit_value(what: &str, v: &str) -> anyhow::Result<()> {
    agent_os_service::validate_systemd_value(what, v)
}

fn to_calendar(r: &Recurrence) -> CalendarSchedule {
    match *r {
        Recurrence::Daily { hour, minute } => CalendarSchedule::Daily { hour, minute },
        Recurrence::EveryHours(h) => CalendarSchedule::EveryHours(h),
    }
}

fn dream_spec(
    label: &str,
    binary: &str,
    path_env: &str,
    workdir: &str,
    r: &Recurrence,
    macos_agents_dir: Option<&Path>,
) -> ServiceSpec {
    let mut spec = ServiceSpec::new(
        label,
        "rmuxai dream (agent dream run)",
        vec![binary.to_string(), "dream".into(), "run".into()],
    );
    spec.kind = ServiceKind::Oneshot {
        remain_after_exit: false,
    };
    spec.restart = RestartPolicy::No;
    spec.target = None;
    spec.workdir = Some(workdir.to_string());
    spec.env.push(("PATH".into(), path_env.to_string()));
    spec.calendar = Some(to_calendar(r));
    spec.timer_description = Some(format!("rmuxai dream, {}", r.describe()));
    spec.randomized_delay_sec = Some(120);
    spec.run_at_load = false;
    if let Some(dir) = macos_agents_dir {
        spec.session_type = Some("Aqua".into());
        spec.stderr_path = Some(macos_log_path(dir, label).to_string_lossy().into_owned());
    }
    spec
}

/// The Linux systemd plan to turn the schedule on.
pub fn plan_on(
    unit_dir: &Path,
    binary: &str,
    path_env: &str,
    r: &Recurrence,
) -> anyhow::Result<Plan> {
    unit_value("the agent binary's path", binary)?;
    unit_value("PATH", path_env)?;
    let workdir = Path::new(binary)
        .parent()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    unit_value("the agent binary's directory", &workdir)?;
    let spec = dream_spec(schedule::UNIT, binary, path_env, &workdir, r, None);
    Ok(Plan {
        write: vec![
            (
                unit_dir.join(service_name()),
                render_systemd_service(&spec)?,
            ),
            (unit_dir.join(timer_name()), render_systemd_timer(&spec)?),
        ],
        remove: Vec::new(),
        commands: vec![
            systemctl(&["daemon-reload"]),
            systemctl(&["enable", "--now", &timer_name()]),
            systemctl(&["restart", &timer_name()]),
        ],
    })
}

/// The Linux systemd plan to turn the schedule off.
pub fn plan_off(unit_dir: &Path) -> Plan {
    Plan {
        write: Vec::new(),
        remove: vec![unit_dir.join(timer_name()), unit_dir.join(service_name())],
        commands: vec![
            systemctl(&["disable", "--now", &timer_name()]),
            systemctl(&["daemon-reload"]),
        ],
    }
}

/// The macOS launchd step plan to turn the schedule on.
pub fn plan_on_launchd(
    agents_dir: &Path,
    uid: u32,
    binary: &str,
    path_env: &str,
    r: &Recurrence,
) -> anyhow::Result<Vec<Step>> {
    agent_os_service::validate_plist_value("the agent binary's path", binary)?;
    agent_os_service::validate_plist_value("PATH", path_env)?;
    let workdir = Path::new(binary)
        .parent()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    agent_os_service::validate_plist_value("the agent binary's directory", &workdir)?;
    let label = launchd_dream_label();
    let spec = dream_spec(&label, binary, path_env, &workdir, r, Some(agents_dir));
    let plist_path = agents_dir.join(launchd_plist_name());
    let plist = render_launchd_plist(&spec)?;
    Ok(vec![
        Step::Write(plist_path.clone(), plist),
        Step::LaunchdBootoutWait { uid, label },
        Step::Run(launchctl_bootstrap(uid, &plist_path), false),
    ])
}

/// The macOS launchd step plan to turn the schedule off.
pub fn plan_off_launchd(agents_dir: &Path, uid: u32) -> Vec<Step> {
    vec![
        Step::Run(launchctl_bootout(uid, &launchd_dream_label()), true),
        Step::Remove(agents_dir.join(launchd_plist_name())),
    ]
}

/// The plan as --dry-run prints it.
pub fn format_plan(p: &Plan) -> String {
    format_steps(&p.to_steps(false))
}

fn run_command(c: &[String]) -> anyhow::Result<String> {
    let (ok, out) = SystemRunner.run(c);
    if !ok {
        bail!("{} failed: {out}", c.join(" "));
    }
    Ok(out)
}

fn carry_out(p: &Plan, tolerate_first: bool) -> anyhow::Result<()> {
    execute_steps(&p.to_steps(tolerate_first), &SystemRunner)
}

/// The schedule a timer unit carries, in words (its Description), if any.
pub fn described(timer_unit: &str) -> Option<String> {
    timer_unit
        .lines()
        .find_map(|l| l.strip_prefix("Description=rmuxai dream, "))
        .map(|s| s.trim().to_string())
}

pub fn run_schedule(ctx: &Ctx, args: &ScheduleArgs) -> anyhow::Result<()> {
    let Some(platform) = Platform::current() else {
        bail!("agent dream schedule is only supported on Linux (systemd) and macOS (launchd)");
    };
    let words: Vec<&str> = args.args.iter().map(String::as_str).collect();
    let dir = unit_dir()?;
    match platform {
        Platform::SystemdUser => run_schedule_systemd(ctx, args, &dir, &words),
        Platform::LaunchdAqua => run_schedule_launchd(ctx, args, &dir, &words),
    }
}

fn run_schedule_systemd(
    ctx: &Ctx,
    args: &ScheduleArgs,
    dir: &Path,
    words: &[&str],
) -> anyhow::Result<()> {
    match words {
        [] | ["status"] => status_systemd(ctx, dir),
        ["off"] => {
            let p = plan_off(dir);
            if args.dry_run {
                return ctx.write_out(&format_plan(&p));
            }
            if !dir.join(timer_name()).exists() && !dir.join(service_name()).exists() {
                return ctx.write_out("Dreams aren't scheduled; nothing to turn off.\n");
            }
            carry_out(&p, true)?;
            ctx.write_out(
                "Dreams are no longer scheduled: the timer is off and its units are removed.\n",
            )
        }
        _ => {
            let r = Recurrence::parse(words)
                .context("agent dream schedule takes daily HH:MM, every Nh, off or status")?;
            if read_scope(ctx)?.is_empty() {
                bail!(
                    "nothing is in the dream scope, so a scheduled dream would review nothing; add a directory first (agent dream scope add <dir>)"
                );
            }
            let binary = agent_binary_path();
            if binary.is_empty() {
                bail!("can't tell where this agent binary is");
            }
            let p = plan_on(dir, &binary, &getenv("PATH"), &r)?;
            if args.dry_run {
                return ctx.write_out(&format_plan(&p));
            }
            carry_out(&p, false)?;
            ctx.write_out(&format!(
                "Dreams are scheduled {}: {} runs {} dream run.\n",
                r.describe(),
                timer_name(),
                binary
            ))
        }
    }
}

fn run_schedule_launchd(
    ctx: &Ctx,
    args: &ScheduleArgs,
    dir: &Path,
    words: &[&str],
) -> anyhow::Result<()> {
    let uid = current_uid();
    let label = launchd_dream_label();
    match words {
        [] | ["status"] => {
            let plist = dir.join(launchd_plist_name());
            if !plist.exists() {
                return ctx.write_out(
                    "Dreams aren't scheduled. agent dream schedule daily HH:MM (or every Nh) turns it on.\n",
                );
            }
            let loaded = SystemRunner.run(&launchctl_print(uid, &label)).0;
            let state = if loaded { "loaded" } else { "not loaded" };
            ctx.write_out(&format!(
                "Dreams are scheduled via {} ({state}).\n",
                plist.display()
            ))
        }
        ["off"] => {
            let steps = plan_off_launchd(dir, uid);
            if args.dry_run {
                return ctx.write_out(&format_steps(&steps));
            }
            if !dir.join(launchd_plist_name()).exists() {
                return ctx.write_out("Dreams aren't scheduled; nothing to turn off.\n");
            }
            execute_steps(&steps, &SystemRunner)?;
            ctx.write_out(
                "Dreams are no longer scheduled: the LaunchAgent is unloaded and removed.\n",
            )
        }
        _ => {
            let r = Recurrence::parse(words)
                .context("agent dream schedule takes daily HH:MM, every Nh, off or status")?;
            if read_scope(ctx)?.is_empty() {
                bail!(
                    "nothing is in the dream scope, so a scheduled dream would review nothing; add a directory first (agent dream scope add <dir>)"
                );
            }
            let binary = agent_binary_path();
            if binary.is_empty() {
                bail!("can't tell where this agent binary is");
            }
            let steps = plan_on_launchd(dir, uid, &binary, &getenv("PATH"), &r)?;
            if args.dry_run {
                return ctx.write_out(&format_steps(&steps));
            }
            if let Some(mgr) = launchd_manager_name(&SystemRunner)
                && mgr != "Aqua"
            {
                bail!(
                    "macOS LaunchAgent install must run inside the Aqua GUI session (launchctl managername returned {mgr:?})"
                );
            }
            if let Some(log_dir) = macos_log_path(dir, &label).parent() {
                let _ = std::fs::create_dir_all(log_dir);
            }
            execute_steps(&steps, &SystemRunner)?;
            ctx.write_out(&format!(
                "Dreams are scheduled {}: {} runs {} dream run.\n",
                r.describe(),
                label,
                binary
            ))
        }
    }
}

fn status_systemd(ctx: &Ctx, dir: &Path) -> anyhow::Result<()> {
    let timer = dir.join(timer_name());
    let Ok(unit) = std::fs::read_to_string(&timer) else {
        return ctx.write_out(
            "Dreams aren't scheduled. agent dream schedule daily HH:MM (or every Nh) turns it on.\n",
        );
    };
    let when = described(&unit).unwrap_or_else(|| "on an unknown schedule".to_string());
    let active = run_command(&systemctl(&["is-active", &timer_name()]))
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "inactive".to_string());
    let mut out = format!(
        "Dreams are scheduled {when} ({}, {active}).\n",
        timer.display()
    );
    match run_command(&systemctl(&[
        "list-timers",
        "--all",
        "--no-pager",
        &timer_name(),
    ])) {
        Ok(listing) => {
            for l in listing.lines().filter(|l| !l.trim().is_empty()) {
                out.push_str(&format!("  {l}\n"));
            }
        }
        Err(e) => out.push_str(&format!("The next run is unknown: {e:#}\n")),
    }
    ctx.write_out(&out)
}

#[cfg(test)]
#[path = "dream_schedule_test.rs"]
mod dream_schedule_test;
