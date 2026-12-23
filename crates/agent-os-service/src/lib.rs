//! Cross-platform user-level OS service specs, renderers, parsers, and step
//! executors for Linux (`systemd --user`) and macOS (`launchd` `Aqua`
//! `gui/<uid>` LaunchAgents).
//!
//! Zero async runtime, zero Zenoh/bus dependencies: pure file/plist generation,
//! validation, escaping, and command execution behind a mockable
//! [`ServiceRunner`] trait so both Linux and macOS plans can be unit-tested on
//! any host.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use serde::{Deserialize, Serialize};

/// Target user service manager.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Platform {
    /// Linux `systemd --user` (`~/.config/systemd/user`).
    SystemdUser,
    /// macOS `launchd` user GUI domain (`~/Library/LaunchAgents`, `gui/<uid>`).
    LaunchdAqua,
}

impl Platform {
    /// Returns the service manager native to the compiled OS.
    pub fn current() -> Option<Self> {
        if cfg!(target_os = "linux") {
            Some(Self::SystemdUser)
        } else if cfg!(target_os = "macos") {
            Some(Self::LaunchdAqua)
        } else {
            None
        }
    }

    /// Standard user unit / LaunchAgent directory using explicit `home` and
    /// optional `xdg_config_home` values.
    pub fn unit_dir_from(self, home: &str, xdg_config_home: Option<&str>) -> Result<PathBuf> {
        match self {
            Self::SystemdUser => {
                let base = match xdg_config_home {
                    Some(cfg) if cfg.starts_with('/') => PathBuf::from(cfg),
                    _ => {
                        if home.is_empty() {
                            bail!(
                                "HOME isn't set, so there's no ~/.config/systemd/user to write to"
                            );
                        }
                        Path::new(home).join(".config")
                    }
                };
                Ok(base.join("systemd").join("user"))
            }
            Self::LaunchdAqua => {
                if home.is_empty() {
                    bail!("HOME isn't set, so there's no ~/Library/LaunchAgents to write to");
                }
                Ok(Path::new(home).join("Library").join("LaunchAgents"))
            }
        }
    }

    /// File name for a service unit or LaunchAgent plist.
    pub fn service_file_name(self, label: &str) -> String {
        match self {
            Self::SystemdUser => {
                if label.ends_with(".service") {
                    label.to_string()
                } else {
                    format!("{label}.service")
                }
            }
            Self::LaunchdAqua => {
                if label.ends_with(".plist") {
                    label.to_string()
                } else {
                    format!("{label}.plist")
                }
            }
        }
    }

    /// File name for a systemd timer unit (Linux only; macOS embeds
    /// `StartCalendarInterval` directly in the `.plist`).
    pub fn timer_file_name(self, label: &str) -> String {
        match self {
            Self::SystemdUser => {
                if label.ends_with(".timer") {
                    label.to_string()
                } else {
                    format!("{label}.timer")
                }
            }
            Self::LaunchdAqua => self.service_file_name(label),
        }
    }
}

/// Service lifetime model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceKind {
    Simple,
    Oneshot { remain_after_exit: bool },
}

/// Restart policy for a supervised service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartPolicy {
    No,
    OnFailure { sec: u32 },
    Always { sec: u32 },
}

/// Process-stopping scope on systemd (`KillMode=`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillMode {
    Process,
    Mixed,
    ControlGroup,
}

/// Activation target for the installed unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceTarget {
    Default,
    Graphical,
    Timers,
}

/// Calendar recurrence for scheduled tasks (systemd `.timer` / launchd
/// `StartCalendarInterval`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CalendarSchedule {
    Daily { hour: u8, minute: u8 },
    EveryHours(u8),
}

impl CalendarSchedule {
    pub fn on_calendar(self) -> String {
        match self {
            Self::Daily { hour, minute } => format!("*-*-* {hour:02}:{minute:02}:00"),
            Self::EveryHours(24) => "*-*-* 00:00:00".to_string(),
            Self::EveryHours(h) => format!("*-*-* 00/{h}:00:00"),
        }
    }

    /// Expands this schedule into launchd `(Hour, Minute)` trigger slots.
    pub fn launchd_intervals(self) -> Vec<(u8, u8)> {
        match self {
            Self::Daily { hour, minute } => vec![(hour, minute)],
            Self::EveryHours(h) => {
                let step = h.clamp(1, 24);
                let mut slots = Vec::new();
                let mut hour = 0u8;
                while hour < 24 {
                    slots.push((hour, 0));
                    hour = hour.saturating_add(step);
                }
                slots
            }
        }
    }
}

/// Declarative specification of a user-level OS service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceSpec {
    /// Service name without suffix on Linux (e.g. `"rmuxai-bus"`) or reverse-DNS
    /// label on macOS (e.g. `"com.rmuxai.bus"`).
    pub label: String,
    pub description: String,
    /// Primary executable + arguments (`ExecStart=` / `ProgramArguments`).
    pub argv: Vec<String>,
    /// Ignore failure (`-` prefix in systemd `ExecStart=-...`) on the primary command.
    pub ignore_exit_failure: bool,
    /// Additional commands for multi-command oneshot units (e.g. `rmuxai-resume`).
    /// Each tuple is `(argv, ignore_exit_failure)`.
    pub extra_commands: Vec<(Vec<String>, bool)>,
    pub workdir: Option<String>,
    pub env: Vec<(String, String)>,
    pub kind: ServiceKind,
    pub restart: RestartPolicy,
    pub kill_mode: Option<KillMode>,
    pub target: Option<ServiceTarget>,
    pub after: Vec<String>,
    pub wants: Vec<String>,
    pub part_of: Vec<String>,
    pub memory_high: Option<String>,
    pub memory_max: Option<String>,
    /// macOS `LimitLoadToSessionType` (e.g. `"Aqua"`).
    pub session_type: Option<String>,
    pub run_at_load: bool,
    pub stderr_path: Option<String>,
    pub calendar: Option<CalendarSchedule>,
    pub timer_description: Option<String>,
    pub randomized_delay_sec: Option<u32>,
}

impl ServiceSpec {
    pub fn new(
        label: impl Into<String>,
        description: impl Into<String>,
        argv: Vec<String>,
    ) -> Self {
        Self {
            label: label.into(),
            description: description.into(),
            argv,
            ignore_exit_failure: false,
            extra_commands: Vec::new(),
            workdir: None,
            env: Vec::new(),
            kind: ServiceKind::Simple,
            restart: RestartPolicy::No,
            kill_mode: None,
            target: Some(ServiceTarget::Default),
            after: Vec::new(),
            wants: Vec::new(),
            part_of: Vec::new(),
            memory_high: None,
            memory_max: None,
            session_type: None,
            run_at_load: true,
            stderr_path: None,
            calendar: None,
            timer_description: None,
            randomized_delay_sec: None,
        }
    }
}

/// Validates a token going into a systemd unit directive: systemd would split
/// at whitespace, expand `%` specifiers, or interpret quotes and backslashes.
pub fn validate_systemd_value(what: &str, v: &str) -> Result<()> {
    if v.is_empty() {
        bail!("{what} is empty");
    }
    if let Some(c) = v
        .chars()
        .find(|c| c.is_whitespace() || c.is_control() || matches!(c, '%' | '"' | '\'' | '\\'))
    {
        bail!("{what} {v:?} has {c:?} in it, which a systemd unit would misread");
    }
    Ok(())
}

/// Validates a value going into an XML plist string element (no NUL or ASCII
/// control characters other than tab/newline).
pub fn validate_plist_value(what: &str, v: &str) -> Result<()> {
    if v.is_empty() {
        bail!("{what} is empty");
    }
    if let Some(c) = v
        .chars()
        .find(|c| c.is_control() && !matches!(c, '\t' | '\n'))
    {
        bail!("{what} {v:?} has control character {c:?}, which a launchd plist refuses");
    }
    Ok(())
}

/// Escapes XML text for plist `<string>` and `<key>` elements.
pub fn escape_xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(c),
        }
    }
    out
}

/// Unescapes the 5 standard XML character entities used in plists.
pub fn unescape_xml(s: &str) -> String {
    s.replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

/// Single-quotes a shell token for POSIX `/bin/sh -c` (used when wrapping a
/// multi-command oneshot LaunchAgent on macOS).
pub fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

/// Renders a Linux `systemd --user` `.service` unit from `spec`.
pub fn render_systemd_service(spec: &ServiceSpec) -> Result<String> {
    if spec.argv.is_empty() && spec.extra_commands.is_empty() {
        bail!("service {:?} has no ExecStart commands", spec.label);
    }
    if spec.description.contains(['\r', '\n']) {
        bail!("Description {:?} must be a single line", spec.description);
    }
    for (field, vals) in [
        ("PartOf", &spec.part_of),
        ("After", &spec.after),
        ("Wants", &spec.wants),
    ] {
        for v in vals {
            validate_systemd_value(field, v)?;
        }
    }
    let mut out = String::new();
    out.push_str("[Unit]\n");
    out.push_str(&format!("Description={}\n", spec.description));
    if !spec.part_of.is_empty() {
        out.push_str(&format!("PartOf={}\n", spec.part_of.join(" ")));
    }
    if !spec.after.is_empty() {
        out.push_str(&format!("After={}\n", spec.after.join(" ")));
    }
    if !spec.wants.is_empty() {
        out.push_str(&format!("Wants={}\n", spec.wants.join(" ")));
    }
    out.push('\n');
    out.push_str("[Service]\n");
    match spec.kind {
        ServiceKind::Simple => out.push_str("Type=simple\n"),
        ServiceKind::Oneshot { remain_after_exit } => {
            out.push_str("Type=oneshot\n");
            if remain_after_exit {
                out.push_str("RemainAfterExit=yes\n");
            }
        }
    }
    if let Some(km) = spec.kill_mode {
        let km_str = match km {
            KillMode::Process => "process",
            KillMode::Mixed => "mixed",
            KillMode::ControlGroup => "control-group",
        };
        if matches!(spec.kind, ServiceKind::Oneshot { .. }) {
            out.push_str(&format!("KillMode={km_str}\n"));
        }
    }
    if let Some(wd) = &spec.workdir {
        validate_systemd_value("WorkingDirectory", wd)?;
        out.push_str(&format!("WorkingDirectory={wd}\n"));
    }
    for (k, v) in &spec.env {
        validate_systemd_value("Environment key", k)?;
        validate_systemd_value(k, v)?;
        out.push_str(&format!("Environment={k}={v}\n"));
    }
    if !spec.argv.is_empty() {
        for tok in &spec.argv {
            validate_systemd_value("ExecStart token", tok)?;
        }
        let prefix = if spec.ignore_exit_failure { "-" } else { "" };
        out.push_str(&format!("ExecStart={prefix}{}\n", spec.argv.join(" ")));
    }
    for (cmd, ignore) in &spec.extra_commands {
        if cmd.is_empty() {
            continue;
        }
        for tok in cmd {
            validate_systemd_value("ExecStart token", tok)?;
        }
        let prefix = if *ignore { "-" } else { "" };
        out.push_str(&format!("ExecStart={prefix}{}\n", cmd.join(" ")));
    }
    match spec.restart {
        RestartPolicy::No => {}
        RestartPolicy::OnFailure { sec } => {
            out.push_str("Restart=on-failure\n");
            out.push_str(&format!("RestartSec={sec}\n"));
        }
        RestartPolicy::Always { sec } => {
            out.push_str("Restart=always\n");
            out.push_str(&format!("RestartSec={sec}\n"));
        }
    }
    if let Some(km) = spec.kill_mode
        && matches!(spec.kind, ServiceKind::Simple)
    {
        let km_str = match km {
            KillMode::Process => "process",
            KillMode::Mixed => "mixed",
            KillMode::ControlGroup => "control-group",
        };
        out.push_str(&format!("KillMode={km_str}\n"));
    }
    if let Some(mh) = &spec.memory_high {
        validate_systemd_value("MemoryHigh", mh)?;
        out.push_str(&format!("MemoryHigh={mh}\n"));
    }
    if let Some(mm) = &spec.memory_max {
        validate_systemd_value("MemoryMax", mm)?;
        out.push_str(&format!("MemoryMax={mm}\n"));
    }
    if let Some(target) = spec.target {
        let tgt = match target {
            ServiceTarget::Default => "default.target",
            ServiceTarget::Graphical => "graphical-session.target",
            ServiceTarget::Timers => "timers.target",
        };
        out.push_str(&format!("\n[Install]\nWantedBy={tgt}\n"));
    }
    Ok(out)
}

/// Renders a Linux `systemd --user` `.timer` unit for a scheduled `ServiceSpec`.
pub fn render_systemd_timer(spec: &ServiceSpec) -> Result<String> {
    let Some(cal) = spec.calendar else {
        bail!(
            "service {:?} has no calendar schedule for timer",
            spec.label
        );
    };
    let desc = spec
        .timer_description
        .as_deref()
        .unwrap_or(spec.description.as_str());
    let mut out = format!(
        "[Unit]\n\
         Description={desc}\n\
         \n\
         [Timer]\n\
         OnCalendar={}\n\
         Persistent=true\n",
        cal.on_calendar()
    );
    if let Some(delay) = spec.randomized_delay_sec {
        out.push_str(&format!("RandomizedDelaySec={delay}\n"));
    }
    out.push_str("\n[Install]\nWantedBy=timers.target\n");
    Ok(out)
}

/// Renders a macOS `launchd` LaunchAgent XML `.plist` from `spec`.
pub fn render_launchd_plist(spec: &ServiceSpec) -> Result<String> {
    validate_plist_value("Label", &spec.label)?;
    let mut program_args: Vec<String> = Vec::new();
    if spec.extra_commands.is_empty() {
        if spec.argv.is_empty() {
            bail!("service {:?} has no ProgramArguments", spec.label);
        }
        for tok in &spec.argv {
            validate_plist_value("ProgramArguments item", tok)?;
            program_args.push(tok.clone());
        }
    } else {
        // Multi-command oneshot: run sequentially under /bin/sh -c so every
        // command executes in order even when one exits non-zero.
        let mut parts = Vec::new();
        if !spec.argv.is_empty() {
            let line = spec
                .argv
                .iter()
                .map(|a| sh_quote(a))
                .collect::<Vec<_>>()
                .join(" ");
            parts.push(if spec.ignore_exit_failure {
                format!("{line} || true")
            } else {
                line
            });
        }
        for (cmd, ignore) in &spec.extra_commands {
            if cmd.is_empty() {
                continue;
            }
            let line = cmd
                .iter()
                .map(|a| sh_quote(a))
                .collect::<Vec<_>>()
                .join(" ");
            parts.push(if *ignore {
                format!("{line} || true")
            } else {
                line
            });
        }
        if parts.is_empty() {
            bail!("service {:?} has no ProgramArguments", spec.label);
        }
        program_args = vec!["/bin/sh".into(), "-c".into(), parts.join("; ")];
    }

    let mut out = String::new();
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    out.push_str("<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n");
    out.push_str("<plist version=\"1.0\">\n<dict>\n");
    out.push_str(&format!(
        "\t<key>Label</key>\n\t<string>{}</string>\n",
        escape_xml(&spec.label)
    ));
    out.push_str("\t<key>ProgramArguments</key>\n\t<array>\n");
    for arg in &program_args {
        out.push_str(&format!("\t\t<string>{}</string>\n", escape_xml(arg)));
    }
    out.push_str("\t</array>\n");

    if let Some(wd) = &spec.workdir {
        validate_plist_value("WorkingDirectory", wd)?;
        out.push_str(&format!(
            "\t<key>WorkingDirectory</key>\n\t<string>{}</string>\n",
            escape_xml(wd)
        ));
    }

    if let Some(st) = &spec.session_type {
        validate_plist_value("LimitLoadToSessionType", st)?;
        out.push_str(&format!(
            "\t<key>LimitLoadToSessionType</key>\n\t<string>{}</string>\n",
            escape_xml(st)
        ));
    }

    if spec.run_at_load && spec.calendar.is_none() {
        out.push_str("\t<key>RunAtLoad</key>\n\t<true/>\n");
    }

    if spec.kill_mode == Some(KillMode::Process) {
        out.push_str("\t<key>AbandonProcessGroup</key>\n\t<true/>\n");
    }

    match spec.restart {
        RestartPolicy::No => {}
        RestartPolicy::Always { .. } => {
            out.push_str("\t<key>KeepAlive</key>\n\t<true/>\n");
        }
        RestartPolicy::OnFailure { .. } => {
            out.push_str(
                "\t<key>KeepAlive</key>\n\t<dict>\n\t\t<key>SuccessfulExit</key>\n\t\t<false/>\n\t</dict>\n",
            );
        }
    }

    if let Some(cal) = spec.calendar {
        let slots = cal.launchd_intervals();
        out.push_str("\t<key>StartCalendarInterval</key>\n");
        if slots.len() == 1 {
            let (h, m) = slots[0];
            out.push_str(&format!(
                "\t<dict>\n\t\t<key>Hour</key>\n\t\t<integer>{h}</integer>\n\t\t<key>Minute</key>\n\t\t<integer>{m}</integer>\n\t</dict>\n"
            ));
        } else {
            out.push_str("\t<array>\n");
            for (h, m) in slots {
                out.push_str(&format!(
                    "\t\t<dict>\n\t\t\t<key>Hour</key>\n\t\t\t<integer>{h}</integer>\n\t\t\t<key>Minute</key>\n\t\t\t<integer>{m}</integer>\n\t\t</dict>\n"
                ));
            }
            out.push_str("\t</array>\n");
        }
    }

    if !spec.env.is_empty() {
        out.push_str("\t<key>EnvironmentVariables</key>\n\t<dict>\n");
        for (k, v) in &spec.env {
            validate_plist_value("EnvironmentVariables key", k)?;
            validate_plist_value(k, v)?;
            out.push_str(&format!(
                "\t\t<key>{}</key>\n\t\t<string>{}</string>\n",
                escape_xml(k),
                escape_xml(v)
            ));
        }
        out.push_str("\t</dict>\n");
    }

    if let Some(err) = &spec.stderr_path {
        validate_plist_value("StandardErrorPath", err)?;
        out.push_str(&format!(
            "\t<key>StandardErrorPath</key>\n\t<string>{}</string>\n",
            escape_xml(err)
        ));
    }

    out.push_str("</dict>\n</plist>\n");
    Ok(out)
}

/// Reads the first executable token from a systemd `.service` file's `ExecStart=`.
pub fn parse_systemd_exec_binary(unit: &str) -> Option<String> {
    unit.lines().find_map(|l| {
        let cmd = l.strip_prefix("ExecStart=")?;
        cmd.trim_start_matches('-')
            .split_whitespace()
            .next()
            .map(str::to_string)
    })
}

/// Reads the `<string>` entries inside `<key>ProgramArguments</key><array>...</array>`
/// from a launchd XML plist.
pub fn parse_launchd_program_args(plist: &str) -> Vec<String> {
    let Some(idx) = plist.find("<key>ProgramArguments</key>") else {
        return Vec::new();
    };
    let rest = &plist[idx..];
    let Some(arr_start) = rest.find("<array>") else {
        return Vec::new();
    };
    let after_arr = &rest[arr_start + "<array>".len()..];
    let Some(arr_end) = after_arr.find("</array>") else {
        return Vec::new();
    };
    let body = &after_arr[..arr_end];
    let mut args = Vec::new();
    let mut cursor = body;
    while let Some(s) = cursor.find("<string>") {
        let after_s = &cursor[s + "<string>".len()..];
        let Some(e) = after_s.find("</string>") else {
            break;
        };
        args.push(unescape_xml(&after_s[..e]));
        cursor = &after_s[e + "</string>".len()..];
    }
    args
}

/// Reads the primary binary path from either a systemd unit or a launchd plist.
pub fn parse_installed_binary(platform: Platform, content: &str) -> Option<String> {
    match platform {
        Platform::SystemdUser => parse_systemd_exec_binary(content),
        Platform::LaunchdAqua => {
            let args = parse_launchd_program_args(content);
            if args.len() == 3 && args[0] == "/bin/sh" && args[1] == "-c" {
                // Multi-command oneshot wrapper: extract first single-quoted token.
                let script = args[2].trim_start();
                if let Some(rest) = script.strip_prefix('\'')
                    && let Some(end) = rest.find('\'')
                    && end > 0
                {
                    return Some(rest[..end].to_string());
                }
            }
            args.into_iter().next()
        }
    }
}

/// Reads `<key>Label</key><string>...</string>` from a launchd XML plist.
pub fn parse_launchd_label(plist: &str) -> Option<String> {
    let idx = plist.find("<key>Label</key>")?;
    let rest = &plist[idx + "<key>Label</key>".len()..];
    let s = rest.find("<string>")?;
    let after_s = &rest[s + "<string>".len()..];
    let e = after_s.find("</string>")?;
    Some(unescape_xml(&after_s[..e]))
}

/// One ordered mutation or command step in a service install/remove plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Write(PathBuf, String),
    Remove(PathBuf),
    /// A command; `tolerate_failure == true` ignores a non-zero exit (e.g.
    /// disabling or booting out a unit the service manager no longer knows).
    Run(Vec<String>, bool),
    /// macOS: `launchctl bootout gui/<uid>/<label>` (tolerating not-loaded)
    /// followed by waiting until `launchctl print` confirms the job is gone so
    /// an immediately following `bootstrap` cannot race into `EIO`.
    LaunchdBootoutWait {
        uid: u32,
        label: String,
    },
}

/// Formats steps for `--dry-run` output (preserving `bus_service` &
/// `dream_schedule` formatting).
pub fn format_steps(steps: &[Step]) -> String {
    let mut out = String::new();
    for s in steps {
        match s {
            Step::Write(path, content) => {
                out.push_str(&format!("Would write {}:\n", path.display()));
                for l in content.lines() {
                    out.push_str(&format!("  {l}\n"));
                }
            }
            Step::Remove(path) => out.push_str(&format!("Would remove {}\n", path.display())),
            Step::Run(c, _) => out.push_str(&format!("Would run: {}\n", c.join(" "))),
            Step::LaunchdBootoutWait { uid, label } => out.push_str(&format!(
                "Would run: {} (wait until unloaded)\n",
                launchctl_bootout(*uid, label).join(" ")
            )),
        }
    }
    out
}

/// Command execution seam for `systemctl`, `loginctl`, `journalctl`, and
/// `launchctl` so every workflow is unit-testable without touching live OS
/// services.
pub trait ServiceRunner {
    /// Runs `argv` and returns `(succeeded, stdout_or_stderr)`.
    fn run(&self, argv: &[String]) -> (bool, String);
}

/// Real OS process runner.
pub struct SystemRunner;

impl ServiceRunner for SystemRunner {
    fn run(&self, argv: &[String]) -> (bool, String) {
        let Some((prog, args)) = argv.split_first() else {
            return (false, "empty command".to_string());
        };
        match Command::new(prog).args(args).output() {
            Err(e) => (false, format!("running {prog}: {e}")),
            Ok(out) => {
                let text = |b: &[u8]| String::from_utf8_lossy(b).trim().to_string();
                if out.status.success() {
                    return (true, text(&out.stdout));
                }
                let err = text(&out.stderr);
                (
                    false,
                    if err.is_empty() {
                        text(&out.stdout)
                    } else {
                        err
                    },
                )
            }
        }
    }
}

/// Runs a command through `runner`, bailing with its command line and stderr on failure.
pub fn must_run(runner: &dyn ServiceRunner, argv: &[String]) -> Result<String> {
    match runner.run(argv) {
        (true, out) => Ok(out),
        (false, err) => bail!("{} failed: {err}", argv.join(" ")),
    }
}

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Atomically writes `content` to `path` (`<path>.tmp.<pid>.<seq>` -> rename)
/// after creating parent directories.
pub fn write_atomic(path: &Path, content: &str) -> Result<()> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "unit".to_string());
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_file_name(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
    fs::write(&tmp, content).with_context(|| format!("writing {}", tmp.display()))?;
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("renaming {} to {}", tmp.display(), path.display()));
    }
    Ok(())
}

/// Executes an ordered list of [`Step`]s against the filesystem and `runner`.
pub fn execute_steps(steps: &[Step], runner: &dyn ServiceRunner) -> Result<()> {
    for s in steps {
        match s {
            Step::Write(path, content) => write_atomic(path, content)?,
            Step::Remove(path) => match fs::remove_file(path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e).with_context(|| format!("removing {}", path.display())),
            },
            Step::Run(argv, tolerate) => {
                if let Err(e) = must_run(runner, argv)
                    && !tolerate
                {
                    return Err(e);
                }
            }
            Step::LaunchdBootoutWait { uid, label } => {
                launchctl_bootout_and_wait(*uid, label, runner)?;
            }
        }
    }
    Ok(())
}

/// Per-user macOS stderr log path (`~/Library/Logs/<label>.err` when
/// `agents_dir` is `~/Library/LaunchAgents`) instead of predictable `/tmp`
/// paths in a shared directory.
pub fn macos_log_path(agents_dir: &Path, label: &str) -> PathBuf {
    agents_dir
        .parent()
        .unwrap_or(agents_dir)
        .join("Logs")
        .join(format!("{label}.err"))
}

/// Runs `launchctl bootout gui/<uid>/<label>` (tolerating not-loaded) and waits
/// until `launchctl print` confirms the job is gone so an immediate `bootstrap`
/// cannot fail with `EIO` (5: Input/output error).
pub fn launchctl_bootout_and_wait(uid: u32, label: &str, runner: &dyn ServiceRunner) -> Result<()> {
    // Match launchd's default 20s ExitTimeOut; returns immediately when unloaded.
    launchctl_bootout_and_wait_with_delay(uid, label, runner, 400, Duration::from_millis(50))
}

/// Parameterized [`launchctl_bootout_and_wait`] for zero-sleep unit tests.
pub fn launchctl_bootout_and_wait_with_delay(
    uid: u32,
    label: &str,
    runner: &dyn ServiceRunner,
    max_polls: usize,
    poll_delay: Duration,
) -> Result<()> {
    let _ = runner.run(&launchctl_bootout(uid, label));
    for attempt in 0..=max_polls {
        if query_unit_state(Platform::LaunchdAqua, label, uid, runner) == UnitState::NotLoaded {
            return Ok(());
        }
        if attempt < max_polls && !poll_delay.is_zero() {
            std::thread::sleep(poll_delay);
        }
    }
    bail!(
        "timed out waiting for launchd to unload {}/{label}",
        launchctl_domain(uid)
    )
}

/// Builds a `systemctl --user <args...>` command vector.
pub fn systemctl(args: &[&str]) -> Vec<String> {
    std::iter::once("systemctl")
        .chain(std::iter::once("--user"))
        .chain(args.iter().copied())
        .map(String::from)
        .collect()
}

/// Current process effective UID (used for `loginctl` and `launchctl gui/<uid>`).
pub fn current_uid() -> u32 {
    // SAFETY: getuid has no failure mode on POSIX.
    unsafe { libc::getuid() }
}

/// macOS `launchd` GUI domain target (`gui/<uid>`).
pub fn launchctl_domain(uid: u32) -> String {
    format!("gui/{uid}")
}

/// `launchctl bootstrap gui/<uid> <plist>`
pub fn launchctl_bootstrap(uid: u32, plist: &Path) -> Vec<String> {
    vec![
        "launchctl".into(),
        "bootstrap".into(),
        launchctl_domain(uid),
        plist.to_string_lossy().into_owned(),
    ]
}

/// `launchctl bootout gui/<uid>/<label>`
pub fn launchctl_bootout(uid: u32, label: &str) -> Vec<String> {
    vec![
        "launchctl".into(),
        "bootout".into(),
        format!("{}/{label}", launchctl_domain(uid)),
    ]
}

/// `launchctl kickstart [-k] gui/<uid>/<label>`
pub fn launchctl_kickstart(uid: u32, label: &str, kill_existing: bool) -> Vec<String> {
    let mut cmd = vec!["launchctl".into(), "kickstart".into()];
    if kill_existing {
        cmd.push("-k".into());
    }
    cmd.push(format!("{}/{label}", launchctl_domain(uid)));
    cmd
}

/// `launchctl print gui/<uid>/<label>`
pub fn launchctl_print(uid: u32, label: &str) -> Vec<String> {
    vec![
        "launchctl".into(),
        "print".into(),
        format!("{}/{label}", launchctl_domain(uid)),
    ]
}

/// Queries Linux `loginctl show-user <uid> --property=Linger --value`.
pub fn linger_enabled(uid: u32, runner: &dyn ServiceRunner) -> Option<bool> {
    let uid_s = uid.to_string();
    let argv: Vec<String> = [
        "loginctl",
        "show-user",
        &uid_s,
        "--property=Linger",
        "--value",
    ]
    .map(String::from)
    .to_vec();
    match runner.run(&argv) {
        (true, out) => match out.trim() {
            "yes" => Some(true),
            "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

/// Queries macOS `launchctl managername` (e.g. `"Aqua"` vs `"Background"`).
pub fn launchd_manager_name(runner: &dyn ServiceRunner) -> Option<String> {
    let argv = vec!["launchctl".to_string(), "managername".to_string()];
    match runner.run(&argv) {
        (true, out) => {
            let trimmed = out.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        _ => None,
    }
}

/// Normalized runtime state for a user service across Linux & macOS.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UnitState {
    Active,
    Inactive,
    Failed,
    NotLoaded,
    Unknown(String),
}

impl UnitState {
    pub fn as_label(&self) -> &str {
        match self {
            Self::Active => "active",
            Self::Inactive => "inactive",
            Self::Failed => "failed",
            Self::NotLoaded => "not-loaded",
            Self::Unknown(s) => s.as_str(),
        }
    }
}

/// Queries a unit/LaunchAgent's current state on `platform`.
pub fn query_unit_state(
    platform: Platform,
    name_or_label: &str,
    uid: u32,
    runner: &dyn ServiceRunner,
) -> UnitState {
    match platform {
        Platform::SystemdUser => {
            let (_, out) = runner.run(&systemctl(&["is-active", name_or_label]));
            match out.lines().next().map(str::trim) {
                Some("active") => UnitState::Active,
                Some("inactive") => UnitState::Inactive,
                Some("failed") => UnitState::Failed,
                Some(w) if !w.is_empty() && !w.contains(' ') => UnitState::Unknown(w.to_string()),
                _ => UnitState::Unknown("unknown".to_string()),
            }
        }
        Platform::LaunchdAqua => {
            let (ok, out) = runner.run(&launchctl_print(uid, name_or_label));
            if !ok {
                return UnitState::NotLoaded;
            }
            for line in out.lines() {
                let trimmed = line.trim();
                if let Some(rest) = trimmed.strip_prefix("state = ") {
                    return match rest.trim() {
                        "running" => UnitState::Active,
                        "waiting" | "not running" => UnitState::Inactive,
                        other => UnitState::Unknown(other.to_string()),
                    };
                }
            }
            UnitState::Inactive
        }
    }
}

/// Canonical macOS Aqua LaunchAgent spec for `g3d-termd --ns <ns> --idle-exit 0`.
pub fn termd_launchd_spec(
    agents_dir: &Path,
    prefix: &str,
    ns: &str,
    termd_bin: &str,
    path_env: &str,
) -> Result<ServiceSpec> {
    if ns.is_empty()
        || !ns
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
    {
        bail!("invalid termd namespace {ns:?}");
    }
    let label = format!("com.{prefix}.termd-{ns}");
    let mut spec = ServiceSpec::new(
        label.clone(),
        format!("{prefix} g3d-termd namespace {ns}"),
        vec![
            termd_bin.to_string(),
            "--ns".into(),
            ns.to_string(),
            "--idle-exit".into(),
            "0".into(),
        ],
    );
    spec.session_type = Some("Aqua".into());
    spec.run_at_load = true;
    spec.restart = RestartPolicy::Always { sec: 2 };
    spec.env.push(("PATH".into(), path_env.to_string()));
    spec.stderr_path = Some(
        macos_log_path(agents_dir, &label)
            .to_string_lossy()
            .into_owned(),
    );
    Ok(spec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    type ReplyFn = Box<dyn Fn(&[String]) -> (bool, String)>;

    struct MockRunner {
        log: RefCell<Vec<Vec<String>>>,
        reply: ReplyFn,
    }

    impl MockRunner {
        fn with(f: impl Fn(&[String]) -> (bool, String) + 'static) -> Self {
            Self {
                log: RefCell::new(Vec::new()),
                reply: Box::new(f),
            }
        }
    }

    impl ServiceRunner for MockRunner {
        fn run(&self, argv: &[String]) -> (bool, String) {
            self.log.borrow_mut().push(argv.to_vec());
            (self.reply)(argv)
        }
    }

    #[test]
    fn renders_systemd_bus_and_resume_matching_expected_format() {
        let mut bus = ServiceSpec::new(
            "rmuxai-bus",
            "rmuxai agent bus (agent bus run)",
            vec![
                "/opt/agent".into(),
                "bus".into(),
                "run".into(),
                "--saved".into(),
            ],
        );
        bus.workdir = Some("/opt".into());
        bus.env.push(("PATH".into(), "/usr/bin".into()));
        bus.restart = RestartPolicy::OnFailure { sec: 5 };
        bus.kill_mode = Some(KillMode::Process);
        let text = render_systemd_service(&bus).unwrap();
        assert_eq!(
            text,
            "[Unit]\n\
             Description=rmuxai agent bus (agent bus run)\n\
             \n\
             [Service]\n\
             Type=simple\n\
             WorkingDirectory=/opt\n\
             Environment=PATH=/usr/bin\n\
             ExecStart=/opt/agent bus run --saved\n\
             Restart=on-failure\n\
             RestartSec=5\n\
             KillMode=process\n\
             \n\
             [Install]\n\
             WantedBy=default.target\n"
        );
        assert_eq!(
            parse_installed_binary(Platform::SystemdUser, &text).as_deref(),
            Some("/opt/agent")
        );

        let mut res = ServiceSpec::new(
            "rmuxai-resume",
            "rmuxai: resume agents after a boot (agent resume)",
            Vec::new(),
        );
        res.after.push("rmuxai-bus.service".into());
        res.wants.push("rmuxai-bus.service".into());
        res.kind = ServiceKind::Oneshot {
            remain_after_exit: true,
        };
        res.kill_mode = Some(KillMode::Process);
        res.workdir = Some("/opt".into());
        res.env.push(("PATH".into(), "/usr/bin".into()));
        res.extra_commands.push((
            vec!["/opt/agent".into(), "resume".into(), "lead".into()],
            true,
        ));
        let rtext = render_systemd_service(&res).unwrap();
        assert!(rtext.contains("RemainAfterExit=yes\n"));
        assert!(rtext.contains("ExecStart=-/opt/agent resume lead\n"));
    }

    #[test]
    fn renders_launchd_bus_termd_and_calendar_plists_and_parses_back() {
        let mut bus = ServiceSpec::new(
            "com.rmuxai.bus",
            "rmuxai agent bus",
            vec![
                "/opt/rmuxai/bin/agent".into(),
                "bus".into(),
                "run".into(),
                "--saved".into(),
            ],
        );
        bus.workdir = Some("/opt/rmuxai/bin".into());
        bus.session_type = Some("Aqua".into());
        bus.restart = RestartPolicy::OnFailure { sec: 5 };
        bus.kill_mode = Some(KillMode::Process);
        bus.env.push(("PATH".into(), "/usr/bin:/opt/a&b".into()));
        let agents_dir = Path::new("/opt/rmuxai/Library/LaunchAgents");
        bus.stderr_path = Some(
            macos_log_path(agents_dir, "com.rmuxai.bus")
                .to_string_lossy()
                .into_owned(),
        );
        let plist = render_launchd_plist(&bus).unwrap();
        assert!(plist.contains("<string>com.rmuxai.bus</string>"));
        assert!(plist.contains("<key>LimitLoadToSessionType</key>\n\t<string>Aqua</string>"));
        assert!(plist.contains("<key>AbandonProcessGroup</key>\n\t<true/>"));
        assert!(plist.contains("<key>SuccessfulExit</key>\n\t\t<false/>"));
        assert!(plist.contains("/usr/bin:/opt/a&amp;b"));
        assert!(plist.contains("/opt/rmuxai/Library/Logs/com.rmuxai.bus.err"));
        assert_eq!(
            parse_launchd_label(&plist).as_deref(),
            Some("com.rmuxai.bus")
        );
        assert_eq!(
            parse_installed_binary(Platform::LaunchdAqua, &plist).as_deref(),
            Some("/opt/rmuxai/bin/agent")
        );

        let termd = termd_launchd_spec(
            agents_dir,
            "rmuxai",
            "agents",
            "/opt/rmuxai/bin/g3d-termd",
            "/opt/rmuxai/bin:/usr/bin",
        )
        .unwrap();
        let tplist = render_launchd_plist(&termd).unwrap();
        assert!(tplist.contains("<string>com.rmuxai.termd-agents</string>"));
        assert!(tplist.contains("<key>KeepAlive</key>\n\t<true/>"));
        assert!(tplist.contains("/opt/rmuxai/Library/Logs/com.rmuxai.termd-agents.err"));
        assert_eq!(
            parse_launchd_program_args(&tplist),
            vec![
                "/opt/rmuxai/bin/g3d-termd",
                "--ns",
                "agents",
                "--idle-exit",
                "0"
            ]
        );

        // Calendar schedule (every 6h -> 4 dict entries).
        let mut dream = ServiceSpec::new(
            "com.rmuxai.dream",
            "rmuxai dream",
            vec!["/opt/agent".into(), "dream".into(), "run".into()],
        );
        dream.calendar = Some(CalendarSchedule::EveryHours(6));
        dream.run_at_load = false;
        let dplist = render_launchd_plist(&dream).unwrap();
        assert!(dplist.contains("<key>StartCalendarInterval</key>\n\t<array>"));
        assert!(dplist.contains("<integer>18</integer>"));
        assert!(!dplist.contains("<key>RunAtLoad</key>"));
    }

    #[test]
    fn executes_steps_atomically_and_queries_states() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub/test.service");
        let runner = MockRunner::with(|argv| {
            if argv.first().map(String::as_str) == Some("launchctl") && argv[1] == "print" {
                return (
                    true,
                    "gui/501/com.rmuxai.bus = {\n  state = running\n}\n".into(),
                );
            }
            if argv.first().map(String::as_str) == Some("systemctl") && argv[2] == "is-active" {
                return (true, "active".into());
            }
            (true, String::new())
        });
        let steps = vec![
            Step::Write(path.clone(), "hello\n".into()),
            Step::Run(systemctl(&["daemon-reload"]), false),
        ];
        execute_steps(&steps, &runner).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "hello\n");
        assert_eq!(
            query_unit_state(Platform::SystemdUser, "rmuxai-bus.service", 1000, &runner),
            UnitState::Active
        );
        assert_eq!(
            query_unit_state(Platform::LaunchdAqua, "com.rmuxai.bus", 501, &runner),
            UnitState::Active
        );
        execute_steps(&[Step::Remove(path.clone())], &runner).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn launchctl_bootout_waits_until_not_loaded_and_errors_on_timeout() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let probes = std::sync::Arc::new(AtomicUsize::new(0));
        let p_clone = std::sync::Arc::clone(&probes);
        let runner = MockRunner::with(move |argv| {
            if argv[1] == "bootout" {
                return (true, String::new());
            }
            if argv[1] == "print" {
                let n = p_clone.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    return (true, "state = running\n".into());
                }
                return (false, "Could not find service".into());
            }
            (true, String::new())
        });
        launchctl_bootout_and_wait_with_delay(501, "com.rmuxai.bus", &runner, 5, Duration::ZERO)
            .unwrap();
        assert_eq!(probes.load(Ordering::SeqCst), 3);

        // Stuck job times out cleanly instead of racing into bootstrap EIO.
        let stuck = MockRunner::with(|argv| {
            if argv[1] == "print" {
                (true, "state = running\n".into())
            } else {
                (true, String::new())
            }
        });
        let err =
            launchctl_bootout_and_wait_with_delay(501, "com.rmuxai.bus", &stuck, 2, Duration::ZERO)
                .unwrap_err();
        assert!(err.to_string().contains("timed out waiting for launchd"));
    }
}
