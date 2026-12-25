//! `agent bus stop`, `pause_bus_session`, and event-driven Ctrl-C / SIGTERM /
//! SIGKILL teardown for the background bus session.

use std::path::PathBuf;
use std::time::Duration;

use agent_base::gostd::time::format_duration;
use agent_base::util::{ExitWatch, wait_exits};

use crate::cli::bus_service;
use crate::cli::command::{ArgRule, Def, Doc};
use crate::cli::root::Ctx;

use super::bus_session;
use super::connect::query_bus;
use super::proc::{WatchedBusProcesses, watch_bus_processes_in};
use super::start::{bus_session_env, bus_shell_argv, check_own_bus_session};

// `agent bus stop`

pub const BUS_STOP: Doc = Doc {
    use_line: "stop",
    short: "Stop the background bus",
    example: "  agent bus stop",
    args: ArgRule::None,
    ..Doc::DEFAULT
};

/// The flags and arguments of `agent bus stop`.
#[derive(clap::Args, Debug, Clone)]
pub struct BusStopArgs {
    /// The positional arguments, checked against BUS_STOP.args.
    #[arg(hide = true)]
    pub args: Vec<String>,
}

pub fn bus_stop_def() -> Def {
    leaf!(BUS_STOP, BusStopArgs, run_bus_stop)
}

pub fn run_bus_stop(ctx: &Ctx, _args: &BusStopArgs) -> anyhow::Result<()> {
    let session = bus_session();
    if !ctx.termd()?.session_exists(&session)? {
        if let Some(unit) = bus_service::running_unit(ctx) {
            bus_service::stop(&unit)?;
            return ctx.write_out(&format!(
                "Bus stopped (systemd unit {unit}: it starts again at boot, or with agent bus start)\n"
            ));
        }
        if query_bus(ctx, Duration::from_secs(1)).is_ok() {
            anyhow::bail!(
                "the bus is running, but not in session {session} (started with agent bus run?): stop it with Ctrl-C where it runs"
            );
        }
        anyhow::bail!(
            "no bus is running on host {} (no session {session}), so there is nothing to stop",
            ctx.cfg().host
        );
    }
    check_own_bus_session(ctx)?;
    stop_bus_session(ctx)?;
    ctx.write_out("Bus stopped\n")
}

/// Stops the bus running in its session and kills the session (agent bus
/// stop).
fn stop_bus_session(ctx: &Ctx) -> anyhow::Result<()> {
    stop_bus_session_with(ctx, false, BusStopTiming::default())
}

/// Stops the bus running in its session and leaves the session with a fresh
/// shell, preserving its starting environment, for run_bus_in to start it
/// again (restart, rename). If the old bus cannot be stopped, returns an error
/// without creating a fresh empty session.
pub fn pause_bus_session(ctx: &Ctx) -> anyhow::Result<()> {
    stop_bus_session_with(ctx, true, BusStopTiming::default())
}

/// Gives the bus session a fresh no-rc shell, or makes it again if it's gone.
pub(super) fn respawn_bus_session(ctx: &Ctx) -> anyhow::Result<()> {
    let session = bus_session();
    let termd = ctx.termd()?;
    let env = bus_session_env(ctx);
    let argv = bus_shell_argv();
    if let Err(e) = termd.respawn_pane_with_argv_and_env(&session, &argv, &env) {
        let fresh = |e: anyhow::Error| {
            e.context(format!(
                "the bus is stopped, but its session {session} couldn't get a fresh shell"
            ))
        };
        if !format!("{e:#}").contains("not found") {
            return Err(fresh(e));
        }
        termd
            .create_session_with_argv(&session, &argv, &env)
            .map_err(fresh)?;
    }
    Ok(())
}

/// How long Ctrl-C has to stop the bus before its session is killed and
/// SIGTERM is sent directly to any surviving watched bus processes.
/// agent bus run gives agent-busd 5s after SIGTERM, and agent-busd gives
/// its links 2s to close: this bounds a bus that hangs, and a working one
/// never reaches it.
const BUS_STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// How long surviving bus processes have after session kill + direct SIGTERM
/// before escalating to SIGKILL.
const BUS_KILL_TERM_TIMEOUT: Duration = Duration::from_secs(5);

/// How long surviving bus processes have after direct SIGKILL before giving up.
const BUS_KILL_SIGKILL_TIMEOUT: Duration = Duration::from_secs(5);

/// Timing budgets for stopping a running bus (tests shorten these).
#[derive(Debug, Clone, Copy)]
pub(super) struct BusStopTiming {
    pub(super) ctrl_c: Duration,
    pub(super) sigterm: Duration,
    pub(super) sigkill: Duration,
}

impl Default for BusStopTiming {
    fn default() -> Self {
        Self {
            ctrl_c: BUS_STOP_TIMEOUT,
            sigterm: BUS_KILL_TERM_TIMEOUT,
            sigkill: BUS_KILL_SIGKILL_TIMEOUT,
        }
    }
}

/// Stops the bus in `bus_session()` with event-driven escalation:
/// 1. Ctrl-C, waiting on kernel exit events up to `timing.ctrl_c`.
/// 2. If any watched process survives: kill `bus_session()` (without recreating
///    it yet) and send `SIGTERM` directly via [`ExitWatch::send_signal`] to
///    each verified surviving watch (reaching `setsid()`-detached `agent-busd`
///    on macOS where session kill cannot), waiting up to `timing.sigterm`.
/// 3. If any still survive: send `SIGKILL` via [`ExitWatch::send_signal`] and
///    wait up to `timing.sigkill`, cleaning up owned runtime files once exited.
///
/// Only recreates `bus_session()` (when `recreate_session` is true) once every
/// watched process has exited, so a failed stop never strands an empty session.
pub(super) fn stop_bus_session_with(
    ctx: &Ctx,
    recreate_session: bool,
    timing: BusStopTiming,
) -> anyhow::Result<()> {
    stop_bus_session_with_signaler(ctx, recreate_session, timing, |w, sig| w.send_signal(sig))
}

pub(super) fn stop_bus_session_with_signaler(
    ctx: &Ctx,
    recreate_session: bool,
    timing: BusStopTiming,
    mut signal_one: impl FnMut(&ExitWatch, i32) -> std::io::Result<bool>,
) -> anyhow::Result<()> {
    use std::io::Write;
    let session = bus_session();
    let termd = ctx.termd()?;
    let bus_dir = PathBuf::from(ctx.cfg().bus_dir());
    let watched = watch_bus_processes_in(&bus_dir, termd.as_ref(), &session).unwrap_or_else(|e| {
        let _ = writeln!(
            ctx.err(),
            "note: can't watch the bus's processes in session {session} ({e:#}), so this doesn't wait for them to exit"
        );
        WatchedBusProcesses {
            watches: Vec::new(),
            busd_owner: None,
            session_err: None,
        }
    });
    if let Some(e) = &watched.session_err {
        if watched.watches.is_empty() {
            let _ = writeln!(
                ctx.err(),
                "note: can't watch the bus's processes in session {session} ({e:#}), so this doesn't wait for them to exit"
            );
        } else {
            let _ = writeln!(
                ctx.err(),
                "note: can't watch the bus's processes in session {session} ({e:#}); still watching bus process {}",
                pid_list(&watched.watches),
            );
        }
    }
    let _ = termd.send_special_key(&session, "ctrl+c");
    let left = wait_exits(watched.watches, timing.ctrl_c).unwrap_or_else(|e| {
        let _ = writeln!(
            ctx.err(),
            "note: can't wait for the bus's processes in session {session} to exit ({e}), so this goes on without"
        );
        Vec::new()
    });
    if left.is_empty() {
        if recreate_session {
            return respawn_bus_session(ctx);
        }
        if let Err(e) = termd.kill_session(&session)
            && !format!("{e:#}").contains("not found")
        {
            return Err(e);
        }
        return Ok(());
    }

    let _ = writeln!(
        ctx.err(),
        "the bus in session {session} didn't stop within {} of Ctrl-C (still running: {}): killing its session and sending SIGTERM",
        format_duration(timing.ctrl_c),
        pid_list(&left),
    );

    // Snapshot the session's cwd/env before killing it so we can recreate it
    // ONLY after every old bus process has actually exited.
    let respawn_spec = if recreate_session {
        termd.session_respawn_spec(&session).ok().flatten()
    } else {
        None
    };

    if let Err(e) = termd.kill_session(&session)
        && !format!("{e:#}").contains("not found")
    {
        return Err(e);
    }

    signal_watched_bus_processes(ctx, &left, libc::SIGTERM, "SIGTERM", &mut signal_one);
    let left = wait_exits(left, timing.sigterm)
        .map_err(|e| anyhow::anyhow!("waiting for the old bus to exit after SIGTERM: {e}"))?;

    if left.is_empty() {
        if let Some(owner) = watched.busd_owner {
            agent_bus::remove_owned_runtime_files(&bus_dir, &owner);
        }
        let _ = writeln!(ctx.err(), "the old bus stopped after SIGTERM");
    } else {
        let _ = writeln!(
            ctx.err(),
            "the old bus still runs {} after SIGTERM (still running: {}): sending SIGKILL",
            format_duration(timing.sigterm),
            pid_list(&left),
        );
        signal_watched_bus_processes(ctx, &left, libc::SIGKILL, "SIGKILL", &mut signal_one);
        let left = wait_exits(left, timing.sigkill)
            .map_err(|e| anyhow::anyhow!("waiting for the old bus to exit after SIGKILL: {e}"))?;
        if !left.is_empty() {
            anyhow::bail!(
                "the old bus still runs {} after SIGKILL (processes {}): stop them before starting the bus again",
                format_duration(timing.sigkill),
                pid_list(&left),
            );
        }
        if let Some(owner) = watched.busd_owner {
            agent_bus::remove_owned_runtime_files(&bus_dir, &owner);
        }
        let _ = writeln!(ctx.err(), "the old bus stopped after SIGKILL");
    }

    if recreate_session {
        let env = bus_session_env(ctx);
        let argv = bus_shell_argv();
        let fresh = |e: anyhow::Error| {
            e.context(format!(
                "the bus is stopped, but its session {session} couldn't get a fresh shell"
            ))
        };
        match respawn_spec {
            Some(mut spec) => {
                spec.argv = Some(argv);
                termd
                    .create_session_from_spec(&session, &spec, &env)
                    .map_err(fresh)?;
            }
            None => termd
                .create_session_with_argv(&session, &argv, &env)
                .map_err(fresh)?,
        }
    }
    Ok(())
}

fn signal_watched_bus_processes(
    ctx: &Ctx,
    watches: &[ExitWatch],
    sig: i32,
    sig_name: &str,
    signal_one: &mut impl FnMut(&ExitWatch, i32) -> std::io::Result<bool>,
) {
    use std::io::Write;
    for w in watches {
        if let Err(e) = signal_one(w, sig) {
            let _ = writeln!(
                ctx.err(),
                "note: couldn't send {sig_name} to process {}: {e}",
                w.pid()
            );
        }
    }
}

/// The pids of watches, for a message: "12, 34".
fn pid_list(watches: &[ExitWatch]) -> String {
    watches
        .iter()
        .map(|w| w.pid().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}
