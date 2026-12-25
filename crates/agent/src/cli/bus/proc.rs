//! Process-tree inspection, `agent-busd` PID/executable verification,
//! stale-binary detection, and kernel exit-watch setup for the bus session.

use std::ffi::OsStr;
use std::path::Path;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
use std::path::PathBuf;

use agent_base::util::ExitWatch;

/// Whether `agent bus run` runs in session (a process under its shell whose
/// command line has the words "bus run"): Some(false) if the session is gone
/// or nothing under it does, None if the processes, or a command line under
/// the shell, can't be read.
pub fn bus_runs_in(termd: &dyn agent_termd::Ops, session: &str) -> Option<bool> {
    let pane = match termd.first_pane(session) {
        Ok(p) => p,
        Err(_) => {
            return match termd.session_exists(session) {
                Ok(false) => Some(false),
                _ => None,
            };
        }
    };
    if pane.pid <= 0 {
        return None;
    }
    let tree = agent_base::util::read_proc_tree().ok()?;
    bus_runs_in_tree(&tree, pane.pid, agent_base::util::proc_args_state)
}

/// Pure core of [`bus_runs_in`]: inspects descendants of `root_pid` in `tree`
/// using `read_args`. A descendant that has already exited (`ProcArgs::Gone`)
/// between the tree snapshot and argument read is ignored rather than treated
/// as unreadable.
pub(super) fn bus_runs_in_tree(
    tree: &agent_base::util::ProcTree,
    root_pid: i32,
    mut read_args: impl FnMut(i32) -> agent_base::util::ProcArgs,
) -> Option<bool> {
    let mut unreadable = false;
    for &pid in tree.keys() {
        if !tree.depth(pid, root_pid).is_some_and(|d| d > 0) {
            continue;
        }
        match read_args(pid) {
            agent_base::util::ProcArgs::Args(args) if is_bus_run_args(&args) => return Some(true),
            agent_base::util::ProcArgs::Args(_) | agent_base::util::ProcArgs::Gone => {}
            agent_base::util::ProcArgs::Unreadable => unreadable = true,
        }
    }
    (!unreadable).then_some(false)
}

/// The processes of the bus in session: everything under its shell (the
/// session runs only the bus: `agent bus run` and the agent-busd under it),
/// read at one moment, with no command line read (macOS reads those with a
/// ps that can be slow). None runs if the session is gone.
pub(super) fn bus_processes_in(
    termd: &dyn agent_termd::Ops,
    session: &str,
) -> anyhow::Result<Vec<i32>> {
    let pane = match termd.first_pane(session) {
        Ok(p) => p,
        Err(e) => {
            return match termd.session_exists(session) {
                Ok(false) => Ok(Vec::new()),
                _ => Err(e),
            };
        }
    };
    if pane.pid <= 0 {
        anyhow::bail!("session {session} reports no shell process");
    }
    let tree = agent_base::util::read_proc_tree()?;
    let mut pids: Vec<i32> = tree
        .keys()
        .copied()
        .filter(|&pid| tree.depth(pid, pane.pid).is_some_and(|d| d > 0))
        .collect();
    pids.sort_unstable();
    Ok(pids)
}

/// Watched bus processes and, when `busd.ready` identifies our running
/// `agent-busd`, its [`agent_bus::RuntimeOwner`] so a forced `SIGKILL` can
/// still clean up stale runtime files safely.
pub(super) struct WatchedBusProcesses {
    pub(super) watches: Vec<ExitWatch>,
    pub(super) busd_owner: Option<agent_bus::RuntimeOwner>,
    /// Non-fatal error while inspecting the `rmux-bus` session process tree.
    /// Recorded here rather than short-circuiting so `busd.ready` is still
    /// verified and watched independently.
    pub(super) session_err: Option<anyhow::Error>,
}

/// Checks whether `proc_exe` reports an unlinked/replaced executable (Linux
/// appends `" (deleted)"` to `/proc/<pid>/exe` after the binary on disk is
/// replaced).
pub(super) fn exe_is_deleted(exe: Option<&Path>) -> bool {
    exe.is_some_and(|p| p.to_string_lossy().ends_with(" (deleted)"))
}

#[cfg(test)]
thread_local! {
    pub(super) static TEST_STALE_BUSD: std::cell::RefCell<Option<Option<(i32, String)>>> =
        const { std::cell::RefCell::new(None) };
}

/// Checks whether our verified `agent-busd` for `bus_dir` is still executing a
/// replaced/unlinked binary (`(deleted)` in `/proc/<pid>/exe`), returning
/// `Some((pid, exe_path))` when stale.
pub(in crate::cli) fn stale_busd_binary(bus_dir: &Path) -> Option<(i32, String)> {
    #[cfg(test)]
    if let Some(override_val) = TEST_STALE_BUSD.with(|c| c.borrow().clone()) {
        return override_val;
    }
    let pid = agent_bus::ready_pid(bus_dir)?;
    if !is_our_busd_pid(pid, bus_dir) {
        return None;
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let exe = agent_base::util::proc_exe(pid);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let exe: Option<PathBuf> = None;
    if exe_is_deleted(exe.as_deref()) {
        return Some((pid, exe?.to_string_lossy().into_owned()));
    }
    None
}

/// Checks whether a process executable path and command line belong to our
/// `agent-busd` for `bus_dir`. Pure helper for [`is_our_busd_pid`].
pub(super) fn is_busd_command(exe: Option<&Path>, args: &[String], bus_dir: &Path) -> bool {
    let exe_ok = match exe {
        Some(p) => {
            let lossy = p.to_string_lossy();
            let trimmed = lossy.strip_suffix(" (deleted)").unwrap_or(&lossy);
            Path::new(trimmed).file_name() == Some(OsStr::new(agent_bus::BUSD_BINARY_NAME))
        }
        None => args
            .first()
            .and_then(|a| Path::new(a).file_name())
            .is_some_and(|n| n == OsStr::new(agent_bus::BUSD_BINARY_NAME)),
    };
    if !exe_ok {
        return false;
    }
    args_match_bus_dir(args, bus_dir)
}

fn args_match_bus_dir(args: &[String], bus_dir: &Path) -> bool {
    for (i, arg) in args.iter().enumerate() {
        if let Some(val) = arg.strip_prefix("--dir=")
            && paths_same_dir(val, bus_dir)
        {
            return true;
        }
        if arg == "--dir"
            && let Some(next) = args.get(i + 1)
        {
            if paths_same_dir(next, bus_dir) {
                return true;
            }
            // Fallback when `proc_args` comes from whitespace-split `ps` on a
            // path containing spaces: join words up to the next `--flag`.
            let rest = &args[i + 1..];
            let end = rest
                .iter()
                .position(|w| w.starts_with("--"))
                .unwrap_or(rest.len());
            if end > 1 && paths_same_dir(&rest[..end].join(" "), bus_dir) {
                return true;
            }
        }
    }
    false
}

fn paths_same_dir(candidate: &str, bus_dir: &Path) -> bool {
    let cand = Path::new(candidate);
    if cand == bus_dir {
        return true;
    }
    match (std::fs::canonicalize(cand), std::fs::canonicalize(bus_dir)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Verifies that `pid` is our `agent-busd` running for `bus_dir` (checking both
/// executable identity and `--dir <bus_dir>`).
pub(super) fn is_our_busd_pid(pid: i32, bus_dir: &Path) -> bool {
    if pid <= 0 {
        return false;
    }
    let Some(args) = agent_base::util::proc_args(pid) else {
        return false;
    };
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let exe = agent_base::util::proc_exe(pid);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let exe: Option<PathBuf> = None;
    is_busd_command(exe.as_deref(), &args, bus_dir)
}

/// Kernel exit watches on the bus's processes in `session` (`bus_processes_in`)
/// plus, if `<bus_dir>/busd.ready` names a verified `agent-busd` for `bus_dir`
/// not already in the session tree (e.g. a `setsid()` or reparented daemon), a
/// watch on that daemon too. Each watch is verified again after opening so a
/// recycled PID is never waited on or signalled.
pub(super) fn watch_bus_processes_in(
    bus_dir: &Path,
    termd: &dyn agent_termd::Ops,
    session: &str,
) -> anyhow::Result<WatchedBusProcesses> {
    let mut watches = Vec::new();
    let mut session_err = None;
    match bus_processes_in(termd, session) {
        Ok(pids) => {
            let mut session_watches = Vec::new();
            let mut open_err = None;
            for pid in pids {
                match ExitWatch::open(pid) {
                    Ok(Some(w)) => session_watches.push(w),
                    Ok(None) => {}
                    Err(e) => {
                        open_err = Some(anyhow::anyhow!(
                            "watching process {pid} for its exit: {e}"
                        ));
                        break;
                    }
                }
            }
            if let Some(e) = open_err {
                session_err = Some(e);
            } else if !session_watches.is_empty() {
                match bus_processes_in(termd, session) {
                    Ok(still) => {
                        session_watches.retain(|w| still.contains(&w.pid()));
                        watches = session_watches;
                    }
                    Err(e) => {
                        // Drop unverified session watches rather than keeping
                        // potentially recycled PIDs, while still proceeding to
                        // check `busd.ready`.
                        session_err = Some(e);
                    }
                }
            }
        }
        Err(e) => {
            session_err = Some(e);
        }
    }

    let mut busd_owner = None;
    if let Some(bpid) = agent_bus::ready_pid(bus_dir)
        && is_our_busd_pid(bpid, bus_dir)
    {
        if watches.iter().any(|w| w.pid() == bpid) {
            busd_owner = Some(agent_bus::RuntimeOwner::now(bus_dir, bpid));
        } else if let Some(w) = ExitWatch::open(bpid)
            .map_err(|e| anyhow::anyhow!("watching agent-busd {bpid} for its exit: {e}"))?
        {
            // Re-verify after opening the kernel watch so a PID recycled right
            // before ExitWatch::open is never kept or signalled.
            if agent_bus::ready_pid(bus_dir) == Some(bpid) && is_our_busd_pid(bpid, bus_dir) {
                busd_owner = Some(agent_bus::RuntimeOwner::now(bus_dir, bpid));
                watches.push(w);
            }
        }
    }

    Ok(WatchedBusProcesses {
        watches,
        busd_owner,
        session_err,
    })
}

/// Whether a command line (as its words) runs `agent bus run`: the words
/// "bus" and "run" next to each other (the env that starts it has them too).
pub fn is_bus_run_args(args: &[String]) -> bool {
    args.windows(2).any(|w| w[0] == "bus" && w[1] == "run")
}
