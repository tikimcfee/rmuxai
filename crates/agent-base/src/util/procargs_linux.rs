use super::ProcArgs;

/// Reads a process's command line from `/proc/<pid>/cmdline`, distinguishing
/// an exited/zombie process (`Gone`) from a live process that could not be
/// read (`Unreadable`).
pub fn proc_args_state(pid: i32) -> ProcArgs {
    if pid <= 0 {
        return ProcArgs::Gone;
    }
    match std::fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(data) if !data.is_empty() => {
            let s = String::from_utf8_lossy(&data);
            ProcArgs::Args(
                s.trim_end_matches('\0')
                    .split('\0')
                    .map(str::to_string)
                    .collect(),
            )
        }
        Ok(_) => {
            // Empty cmdline: zombie/dead process (state 'Z' or 'X') or kernel
            // thread, or process vanished right after opening.
            match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
                Ok(stat) => {
                    let state = stat
                        .rfind(')')
                        .and_then(|i| stat[i + 1..].split_whitespace().next());
                    if matches!(state, Some("Z" | "X" | "x")) {
                        ProcArgs::Gone
                    } else {
                        ProcArgs::Unreadable
                    }
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::NotFound
                        || e.raw_os_error() == Some(libc::ESRCH) =>
                {
                    ProcArgs::Gone
                }
                Err(_) => ProcArgs::Unreadable,
            }
        }
        Err(e)
            if e.kind() == std::io::ErrorKind::NotFound
                || e.raw_os_error() == Some(libc::ESRCH) =>
        {
            ProcArgs::Gone
        }
        Err(_) => ProcArgs::Unreadable,
    }
}

/// A process's command line as its words, or None if it can't be read.
pub fn proc_args(pid: i32) -> Option<Vec<String>> {
    match proc_args_state(pid) {
        ProcArgs::Args(args) => Some(args),
        ProcArgs::Gone | ProcArgs::Unreadable => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_our_own_args() {
        let args = proc_args(std::process::id() as i32).unwrap();
        let want: Vec<String> = std::env::args().collect();
        assert_eq!(args, want);
        assert_eq!(
            proc_args_state(std::process::id() as i32),
            ProcArgs::Args(want)
        );
        assert_eq!(proc_args(-1), None);
        assert_eq!(proc_args_state(-1), ProcArgs::Gone);

        let mut child = std::process::Command::new("true").spawn().unwrap();
        let gone_pid = child.id() as i32;
        child.wait().unwrap();
        assert_eq!(proc_args_state(gone_pid), ProcArgs::Gone);
    }
}
