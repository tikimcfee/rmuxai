use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// A process's start time as Claude Code records it on macOS: what `ps -o lstart=` prints in
/// the C locale and UTC ("Sat Nov 28 21:47:12 2026"). It is read from the kernel
/// (`proc_pidinfo`), which costs no process; only when that can't read the process (one of
/// another user's) does it run `ps`. A status check proves every Claude session it looks at
/// this way, so a `ps` each made `agent list` and `fleet` slow on macOS.
pub(crate) fn proc_start(pid: i32) -> Option<String> {
    kernel_start(pid).or_else(|| ps_start(pid))
}

/// The start time from `proc_pidinfo(PROC_PIDTBSDINFO)`, formatted as `ps` does. `ps` prints
/// whole seconds, cut, not rounded.
fn kernel_start(pid: i32) -> Option<String> {
    if pid <= 0 {
        return None;
    }
    // SAFETY: proc_bsdinfo is plain data, so all-zero is a valid value.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: the buffer is a proc_bsdinfo of `size` bytes, which PROC_PIDTBSDINFO fills.
    let n = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if n != size {
        return None;
    }
    lstart(info.pbi_start_tvsec as i64)
}

/// `secs` since the epoch as `ps -o lstart=` prints it in the C locale and UTC.
fn lstart(secs: i64) -> Option<String> {
    let t = chrono::DateTime::from_timestamp(secs, 0)?;
    Some(t.format("%a %b %e %H:%M:%S %Y").to_string())
}

/// Runs `ps -o lstart=` in the C locale and UTC, which is how Claude Code reads a process's
/// start time on macOS.
fn ps_start(pid: i32) -> Option<String> {
    let mut child = Command::new("ps")
        .args(["-o", "lstart=", "-p", &pid.to_string()])
        .env("LC_ALL", "C")
        .env("TZ", "UTC")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;

    let mut stdout = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        let mut out = String::new();
        let _ = stdout.read_to_string(&mut out);
        out
    });

    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return None;
                }
                let out = reader.join().ok()?;
                let s = out.trim();
                return (!s.is_empty()).then(|| s.to_owned());
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

/// Claude Code records no `pidDomain` gomuxai can rebuild on macOS, so an
/// entry's domain is not checked there.
pub(crate) fn pid_domain() -> String {
    String::new()
}

/// Not checked on macOS, where it would cost a `ps` per entry; a CLI's parent
/// shell reaps it at once.
pub(crate) fn zombie(_pid: i32) -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lstart_is_ps_format() {
        assert_eq!(lstart(1_796_000_000).unwrap(), "Mon Nov 30 00:53:20 2026");
        // A day under 10 is padded with a space, as ps (strftime %e) pads it.
        assert_eq!(lstart(1_794_000_000).unwrap(), "Fri Nov  6 21:20:00 2026");
    }

    #[test]
    fn test_kernel_start_matches_ps() {
        // This process and its parent: the kernel's answer is ps's, to the character.
        // SAFETY: getppid has no preconditions.
        let parent = unsafe { libc::getppid() };
        for pid in [std::process::id() as i32, parent] {
            let k = kernel_start(pid).expect("reading this user's own process");
            assert_eq!(Some(k), ps_start(pid), "pid {pid}");
        }
        assert_eq!(kernel_start(-1), None);
    }
}
