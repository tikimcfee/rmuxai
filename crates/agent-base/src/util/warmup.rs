//! For tests that run a fresh link of a built binary (an `agent` hard-linked into a test's own
//! directory). On macOS the kernel holds the first exec of a new path to an unsigned binary for
//! a system-policy assessment, and a process killed during that hold is refused: it dies of
//! SIGKILL having printed nothing (the kernel logs "ASP: Sleep interrupted: …, signal 0x100" and
//! "ASP: Security policy would not allow process: …"; what sends the SIGKILL is unknown). So a
//! test execs its fresh link once with a no-op first, where the assessment lands, retrying only
//! that no-op, and its own commands then run on an assessed path and are never retried.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

/// How many times the no-op is tried before the test is failed.
const TRIES: u32 = 5;

static RETRIES: AtomicUsize = AtomicUsize::new(0);
static REPORT: std::sync::Once = std::sync::Once::new();

/// Execs `path` with `args` (a no-op: `--version`) once, on macOS, before a test uses it, and
/// again (up to TRIES in all, a short backoff between) only when it died of SIGKILL having
/// printed nothing. Any other outcome is a completed exec, whatever its exit code. The retries
/// are counted, and the total is printed on stderr once, as the test binary exits. Panics when
/// every try was killed. Does nothing elsewhere.
pub fn warm_up(path: &Path, args: &[&str]) {
    if !cfg!(target_os = "macos") {
        return;
    }
    use std::os::unix::process::ExitStatusExt;
    REPORT.call_once(|| {
        // SAFETY: registers a plain extern "C" function with no captured state.
        unsafe { libc::atexit(report) };
    });
    let mut wait = std::time::Duration::from_millis(50);
    for _ in 0..TRIES {
        let out = std::process::Command::new(path)
            .args(args)
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap_or_else(|e| panic!("warm-up of {}: {e}", path.display()));
        let killed_silent = out.status.signal() == Some(libc::SIGKILL)
            && out.stdout.is_empty()
            && out.stderr.is_empty();
        if !killed_silent {
            return;
        }
        RETRIES.fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(wait);
        wait *= 2;
    }
    panic!(
        "the first exec of {} was killed {TRIES} times with nothing printed (macOS system policy: see the kernel log's ASP lines)",
        path.display()
    );
}

extern "C" fn report() {
    use std::io::Write;
    let n = RETRIES.load(Ordering::Relaxed);
    let _ = writeln!(
        std::io::stderr(),
        "warm-up: {n} retr{} of a fresh binary link's first exec (macOS system policy)",
        if n == 1 { "y" } else { "ies" }
    );
}
