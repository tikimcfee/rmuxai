use std::collections::HashSet;
use std::io::Read as _;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use crate::agy::flock_held;
use crate::dirs::os_path;

/// Read buffer size for the `/proc/locks` unreadable-holder supplement.
const PROC_LOCKS_BUF: usize = 1 << 20;

/// Maximum bounded `/proc/locks` passes for the unreadable-holder supplement
/// when `/proc/locks` spans more than one Linux `seq_file` 4 KiB page.
///
/// Linux's `seq_file` initializes its internal buffer to `PAGE_SIZE` (4 KiB)
/// regardless of userspace's read buffer size, so a larger `/proc/locks` still
/// takes multiple `read()` syscalls, each resuming by positional index across
/// per-CPU lock lists; concurrent `flock` churn can shift an entry across a
/// 4 KiB boundary and drop it from one pass. Unioning a small bounded number
/// of passes (stopping early on a single-chunk read or once all target inodes
/// are matched) preserves the positive-only bias toward held with no sleeps.
const PROC_LOCKS_MAX_PASSES: usize = 6;

/// Finds which files under `presence_dir` currently have an exclusive file lock
/// held, without taking any lock itself (a probe's brief shared `flock` could
/// make agy's own non-blocking exclusive one fail).
///
/// Linux's `/proc/locks` is not used as the primary source because `seq_file`
/// resumes by positional count across the kernel's per-CPU lock lists at every
/// read boundary (not only every 4 KiB: `read_to_string` makes multiple small
/// growing reads), so concurrent lock releases shift remaining entries and
/// silently drop continuously held locks from the snapshot.
///
/// Instead, this:
/// 1. Collects `(st_dev, st_ino)` for all regular files under `presence_dir`.
/// 2. Walks `/proc/<pid>/fd` (paginated by PID and FD number, never by list
///    position) and matches open fds by `std::fs::metadata("/proc/<pid>/fd/<n>")`
///    `(st_dev, st_ino)` so bind mounts, symlinks, hard links, and btrfs
///    subvolumes all match directly.
/// 3. Checks each matching fd's `/proc/<pid>/fdinfo/<fd>` (a single small
///    `seq_show` under the inode's lock context) for a held exclusive file lock
///    whose `maj:min:<ino>` inode matches the target's `st_ino` (closing the
///    fd-reuse window between `stat` and `fdinfo`).
/// 4. As positive-only extra evidence for unreadable holders (another UID or a
///    non-dumpable `PR_SET_DUMPABLE=0` process whose `/proc/<pid>/fd` could not
///    be read), reads `/proc/locks` (up to [`PROC_LOCKS_MAX_PASSES`] passes
///    when `/proc/locks` spans multiple 4 KiB `seq_file` pages, stopping early
///    on a single-chunk read or once every target inode is matched) and counts
///    any held `WRITE` file lock on a target's inode owned by an unreadable
///    holder as held. Biasing toward held avoids a false negative that could
///    let `spawn --resume` start a second `agy` on a live conversation.
///
/// Falls back to [`flock_held`] only if `/proc`, `/proc/self/fd`, or
/// `/proc/self/fdinfo` cannot be read.
///
/// Remaining limit: on a kernel whose `/proc/<pid>/fdinfo/<fd>` emits no
/// `lock:` lines (Linux < 3.14 or kernels without `fdinfo` lock reporting),
/// locks held by readable processes would not be reported by the `fdinfo` path.
pub(crate) fn new_lock_probe(presence_dir: &str) -> Box<dyn Fn(&str) -> bool + Send + Sync> {
    let Ok(procs) = std::fs::read_dir("/proc") else {
        return Box::new(flock_held);
    };
    if std::fs::read_dir("/proc/self/fd").is_err()
        || std::fs::read_dir("/proc/self/fdinfo").is_err()
    {
        return Box::new(flock_held);
    }
    let targets = targets_in_dir(&os_path(presence_dir));
    if targets.is_empty() {
        return Box::new(|_| false);
    }

    let mut scan = collect_locked(procs, &targets);
    let locked = scan.locked;
    let unreadable_inos = if locked.len() < targets.len() {
        let remaining_inos: HashSet<u64> = targets
            .iter()
            .filter(|k| !locked.contains(k))
            .map(|&(_, ino)| ino)
            .collect();
        let mut readable_pids = HashSet::new();
        collect_unreadable_locked_inodes(
            &remaining_inos,
            PROC_LOCKS_MAX_PASSES,
            read_proc_locks,
            |pid| is_unreadable_holder_cached(pid, &mut scan.unreadable_pids, &mut readable_pids),
        )
    } else {
        HashSet::new()
    };

    if locked.is_empty() && unreadable_inos.is_empty() {
        return Box::new(|_| false);
    }
    Box::new(move |path: &str| {
        std::fs::metadata(os_path(path)).is_ok_and(|meta| {
            locked.contains(&(meta.dev(), meta.ino())) || unreadable_inos.contains(&meta.ino())
        })
    })
}

fn targets_in_dir(dir: &Path) -> HashSet<(u64, u64)> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return HashSet::new();
    };
    let mut out = HashSet::new();
    for entry in entries.flatten() {
        if let Ok(meta) = std::fs::metadata(entry.path())
            && meta.is_file()
        {
            out.insert((meta.dev(), meta.ino()));
        }
    }
    out
}

struct ProcScan {
    locked: HashSet<(u64, u64)>,
    unreadable_pids: HashSet<String>,
}

fn collect_locked(procs: std::fs::ReadDir, targets: &HashSet<(u64, u64)>) -> ProcScan {
    let mut locked = HashSet::new();
    let mut unreadable_pids = HashSet::new();
    for entry in procs.flatten() {
        let name = entry.file_name();
        if !is_numeric_pid(name.as_encoded_bytes()) {
            continue;
        }
        let pid_dir = entry.path();
        let fds = match std::fs::read_dir(pid_dir.join("fd")) {
            Ok(fds) => fds,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                if let Some(pid) = name.to_str() {
                    unreadable_pids.insert(pid.to_string());
                }
                continue;
            }
        };
        for fd in fds.flatten() {
            let Ok(meta) = std::fs::metadata(fd.path()) else {
                continue;
            };
            let key = (meta.dev(), meta.ino());
            if !targets.contains(&key) || locked.contains(&key) {
                continue;
            }
            let fdinfo = pid_dir.join("fdinfo").join(fd.file_name());
            match std::fs::read_to_string(fdinfo) {
                Ok(info) => {
                    if fdinfo_has_exclusive_lock(&info, key.1) {
                        locked.insert(key);
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {
                    if let Some(pid) = name.to_str() {
                        unreadable_pids.insert(pid.to_string());
                    }
                }
            }
        }
    }
    ProcScan {
        locked,
        unreadable_pids,
    }
}

fn is_numeric_pid(bytes: &[u8]) -> bool {
    !bytes.is_empty() && bytes.iter().all(u8::is_ascii_digit)
}

/// Reads `/proc/locks` using a 1 MiB buffer and returns `(contents, read_calls)`.
/// Even with a 1 MiB buffer, Linux's `seq_file` fills one 4 KiB page per `read()`
/// syscall, so `read_calls > 1` signals that `/proc/locks` crossed at least one
/// positional-resume boundary.
fn read_proc_locks() -> Option<(String, usize)> {
    let mut f = std::fs::File::open("/proc/locks").ok()?;
    let mut buf = vec![0u8; PROC_LOCKS_BUF];
    let mut len = 0;
    let mut read_calls = 0;
    while len < buf.len() {
        match f.read(&mut buf[len..]) {
            Ok(0) => break,
            Ok(n) => {
                read_calls += 1;
                len += n;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }
    buf.truncate(len);
    String::from_utf8(buf).ok().map(|s| (s, read_calls))
}

fn is_unreadable_holder_cached(
    pid: &str,
    unreadable_pids: &mut HashSet<String>,
    readable_pids: &mut HashSet<String>,
) -> bool {
    if unreadable_pids.contains(pid) {
        return true;
    }
    if pid == "-1" {
        return !unreadable_pids.is_empty();
    }
    if readable_pids.contains(pid) {
        return false;
    }
    match std::fs::read_dir(format!("/proc/{pid}/fd")) {
        Ok(_) => {
            readable_pids.insert(pid.to_string());
            false
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => {
            unreadable_pids.insert(pid.to_string());
            true
        }
    }
}

/// Positive-only extra evidence from `/proc/locks`: unions up to `max_passes`
/// snapshots when `/proc/locks` spans multiple `seq_file` read chunks, stopping
/// early on a single-chunk read (no boundary crossed), once every inode in
/// `target_inos` has been confirmed held by an unreadable holder, or when two
/// consecutive multi-chunk passes return identical snapshots (a heuristic that
/// assumes an unchanged table so probing an unlocked file on a >4 KiB
/// `/proc/locks` stops at 2 passes; two identical passes can still both miss
/// the same entry under phase-aligned churn).
fn collect_unreadable_locked_inodes(
    target_inos: &HashSet<u64>,
    max_passes: usize,
    mut read_snapshot: impl FnMut() -> Option<(String, usize)>,
    mut is_unreadable: impl FnMut(&str) -> bool,
) -> HashSet<u64> {
    let mut out = HashSet::new();
    let mut remaining = target_inos.clone();
    let mut prev_snapshot: Option<String> = None;
    for _ in 0..max_passes {
        if remaining.is_empty() {
            break;
        }
        let Some((data, read_calls)) = read_snapshot() else {
            break;
        };
        let found = unreadable_locked_inodes(&data, &remaining, &mut is_unreadable);
        for ino in found {
            remaining.remove(&ino);
            out.insert(ino);
        }
        if read_calls <= 1 {
            break;
        }
        if prev_snapshot.as_deref() == Some(data.as_str()) {
            break;
        }
        prev_snapshot = Some(data);
    }
    out
}

/// Positive-only extra evidence from one `/proc/locks` snapshot: returns target
/// inodes that carry a held exclusive (`WRITE`) file lock whose holder's
/// `/proc/<pid>/fd` was unreadable.
fn unreadable_locked_inodes(
    proc_locks: &str,
    target_inos: &HashSet<u64>,
    mut is_unreadable: impl FnMut(&str) -> bool,
) -> HashSet<u64> {
    let mut out = HashSet::new();
    for line in proc_locks.lines() {
        let Some((pid, ino)) = parse_exclusive_lock_line(line) else {
            continue;
        };
        if target_inos.contains(&ino) && !out.contains(&ino) && is_unreadable(pid) {
            out.insert(ino);
        }
    }
    out
}

/// Parses a Linux `lock_get_status` line (from `/proc/locks` or after `lock:`
/// in `/proc/<pid>/fdinfo/<fd>`) and returns `(pid, ino)` if it represents a
/// held exclusive file lock.
///
/// Format from Linux `fs/locks.c` (`lock_get_status`):
/// `1: FLOCK  ADVISORY  WRITE 3838352 00:23:30693288 0 EOF`
fn parse_exclusive_lock_line(line: &str) -> Option<(&str, u64)> {
    let mut f = line.split_whitespace();
    let _num = f.next()?;
    let kind = f.next()?;
    let _subtype = f.next()?;
    let access = f.next()?;
    let pid = f.next()?;
    let dev_ino = f.next()?;
    if !matches!(kind, "FLOCK" | "POSIX" | "OFDLCK") || access != "WRITE" {
        return None;
    }
    let mut parts = dev_ino.split(':');
    let _maj = parts.next()?;
    let _min = parts.next()?;
    let ino = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((pid, ino))
}

/// Reports whether `/proc/<pid>/fdinfo/<fd>` lists a held exclusive file lock
/// on `want_ino` (comparing the inode in `maj:min:<ino>` closes the fd-reuse
/// window between `stat` and `fdinfo`).
fn fdinfo_has_exclusive_lock(info: &str, want_ino: u64) -> bool {
    info.lines().any(|line| {
        line.strip_prefix("lock:")
            .and_then(parse_exclusive_lock_line)
            .is_some_and(|(_, ino)| ino == want_ino)
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::io::{BufRead as _, BufReader, Read as _, Write as _};
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::symlink;
    use std::path::Path;
    use std::process::{Child, Command, Stdio};
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    use super::{
        collect_unreadable_locked_inodes, fdinfo_has_exclusive_lock, new_lock_probe,
        unreadable_locked_inodes,
    };
    use crate::discovery_test::temp_dir;

    const NONDUMPABLE_ENV: &str = "RMUXAI_TEST_NONDUMPABLE_LOCK";
    const READY_SENTINEL: &str = "RMUXAI_LOCK_READY";

    struct ChildGuard(Option<Child>);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut c) = self.0.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    fn flock_file(path: &Path, op: libc::c_int) -> std::fs::File {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .unwrap();
        // SAFETY: `f` is a valid open file descriptor.
        let rc = unsafe { libc::flock(f.as_raw_fd(), op | libc::LOCK_NB) };
        assert_eq!(rc, 0, "flock({path:?}, {op}) failed");
        f
    }

    #[test]
    fn fdinfo_has_exclusive_lock_checks_format_and_target_inode() {
        let unlocked = "pos:\t0\nflags:\t02100002\nmnt_id:\t62\nino:\t30693288\n";
        assert!(!fdinfo_has_exclusive_lock(unlocked, 30693288));

        let flock_ex =
            format!("{unlocked}lock:\t1: FLOCK  ADVISORY  WRITE 3838352 00:23:30693288 0 EOF\n");
        assert!(fdinfo_has_exclusive_lock(&flock_ex, 30693288));
        // Closing the fd-reuse window: a lock on a different inode must not match.
        assert!(!fdinfo_has_exclusive_lock(&flock_ex, 99999999));

        let posix_wr = format!("{unlocked}lock:\t1: POSIX  ADVISORY  WRITE 1234 00:23:999 0 EOF\n");
        assert!(fdinfo_has_exclusive_lock(&posix_wr, 999));
        assert!(!fdinfo_has_exclusive_lock(&posix_wr, 1000));

        let ofd_wr = format!("{unlocked}lock:\t1: OFDLCK ADVISORY  WRITE -1 00:51:127113 0 EOF\n");
        assert!(fdinfo_has_exclusive_lock(&ofd_wr, 127113));
        assert!(!fdinfo_has_exclusive_lock(&ofd_wr, 127114));

        let flock_sh =
            format!("{unlocked}lock:\t1: FLOCK  ADVISORY  READ 3838352 00:23:30693288 0 EOF\n");
        assert!(!fdinfo_has_exclusive_lock(&flock_sh, 30693288));

        let lease = format!("{unlocked}lock:\t1: LEASE  ACTIVE    WRITE 1234 00:23:999 0 EOF\n");
        assert!(!fdinfo_has_exclusive_lock(&lease, 999));

        let waiter =
            format!("{unlocked}lock:\t1: -> FLOCK  ADVISORY  WRITE 1234 00:23:999 0 EOF\n");
        assert!(!fdinfo_has_exclusive_lock(&waiter, 999));

        let multi = format!(
            "{unlocked}lock:\t1: FLOCK  ADVISORY  WRITE 1234 00:23:888 0 EOF\n\
             lock:\t2: FLOCK  ADVISORY  READ 1234 00:23:999 0 EOF\n\
             lock:\t3: FLOCK  ADVISORY  WRITE 1234 00:23:999 0 EOF\n"
        );
        assert!(fdinfo_has_exclusive_lock(&multi, 999));
        assert!(!fdinfo_has_exclusive_lock(&multi, 777));
    }

    #[test]
    fn unreadable_locked_inodes_selects_only_unreadable_write_locks() {
        let proc_locks = "\
1: FLOCK  ADVISORY  WRITE 100 00:23:1001 0 EOF
2: FLOCK  ADVISORY  WRITE 200 00:23:1002 0 EOF
3: FLOCK  ADVISORY  READ  200 00:23:1003 0 EOF
4: -> FLOCK ADVISORY WRITE 200 00:23:1004 0 EOF
5: FLOCK  ADVISORY  WRITE 200 00:23:9999 0 EOF
6: OFDLCK ADVISORY  WRITE -1  00:51:1005 0 EOF
";
        let targets: HashSet<u64> = [1001, 1002, 1003, 1004, 1005].into_iter().collect();
        let got = unreadable_locked_inodes(proc_locks, &targets, |pid| pid == "200" || pid == "-1");
        assert_eq!(got, [1002, 1005].into_iter().collect());
    }

    #[test]
    fn collect_unreadable_locked_inodes_unions_multi_chunk_passes_and_stops_early() {
        let targets: HashSet<u64> = [1001, 1002].into_iter().collect();

        // Single-chunk snapshot (no seq_file boundary crossed): reads once and stops.
        let mut calls = 0;
        let got = collect_unreadable_locked_inodes(
            &targets,
            6,
            || {
                calls += 1;
                Some((
                    "1: FLOCK  ADVISORY  WRITE 200 00:23:1001 0 EOF\n".to_string(),
                    1,
                ))
            },
            |pid| pid == "200",
        );
        assert_eq!(calls, 1);
        assert_eq!(got, [1001].into_iter().collect());

        // Multi-chunk snapshot where pass 1 misses 1002 across a 4 KiB page
        // boundary and pass 2 sees it: unions passes and stops once all
        // targets are found.
        let mut calls = 0;
        let got = collect_unreadable_locked_inodes(
            &targets,
            6,
            || {
                calls += 1;
                let snap = match calls {
                    1 => "1: FLOCK  ADVISORY  WRITE 200 00:23:1001 0 EOF\n",
                    2 => "1: FLOCK  ADVISORY  WRITE 200 00:23:1002 0 EOF\n",
                    _ => unreachable!("should stop once all targets are matched"),
                };
                Some((snap.to_string(), 3))
            },
            |pid| pid == "200",
        );
        assert_eq!(calls, 2);
        assert_eq!(got, [1001, 1002].into_iter().collect());

        // Stable multi-chunk `/proc/locks` (e.g. probing an unlocked target
        // when `/proc/locks` exceeds 4 KiB): stops as soon as two consecutive
        // passes are identical instead of always running all `max_passes`.
        let mut calls = 0;
        let got = collect_unreadable_locked_inodes(
            &targets,
            6,
            || {
                calls += 1;
                Some((
                    "1: FLOCK  ADVISORY  WRITE 200 00:23:9999 0 EOF\n".to_string(),
                    3,
                ))
            },
            |pid| pid == "200",
        );
        assert_eq!(calls, 2);
        assert!(got.is_empty());

        // Churning multi-chunk `/proc/locks` (consecutive passes differ): keeps
        // reading up to `max_passes` (and stops if two later passes match).
        let mut calls = 0;
        let got = collect_unreadable_locked_inodes(
            &targets,
            6,
            || {
                calls += 1;
                let snap = format!("{calls}: FLOCK  ADVISORY  WRITE 200 00:23:999{calls} 0 EOF\n");
                Some((snap, 3))
            },
            |pid| pid == "200",
        );
        assert_eq!(calls, 6);
        assert!(got.is_empty());
    }

    #[test]
    fn lock_probe_matches_dev_ino_across_hard_link_and_symlink_views() {
        let tmp = temp_dir();
        let presence = tmp.path().join("presence");
        let other_view = tmp.path().join("other-view");
        std::fs::create_dir_all(&presence).unwrap();
        std::fs::create_dir_all(&other_view).unwrap();

        let excl_path = presence.join("excl.lock");
        let shared_path = presence.join("shared.lock");
        let open_path = presence.join("open.lock");
        let idle_path = presence.join("idle.lock");
        let missing_path = presence.join("missing.lock");
        let alias_path = presence.join("alias.lock");
        let alias_other = other_view.join("different-name.lock");
        std::fs::write(&idle_path, "").unwrap();
        std::fs::write(&alias_path, "").unwrap();
        // Hard link in another directory gives a different fd path with the same
        // (st_dev, st_ino), mirroring a bind-mount or alternate mount view.
        std::fs::hard_link(&alias_path, &alias_other).unwrap();

        let excl = flock_file(&excl_path, libc::LOCK_EX);
        let alias_held = flock_file(&alias_other, libc::LOCK_EX);
        let _shared = flock_file(&shared_path, libc::LOCK_SH);
        let _open = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&open_path)
            .unwrap();
        // A second unlocked fd to the locked file must not hide the locked fd.
        let _excl_unlocked_dup = std::fs::File::open(&excl_path).unwrap();

        let probe = new_lock_probe(presence.to_str().unwrap());
        assert!(probe(excl_path.to_str().unwrap()));
        assert!(probe(alias_path.to_str().unwrap()));
        assert!(!probe(shared_path.to_str().unwrap()));
        assert!(!probe(open_path.to_str().unwrap()));
        assert!(!probe(idle_path.to_str().unwrap()));
        assert!(!probe(missing_path.to_str().unwrap()));

        // Symlinked presence directory resolves to the same (dev, ino).
        let link = tmp.path().join("presence-link");
        symlink(&presence, &link).unwrap();
        let link_probe = new_lock_probe(link.to_str().unwrap());
        assert!(link_probe(link.join("excl.lock").to_str().unwrap()));
        assert!(link_probe(link.join("alias.lock").to_str().unwrap()));
        assert!(!link_probe(link.join("idle.lock").to_str().unwrap()));

        drop(excl);
        drop(alias_held);
        let after_release = new_lock_probe(presence.to_str().unwrap());
        assert!(!after_release(excl_path.to_str().unwrap()));
        assert!(!after_release(alias_path.to_str().unwrap()));
    }

    #[test]
    fn lock_probe_detects_unreadable_nondumpable_holder() {
        if let Ok(path) = std::env::var(NONDUMPABLE_ENV) {
            // Child mode: become non-dumpable so our `/proc/<pid>/fd` is owned
            // by root and returns EACCES even to our parent, take LOCK_EX,
            // signal readiness on stdout, and hold until stdin closes.
            // SAFETY: PR_SET_DUMPABLE with arg2 = 0 takes no pointers.
            let rc = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) };
            assert_eq!(rc, 0, "prctl(PR_SET_DUMPABLE, 0) failed");
            let _held = flock_file(Path::new(&path), libc::LOCK_EX);
            let mut out = std::io::stdout();
            // Leading newline separates the sentinel from libtest's `test ... ` prefix.
            writeln!(out, "\n{READY_SENTINEL}").unwrap();
            out.flush().unwrap();
            let mut buf = Vec::new();
            let _ = std::io::stdin().read_to_end(&mut buf);
            return;
        }

        let tmp = temp_dir();
        let presence = tmp.path().join("presence");
        std::fs::create_dir_all(&presence).unwrap();
        let target = presence.join("nondumpable.lock");
        let idle = presence.join("idle.lock");
        std::fs::write(&target, "").unwrap();
        std::fs::write(&idle, "").unwrap();

        let exe = std::env::current_exe().unwrap();
        let mut child = Command::new(&exe)
            .env(NONDUMPABLE_ENV, &target)
            .args([
                "--exact",
                "lock_linux::tests::lock_probe_detects_unreadable_nondumpable_holder",
                "--nocapture",
                "--test-threads=1",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let child_pid = child.id();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut guard = ChildGuard(Some(child));

        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "nondumpable helper exited before signaling ready");
            if line.trim() == READY_SENTINEL {
                break;
            }
        }

        // Non-root callers cannot read a non-dumpable child's `/proc/<pid>/fd`;
        // verify the test really exercises the `/proc/locks` supplement path.
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } != 0 {
            let err = std::fs::read_dir(format!("/proc/{child_pid}/fd")).unwrap_err();
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::PermissionDenied,
                "expected EACCES on non-dumpable child's fd dir, got: {err}"
            );
        }

        let probe = new_lock_probe(presence.to_str().unwrap());
        assert!(probe(target.to_str().unwrap()));
        assert!(!probe(idle.to_str().unwrap()));

        // Close stdin so the helper exits cleanly and releases the lock.
        drop(stdin);
        let status = guard.0.take().unwrap().wait().unwrap();
        assert!(status.success(), "nondumpable helper failed: {status}");

        let after_exit = new_lock_probe(presence.to_str().unwrap());
        assert!(!after_exit(target.to_str().unwrap()));
    }

    /// Manual stress test for `/proc/locks` `seq_file` boundary churn;
    /// probabilistic under host load, so run by hand with `--ignored`.
    /// Deterministic coverage lives in
    /// `collect_unreadable_locked_inodes_unions_multi_chunk_passes_and_stops_early`.
    #[test]
    #[ignore = "manual stress test; probabilistic under host load"]
    fn lock_probe_detects_unreadable_nondumpable_holder_under_flock_churn() {
        let tmp = temp_dir();
        let presence = tmp.path().join("presence");
        std::fs::create_dir_all(&presence).unwrap();
        let target = presence.join("nondumpable-churn.lock");
        let idle = presence.join("idle.lock");
        std::fs::write(&target, "").unwrap();
        std::fs::write(&idle, "").unwrap();

        let exe = std::env::current_exe().unwrap();
        let mut child = Command::new(&exe)
            .env(NONDUMPABLE_ENV, &target)
            .args([
                "--exact",
                "lock_linux::tests::lock_probe_detects_unreadable_nondumpable_holder",
                "--nocapture",
                "--test-threads=1",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let child_pid = child.id();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut guard = ChildGuard(Some(child));

        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "nondumpable helper exited before signaling ready");
            if line.trim() == READY_SENTINEL {
                break;
            }
        }
        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } != 0 {
            let err = std::fs::read_dir(format!("/proc/{child_pid}/fd")).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
        }

        let workers = 4;
        let ready = Arc::new(Barrier::new(workers + 1));
        let stop = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(workers);
        for i in 0..workers {
            let dir = tmp.path().to_path_buf();
            let ready = Arc::clone(&ready);
            let stop = Arc::clone(&stop);
            handles.push(thread::spawn(move || {
                let files: Vec<std::fs::File> = (0..10)
                    .map(|k| {
                        std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .create(true)
                            .truncate(false)
                            .open(dir.join(format!("churn-{i}-{k}.lock")))
                            .unwrap()
                    })
                    .collect();
                let mut signaled = false;
                while !stop.load(Ordering::Relaxed) {
                    for f in &files {
                        // SAFETY: `f` owns the descriptor.
                        unsafe {
                            let _ = libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB);
                        }
                    }
                    for f in &files {
                        // SAFETY: `f` owns the descriptor.
                        unsafe {
                            let _ = libc::flock(f.as_raw_fd(), libc::LOCK_UN);
                        }
                    }
                    if !signaled {
                        signaled = true;
                        ready.wait();
                    }
                }
            }));
        }

        ready.wait();
        let presence_str = presence.to_str().unwrap();
        let target_str = target.to_str().unwrap();
        let idle_str = idle.to_str().unwrap();
        for iter in 0..50 {
            let probe = new_lock_probe(presence_str);
            assert!(
                probe(target_str),
                "lock probe missed non-dumpable holder under flock churn on iter {iter}"
            );
            assert!(!probe(idle_str));
        }

        stop.store(true, Ordering::Relaxed);
        for h in handles {
            h.join().unwrap();
        }
        drop(stdin);
        let status = guard.0.take().unwrap().wait().unwrap();
        assert!(status.success(), "nondumpable helper failed: {status}");
    }

    #[test]
    fn lock_probe_never_misses_held_lock_under_concurrent_flock_churn() {
        let tmp = temp_dir();
        let presence = tmp.path().join("presence");
        std::fs::create_dir_all(&presence).unwrap();

        let target = presence.join("target.lock");
        let idle = presence.join("idle.lock");
        std::fs::write(&idle, "").unwrap();
        let _held = flock_file(&target, libc::LOCK_EX);

        let workers = 4;
        let ready = Arc::new(Barrier::new(workers + 1));
        let stop = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(workers);
        for i in 0..workers {
            let churn_path = tmp.path().join(format!("churn-{i}.lock"));
            let ready = Arc::clone(&ready);
            let stop = Arc::clone(&stop);
            handles.push(thread::spawn(move || {
                let f = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&churn_path)
                    .unwrap();
                let fd = f.as_raw_fd();
                let mut signaled = false;
                while !stop.load(Ordering::Relaxed) {
                    // SAFETY: `fd` is owned by `f` for the duration of the loop.
                    unsafe {
                        let _ = libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB);
                        let _ = libc::flock(fd, libc::LOCK_UN);
                    }
                    if !signaled {
                        signaled = true;
                        ready.wait();
                    }
                }
            }));
        }

        ready.wait();
        let presence_str = presence.to_str().unwrap();
        let target_str = target.to_str().unwrap();
        let idle_str = idle.to_str().unwrap();
        // Verify idle.lock reads unlocked, then remove it before the tight churn
        // loop so the probe doesn't repeat 600 redundant full /proc/locks passes
        // (multi-chunk /proc/locks unioning is unit-tested deterministically above).
        {
            let probe = new_lock_probe(presence_str);
            assert!(probe(target_str));
            assert!(!probe(idle_str));
        }
        let _ = std::fs::remove_file(&idle);
        for iter in 0..15 {
            let probe = new_lock_probe(presence_str);
            assert!(
                probe(target_str),
                "lock probe missed continuously held flock on iteration {iter}"
            );
        }

        stop.store(true, Ordering::Relaxed);
        for h in handles {
            h.join().unwrap();
        }
    }
}
