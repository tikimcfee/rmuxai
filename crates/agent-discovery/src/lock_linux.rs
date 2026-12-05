use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::agy::flock_held;
use crate::dirs::os_path;

/// Finds which files under `presence_dir` currently have an exclusive file lock
/// held, without taking any lock itself (a probe's brief shared `flock` could
/// make agy's own non-blocking exclusive one fail).
///
/// Linux's `/proc/locks` is not used because `seq_file` reads it in 4 KiB pages
/// and resumes each page by positional count across the kernel's per-CPU lock
/// lists; concurrent lock releases shift remaining entries and silently drop
/// continuously held locks from the snapshot.
///
/// Instead, this walks `/proc/<pid>/fd` (paginated by PID and FD number, never
/// by list position) for entries targeting `presence_dir`, and checks each
/// matching fd's `/proc/<pid>/fdinfo/<fd>` (a single small `seq_show` under the
/// inode's lock context) for a held exclusive lock. Matching resolved symlink
/// targets directly also avoids `/proc/locks`'s btrfs superblock vs. subvolume
/// device-id mismatch.
///
/// Falls back to [`flock_held`] only if `/proc`, `/proc/self/fd`, or
/// `/proc/self/fdinfo` cannot be read.
pub(crate) fn new_lock_probe(presence_dir: &str) -> Box<dyn Fn(&str) -> bool + Send + Sync> {
    let Ok(procs) = std::fs::read_dir("/proc") else {
        return Box::new(flock_held);
    };
    if std::fs::read_dir("/proc/self/fd").is_err()
        || std::fs::read_dir("/proc/self/fdinfo").is_err()
    {
        return Box::new(flock_held);
    }
    let Ok(want_dir) = std::fs::canonicalize(os_path(presence_dir)) else {
        return Box::new(|_| false);
    };
    let locked = collect_locked_in_dir(procs, &want_dir);
    if locked.is_empty() {
        return Box::new(|_| false);
    }
    Box::new(move |path: &str| {
        std::fs::canonicalize(os_path(path)).is_ok_and(|want| locked.contains(&want))
    })
}

fn collect_locked_in_dir(procs: std::fs::ReadDir, want_dir: &Path) -> HashSet<PathBuf> {
    let mut locked = HashSet::new();
    for entry in procs.flatten() {
        let name = entry.file_name();
        if !is_numeric_pid(name.as_encoded_bytes()) {
            continue;
        }
        let pid_dir = entry.path();
        let Ok(fds) = std::fs::read_dir(pid_dir.join("fd")) else {
            continue;
        };
        for fd in fds.flatten() {
            let Ok(target) = std::fs::read_link(fd.path()) else {
                continue;
            };
            if target.parent() != Some(want_dir) || locked.contains(&target) {
                continue;
            }
            let fdinfo = pid_dir.join("fdinfo").join(fd.file_name());
            if let Ok(info) = std::fs::read_to_string(fdinfo)
                && fdinfo_has_exclusive_lock(&info)
            {
                locked.insert(target);
            }
        }
    }
    locked
}

fn is_numeric_pid(bytes: &[u8]) -> bool {
    !bytes.is_empty() && bytes.iter().all(u8::is_ascii_digit)
}

/// Reports whether `/proc/<pid>/fdinfo/<fd>` lists a held exclusive file lock.
///
/// Format from Linux `fs/locks.c` (`show_fd_locks` -> `lock_get_status`):
/// `lock:\t1: FLOCK  ADVISORY  WRITE 3838352 00:23:30693288 0 EOF`
fn fdinfo_has_exclusive_lock(info: &str) -> bool {
    for line in info.lines() {
        let Some(rest) = line.strip_prefix("lock:") else {
            continue;
        };
        let f: Vec<&str> = rest.split_whitespace().collect();
        if f.len() >= 6 && matches!(f[1], "FLOCK" | "POSIX" | "OFDLCK") && f[3] == "WRITE" {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::symlink;
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    use super::{fdinfo_has_exclusive_lock, new_lock_probe};
    use crate::discovery_test::temp_dir;

    fn flock_file(path: &std::path::Path, op: libc::c_int) -> std::fs::File {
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
    fn fdinfo_has_exclusive_lock_parses_kernel_formats() {
        let unlocked = "pos:\t0\nflags:\t02100002\nmnt_id:\t62\nino:\t30693288\n";
        assert!(!fdinfo_has_exclusive_lock(unlocked));

        let flock_ex =
            format!("{unlocked}lock:\t1: FLOCK  ADVISORY  WRITE 3838352 00:23:30693288 0 EOF\n");
        assert!(fdinfo_has_exclusive_lock(&flock_ex));

        let posix_wr = format!("{unlocked}lock:\t1: POSIX  ADVISORY  WRITE 1234 00:23:999 0 EOF\n");
        assert!(fdinfo_has_exclusive_lock(&posix_wr));

        let ofd_wr = format!("{unlocked}lock:\t1: OFDLCK ADVISORY  WRITE -1 00:51:127113 0 EOF\n");
        assert!(fdinfo_has_exclusive_lock(&ofd_wr));

        let flock_sh =
            format!("{unlocked}lock:\t1: FLOCK  ADVISORY  READ 3838352 00:23:30693288 0 EOF\n");
        assert!(!fdinfo_has_exclusive_lock(&flock_sh));

        let lease = format!("{unlocked}lock:\t1: LEASE  ACTIVE    WRITE 1234 00:23:999 0 EOF\n");
        assert!(!fdinfo_has_exclusive_lock(&lease));

        let waiter =
            format!("{unlocked}lock:\t1: -> FLOCK  ADVISORY  WRITE 1234 00:23:999 0 EOF\n");
        assert!(!fdinfo_has_exclusive_lock(&waiter));

        let multi = format!(
            "{unlocked}lock:\t1: FLOCK  ADVISORY  READ 1234 00:23:999 0 EOF\n\
             lock:\t2: FLOCK  ADVISORY  WRITE 1234 00:23:999 0 EOF\n"
        );
        assert!(fdinfo_has_exclusive_lock(&multi));
    }

    #[test]
    fn lock_probe_distinguishes_exclusive_shared_unlocked_symlink_and_released() {
        let tmp = temp_dir();
        let presence = tmp.path().join("presence");
        std::fs::create_dir_all(&presence).unwrap();

        let excl_path = presence.join("excl.lock");
        let shared_path = presence.join("shared.lock");
        let open_path = presence.join("open.lock");
        let idle_path = presence.join("idle.lock");
        let missing_path = presence.join("missing.lock");
        std::fs::write(&idle_path, "").unwrap();

        let excl = flock_file(&excl_path, libc::LOCK_EX);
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
        assert!(!probe(shared_path.to_str().unwrap()));
        assert!(!probe(open_path.to_str().unwrap()));
        assert!(!probe(idle_path.to_str().unwrap()));
        assert!(!probe(missing_path.to_str().unwrap()));

        // Symlinked presence directory resolves to the same fd target.
        let link = tmp.path().join("presence-link");
        symlink(&presence, &link).unwrap();
        let link_probe = new_lock_probe(link.to_str().unwrap());
        assert!(link_probe(link.join("excl.lock").to_str().unwrap()));
        assert!(!link_probe(link.join("idle.lock").to_str().unwrap()));

        drop(excl);
        let after_release = new_lock_probe(presence.to_str().unwrap());
        assert!(!after_release(excl_path.to_str().unwrap()));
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
        for iter in 0..100 {
            let probe = new_lock_probe(presence_str);
            assert!(
                probe(target_str),
                "lock probe missed continuously held flock on iteration {iter}"
            );
            assert!(!probe(idle_str));
        }

        stop.store(true, Ordering::Relaxed);
        for h in handles {
            h.join().unwrap();
        }
    }
}
