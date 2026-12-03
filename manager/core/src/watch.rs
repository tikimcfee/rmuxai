//! Waiting for a file to appear without a clock: the kernel says when its directory changes
//! (kqueue on macOS, inotify on Linux), and only then is the file looked for.
//!
//! The live build uses it to see `tools/live` ask for a relaunch (it creates
//! `$AGENT_MANAGER_RELAUNCH`).

use std::io;
use std::path::Path;

/// Blocks until `path` exists. The watch is armed before the first look, so a file made at
/// any moment is seen. An error if the directory can't be watched (or on a system with
/// neither kqueue nor inotify), or once it is deleted or moved away: a watch on a directory
/// that's gone would never wake.
pub fn wait_for_file(path: &Path) -> io::Result<()> {
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    let watch = DirWatch::new(dir)?;
    loop {
        if path.exists() {
            return Ok(());
        }
        watch.wait()?;
    }
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
struct DirWatch {
    kq: libc::c_int,
    dir: libc::c_int,
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
impl DirWatch {
    fn new(dir: &Path) -> io::Result<DirWatch> {
        use std::os::unix::ffi::OsStrExt;
        let c = std::ffi::CString::new(dir.as_os_str().as_bytes())?;
        #[cfg(any(target_os = "macos", target_os = "ios"))]
        let flags = libc::O_EVTONLY;
        #[cfg(target_os = "freebsd")]
        let flags = libc::O_RDONLY | libc::O_DIRECTORY;
        // SAFETY: a valid NUL-terminated path; the fds are closed in Drop.
        let dir = unsafe { libc::open(c.as_ptr(), flags | libc::O_CLOEXEC) };
        if dir < 0 {
            return Err(io::Error::last_os_error());
        }
        let kq = unsafe { libc::kqueue() };
        if kq < 0 {
            let e = io::Error::last_os_error();
            unsafe { libc::close(dir) };
            return Err(e);
        }
        let w = DirWatch { kq, dir };
        // Like the directory's fd: not left open across an exec.
        unsafe { libc::fcntl(kq, libc::F_SETFD, libc::FD_CLOEXEC) };
        // SAFETY: zeroed kevent filled in below; changelist of one, no eventlist.
        let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
        ev.ident = dir as libc::uintptr_t;
        ev.filter = libc::EVFILT_VNODE;
        ev.flags = libc::EV_ADD | libc::EV_CLEAR;
        ev.fflags = libc::NOTE_WRITE | GONE;
        let r = unsafe { libc::kevent(kq, &ev, 1, std::ptr::null_mut(), 0, std::ptr::null()) };
        if r < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(w)
    }

    /// Blocks until the directory changes.
    fn wait(&self) -> io::Result<()> {
        loop {
            let mut out: libc::kevent = unsafe { std::mem::zeroed() };
            // SAFETY: no changes, room for one event, no timeout (wait for the kernel).
            let n = unsafe {
                libc::kevent(self.kq, std::ptr::null(), 0, &mut out, 1, std::ptr::null())
            };
            if n > 0 && out.fflags & GONE != 0 {
                return Err(gone());
            }
            if n > 0 {
                return Ok(());
            }
            let e = io::Error::last_os_error();
            if n < 0 && e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }
}

/// The directory went away (deleted, moved, its volume revoked).
#[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
const GONE: u32 = libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE;

fn gone() -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        "the watched directory was deleted or moved",
    )
}

#[cfg(any(target_os = "macos", target_os = "ios", target_os = "freebsd"))]
impl Drop for DirWatch {
    fn drop(&mut self) {
        unsafe {
            libc::close(self.kq);
            libc::close(self.dir);
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
struct DirWatch {
    fd: libc::c_int,
}

#[cfg(any(target_os = "linux", target_os = "android"))]
impl DirWatch {
    fn new(dir: &Path) -> io::Result<DirWatch> {
        use std::os::unix::ffi::OsStrExt;
        let c = std::ffi::CString::new(dir.as_os_str().as_bytes())?;
        // SAFETY: plain syscalls; the fd is closed in Drop.
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let w = DirWatch { fd };
        let mask = libc::IN_CREATE
            | libc::IN_MOVED_TO
            | libc::IN_CLOSE_WRITE
            | libc::IN_ATTRIB
            | libc::IN_DELETE_SELF
            | libc::IN_MOVE_SELF;
        if unsafe { libc::inotify_add_watch(fd, c.as_ptr(), mask) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(w)
    }

    /// Blocks until the directory changes.
    fn wait(&self) -> io::Result<()> {
        let mut buf = [0u8; 4096];
        loop {
            // SAFETY: reading into a local buffer of its stated length.
            let n = unsafe { libc::read(self.fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n > 0 {
                // Each event: a header, then its name. One saying the directory itself
                // went (or its watch was dropped) ends the wait.
                let gone_mask = libc::IN_DELETE_SELF | libc::IN_MOVE_SELF | libc::IN_IGNORED;
                let head = std::mem::size_of::<libc::inotify_event>();
                let mut at = 0usize;
                while at + head <= n as usize {
                    // SAFETY: within the bytes read; unaligned, so read_unaligned.
                    let ev: libc::inotify_event =
                        unsafe { std::ptr::read_unaligned(buf.as_ptr().add(at).cast()) };
                    if ev.mask & gone_mask != 0 {
                        return Err(gone());
                    }
                    at += head + ev.len as usize;
                }
                return Ok(());
            }
            let e = io::Error::last_os_error();
            if n < 0 && e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
impl Drop for DirWatch {
    fn drop(&mut self) {
        unsafe { libc::close(self.fd) };
    }
}

#[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "linux",
    target_os = "android"
)))]
struct DirWatch;

#[cfg(not(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "linux",
    target_os = "android"
)))]
impl DirWatch {
    fn new(_dir: &Path) -> io::Result<DirWatch> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "no directory watch on this system",
        ))
    }

    fn wait(&self) -> io::Result<()> {
        unreachable!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn sees_a_file_made_after_it_starts_waiting_and_one_already_there() {
        let d = std::env::temp_dir().join(format!("agent-manager-watch-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let f = d.join("relaunch");
        std::fs::remove_file(&f).ok();
        // Something else in the directory changing is not the file.
        let (tx, rx) = mpsc::channel();
        let g = f.clone();
        std::thread::spawn(move || {
            tx.send(wait_for_file(&g).map_err(|e| e.to_string()))
                .unwrap()
        });
        std::thread::sleep(Duration::from_millis(100));
        std::fs::write(d.join("other"), "x").unwrap();
        assert!(
            rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "woke for another file"
        );
        std::fs::write(&f, "").unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(10)).unwrap(), Ok(()));
        // Already there: returns at once.
        assert!(wait_for_file(&f).is_ok());
        std::fs::remove_dir_all(&d).ok();

        // The directory going away ends the wait with an error, not a hang.
        std::fs::create_dir_all(&d).unwrap();
        let (tx, rx) = mpsc::channel();
        let g = d.join("relaunch");
        std::thread::spawn(move || tx.send(wait_for_file(&g).map_err(|e| e.kind())).unwrap());
        std::thread::sleep(Duration::from_millis(100));
        std::fs::remove_dir_all(&d).unwrap();
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(10)).unwrap(),
            Err(io::ErrorKind::NotFound)
        );
    }
}
