//! macOS `kqueue` `EVFILT_VNODE` filesystem watcher for live transcript streams.

use std::ffi::OsStr;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use super::watcher::resolve_watch_dir;

pub(super) struct TranscriptFileWatcher {
    file_fd: Option<OwnedFd>,
    dir_fd: Option<OwnedFd>,
    list_fd: Option<OwnedFd>,
    list_dir_fd: Option<OwnedFd>,
    kq_fd: OwnedFd,
    /// Watched transcript path + `(dev, ino)` to ignore unrelated sibling
    /// writes on `dir_fd`.
    file_identity: Option<(std::path::PathBuf, u64, u64)>,
    /// Target path watched via directory `watch_dir` (or missing `list_path` /
    /// missing `list_dir` ancestor watched via `list_dir_fd`) so unrelated
    /// writes in `<log_dir>` do not trigger a full cycle.
    pending_target: Option<std::path::PathBuf>,
    /// When true, `pending_target` appearing sets `watch_dead = true` so the
    /// tailer upgrades onto the newly created directory or `<agent>.transcripts`.
    upgrade_on_appear: bool,
    /// Missing directory child being waited on via an ancestor fallback watch.
    fallback_child: Option<std::path::PathBuf>,
    #[cfg(test)]
    watched_dir: std::path::PathBuf,
    watch_dead: bool,
}

impl TranscriptFileWatcher {
    fn open_evtonly(path: &Path, nofollow: bool) -> io::Result<OwnedFd> {
        use std::ffi::CString;
        use std::os::fd::FromRawFd;
        use std::os::unix::ffi::OsStrExt;

        let cpath = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
        let mut flags = libc::O_RDONLY | libc::O_EVTONLY | libc::O_CLOEXEC;
        if nofollow {
            flags |= libc::O_NOFOLLOW;
        }
        // SAFETY: open path with O_RDONLY | O_EVTONLY | O_CLOEXEC (| O_NOFOLLOW) on macOS.
        let fd = unsafe { libc::open(cpath.as_ptr(), flags) };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            // SAFETY: fresh fd from open(2).
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        }
    }

    fn make_kqueue() -> io::Result<OwnedFd> {
        use std::os::fd::FromRawFd;
        // SAFETY: kqueue(2).
        let kq = unsafe { libc::kqueue() };
        if kq < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fresh fd from kqueue(2).
        let kq_fd = unsafe { OwnedFd::from_raw_fd(kq) };
        let flags = unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_GETFD) };
        if flags >= 0 {
            let _ =
                unsafe { libc::fcntl(kq_fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
        }
        Ok(kq_fd)
    }

    fn register_vnode(kq: RawFd, fd: RawFd) -> io::Result<()> {
        let kev = libc::kevent {
            ident: fd as usize,
            filter: libc::EVFILT_VNODE,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: libc::NOTE_WRITE
                | libc::NOTE_EXTEND
                | libc::NOTE_RENAME
                | libc::NOTE_ATTRIB
                | libc::NOTE_DELETE
                | libc::NOTE_REVOKE,
            data: 0,
            udata: std::ptr::null_mut(),
        };
        // SAFETY: valid kevent registration on owned open kq and target fd.
        if unsafe { libc::kevent(kq, &kev, 1, std::ptr::null_mut(), 0, std::ptr::null()) } < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    pub(super) fn watch_dir(dir: &Path, target_name: Option<&OsStr>) -> io::Result<Self> {
        let (watch_dir, filter_name, fallback_child) = resolve_watch_dir(dir, target_name);
        let pending_target = filter_name.map(|n| watch_dir.join(n));
        let kq_fd = Self::make_kqueue()?;
        // On macOS kqueue, EVFILT_VNODE on a directory fires on `open(O_CREAT)`
        // (entry creation) but NOT on subsequent `write(2)` to that file. When
        // waiting on a target file (e.g., `<log_dir>/<agent>.transcripts`) in an
        // existing directory:
        // - If the file already exists (e.g., created 0-byte before its first
        //   line was written), watch the file vnode directly so `write(2)` wakes
        //   Phase 1 immediately.
        // - Otherwise watch the directory with `upgrade_on_appear = true` so the
        //   moment `open(O_CREAT)` creates the file, Phase 1 upgrades onto the
        //   file vnode if it is still empty.
        let (file_fd, dir_fd, upgrade_on_appear) = if fallback_child.is_none()
            && let Some(ref target) = pending_target
        {
            match Self::open_evtonly(target, false) {
                Ok(ffd) => {
                    Self::register_vnode(kq_fd.as_raw_fd(), ffd.as_raw_fd())?;
                    (Some(ffd), None, false)
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    let dfd = Self::open_evtonly(watch_dir, false)?;
                    Self::register_vnode(kq_fd.as_raw_fd(), dfd.as_raw_fd())?;
                    (None, Some(dfd), true)
                }
                Err(e) => return Err(e),
            }
        } else {
            let dfd = Self::open_evtonly(watch_dir, false)?;
            Self::register_vnode(kq_fd.as_raw_fd(), dfd.as_raw_fd())?;
            (None, Some(dfd), fallback_child.is_some())
        };
        Ok(Self {
            file_fd,
            dir_fd,
            list_fd: None,
            list_dir_fd: None,
            kq_fd,
            file_identity: None,
            pending_target,
            upgrade_on_appear,
            fallback_child,
            #[cfg(test)]
            watched_dir: watch_dir.to_path_buf(),
            watch_dead: false,
        })
    }

    pub(super) fn watch_file(
        path: &Path,
        open_file: &std::fs::File,
        aux_path: Option<&Path>,
    ) -> io::Result<Self> {
        // L9: open the transcript path with `O_NOFOLLOW` so symlink swaps fail
        // with `ELOOP` (`refused`).
        let file_fd = Self::open_evtonly(path, true)?;
        let kq_fd = Self::make_kqueue()?;
        Self::register_vnode(kq_fd.as_raw_fd(), file_fd.as_raw_fd())?;
        let dir_fd = match path.parent() {
            Some(parent) => {
                let dfd = Self::open_evtonly(parent, false)?;
                Self::register_vnode(kq_fd.as_raw_fd(), dfd.as_raw_fd())?;
                Some(dfd)
            }
            None => None,
        };
        // Optional auxiliary file watch (`<agent>.transcripts`, Claude
        // `<subagent>.meta.json`, or agy subagent descriptor). When it exists,
        // watch its own vnode so unrelated sibling writes never fire wakes.
        let (list_fd, list_dir_fd, pending_target, upgrade_on_appear, fallback_child) =
            match aux_path {
                Some(aux_path) => match Self::open_evtonly(aux_path, false) {
                    Ok(lfd) => {
                        Self::register_vnode(kq_fd.as_raw_fd(), lfd.as_raw_fd())?;
                        (Some(lfd), None, None, false, None)
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        if let Some(aux_dir) = aux_path.parent() {
                            let (watch_dir, filter_name, fb) =
                                resolve_watch_dir(aux_dir, aux_path.file_name());
                            let ldfd = Self::open_evtonly(watch_dir, false)?;
                            Self::register_vnode(kq_fd.as_raw_fd(), ldfd.as_raw_fd())?;
                            let target = filter_name.map(|n| watch_dir.join(n));
                            (None, Some(ldfd), target, true, fb)
                        } else {
                            (None, None, None, false, None)
                        }
                    }
                    Err(e) => return Err(e),
                },
                None => (None, None, None, false, None),
            };
        let file_identity = open_file
            .metadata()
            .ok()
            .map(|md| (path.to_path_buf(), md.dev(), md.ino()));
        Ok(Self {
            file_fd: Some(file_fd),
            dir_fd,
            list_fd,
            list_dir_fd,
            kq_fd,
            file_identity,
            pending_target,
            upgrade_on_appear,
            fallback_child,
            #[cfg(test)]
            watched_dir: path
                .parent()
                .unwrap_or_else(|| Path::new("/"))
                .to_path_buf(),
            watch_dead: false,
        })
    }

    pub(super) fn raw_fd(&self) -> RawFd {
        self.kq_fd.as_raw_fd()
    }

    #[cfg(test)]
    pub(super) fn watched_dir(&self) -> &Path {
        &self.watched_dir
    }

    pub(super) fn needs_upgrade(&self) -> bool {
        self.fallback_child.as_deref().is_some_and(Path::is_dir)
            || (self.upgrade_on_appear
                && self.fallback_child.is_none()
                && self
                    .pending_target
                    .as_deref()
                    .is_some_and(|p| std::fs::metadata(p).is_ok()))
    }

    pub(super) fn drain(&mut self) -> (bool, bool) {
        let kq = self.kq_fd.as_raw_fd();
        let file_ident = self.file_fd.as_ref().map(|f| f.as_raw_fd() as usize);
        let dir_ident = self.dir_fd.as_ref().map(|f| f.as_raw_fd() as usize);
        let list_ident = self.list_fd.as_ref().map(|f| f.as_raw_fd() as usize);
        let list_dir_ident = self.list_dir_fd.as_ref().map(|f| f.as_raw_fd() as usize);
        let zero = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let mut evs = [libc::kevent {
            ident: 0,
            filter: 0,
            flags: 0,
            fflags: 0,
            data: 0,
            udata: std::ptr::null_mut(),
        }; 8];
        let mut relevant = false;
        loop {
            // SAFETY: non-blocking kevent drain on owned open kq fd.
            let rc = unsafe {
                libc::kevent(
                    kq,
                    std::ptr::null(),
                    0,
                    evs.as_mut_ptr(),
                    evs.len() as libc::c_int,
                    &zero,
                )
            };
            if rc < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                self.watch_dead = true;
                relevant = true;
                break;
            }
            if rc == 0 {
                break;
            }
            for ev in &evs[..rc as usize] {
                if (ev.fflags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE)) != 0 {
                    self.watch_dead = true;
                    relevant = true;
                    continue;
                }
                if Some(ev.ident) == file_ident || Some(ev.ident) == list_ident {
                    relevant = true;
                } else if Some(ev.ident) == dir_ident {
                    if let Some((ref path, dev, ino)) = self.file_identity {
                        // In file-watch mode, ignore unrelated sibling writes in
                        // `path.parent()` unless `path` itself changed identity
                        // or stopped being a regular file.
                        let changed = match std::fs::symlink_metadata(path) {
                            Ok(md) => {
                                !md.file_type().is_file() || md.dev() != dev || md.ino() != ino
                            }
                            Err(_) => true,
                        };
                        if changed {
                            relevant = true;
                        }
                    } else {
                        match self.pending_target.as_deref() {
                            Some(target) => {
                                if std::fs::symlink_metadata(target).is_ok() {
                                    relevant = true;
                                    let can_upgrade = if self.fallback_child.is_some() {
                                        target.is_dir()
                                    } else {
                                        std::fs::metadata(target).is_ok()
                                    };
                                    if self.upgrade_on_appear && can_upgrade {
                                        self.watch_dead = true;
                                    }
                                }
                            }
                            None => relevant = true,
                        }
                    }
                } else if Some(ev.ident) == list_dir_ident {
                    match self.pending_target.as_deref() {
                        Some(target) => {
                            if std::fs::symlink_metadata(target).is_ok() {
                                relevant = true;
                                let can_upgrade = if self.fallback_child.is_some() {
                                    target.is_dir()
                                } else {
                                    std::fs::metadata(target).is_ok()
                                };
                                if self.upgrade_on_appear && can_upgrade {
                                    self.watch_dead = true;
                                }
                            }
                        }
                        None => relevant = true,
                    }
                } else {
                    relevant = true;
                }
            }
            if (rc as usize) < evs.len() {
                break;
            }
        }
        if self.needs_upgrade() {
            self.watch_dead = true;
            relevant = true;
        }
        (relevant, self.watch_dead)
    }
}
