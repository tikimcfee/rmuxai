//! Platform-dispatched OS filesystem watcher (`inotify` on Linux, `kqueue`
//! `EVFILT_VNODE` on macOS, unsupported stub elsewhere) and shared ancestor
//! fallback resolution.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::ffi::{OsStr, OsString};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::path::Path;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
use std::ffi::OsStr;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
use std::io;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
use std::os::fd::RawFd;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
use std::path::Path;

/// Walks up from `dir` to the deepest existing directory, returning
/// `(existing_dir, filter_name, fallback_child)`:
/// - If `dir.is_dir()` is true: `(dir, target_name, None)`.
/// - Otherwise: walks up until an existing ancestor is found and returns
///   `(ancestor, Some(missing_child_name), Some(missing_child_path))`.
///   Watching `ancestor` for `missing_child_name` sets `watch_dead` as soon as
///   `missing_child_path` appears (and `needs_upgrade()` catches creation that
///   raced ahead of watch installation) so the caller upgrades to the real dir.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn resolve_watch_dir<'a>(
    dir: &'a Path,
    target_name: Option<&'a OsStr>,
) -> (&'a Path, Option<OsString>, Option<std::path::PathBuf>) {
    if dir.is_dir() {
        return (dir, target_name.map(OsStr::to_os_string), None);
    }
    let mut cur = dir;
    while let Some(parent) = cur.parent() {
        if parent.as_os_str().is_empty() {
            break;
        }
        if parent.is_dir() {
            return (
                parent,
                cur.file_name().map(OsStr::to_os_string),
                Some(cur.to_path_buf()),
            );
        }
        cur = parent;
    }
    (
        Path::new("/"),
        cur.file_name().map(OsStr::to_os_string),
        Some(cur.to_path_buf()),
    )
}

#[cfg(target_os = "linux")]
pub(super) use super::watcher_linux::TranscriptFileWatcher;

#[cfg(target_os = "macos")]
pub(super) use super::watcher_macos::TranscriptFileWatcher;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) struct TranscriptFileWatcher;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl TranscriptFileWatcher {
    pub(super) fn watch_dir(_dir: &Path, _target_name: Option<&OsStr>) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "filesystem watching is not supported on this platform",
        ))
    }
    pub(super) fn watch_file(
        _path: &Path,
        _open_file: &std::fs::File,
        _aux_path: Option<&Path>,
    ) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "filesystem watching is not supported on this platform",
        ))
    }
    pub(super) fn raw_fd(&self) -> RawFd {
        -1
    }
    #[cfg(test)]
    pub(super) fn watched_dir(&self) -> &Path {
        Path::new("")
    }
    pub(super) fn needs_upgrade(&self) -> bool {
        false
    }
    pub(super) fn drain(&mut self) -> (bool, bool) {
        (false, false)
    }
}
