//! Process-wide shared Linux `inotify` demultiplexer:
//! - Uses ONE `inotify` instance across all active transcript tailers so up to
//!   128+ concurrent tailers never exhaust `fs.inotify.max_user_instances`
//!   (Linux default: 128).
//! - Filters directory events by target filename BEFORE waking any tailer pipe,
//!   so unrelated writes in `<log_dir>` (~765 entries on a busy hub) never wake
//!   parked tailers at all.
//! - Watches transcript file paths with `IN_DONT_FOLLOW` so symlink swaps never
//!   dereference a symlink target (and `lstat` rejects non-regular files with
//!   `ELOOP` / `refused`).
//! - Serializes `inotify_add_watch` / `inotify_rm_watch` via `op_lock` outside
//!   `table`, keeping `demux_loop` completely unblocked during path lookups, and
//!   tracks pending `inotify_rm_watch` `IN_IGNORED` drains so a stale `IN_IGNORED`
//!   cannot remove a newly re-added watch on `wd` reuse.

use std::collections::HashMap;
use std::ffi::{CString, OsStr, OsString};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::super::bus_sock::{drain_fd, wake_fd};
use super::super::signals::nonblocking_pipe;
use super::watcher::resolve_watch_dir;

const FLAG_RELEVANT: u8 = 1;
const FLAG_DEAD: u8 = 2;

struct WatchSub {
    id: u64,
    filter_name: Option<OsString>,
    /// When true (fallback watch on an ancestor of a not-yet-created dir),
    /// any match sets `FLAG_DEAD` so the tailer upgrades onto the real dir.
    upgrade_on_match: bool,
    wake_wr: Arc<OwnedFd>,
    flags: Arc<AtomicU8>,
}

struct WatchSlot {
    subs: Vec<WatchSub>,
}

#[derive(Default)]
struct TableState {
    slots: HashMap<libc::c_int, WatchSlot>,
    /// Count of in-flight `inotify_rm_watch` removals per `wd` whose kernel
    /// `IN_IGNORED` event has not yet been drained by `demux_loop`.
    pending_rm_ignored: HashMap<libc::c_int, u32>,
}

struct SharedInotify {
    fd: OwnedFd,
    next_id: AtomicU64,
    dead: AtomicBool,
    /// Serializes `inotify_add_watch` and `inotify_rm_watch` without
    /// blocking `demux_loop` (which only acquires `table`). Lock order is
    /// always `op_lock` -> `table`.
    op_lock: Mutex<()>,
    table: Mutex<TableState>,
}

static SHARED: Mutex<Option<Arc<SharedInotify>>> = Mutex::new(None);

impl SharedInotify {
    fn get() -> io::Result<Arc<Self>> {
        let mut guard = SHARED
            .lock()
            .map_err(|_| io::Error::other("shared inotify lock poisoned"))?;
        if let Some(existing) = guard.as_ref()
            && !existing.dead.load(Ordering::Acquire)
        {
            return Ok(Arc::clone(existing));
        }
        // SAFETY: Linux inotify_init1 with valid flags.
        let raw = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fresh fd from inotify_init1.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let shared = Arc::new(Self {
            fd,
            next_id: AtomicU64::new(1),
            dead: AtomicBool::new(false),
            op_lock: Mutex::new(()),
            table: Mutex::new(TableState::default()),
        });
        let bg = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("bus-tx-inotify".into())
            .spawn(move || demux_loop(bg))?;
        *guard = Some(Arc::clone(&shared));
        Ok(shared)
    }

    fn add_watch(
        &self,
        path: &Path,
        mask: u32,
        filter_name: Option<OsString>,
        upgrade_on_match: bool,
        wake_wr: Arc<OwnedFd>,
        flags: Arc<AtomicU8>,
    ) -> io::Result<(libc::c_int, u64)> {
        let cpath = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
        let _op = self
            .op_lock
            .lock()
            .map_err(|_| io::Error::other("inotify op lock poisoned"))?;
        if self.dead.load(Ordering::Acquire) {
            return Err(io::Error::other("shared inotify watcher stopped"));
        }
        // SAFETY: valid open inotify fd and NUL-terminated path; IN_MASK_ADD
        // preserves existing subscribers' bits when two watchers share a wd.
        // Runs outside `table.lock()` so VFS path lookup never stalls `demux_loop`.
        let wd = unsafe {
            libc::inotify_add_watch(
                self.fd.as_raw_fd(),
                cpath.as_ptr(),
                mask | libc::IN_MASK_ADD,
            )
        };
        if wd < 0 {
            return Err(io::Error::last_os_error());
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut table = self
            .table
            .lock()
            .map_err(|_| io::Error::other("inotify table lock poisoned"))?;
        let slot = table
            .slots
            .entry(wd)
            .or_insert_with(|| WatchSlot { subs: Vec::new() });
        slot.subs.push(WatchSub {
            id,
            filter_name,
            upgrade_on_match,
            wake_wr,
            flags,
        });
        Ok((wd, id))
    }

    fn remove_watch(&self, wd: libc::c_int, id: u64) {
        let Ok(_op) = self.op_lock.lock() else {
            return;
        };
        let remove_wd = {
            let Ok(mut table) = self.table.lock() else {
                return;
            };
            let empty = if let Some(slot) = table.slots.get_mut(&wd) {
                slot.subs.retain(|s| s.id != id);
                slot.subs.is_empty()
            } else {
                false
            };
            if empty {
                table.slots.remove(&wd);
                *table.pending_rm_ignored.entry(wd).or_insert(0) += 1;
            }
            empty
        };
        if remove_wd {
            // SAFETY: valid open inotify fd and watch descriptor.
            let rc = unsafe { libc::inotify_rm_watch(self.fd.as_raw_fd(), wd) };
            if rc < 0
                && let Ok(mut table) = self.table.lock()
                && let Some(cnt) = table.pending_rm_ignored.get_mut(&wd)
            {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    table.pending_rm_ignored.remove(&wd);
                }
            }
        }
    }

    fn fail_all_dead(&self) {
        self.dead.store(true, Ordering::Release);
        let Ok(mut table) = self.table.lock() else {
            return;
        };
        for slot in table.slots.values() {
            for sub in &slot.subs {
                let prev = sub
                    .flags
                    .fetch_or(FLAG_RELEVANT | FLAG_DEAD, Ordering::SeqCst);
                if prev == 0 {
                    wake_fd(sub.wake_wr.as_raw_fd());
                }
            }
        }
        table.slots.clear();
        table.pending_rm_ignored.clear();
    }

    fn dispatch_chunk(&self, buf: &[u8], hdr_size: usize) {
        const WATCH_DEAD_MASK: u32 = libc::IN_IGNORED | libc::IN_DELETE_SELF | libc::IN_MOVE_SELF;
        let Ok(mut table) = self.table.lock() else {
            return;
        };
        let mut off = 0usize;
        while off + hdr_size <= buf.len() {
            // SAFETY: `off + hdr_size <= buf.len()`; `read_unaligned` avoids alignment UB.
            let ev = unsafe {
                std::ptr::read_unaligned(buf.as_ptr().add(off).cast::<libc::inotify_event>())
            };
            let Some(step) = hdr_size.checked_add(ev.len as usize) else {
                break;
            };
            if step == 0 || off + step > buf.len() {
                break;
            }
            if (ev.mask & libc::IN_Q_OVERFLOW) != 0 {
                for slot in table.slots.values() {
                    for sub in &slot.subs {
                        let prev = sub
                            .flags
                            .fetch_or(FLAG_RELEVANT | FLAG_DEAD, Ordering::SeqCst);
                        if prev == 0 {
                            wake_fd(sub.wake_wr.as_raw_fd());
                        }
                    }
                }
                off += step;
                continue;
            }
            if (ev.mask & libc::IN_IGNORED) != 0 {
                // Consume any `IN_IGNORED` generated by our own prior
                // `inotify_rm_watch` without disturbing a newly re-added
                // watch if the kernel reused `ev.wd`.
                if let Some(cnt) = table.pending_rm_ignored.get_mut(&ev.wd)
                    && *cnt > 0
                {
                    *cnt -= 1;
                    if *cnt == 0 {
                        table.pending_rm_ignored.remove(&ev.wd);
                    }
                    off += step;
                    continue;
                }
            }
            let name_slice = &buf[off + hdr_size..off + step];
            let end = name_slice
                .iter()
                .position(|&b| b == 0)
                .unwrap_or(name_slice.len());
            let ev_name = &name_slice[..end];

            let is_dead = (ev.mask & WATCH_DEAD_MASK) != 0;
            if let Some(slot) = table.slots.get(&ev.wd) {
                for sub in &slot.subs {
                    let matched = is_dead
                        || sub
                            .filter_name
                            .as_ref()
                            .is_none_or(|want| ev_name == want.as_bytes());
                    if matched {
                        let bits = if is_dead || sub.upgrade_on_match {
                            FLAG_RELEVANT | FLAG_DEAD
                        } else {
                            FLAG_RELEVANT
                        };
                        let prev = sub.flags.fetch_or(bits, Ordering::SeqCst);
                        if prev == 0 {
                            wake_fd(sub.wake_wr.as_raw_fd());
                        }
                    }
                }
            }
            if (ev.mask & libc::IN_IGNORED) != 0 {
                table.slots.remove(&ev.wd);
            }
            off += step;
        }
    }
}

fn demux_loop(shared: Arc<SharedInotify>) {
    let fd = shared.fd.as_raw_fd();
    let hdr_size = std::mem::size_of::<libc::inotify_event>();
    let mut buf = [0u8; 8192];
    loop {
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid 1-element pollfd on process-lifetime inotify fd.
        let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            shared.fail_all_dead();
            return;
        }
        if (pfd.revents & (libc::POLLERR | libc::POLLNVAL | libc::POLLHUP)) != 0 {
            shared.fail_all_dead();
            return;
        }
        loop {
            // SAFETY: non-blocking read into stack buffer from owned inotify fd.
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if err.kind() == io::ErrorKind::WouldBlock {
                    break;
                }
                shared.fail_all_dead();
                return;
            }
            if n == 0 {
                break;
            }
            shared.dispatch_chunk(&buf[..n as usize], hdr_size);
        }
    }
}

pub(super) struct TranscriptFileWatcher {
    shared: Arc<SharedInotify>,
    wake_rd: OwnedFd,
    wake_wr: Arc<OwnedFd>,
    flags: Arc<AtomicU8>,
    handles: Vec<(libc::c_int, u64)>,
    /// When watching an ancestor of a missing directory, holds the missing
    /// child path so `needs_upgrade()` catches creation that raced ahead of
    /// `inotify_add_watch`.
    fallback_child: Option<PathBuf>,
    #[cfg(test)]
    watched_dir: PathBuf,
    watch_dead: bool,
}

impl TranscriptFileWatcher {
    fn new_empty() -> io::Result<Self> {
        let shared = SharedInotify::get()?;
        let (wake_rd, wake_wr) = nonblocking_pipe()?;
        Ok(Self {
            shared,
            wake_rd,
            wake_wr: Arc::new(wake_wr),
            flags: Arc::new(AtomicU8::new(0)),
            handles: Vec::new(),
            fallback_child: None,
            #[cfg(test)]
            watched_dir: PathBuf::new(),
            watch_dead: false,
        })
    }

    fn add(
        &mut self,
        path: &Path,
        mask: u32,
        filter_name: Option<OsString>,
        upgrade_on_match: bool,
    ) -> io::Result<()> {
        let h = self.shared.add_watch(
            path,
            mask,
            filter_name,
            upgrade_on_match,
            Arc::clone(&self.wake_wr),
            Arc::clone(&self.flags),
        )?;
        self.handles.push(h);
        Ok(())
    }

    pub(super) fn watch_dir(dir: &Path, target_name: Option<&OsStr>) -> io::Result<Self> {
        let (watch_dir, filter_name, fallback_child) = resolve_watch_dir(dir, target_name);
        let is_fallback = fallback_child.is_some();
        let mut w = Self::new_empty()?;
        w.fallback_child = fallback_child;
        #[cfg(test)]
        {
            w.watched_dir = watch_dir.to_path_buf();
        }
        w.add(
            watch_dir,
            libc::IN_CREATE
                | libc::IN_MOVED_TO
                | libc::IN_MODIFY
                | libc::IN_CLOSE_WRITE
                | libc::IN_DELETE_SELF
                | libc::IN_MOVE_SELF,
            filter_name,
            is_fallback,
        )?;
        Ok(w)
    }

    pub(super) fn watch_file(
        path: &Path,
        _open_file: &std::fs::File,
        aux_path: Option<&Path>,
    ) -> io::Result<Self> {
        let mut w = Self::new_empty()?;
        // L9: watch the transcript path with `IN_DONT_FOLLOW` so the kernel
        // never dereferences a symlink target; then verify via `lstat` that
        // the watched entry itself is a regular file (Linux `IN_DONT_FOLLOW`
        // watches the symlink inode instead of failing with `ELOOP`, so we
        // reject symlinks here to match macOS `O_NOFOLLOW`).
        w.add(
            path,
            libc::IN_MODIFY
                | libc::IN_ATTRIB
                | libc::IN_DELETE_SELF
                | libc::IN_MOVE_SELF
                | libc::IN_DONT_FOLLOW,
            None,
            false,
        )?;
        let md = std::fs::symlink_metadata(path)?;
        if !md.file_type().is_file() {
            return Err(io::Error::from_raw_os_error(libc::ELOOP));
        }
        if let Some(parent) = path.parent() {
            // Include `IN_DELETE` and `IN_MOVED_FROM` (filtered to
            // `path.file_name()`): on Linux, `vfs_unlink` emits `IN_ATTRIB`
            // on the open file inode *before* `d_delete` unhashes the
            // dentry, whereas `IN_DELETE` / `IN_MOVED_FROM` on `parent`
            // fire *after* the directory entry is removed/moved so a wake
            // racing ahead of `d_delete` can never park forever.
            w.add(
                parent,
                libc::IN_CREATE
                    | libc::IN_DELETE
                    | libc::IN_MOVED_FROM
                    | libc::IN_MOVED_TO
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF,
                path.file_name().map(OsStr::to_os_string),
                false,
            )?;
        }
        // Optional auxiliary file watch (`<log_dir>/<agent>.transcripts`,
        // Claude `<subagent>.meta.json`, or agy subagent descriptor),
        // filtered to the exact filename so unrelated sibling writes never
        // wake parked tailers. If the parent directory does not exist yet,
        // watch its nearest existing ancestor with `upgrade_on_match = true`.
        if let Some(aux_path) = aux_path
            && let Some(aux_dir) = aux_path.parent()
        {
            let (watch_dir, filter_name, fallback_child) =
                resolve_watch_dir(aux_dir, aux_path.file_name());
            let is_fallback = fallback_child.is_some();
            w.fallback_child = fallback_child;
            w.add(
                watch_dir,
                libc::IN_CREATE
                    | libc::IN_MOVED_TO
                    | libc::IN_MODIFY
                    | libc::IN_CLOSE_WRITE
                    | libc::IN_DELETE_SELF
                    | libc::IN_MOVE_SELF,
                filter_name,
                is_fallback,
            )?;
        }
        Ok(w)
    }

    pub(super) fn raw_fd(&self) -> RawFd {
        self.wake_rd.as_raw_fd()
    }

    #[cfg(test)]
    pub(super) fn watched_dir(&self) -> &Path {
        &self.watched_dir
    }

    /// True when a fallback ancestor watch's target directory now exists
    /// on disk (e.g., created concurrently with watch installation) and the
    /// watcher must be upgraded onto the real directory.
    pub(super) fn needs_upgrade(&self) -> bool {
        self.fallback_child.as_deref().is_some_and(Path::is_dir)
    }

    /// Drains pending wake notifications. Returns `(relevant, watch_dead)`.
    /// Drains the wake pipe BEFORE swapping `flags` to 0 so concurrent
    /// demux wakes can never be lost.
    pub(super) fn drain(&mut self) -> (bool, bool) {
        drain_fd(self.wake_rd.as_raw_fd());
        let bits = self.flags.swap(0, Ordering::SeqCst);
        if (bits & FLAG_DEAD) != 0
            || self.shared.dead.load(Ordering::Acquire)
            || self.needs_upgrade()
        {
            self.watch_dead = true;
        }
        let relevant = (bits & FLAG_RELEVANT) != 0 || self.watch_dead;
        (relevant, self.watch_dead)
    }
}

impl Drop for TranscriptFileWatcher {
    fn drop(&mut self) {
        for (wd, id) in self.handles.drain(..) {
            self.shared.remove_watch(wd, id);
        }
    }
}
